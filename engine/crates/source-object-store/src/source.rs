//! Discovery, plan and session of the object storage source.
//!
//! A dataset is the files under one prefix, all of one format. The plan
//! lists them once, with their versions, and every split and retry reads
//! exactly those versions (the immutable input view of ADR 0128 item 1):
//! a file written later waits for the next plan, and a file rewritten or
//! deleted after the plan fails the read instead of changing it.
//!
//! An incremental stream reads again the safety lag below its committed
//! bound (ADR 0128 item 3), since a store may list a file late. The plan
//! names the versions it saw in that lag ([`Plan::read_in_lag`]); passed
//! back with the next request, they are skipped, so a file is read twice
//! only when it was rewritten, which gives it a new version.

use std::collections::HashSet;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{SystemTime, UNIX_EPOCH};

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use dexaflow_engine_core::{Cursor, Estimate, NameFold, SourceCost, SourcePlan, ViewKind};
use dexaflow_source_contract::{
    BatchLimits, ConnectionLimits, CursorValue, Mode, OnSchemaChange, Window, check_fold,
    estimate_seconds, first_difference, reader_connections, reconcile_names, reconcile_schema,
    task_connections, upper_bound,
};
use futures_util::future::BoxFuture;
use futures_util::stream::{self, Stream, StreamExt, TryStreamExt};
use object_store::ObjectStore;
use object_store::path::Path;
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions};
use parquet::arrow::async_reader::{ParquetRecordBatchStream, ParquetRecordBatchStreamBuilder};
use serde::{Deserialize, Serialize};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::csv::{CsvOptions, CsvPart, header_names};
use crate::error::{Error, Result};
use crate::plan::{
    FileKind, Part, Split, check_kind, hidden, in_window, pack, row_group_ranges, rows_per_batch,
};
use crate::store::{PlannedObject, ReadObject, Store, VersionedReader};
use crate::types::{PlannedColumn, arrow_schema};

/// The cursor of an incremental file stream: the object's last modified
/// time, which the store sets.
pub const LAST_MODIFIED: &str = "_last_modified";

/// Versions a plan keeps to skip on the next plan's reread of the lag.
pub const MAX_READ_IN_LAG: usize = 10_000;

/// Files read at once while planning.
const PLAN_CONCURRENCY: usize = 16;

/// First bytes of a CSV file read for its header, doubled
/// [`HEADER_DOUBLINGS`] times at most (to 1 MiB) when the header is longer.
const HEADER_PROBE: u64 = 64 << 10;
const HEADER_DOUBLINGS: u32 = 4;

/// Bytes of one ranged read of a CSV file, and the reads kept in flight.
const CSV_CHUNK: u64 = 4 << 20;
const CSV_AHEAD: usize = 2;

/// The format of a dataset.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "format")]
pub enum Format {
    /// Parquet files.
    Parquet,
    /// CSV files.
    Csv(CsvOptions),
    /// The format the files' extension names: Parquet, or CSV with the
    /// default [`CsvOptions`] (a header row, commas, every column text).
    /// The plan records the format it found, never this.
    Detect,
}

impl Format {
    /// The format of a dataset whose visible files are `listed`: this one,
    /// or for [`Format::Detect`] the format of the first file's extension
    /// (every file is checked against it after).
    fn resolve(&self, listed: &[object_store::ObjectMeta]) -> Result<Self> {
        if *self != Self::Detect {
            return Ok(self.clone());
        }
        let Some(first) = listed.first() else {
            return Err(Error::InvalidRequest(
                "the dataset has no file to take its format from; name the format".into(),
            ));
        };
        match FileKind::of(first.location.as_ref())? {
            Some(FileKind::Parquet) => Ok(Self::Parquet),
            Some(FileKind::Csv) => Ok(Self::Csv(CsvOptions::default())),
            None => Err(Error::InvalidRequest(format!(
                "{}: the extension names no format this source reads (Parquet or CSV)",
                first.location
            ))),
        }
    }

    fn kind(&self) -> Option<FileKind> {
        match self {
            Self::Parquet => Some(FileKind::Parquet),
            Self::Csv(_) => Some(FileKind::Csv),
            Self::Detect => None,
        }
    }
}

/// A dataset the store holds, as discovery reports it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Relation {
    /// The prefix, ending in `/`.
    pub dataset: String,
    /// Format of its files.
    pub kind: FileKind,
    /// Visible data files.
    pub objects: usize,
    /// Their bytes.
    pub bytes: u64,
    /// Columns of the first file; CSV columns are text until declared.
    pub columns: Vec<PlannedColumn>,
}

/// What a stream asks to read.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlanRequest {
    /// The prefix of the dataset's files.
    pub dataset: String,
    /// Their format.
    pub format: Format,
    /// Full refresh, or incremental by [`LAST_MODIFIED`].
    pub mode: Mode,
    /// Schema policy against `previous_schema`, or else against
    /// `previous_columns`.
    pub on_schema_change: OnSchemaChange,
    /// The previous plan's columns, if any.
    pub previous_schema: Option<Vec<PlannedColumn>>,
    /// The column names of the table the sink has published, in its
    /// spelling, when no previous plan's schema is known (ADR 0128 item 7).
    #[serde(default)]
    pub previous_columns: Option<Vec<String>>,
    /// How the sink stores column names: `previous_columns` are in its
    /// spelling, and two file columns it would store as one name fail the
    /// plan.
    #[serde(default)]
    pub name_fold: NameFold,
    /// The committed plan's [`Plan::read_in_lag`]: the versions read inside
    /// the safety lag, which the next window lists again and skips.
    #[serde(default)]
    pub previous_read: Vec<ReadObject>,
}

impl PlanRequest {
    /// A full refresh of a dataset.
    #[must_use]
    pub fn full(dataset: &str, format: Format) -> Self {
        Self {
            dataset: dataset.to_owned(),
            format,
            mode: Mode::FullRefresh,
            on_schema_change: OnSchemaChange::Fail,
            previous_schema: None,
            previous_columns: None,
            name_fold: NameFold::Exact,
            previous_read: Vec::new(),
        }
    }
}

/// The cursor an incremental file stream stores with a commit: the window's
/// top, and the versions read inside the safety lag below it, which the
/// next plan lists again and skips ([`Plan::read_in_lag`]). Both are part
/// of it because a plan that reads only files late into the lag keeps the
/// top but changes the versions, and still has to publish.
///
/// Its size grows with the files in the lag, about 130 bytes each, up to
/// [`MAX_READ_IN_LAG`]: some 30 files already pass 4 KiB, the most a sink
/// that keeps the cursor inline in its table metadata may take (an Iceberg
/// catalog). For such a sink, keep the lag short against the rate of new
/// files.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FileCursor {
    /// The window's top: the newest last modified time read.
    pub bound: CursorValue,
    /// The versions read inside the lag, in path order.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub read_in_lag: Vec<ReadObject>,
}

impl FileCursor {
    /// The text a sink stores. The same cursor always gives the same text,
    /// since the engine compares stored cursors for equality only.
    #[must_use]
    pub fn to_cursor(&self) -> Cursor {
        // A struct of strings and a tagged integer cannot fail to serialize.
        Cursor(serde_json::to_string(self).unwrap_or_default())
    }

    /// The cursor a sink stored with [`FileCursor::to_cursor`].
    ///
    /// # Errors
    ///
    /// `InvalidRequest` when the text is not a file stream's cursor, as
    /// when the stream's source changed under its sink.
    pub fn from_cursor(cursor: &Cursor) -> Result<Self> {
        serde_json::from_str(&cursor.0).map_err(|e| {
            Error::InvalidRequest(format!(
                "the sink's cursor {:?} is not a cursor of a file stream: {e}",
                cursor.0
            ))
        })
    }
}

impl PlanRequest {
    /// An incremental read of a dataset by [`LAST_MODIFIED`], past the
    /// cursor `from` a sink stored, or of every file without one.
    ///
    /// # Errors
    ///
    /// `InvalidRequest` when `from` is not a file stream's cursor.
    pub fn incremental(
        dataset: &str,
        format: Format,
        safety_lag: std::time::Duration,
        from: Option<&Cursor>,
    ) -> Result<Self> {
        let from = from.map(FileCursor::from_cursor).transpose()?;
        let (previous_bound, previous_read) =
            from.map_or((None, Vec::new()), |c| (Some(c.bound), c.read_in_lag));
        Ok(Self {
            mode: Mode::Incremental {
                cursor: LAST_MODIFIED.into(),
                safety_lag,
                previous_bound,
            },
            previous_read,
            ..Self::full(dataset, format)
        })
    }
}

/// What a plan fixed for every read of the stream.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Plan {
    /// The prefix of the dataset.
    pub dataset: String,
    /// Format of its files.
    pub format: Format,
    /// The columns every batch has.
    pub columns: Vec<PlannedColumn>,
    /// The columns of every file, in file order (CSV only; Parquet files
    /// are read by name).
    pub file_columns: Vec<String>,
    /// Always [`ViewKind::Immutable`].
    pub view: ViewKind,
    /// The window of an incremental stream; its top is the bound to commit.
    pub window: Option<Window>,
    /// The listed versions inside the safety lag below the window's top,
    /// read now or before: the next plan lists them again, so the stream
    /// commits them with the bound and passes them back as
    /// [`PlanRequest::previous_read`]. At most [`MAX_READ_IN_LAG`], the
    /// newest kept: an older one past that is read again, as without them.
    pub read_in_lag: Vec<ReadObject>,
    /// The files read, with the versions the reads are pinned to.
    pub objects: Vec<PlannedObject>,
    /// The splits.
    pub splits: Vec<Split>,
    /// Splits may go to this many data tasks.
    pub max_data_tasks: usize,
    /// Reads at once per data task (pool slots of the connection).
    pub connections: usize,
    /// Expected size.
    pub estimate: Estimate,
    /// Bytes a reader buffers at once beside its batches: for Parquet the
    /// largest row group's column chunks plus the pages they decompress to
    /// (the Parquet reader fetches a row group's chunks whole); for CSV the
    /// ranges in flight and the one being decoded.
    pub largest_buffer: u64,
    /// The store requests planning made; object storage has no CPU to
    /// measure, so the plan counts as one unmeasured connection.
    pub planning_cost: SourceCost,
}

impl SourcePlan for Plan {
    type Split = Split;

    fn view(&self) -> ViewKind {
        self.view
    }

    fn splits(&self) -> &[Split] {
        &self.splits
    }

    fn max_data_tasks(&self) -> usize {
        self.max_data_tasks
    }

    fn connections(&self) -> usize {
        self.connections
    }

    fn estimate(&self) -> Estimate {
        self.estimate
    }

    fn planning_cost(&self) -> SourceCost {
        self.planning_cost
    }

    /// The window's top with the versions read in the lag below it, as a
    /// [`FileCursor`]; `None` for a full refresh.
    fn bound(&self) -> Option<Cursor> {
        self.window.as_ref().map(|w| {
            FileCursor {
                bound: w.upper_inclusive,
                read_in_lag: self.read_in_lag.clone(),
            }
            .to_cursor()
        })
    }
}

impl Plan {
    /// The Arrow schema of every batch.
    #[must_use]
    pub fn arrow_schema(&self) -> SchemaRef {
        arrow_schema(&self.columns)
    }
}

/// The listed versions the next plan reads again: those in the safety lag
/// below the window's top, newest first when more than [`MAX_READ_IN_LAG`],
/// then in path order.
fn read_in_lag(
    listed: &[object_store::ObjectMeta],
    window: &Window,
    request: &PlanRequest,
) -> Vec<ReadObject> {
    let Mode::Incremental { safety_lag, .. } = &request.mode else {
        return Vec::new();
    };
    let lower = lookback(Some(window.upper_inclusive), *safety_lag);
    let mut kept: Vec<&object_store::ObjectMeta> = listed
        .iter()
        .filter(|m| {
            in_window(
                m.last_modified.timestamp_micros(),
                lower,
                window.upper_inclusive,
            )
        })
        .collect();
    kept.sort_by_key(|m| std::cmp::Reverse(m.last_modified));
    kept.truncate(MAX_READ_IN_LAG);
    let mut read: Vec<ReadObject> = kept.into_iter().filter_map(ReadObject::of_meta).collect();
    read.sort();
    read
}

/// The shortest lookback below a committed bound: the resolution of a
/// store's last modified time.
const MIN_LOOKBACK: std::time::Duration = std::time::Duration::from_secs(1);

/// The lower bound of a file window, exclusive: one safety lag below the
/// previous bound. A database row at or below that bound was visible to the
/// plan that set it, so the contract's `lower_bound` keeps the bound as it is.
/// An object is not like that: a multipart upload carries the time it began
/// as its last modified time, so it can appear below a bound already
/// committed. Files are reread for one lag, and the versions already read in
/// it ([`FileCursor::read_in_lag`]) are skipped. The lookback is never
/// under [`MIN_LOOKBACK`], whatever the lag: S3 and the stores compatible
/// with it date objects to the second, so a file can land after a plan with
/// the very time of its top.
fn lookback(bound: Option<CursorValue>, lag: std::time::Duration) -> Option<CursorValue> {
    let lag = i64::try_from(lag.max(MIN_LOOKBACK).as_micros()).unwrap_or(i64::MAX);
    bound.map(|b| match b {
        CursorValue::TimestampTz(t) => CursorValue::TimestampTz(t.saturating_sub(lag)),
        other => other,
    })
}

/// The object storage source.
#[derive(Clone)]
pub struct ObjectStoreSource {
    store: Store,
    limits: ConnectionLimits,
    batch: BatchLimits,
    clock: Arc<dyn Fn() -> i64 + Send + Sync>,
}

impl std::fmt::Debug for ObjectStoreSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ObjectStoreSource")
            .field("store", &self.store.inner().to_string())
            .field("limits", &self.limits)
            .field("batch", &self.batch)
            .finish_non_exhaustive()
    }
}

fn now_micros() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_micros()).unwrap_or(i64::MAX))
}

impl ObjectStoreSource {
    /// A source over a store (a bucket, a container or a local folder).
    #[must_use]
    pub fn new(store: Arc<dyn ObjectStore>, limits: ConnectionLimits) -> Self {
        Self {
            store: Store::new(store),
            limits,
            batch: BatchLimits::default(),
            clock: Arc::new(now_micros),
        }
    }

    /// Sets when batches close.
    #[must_use]
    pub fn with_batch_limits(mut self, batch: BatchLimits) -> Self {
        self.batch = batch;
        self
    }

    /// Sets the clock the window's top is taken from, in microseconds since
    /// 1970-01-01 UTC. The store's clock sets last modified times, so this
    /// clock must stay within the safety lag of it.
    #[must_use]
    pub fn with_clock(mut self, clock: Arc<dyn Fn() -> i64 + Send + Sync>) -> Self {
        self.clock = clock;
        self
    }

    /// Requests made to the store so far.
    #[must_use]
    pub fn requests(&self) -> u64 {
        self.store.requests()
    }

    /// Memory a data task of the plan may hold: per reader, the largest
    /// buffered part, the batch in the decoder, the batch handed out and
    /// the two the caller may keep, plus 1 MiB of buffers.
    #[must_use]
    pub fn declared_memory_bytes(&self, plan: &Plan) -> u64 {
        let batch = u64::try_from(self.batch.bytes).unwrap_or(u64::MAX);
        u64::try_from(plan.connections.max(1))
            .unwrap_or(u64::MAX)
            .saturating_mul(
                plan.largest_buffer
                    .saturating_add(batch.saturating_mul(4))
                    .saturating_add(1 << 20),
            )
    }

    /// The visible data files under a prefix, sorted by path.
    async fn list(&self, prefix: &str) -> Result<Vec<object_store::ObjectMeta>> {
        self.store.count();
        let p = Path::from(prefix);
        let mut all: Vec<_> = self
            .store
            .inner()
            .list(Some(&p))
            .try_filter(|m| {
                let keep = !hidden(prefix, m.location.as_ref());
                async move { keep }
            })
            .try_collect()
            .await?;
        all.sort_by(|a, b| a.location.cmp(&b.location));
        Ok(all)
    }

    async fn discover_impl(&self) -> Result<Vec<Relation>> {
        self.store.count();
        let top = self.store.inner().list_with_delimiter(None).await?;
        let mut prefixes: Vec<String> = top
            .common_prefixes
            .iter()
            .map(|p| format!("{p}/"))
            .filter(|p| !hidden("", p))
            .collect();
        if top.objects.iter().any(|m| !hidden("", m.location.as_ref())) {
            prefixes.insert(0, String::new());
        }
        let mut out = Vec::new();
        for dataset in prefixes {
            let objects = self.list(&dataset).await?;
            let objects: Vec<_> = if dataset.is_empty() {
                objects
                    .into_iter()
                    .filter(|m| !m.location.as_ref().contains('/'))
                    .collect()
            } else {
                objects
            };
            let Some(kind) = objects
                .iter()
                .find_map(|m| FileKind::of(m.location.as_ref()).ok().flatten())
            else {
                continue;
            };
            let first = objects
                .iter()
                .find(|m| FileKind::of(m.location.as_ref()).ok().flatten() == Some(kind))
                .map(PlannedObject::from_meta)
                .transpose()?;
            let columns = match (first, kind) {
                (Some(o), FileKind::Parquet) => self.parquet_file(&o).await?.columns,
                (Some(o), FileKind::Csv) => {
                    let names = self.csv_header(&CsvOptions::default(), &o).await?;
                    CsvOptions::default().plan_columns(&names)?
                }
                (None, _) => Vec::new(),
            };
            out.push(Relation {
                dataset,
                kind,
                objects: objects.len(),
                bytes: objects.iter().map(|m| m.size).sum(),
                columns,
            });
        }
        Ok(out)
    }

    async fn csv_header(&self, options: &CsvOptions, o: &PlannedObject) -> Result<Vec<String>> {
        let mut len = HEADER_PROBE;
        for _ in 0..=HEADER_DOUBLINGS {
            let take = len.min(o.size);
            let head = self.store.get_range(o, 0..take).await?;
            if let Some(n) = header_names(options, &head, take == o.size, &o.path)? {
                return Ok(n);
            }
            len *= 2;
        }
        Err(Error::Format {
            path: o.path.clone(),
            reason: "the header is longer than 1 MiB".into(),
        })
    }

    async fn parquet_file(&self, o: &PlannedObject) -> Result<ParquetFile> {
        let mut reader = self.store.parquet(o);
        let meta = ArrowReaderMetadata::load_async(&mut reader, ArrowReaderOptions::new())
            .await
            .map_err(|e| reader.error(e))?;
        let columns = meta
            .schema()
            .fields()
            .iter()
            .map(|f| PlannedColumn::parquet(f.name(), f.data_type().clone()))
            .collect();
        let groups = meta.metadata().row_groups();
        Ok(ParquetFile {
            columns,
            group_bytes: groups
                .iter()
                .map(|g| u64::try_from(g.compressed_size()).unwrap_or(0))
                .collect(),
            group_buffer: groups
                .iter()
                .map(|g| {
                    u64::try_from(g.compressed_size())
                        .unwrap_or(0)
                        .saturating_add(u64::try_from(g.total_byte_size()).unwrap_or(0))
                })
                .collect(),
            rows: groups
                .iter()
                .map(|g| u64::try_from(g.num_rows()).unwrap_or(0))
                .sum(),
        })
    }

    /// The window of an incremental stream and the files in it.
    fn window(
        &self,
        request: &PlanRequest,
        listed: &[object_store::ObjectMeta],
    ) -> Result<Option<Window>> {
        let Mode::Incremental {
            cursor,
            safety_lag,
            previous_bound,
        } = &request.mode
        else {
            return Ok(None);
        };
        if cursor != LAST_MODIFIED {
            return Err(Error::InvalidRequest(format!(
                "files are read incrementally by their last modified time: the cursor must be \
                 {LAST_MODIFIED:?}, not {cursor:?}"
            )));
        }
        if let Some(p) = previous_bound
            && !matches!(p, CursorValue::TimestampTz(_))
        {
            return Err(Error::InvalidRequest(format!(
                "the previous bound {p:?} is not a time with a zone"
            )));
        }
        let lag = i64::try_from(safety_lag.as_micros()).unwrap_or(i64::MAX);
        let clock = CursorValue::TimestampTz((self.clock)().saturating_sub(lag));
        let max_seen = listed
            .iter()
            .map(|m| CursorValue::TimestampTz(m.last_modified.timestamp_micros()))
            .max();
        let Some(upper) = upper_bound(max_seen, Some(clock)) else {
            return Ok(previous_bound.map(|p| Window {
                column: LAST_MODIFIED.into(),
                lower_exclusive: lookback(Some(p), *safety_lag),
                upper_inclusive: p,
            }));
        };
        // The committed bound never moves back.
        let upper = previous_bound.map_or(upper, |p| upper.max(p));
        Ok(Some(Window {
            column: LAST_MODIFIED.into(),
            lower_exclusive: lookback(*previous_bound, *safety_lag),
            upper_inclusive: upper,
        }))
    }

    async fn plan_impl(&self, request: &PlanRequest) -> Result<Plan> {
        let first_request = self.store.requests();
        let mut prefix = request.dataset.trim_start_matches('/').to_owned();
        if !prefix.is_empty() && !prefix.ends_with('/') {
            prefix.push('/');
        }
        let listed = self.list(&prefix).await?;
        let format = request.format.resolve(&listed)?;
        if let Some(kind) = format.kind() {
            for m in &listed {
                check_kind(m.location.as_ref(), kind)?;
            }
        }
        let window = self.window(request, &listed)?;
        let previous: HashSet<&ReadObject> = request.previous_read.iter().collect();
        let read_before = |m: &object_store::ObjectMeta| {
            !previous.is_empty() && ReadObject::of_meta(m).is_some_and(|r| previous.contains(&r))
        };
        let chosen: Vec<PlannedObject> = listed
            .iter()
            .filter(|m| {
                window.as_ref().is_none_or(|w| {
                    in_window(
                        m.last_modified.timestamp_micros(),
                        w.lower_exclusive,
                        w.upper_inclusive,
                    ) && !read_before(m)
                })
            })
            .map(PlannedObject::from_meta)
            .collect::<Result<_>>()?;

        let (file_columns, current, parts, rows, largest) = match &format {
            Format::Parquet => self.plan_parquet(&chosen, &listed, request).await?,
            Format::Csv(options) => self.plan_csv(options, &chosen, &listed, request).await?,
            Format::Detect => {
                return Err(Error::InvalidRequest(
                    "the format was not resolved from the files".into(),
                ));
            }
        };
        let changed = |change| Error::SchemaChanged {
            dataset: prefix.clone(),
            change,
        };
        // Two columns the sink would store as one name fail every load, the
        // first included, whatever the policy.
        check_fold(&current, request.name_fold).map_err(changed)?;
        let columns = match (&request.previous_schema, &request.previous_columns) {
            (Some(previous), _) => {
                reconcile_schema(previous, &current, request.on_schema_change).map_err(changed)?
            }
            (None, Some(names)) => {
                reconcile_names(names, &current, request.on_schema_change, request.name_fold)
                    .map_err(changed)?
            }
            (None, None) => current,
        };
        let read_in_lag = window
            .as_ref()
            .map_or_else(Vec::new, |w| read_in_lag(&listed, w, request));
        let splits = pack(parts, self.limits.target_split_bytes);
        let bytes: u64 = splits.iter().map(Split::bytes).sum();
        let view = ViewKind::Immutable;
        let readers =
            reader_connections(view, self.limits.max_connections).min(splits.len().max(1));
        Ok(Plan {
            dataset: prefix,
            format,
            columns,
            file_columns,
            view,
            window,
            read_in_lag,
            objects: chosen,
            max_data_tasks: splits.len().max(1),
            connections: task_connections(view, self.limits.max_connections, splits.len()),
            estimate: Estimate {
                bytes,
                rows,
                seconds: estimate_seconds(bytes, self.limits.read_bytes_per_second, readers),
            },
            splits,
            largest_buffer: largest,
            planning_cost: SourceCost {
                statements: self.store.requests() - first_request,
                unmeasured_connections: 1,
                ..SourceCost::default()
            },
        })
    }

    /// The schema source when the window holds no file: the previous plan's
    /// columns, else the newest listed file.
    fn fallback(
        chosen: &[PlannedObject],
        listed: &[object_store::ObjectMeta],
        request: &PlanRequest,
    ) -> Result<Option<PlannedObject>> {
        if let Some(o) = chosen.first() {
            return Ok(Some(o.clone()));
        }
        if request.previous_schema.is_some() {
            return Ok(None);
        }
        let newest = listed.iter().max_by_key(|m| m.last_modified);
        match newest {
            Some(m) => PlannedObject::from_meta(m).map(Some),
            None => Err(Error::InvalidRequest(format!(
                "no data files under {:?}: the schema cannot be fixed",
                request.dataset
            ))),
        }
    }

    #[allow(clippy::type_complexity)]
    async fn plan_parquet(
        &self,
        chosen: &[PlannedObject],
        listed: &[object_store::ObjectMeta],
        request: &PlanRequest,
    ) -> Result<(Vec<String>, Vec<PlannedColumn>, Vec<Part>, u64, u64)> {
        let files: Vec<ParquetFile> = stream::iter(
            chosen
                .iter()
                .cloned()
                .map(|o| async move { self.parquet_file(&o).await }),
        )
        .buffered(PLAN_CONCURRENCY)
        .try_collect()
        .await?;
        let current = match (files.first(), Self::fallback(chosen, listed, request)?) {
            (Some(f), _) => f.columns.clone(),
            (None, Some(o)) => self.parquet_file(&o).await?.columns,
            (None, None) => request.previous_schema.clone().unwrap_or_default(),
        };
        let mut parts = Vec::new();
        let (mut rows, mut largest) = (0, 0);
        for (i, f) in files.iter().enumerate() {
            if let Some(change) = first_difference(&current, &f.columns) {
                return Err(Error::SchemaChanged {
                    dataset: chosen[i].path.clone(),
                    change,
                });
            }
            rows += f.rows;
            largest = f.group_buffer.iter().copied().fold(largest, u64::max);
            for (range, bytes) in row_group_ranges(&f.group_bytes, self.limits.target_split_bytes) {
                parts.push(Part {
                    object: i,
                    row_groups: Some(range),
                    bytes,
                });
            }
        }
        Ok((Vec::new(), current, parts, rows, largest))
    }

    #[allow(clippy::type_complexity)]
    async fn plan_csv(
        &self,
        options: &CsvOptions,
        chosen: &[PlannedObject],
        listed: &[object_store::ObjectMeta],
        request: &PlanRequest,
    ) -> Result<(Vec<String>, Vec<PlannedColumn>, Vec<Part>, u64, u64)> {
        let names: Vec<String> = if options.header {
            let headers: Vec<Vec<String>> = stream::iter(
                chosen
                    .iter()
                    .cloned()
                    .map(|o| async move { self.csv_header(options, &o).await }),
            )
            .buffered(PLAN_CONCURRENCY)
            .try_collect()
            .await?;
            let first = match (headers.first(), Self::fallback(chosen, listed, request)?) {
                (Some(h), _) => h.clone(),
                (None, Some(o)) => self.csv_header(options, &o).await?,
                (None, None) => request
                    .previous_schema
                    .iter()
                    .flatten()
                    .map(|c| c.name.clone())
                    .collect(),
            };
            for (i, h) in headers.iter().enumerate() {
                if *h != first {
                    let as_cols = |n: &[String]| -> Vec<PlannedColumn> {
                        n.iter()
                            .map(|n| PlannedColumn::csv(n, crate::types::CsvType::Utf8))
                            .collect()
                    };
                    // Same names in another order: the file reads, but not
                    // the way the plan maps columns to positions.
                    let Some(change) = first_difference(&as_cols(&first), &as_cols(h)) else {
                        return Err(Error::Format {
                            path: chosen[i].path.clone(),
                            reason: format!(
                                "the header {h:?} has the columns of {first:?} in another order"
                            ),
                        });
                    };
                    return Err(Error::SchemaChanged {
                        dataset: chosen[i].path.clone(),
                        change,
                    });
                }
            }
            first
        } else {
            if options.columns.is_empty() {
                return Err(Error::InvalidRequest(
                    "CSV files without a header need every column declared, in file order".into(),
                ));
            }
            options.columns.iter().map(|(n, _)| n.clone()).collect()
        };
        let current = options.plan_columns(&names)?;
        let parts = chosen
            .iter()
            .enumerate()
            .map(|(i, o)| Part {
                object: i,
                row_groups: None,
                bytes: o.size,
            })
            .collect();
        let buffer = chosen
            .first()
            .map_or(0, |_| CSV_CHUNK * (CSV_AHEAD as u64 + 1));
        Ok((names, current, parts, 0, buffer))
    }
}

/// What the plan reads from a Parquet footer.
struct ParquetFile {
    columns: Vec<PlannedColumn>,
    /// Bytes of each row group in the file, for splits.
    group_bytes: Vec<u64>,
    /// What reading each row group holds at once: its column chunks as
    /// fetched, and the pages they decompress to.
    group_buffer: Vec<u64>,
    rows: u64,
}

impl dexaflow_engine_core::Source for ObjectStoreSource {
    type Request = PlanRequest;
    type Relation = Relation;
    type Plan = Plan;
    type Session = ObjectStoreSession;
    type Error = Error;

    async fn discover(&self) -> Result<Vec<Relation>> {
        self.discover_impl().await
    }

    async fn plan(&self, request: &PlanRequest) -> Result<Plan> {
        self.plan_impl(request).await
    }

    #[allow(clippy::unused_async, clippy::unused_async_trait_impl)]
    async fn open(&self, plan: &Plan) -> Result<ObjectStoreSession> {
        if plan.view != ViewKind::Immutable {
            return Err(Error::InvalidRequest(format!(
                "a file plan reads an immutable input, not {:?}",
                plan.view
            )));
        }
        Ok(ObjectStoreSession {
            source: self.clone(),
            plan: Arc::new(plan.clone()),
            slots: Arc::new(Semaphore::new(plan.connections.max(1))),
            first_request: self.store.requests(),
        })
    }
}

/// An open read of one plan.
#[derive(Debug)]
pub struct ObjectStoreSession {
    source: ObjectStoreSource,
    plan: Arc<Plan>,
    slots: Arc<Semaphore>,
    first_request: u64,
}

impl ObjectStoreSession {
    /// Starts the read of a split of the plan. Waits while the plan's reads
    /// at once are all taken.
    ///
    /// # Errors
    ///
    /// `InvalidRequest` for a split that is not the plan's.
    pub async fn read(&self, split: &Split) -> Result<SplitReader> {
        if !self.plan.splits.contains(split) {
            return Err(Error::InvalidRequest(
                "the split is not one of the plan's".into(),
            ));
        }
        let permit = Arc::clone(&self.slots)
            .acquire_owned()
            .await
            .map_err(|_| Error::InvalidRequest("the session is closed".into()))?;
        let schema = self.plan.arrow_schema();
        Ok(SplitReader {
            schema: SchemaRef::clone(&schema),
            rows: 0,
            parts_left: split.parts.len(),
            state: ReaderState::Idle(Box::new(Reading {
                source: self.source.clone(),
                plan: Arc::clone(&self.plan),
                schema,
                parts: split.parts.clone().into_iter().rev().collect(),
                current: None,
                rows: 0,
                _permit: permit,
            })),
        })
    }

    /// Ends the session. Object storage reports no CPU, so the reads count
    /// as unmeasured; the requests made are reported.
    ///
    /// # Errors
    ///
    /// None today; the signature matches the other sources.
    #[allow(clippy::unused_async, clippy::unused_async_trait_impl)]
    pub async fn close(self) -> Result<SourceCost> {
        self.slots.close();
        Ok(SourceCost {
            statements: self.source.store.requests() - self.first_request,
            unmeasured_connections: u64::try_from(self.plan.connections).unwrap_or(u64::MAX),
            ..SourceCost::default()
        })
    }
}

impl dexaflow_engine_core::Session for ObjectStoreSession {
    type Split = Split;
    type Error = Error;
    type Reader = SplitReader;

    fn read(&self, split: &Split) -> impl Future<Output = Result<SplitReader>> + Send {
        ObjectStoreSession::read(self, split)
    }

    fn close(self) -> impl Future<Output = Result<SourceCost>> + Send {
        ObjectStoreSession::close(self)
    }
}

enum Current {
    Parquet(
        Box<ParquetRecordBatchStream<VersionedReader>>,
        VersionedReader,
        String,
    ),
    Csv(Box<CsvPart>),
}

/// The read of one split: a stream of batches, pulled one at a time, so
/// the caller sets the pace and the reader never holds more than its
/// declared memory.
pub struct SplitReader {
    schema: SchemaRef,
    rows: u64,
    parts_left: usize,
    state: ReaderState,
}

enum ReaderState {
    /// Waiting for the next pull.
    Idle(Box<Reading>),
    /// Reading the next batch.
    Busy(BoxFuture<'static, (Box<Reading>, Result<Option<RecordBatch>>)>),
    /// The split ended or failed.
    Done,
}

/// What the reading of a split holds between batches.
struct Reading {
    source: ObjectStoreSource,
    plan: Arc<Plan>,
    schema: SchemaRef,
    parts: Vec<Part>,
    current: Option<Current>,
    rows: u64,
    _permit: OwnedSemaphorePermit,
}

impl std::fmt::Debug for SplitReader {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SplitReader")
            .field("parts_left", &self.parts_left)
            .field("rows", &self.rows)
            .finish_non_exhaustive()
    }
}

impl SplitReader {
    /// The schema of every batch: the plan's.
    #[must_use]
    pub fn schema(&self) -> SchemaRef {
        SchemaRef::clone(&self.schema)
    }

    /// Rows handed out so far.
    #[must_use]
    pub fn rows(&self) -> u64 {
        self.rows
    }
}

impl Stream for SplitReader {
    type Item = Result<RecordBatch>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        loop {
            match std::mem::replace(&mut this.state, ReaderState::Done) {
                ReaderState::Done => return Poll::Ready(None),
                ReaderState::Idle(mut parts) => {
                    this.state = ReaderState::Busy(Box::pin(async move {
                        let r = parts.next_impl().await;
                        (parts, r)
                    }));
                }
                ReaderState::Busy(mut f) => match f.as_mut().poll(cx) {
                    Poll::Pending => {
                        this.state = ReaderState::Busy(f);
                        return Poll::Pending;
                    }
                    Poll::Ready((parts, r)) => {
                        this.rows = parts.rows;
                        this.parts_left = parts.parts.len() + usize::from(parts.current.is_some());
                        return Poll::Ready(match r {
                            Ok(Some(batch)) => {
                                this.state = ReaderState::Idle(parts);
                                Some(Ok(batch))
                            }
                            Ok(None) => None,
                            Err(e) => Some(Err(e)),
                        });
                    }
                },
            }
        }
    }
}

/// Opens the read of one part. A free function, so the reader's future
/// borrows only what is `Sync`.
async fn start(
    source: &ObjectStoreSource,
    plan: &Plan,
    schema: &SchemaRef,
    part: &Part,
) -> Result<Current> {
    let object = plan.objects.get(part.object).ok_or_else(|| {
        Error::InvalidRequest("the split names a file the plan does not have".into())
    })?;
    let batch = source.batch;
    match &plan.format {
        Format::Csv(options) => {
            let input = source.store.chunks(object, CSV_CHUNK, CSV_AHEAD);
            Ok(Current::Csv(Box::new(CsvPart::new(
                object.path.clone(),
                options.clone(),
                plan.file_columns.clone(),
                plan.columns.clone(),
                Arc::clone(schema),
                input,
                batch.bytes,
                batch.rows,
            )?)))
        }
        Format::Detect => Err(Error::InvalidRequest(
            "the plan names no format; it was not made by this source".into(),
        )),
        Format::Parquet => {
            let mut reader = source.store.parquet(object);
            let meta = ArrowReaderMetadata::load_async(&mut reader, ArrowReaderOptions::new())
                .await
                .map_err(|e| reader.error(e))?;
            let file: Vec<PlannedColumn> = meta
                .schema()
                .fields()
                .iter()
                .map(|f| PlannedColumn::parquet(f.name(), f.data_type().clone()))
                .collect();
            let mut roots = Vec::with_capacity(plan.columns.len());
            for c in &plan.columns {
                let Some(i) = file.iter().position(|f| f.name == c.name) else {
                    return Err(Error::SchemaChanged {
                        dataset: object.path.clone(),
                        change: dexaflow_source_contract::SchemaChange::Dropped(c.name.clone()),
                    });
                };
                if file[i].data_type != c.data_type {
                    return Err(Error::SchemaChanged {
                        dataset: object.path.clone(),
                        change: dexaflow_source_contract::SchemaChange::Retyped {
                            column: c.name.clone(),
                            from: c.source_type.clone(),
                            to: file[i].source_type.clone(),
                        },
                    });
                }
                roots.push(i);
            }
            let groups: Vec<usize> = part.row_groups.clone().map_or_else(
                || (0..meta.metadata().num_row_groups()).collect(),
                Iterator::collect,
            );
            let (bytes, rows) = groups.iter().fold((0u64, 0u64), |(b, r), g| {
                let g = meta.metadata().row_group(*g);
                (
                    b + u64::try_from(g.total_byte_size()).unwrap_or(0),
                    r + u64::try_from(g.num_rows()).unwrap_or(0),
                )
            });
            // Roots in file order: the stream yields them so.
            let mut sorted = roots.clone();
            sorted.sort_unstable();
            let mask = ProjectionMask::roots(meta.parquet_schema(), sorted.iter().copied());
            let stream = ParquetRecordBatchStreamBuilder::new_with_metadata(reader.clone(), meta)
                .with_row_groups(groups)
                .with_projection(mask)
                .with_batch_size(rows_per_batch(bytes, rows, batch.bytes, batch.rows))
                .build()
                .map_err(|e| reader.error(e))?;
            Ok(Current::Parquet(
                Box::new(stream),
                reader,
                object.path.clone(),
            ))
        }
    }
}

impl Reading {
    /// Puts a Parquet batch in the plan's schema and column order.
    fn reshape(&self, batch: &RecordBatch, path: &str) -> Result<RecordBatch> {
        let columns =
            self.plan
                .columns
                .iter()
                .map(|c| {
                    batch.column_by_name(&c.name).cloned().ok_or_else(|| {
                        Error::InvalidRequest(format!("column {:?} missing", c.name))
                    })
                })
                .collect::<Result<Vec<_>>>()?;
        RecordBatch::try_new_with_options(
            Arc::clone(&self.schema),
            columns,
            &arrow_array::RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
        )
        .map_err(|e| Error::Format {
            path: path.to_owned(),
            reason: e.to_string(),
        })
    }

    async fn next_impl(&mut self) -> Result<Option<RecordBatch>> {
        loop {
            if self.current.is_none() {
                let Some(part) = self.parts.pop() else {
                    return Ok(None);
                };
                self.current = Some(start(&self.source, &self.plan, &self.schema, &part).await?);
            }
            let batch = match self.current.as_mut() {
                Some(Current::Csv(p)) => p.next_batch().await?,
                Some(Current::Parquet(s, reader, path)) => match s.next().await {
                    Some(b) => {
                        let b = b.map_err(|e| reader.error(e))?;
                        let path = path.clone();
                        Some(self.reshape(&b, &path)?)
                    }
                    None => None,
                },
                None => None,
            };
            match batch {
                Some(b) => {
                    self.rows += b.num_rows() as u64;
                    return Ok(Some(b));
                }
                None => self.current = None,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use object_store::ObjectMeta;
    use object_store::path::Path;

    use super::*;

    /// The memory figure of a CSV read is these two; a zero chunk would
    /// fall back to one byte reads, which no test of a read would finish.
    #[test]
    fn a_csv_file_is_read_in_4_mib_ranges_two_ahead() {
        assert_eq!((CSV_CHUNK, CSV_AHEAD), (4 << 20, 2));
    }

    fn meta(path: &str, micros: i64, e_tag: Option<&str>, version: Option<&str>) -> ObjectMeta {
        ObjectMeta {
            location: Path::from(path),
            last_modified: chrono::DateTime::from_timestamp_micros(micros).unwrap(),
            size: 1,
            e_tag: e_tag.map(Into::into),
            version: version.map(Into::into),
        }
    }

    fn incremental(lag_micros: u64) -> PlanRequest {
        PlanRequest {
            mode: Mode::Incremental {
                cursor: LAST_MODIFIED.into(),
                safety_lag: Duration::from_micros(lag_micros),
                previous_bound: None,
            },
            ..PlanRequest::full("d", Format::Parquet)
        }
    }

    fn window(upper: i64) -> Window {
        Window {
            column: LAST_MODIFIED.into(),
            lower_exclusive: None,
            upper_inclusive: CursorValue::TimestampTz(upper),
        }
    }

    #[test]
    fn the_lag_below_the_top_is_kept_with_versions_over_tags() {
        const S: i64 = 1_000_000;
        let listed = [
            meta("d/old", 89 * S, Some("e0"), None),
            meta("d/edge", 90 * S, Some("e1"), None),
            meta("d/b", 91 * S, Some("e2"), Some("v2")),
            meta("d/a", 100 * S, Some("e3"), None),
            meta("d/late", 101 * S, Some("e4"), None),
            meta("d/none", 95 * S, None, None),
        ];
        let lag = |seconds: u64| incremental(seconds * 1_000_000);
        let read = read_in_lag(&listed, &window(100 * S), &lag(10));
        assert_eq!(
            read,
            vec![
                ReadObject {
                    path: "d/a".into(),
                    version: "e3".into()
                },
                ReadObject {
                    path: "d/b".into(),
                    version: "v2".into()
                },
            ]
        );
        // Under a second, the lookback is one second: the top's own second.
        let top = vec![ReadObject {
            path: "d/a".into(),
            version: "e3".into(),
        }];
        assert_eq!(read_in_lag(&listed, &window(100 * S), &incremental(0)), top);
        assert_eq!(read_in_lag(&listed, &window(100 * S), &incremental(1)), top);
        assert_eq!(
            lookback(
                Some(CursorValue::TimestampTz(100 * S)),
                std::time::Duration::ZERO
            ),
            Some(CursorValue::TimestampTz(99 * S))
        );
        let full = PlanRequest::full("d", Format::Parquet);
        assert_eq!(read_in_lag(&listed, &window(100 * S), &full), vec![]);
    }

    #[test]
    fn past_the_cap_the_newest_are_kept() {
        let n = i64::try_from(MAX_READ_IN_LAG).unwrap() + 2;
        let listed: Vec<ObjectMeta> = (0..n)
            .map(|i| meta(&format!("d/{i:06}"), 1_000 + i, Some("e"), None))
            .collect();
        let read = read_in_lag(&listed, &window(1_000 + n), &incremental(1_000_000));
        assert_eq!(read.len(), MAX_READ_IN_LAG);
        assert_eq!(read[0].path, "d/000002");
        assert_eq!(read.last().unwrap().path, format!("d/{:06}", n - 1));
    }
}
