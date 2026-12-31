//! [`BigQuerySource`]: the connector contract over the Storage Read API.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use arrow_array::RecordBatch;
use arrow_buffer::Buffer;
use arrow_ipc::reader::StreamDecoder;
use arrow_schema::{Schema, SchemaRef};
use dexaflow_engine_core::{Estimate, Session, Source, SourceCost};
use futures_util::stream::{self, BoxStream, StreamExt};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::client::{ReadApi, RowsStream};
use crate::contract::{CursorKind, Limits, Mode, OnSchemaChange, Plan, PlanRequest, Split, window};
use crate::proto::storage::arrow_serialization_options::CompressionCodec;
use crate::proto::storage::read_rows_response::Rows;
use crate::proto::storage::read_session::table_read_options::OutputFormatSerializationOptions;
use crate::proto::storage::read_session::{
    Schema as SessionSchema, TableModifiers, TableReadOptions,
};
use crate::proto::storage::{
    ArrowSerializationOptions, CreateReadSessionRequest, DataFormat, ReadSession,
};
use crate::table::quote_column;
use crate::types::{PlannedColumn, output_schema, plan_columns, to_output};
use crate::{Error, Result};

/// How often a stream is reopened at its offset after a transient failure
/// before the split fails.
pub const MAX_STREAM_RETRIES: u32 = 5;

/// The current time in microseconds since 1970-01-01 UTC.
pub type Clock = Arc<dyn Fn() -> i64 + Send + Sync>;

fn system_clock() -> Clock {
    Arc::new(|| {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| i64::try_from(d.as_micros()).unwrap_or(i64::MAX))
    })
}

/// A BigQuery source: reads tables through the Storage Read API, billed to
/// one project.
pub struct BigQuerySource {
    api: Arc<dyn ReadApi>,
    billing_project: String,
    limits: Limits,
    clock: Clock,
}

impl std::fmt::Debug for BigQuerySource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BigQuerySource")
            .field("billing_project", &self.billing_project)
            .field("limits", &self.limits)
            .finish_non_exhaustive()
    }
}

impl BigQuerySource {
    /// A source whose sessions bill `billing_project`.
    #[must_use]
    pub fn new(api: Arc<dyn ReadApi>, billing_project: &str) -> Self {
        Self {
            api,
            billing_project: billing_project.to_owned(),
            limits: Limits::default(),
            clock: system_clock(),
        }
    }

    /// Other limits.
    #[must_use]
    pub fn with_limits(mut self, limits: Limits) -> Self {
        self.limits = limits;
        self
    }

    /// Another clock, for tests.
    #[must_use]
    pub fn with_clock(mut self, clock: Clock) -> Self {
        self.clock = clock;
        self
    }

    async fn session(
        &self,
        request: &PlanRequest,
        fields: Vec<String>,
        restriction: String,
        snapshot_micros: i64,
        max_streams: u32,
    ) -> Result<ReadSession> {
        let snapshot = prost_types::Timestamp {
            seconds: snapshot_micros.div_euclid(1_000_000),
            nanos: i32::try_from(snapshot_micros.rem_euclid(1_000_000) * 1000).unwrap_or(0),
        };
        let session = ReadSession {
            table: request.table.resource(),
            data_format: DataFormat::Arrow.into(),
            table_modifiers: Some(TableModifiers {
                snapshot_time: Some(snapshot),
            }),
            read_options: Some(TableReadOptions {
                selected_fields: fields,
                row_restriction: restriction,
                output_format_serialization_options: Some(
                    OutputFormatSerializationOptions::ArrowSerializationOptions(
                        ArrowSerializationOptions {
                            buffer_compression: CompressionCodec::Zstd.into(),
                            picos_timestamp_precision: 0,
                        },
                    ),
                ),
                ..TableReadOptions::default()
            }),
            ..ReadSession::default()
        };
        self.api
            .create_read_session(CreateReadSessionRequest {
                parent: format!("projects/{}", self.billing_project),
                read_session: Some(session),
                max_stream_count: i32::try_from(max_streams).unwrap_or(i32::MAX),
                preferred_min_stream_count: 0,
            })
            .await
    }

    /// The kind of the cursor column: from the stored bound or the previous
    /// plan when there is one, else from the schema of a session that
    /// selects only that column and no row (sessions bill nothing until
    /// read).
    async fn cursor_kind(
        &self,
        request: &PlanRequest,
        cursor: &str,
        snapshot: i64,
    ) -> Result<CursorKind> {
        if let Mode::Incremental {
            previous_bound: Some(b),
            ..
        } = &request.mode
        {
            return Ok(match b {
                crate::CursorValue::Timestamp(_) => CursorKind::Timestamp,
                crate::CursorValue::Date(_) => CursorKind::Date,
            });
        }
        let probe = self
            .session(
                request,
                vec![cursor.to_owned()],
                "FALSE".to_owned(),
                snapshot,
                1,
            )
            .await?;
        let schema = session_schema(&probe)?;
        kind_of(&schema, cursor)
    }
}

/// Seconds to read `bytes` at `rate` per connection over `connections`,
/// rounded up.
pub(crate) fn read_seconds(bytes: u64, rate: u64, connections: usize) -> u64 {
    let per_second = rate
        .max(1)
        .saturating_mul(u64::try_from(connections.max(1)).unwrap_or(u64::MAX));
    bytes.div_ceil(per_second)
}

/// The kind of cursor a column can be.
fn kind_of(schema: &Schema, cursor: &str) -> Result<CursorKind> {
    let field = schema.field_with_name(cursor).map_err(|_| {
        Error::InvalidRequest(format!("cursor column {cursor} is not in the table"))
    })?;
    let columns = plan_columns(&Schema::new(vec![field.clone()]), crate::UnknownTypes::Text)?;
    match columns[0].source_type.as_str() {
        "TIMESTAMP" => Ok(CursorKind::Timestamp),
        "DATE" => Ok(CursorKind::Date),
        other => Err(Error::InvalidRequest(format!(
            "cursor column {cursor} is {other}; a BigQuery cursor is a TIMESTAMP or a DATE \
             (an INT64 cursor needs its maximum read by a query, which comes later)"
        ))),
    }
}

/// The Arrow schema of a session, decoded from the service's bytes.
fn session_schema(session: &ReadSession) -> Result<Schema> {
    let Some(SessionSchema::ArrowSchema(s)) = &session.schema else {
        return Err(Error::Decode(
            "the session carries no Arrow schema".to_owned(),
        ));
    };
    let mut decoder = StreamDecoder::new();
    let mut buf = Buffer::from(s.serialized_schema.clone());
    decoder
        .decode(&mut buf)
        .map_err(|e| Error::Decode(e.to_string()))?;
    decoder
        .schema()
        .map(|s| s.as_ref().clone())
        .ok_or_else(|| Error::Decode("the session's schema bytes hold no schema".to_owned()))
}

/// Checks planned columns against the previous plan's.
fn check_schema(
    previous: &[PlannedColumn],
    now: &[PlannedColumn],
    policy: OnSchemaChange,
) -> Result<()> {
    let same = |p: &PlannedColumn, n: &PlannedColumn| {
        p.source_type == n.source_type && p.as_text == n.as_text
    };
    for p in previous {
        match now.iter().find(|n| n.name == p.name) {
            None => {
                return Err(Error::SchemaChanged(format!("column {} is gone", p.name)));
            }
            Some(n) if !same(p, n) => {
                return Err(Error::SchemaChanged(format!(
                    "column {} was {} and is {} now",
                    p.name, p.source_type, n.source_type
                )));
            }
            Some(_) => {}
        }
    }
    let added: Vec<&str> = now
        .iter()
        .filter(|n| !previous.iter().any(|p| p.name == n.name))
        .map(|n| n.name.as_str())
        .collect();
    if !added.is_empty() && policy == OnSchemaChange::Fail {
        return Err(Error::SchemaChanged(format!(
            "new columns {added:?}; set on_schema_change to add their data or ignore them"
        )));
    }
    Ok(())
}

#[allow(
    clippy::unused_async_trait_impl,
    reason = "discover and open need no call, yet implement the async contract"
)]
impl Source for BigQuerySource {
    type Relation = crate::TableRef;
    type Request = PlanRequest;
    type Plan = Plan;
    type Session = BigQuerySession;
    type Error = Error;

    async fn discover(&self) -> Result<Vec<crate::TableRef>> {
        Err(Error::InvalidRequest(
            "listing tables needs the BigQuery API's tables.list, which this source does not call yet; \
             name the table in the stream"
                .to_owned(),
        ))
    }

    async fn plan(&self, request: &PlanRequest) -> Result<Plan> {
        // A snapshot a little in the past, so a pod clock ahead of the
        // service's does not ask for a future one.
        let snapshot = (self.clock)() - 2_000_000;
        let fields = match (&request.previous_columns, request.on_schema_change) {
            (Some(prev), OnSchemaChange::IgnoreNew) => {
                prev.iter().map(|c| c.name.clone()).collect()
            }
            _ => request.columns.clone().unwrap_or_default(),
        };
        let (window, kind) = match &request.mode {
            Mode::FullRefresh => (None, None),
            Mode::Incremental {
                cursor,
                safety_lag,
                previous_bound,
            } => {
                quote_column(cursor)?;
                let kind = self.cursor_kind(request, cursor, snapshot).await?;
                match window(cursor, kind, *safety_lag, *previous_bound, snapshot)? {
                    Some(w) => (Some(w), Some(kind)),
                    None => return Ok(empty_plan(request, snapshot)),
                }
            }
        };
        let restriction = window
            .as_ref()
            .map(crate::Window::restriction)
            .transpose()?
            .unwrap_or_default();
        let session = self
            .session(
                request,
                fields,
                restriction,
                snapshot,
                self.limits.max_streams,
            )
            .await?;
        let schema = session_schema(&session)?;
        if let (Some(w), Some(kind)) = (&window, kind) {
            // A stored bound fixed the kind; a column that changed type
            // since is refused rather than compared across kinds.
            if schema.field_with_name(&w.column).is_ok() && kind_of(&schema, &w.column)? != kind {
                return Err(Error::SchemaChanged(format!(
                    "cursor column {} is no longer a {kind:?}",
                    w.column
                )));
            }
        }
        let columns = plan_columns(&schema, request.unknown_types)?;
        if let Some(prev) = &request.previous_columns {
            check_schema(prev, &columns, request.on_schema_change)?;
        }
        let Some(SessionSchema::ArrowSchema(arrow)) = session.schema else {
            return Err(Error::Decode(
                "the session carries no Arrow schema".to_owned(),
            ));
        };
        let bytes = u64::try_from(session.estimated_total_bytes_scanned).unwrap_or(0);
        let splits: Vec<Split> = session
            .streams
            .iter()
            .map(|s| Split {
                stream: s.name.clone(),
            })
            .collect();
        let expires = session.expire_time.map_or(0, |t| {
            t.seconds.saturating_mul(1_000_000) + i64::from(t.nanos / 1000)
        });
        let connections = self.limits.max_connections.min(splits.len()).max(1);
        let seconds = read_seconds(bytes, self.limits.read_bytes_per_second, connections);
        if !splits.is_empty() {
            // The whole read must fit in the session's life with the margin
            // a data task needs to open it, as a Postgres plan must fit its
            // snapshot budget.
            let life = u64::try_from((expires - snapshot).max(0) / 1_000_000).unwrap_or(0);
            let margin = self.limits.min_session_left.as_secs();
            if seconds.saturating_add(margin) > life {
                return Err(Error::SessionTooShort {
                    estimate_seconds: seconds,
                    life_seconds: life,
                });
            }
        }
        Ok(Plan {
            table: request.table.clone(),
            connections,
            session: session.name,
            expires_micros: expires,
            snapshot_micros: snapshot,
            arrow_schema: arrow.serialized_schema,
            columns,
            window,
            splits,
            estimate: Estimate {
                bytes,
                rows: u64::try_from(session.estimated_row_count).unwrap_or(0),
                seconds,
            },
        })
    }

    async fn open(&self, plan: &Plan) -> Result<BigQuerySession> {
        if !plan.splits.is_empty() {
            let left = i64::try_from(self.limits.min_session_left.as_micros()).unwrap_or(i64::MAX);
            if (self.clock)().saturating_add(left) >= plan.expires_micros {
                return Err(Error::SessionExpired {
                    session: plan.session.clone(),
                    expired_at_micros: plan.expires_micros,
                });
            }
        }
        let schema = if plan.arrow_schema.is_empty() {
            Arc::new(Schema::empty())
        } else {
            let mut decoder = StreamDecoder::new();
            let mut buf = Buffer::from(plan.arrow_schema.clone());
            decoder
                .decode(&mut buf)
                .map_err(|e| Error::Decode(e.to_string()))?;
            decoder
                .schema()
                .ok_or_else(|| Error::Decode("the plan's schema bytes hold no schema".to_owned()))?
        };
        Ok(BigQuerySession {
            api: Arc::clone(&self.api),
            out: output_schema(&schema, &plan.columns),
            plan: Arc::new(plan.clone()),
            permits: Arc::new(Semaphore::new(plan.connections.max(1))),
            stats: Arc::new(ReadStats::default()),
        })
    }
}

/// A plan with nothing to read: no session, no split, no bound.
fn empty_plan(request: &PlanRequest, snapshot: i64) -> Plan {
    Plan {
        table: request.table.clone(),
        session: String::new(),
        expires_micros: 0,
        snapshot_micros: snapshot,
        arrow_schema: Vec::new(),
        columns: request.previous_columns.clone().unwrap_or_default(),
        window: None,
        splits: Vec::new(),
        connections: 1,
        estimate: Estimate::default(),
    }
}

/// What a session read, for the task's metrics (ADR 0135 item 6).
#[derive(Debug, Default)]
pub struct ReadStats {
    /// Rows read.
    pub rows: AtomicU64,
    /// Bytes received, compressed as sent.
    pub wire_bytes: AtomicU64,
    /// Bytes the service reports uncompressed.
    pub uncompressed_bytes: AtomicU64,
    /// Streams reopened after a transient failure.
    pub reconnects: AtomicU64,
}

/// An open read of one plan inside one data task.
pub struct BigQuerySession {
    api: Arc<dyn ReadApi>,
    plan: Arc<Plan>,
    out: SchemaRef,
    permits: Arc<Semaphore>,
    stats: Arc<ReadStats>,
}

impl std::fmt::Debug for BigQuerySession {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BigQuerySession")
            .field("session", &self.plan.session)
            .finish_non_exhaustive()
    }
}

impl BigQuerySession {
    /// The schema every batch has.
    #[must_use]
    pub fn schema(&self) -> SchemaRef {
        Arc::clone(&self.out)
    }

    /// What the session read so far.
    #[must_use]
    pub fn stats(&self) -> Arc<ReadStats> {
        Arc::clone(&self.stats)
    }
}

/// The state of one split's read.
struct Reading {
    api: Arc<dyn ReadApi>,
    plan: Arc<Plan>,
    out: SchemaRef,
    stats: Arc<ReadStats>,
    stream: String,
    offset: i64,
    rows: Option<RowsStream>,
    decoder: StreamDecoder,
    retries: u32,
    done: bool,
    _permit: OwnedSemaphorePermit,
}

impl Reading {
    fn decode(&mut self, bytes: Vec<u8>) -> Result<Option<RecordBatch>> {
        let mut buf = Buffer::from(bytes);
        let mut last = None;
        while !buf.is_empty() {
            if let Some(b) = self
                .decoder
                .decode(&mut buf)
                .map_err(|e| Error::Decode(e.to_string()))?
            {
                last = Some(b);
            }
        }
        last.map(|b| to_output(&b, &self.plan.columns, &self.out))
            .transpose()
    }

    /// The next batch, `None` at the end of the stream.
    async fn next(&mut self) -> Option<Result<RecordBatch>> {
        loop {
            if self.done {
                return None;
            }
            if self.rows.is_none() {
                match self.api.read_rows(&self.stream, self.offset).await {
                    Ok(r) => self.rows = Some(r),
                    Err(e) => match self.retry(e).await {
                        Ok(()) => continue,
                        Err(e) => return self.fail(e),
                    },
                }
            }
            let next = self.rows.as_mut()?.next().await;
            match next {
                None => {
                    self.done = true;
                    return None;
                }
                Some(Err(e)) => {
                    self.rows = None;
                    if let Err(e) = self.retry(e).await {
                        return self.fail(e);
                    }
                }
                Some(Ok(resp)) => {
                    self.retries = 0;
                    let Some(Rows::ArrowRecordBatch(b)) = resp.rows else {
                        continue;
                    };
                    let wire = u64::try_from(b.serialized_record_batch.len()).unwrap_or(0);
                    self.stats.wire_bytes.fetch_add(wire, Ordering::Relaxed);
                    self.stats.uncompressed_bytes.fetch_add(
                        u64::try_from(resp.uncompressed_byte_size.unwrap_or(0)).unwrap_or(0),
                        Ordering::Relaxed,
                    );
                    match self.decode(b.serialized_record_batch) {
                        Ok(Some(batch)) => {
                            let n = i64::try_from(batch.num_rows()).unwrap_or(i64::MAX);
                            if n != resp.row_count {
                                return self.fail(Error::Decode(format!(
                                    "stream {} sent {} rows declared as {}",
                                    self.stream, n, resp.row_count
                                )));
                            }
                            self.offset += n;
                            self.stats
                                .rows
                                .fetch_add(n.unsigned_abs(), Ordering::Relaxed);
                            return Some(Ok(batch));
                        }
                        Ok(None) => {}
                        Err(e) => return self.fail(e),
                    }
                }
            }
        }
    }

    async fn retry(&mut self, e: Error) -> Result<()> {
        if !e.is_transient() || self.retries >= MAX_STREAM_RETRIES {
            return Err(e);
        }
        self.retries += 1;
        self.stats.reconnects.fetch_add(1, Ordering::Relaxed);
        tokio::time::sleep(Duration::from_millis(200 * 2u64.pow(self.retries))).await;
        Ok(())
    }

    #[allow(clippy::unnecessary_wraps, reason = "the shape next returns")]
    fn fail(&mut self, e: Error) -> Option<Result<RecordBatch>> {
        self.done = true;
        Some(Err(e))
    }
}

#[allow(
    clippy::unused_async_trait_impl,
    reason = "close holds nothing to release, yet implements the async contract"
)]
impl Session for BigQuerySession {
    type Split = Split;
    type Error = Error;
    type Reader = BoxStream<'static, Result<RecordBatch>>;

    async fn read(&self, split: &Split) -> Result<Self::Reader> {
        if !self.plan.splits.contains(split) {
            return Err(Error::NotInPlan(split.stream.clone()));
        }
        let permit = Arc::clone(&self.permits)
            .acquire_owned()
            .await
            .map_err(|e| Error::InvalidRequest(e.to_string()))?;
        let mut decoder = StreamDecoder::new();
        let mut buf = Buffer::from(self.plan.arrow_schema.clone());
        decoder
            .decode(&mut buf)
            .map_err(|e| Error::Decode(e.to_string()))?;
        let state = Reading {
            api: Arc::clone(&self.api),
            plan: Arc::clone(&self.plan),
            out: Arc::clone(&self.out),
            stats: Arc::clone(&self.stats),
            stream: split.stream.clone(),
            offset: 0,
            rows: None,
            decoder,
            retries: 0,
            done: false,
            _permit: permit,
        };
        Ok(stream::unfold(state, |mut s| async move { s.next().await.map(|r| (r, s)) }).boxed())
    }

    async fn close(self) -> Result<SourceCost> {
        Ok(SourceCost {
            statements: u64::try_from(self.plan.splits.len()).unwrap_or(u64::MAX),
            unmeasured_connections: 1,
            ..SourceCost::default()
        })
    }
}
