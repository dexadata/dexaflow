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
use crate::contract::{
    CursorKind, DECODED_COPIES, Limits, Mode, Plan, PlanRequest, ReadMemory, Split, window,
};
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
use crate::types::{PlannedColumn, plan_columns, to_output};
use crate::{Error, Result};
use dexaflow_source_contract::{PlanColumn, SchemaChange, check_fold, reconcile_names};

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
    memory: ReadMemory,
    clock: Clock,
}

impl std::fmt::Debug for BigQuerySource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BigQuerySource")
            .field("billing_project", &self.billing_project)
            .field("limits", &self.limits)
            .field("memory", &self.memory)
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
            memory: ReadMemory::default(),
            clock: system_clock(),
        }
    }

    /// Reads within `memory`: at most its `reads` streams at once, each
    /// refusing a response larger than its shares. The client must refuse
    /// a larger response on the wire too
    /// ([`crate::GrpcReadApi::with_max_message_bytes`]).
    #[must_use]
    pub fn with_read_memory(mut self, memory: ReadMemory) -> Self {
        self.memory = memory;
        self
    }

    /// The most bytes the reads of one data task hold at once for `plan`:
    /// for each stream read at once, a response as sent and its decoded
    /// copies.
    #[must_use]
    pub fn declared_memory_bytes(&self, plan: &Plan) -> u64 {
        let reads = plan.connections.min(self.memory.reads).max(1) as u64;
        reads
            * (self.memory.max_message_bytes as u64
                + DECODED_COPIES * self.memory.max_decoded_bytes)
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

    /// The columns a plan reads under the stream's schema policy, against
    /// the names the sink published, and the session that reads them: the
    /// first one, or one of the kept columns when new ones are ignored, so
    /// they are neither read nor billed (a session bills nothing until a
    /// stream of it is read).
    async fn reconcile(
        &self,
        request: &PlanRequest,
        session: ReadSession,
        schema: &Schema,
        restriction: String,
        snapshot: i64,
    ) -> Result<(ReadSession, Vec<PlannedColumn>)> {
        let all = columns_of(schema, request)?;
        let changed = |change| Error::SchemaChanged {
            table: request.table.to_string(),
            change,
        };
        let columns = if let Some(prev) = &request.previous_columns {
            reconcile_names(prev, &all, request.on_schema_change, request.name_fold)
                .map_err(changed)?
        } else {
            check_fold(&all, request.name_fold).map_err(changed)?;
            all.clone()
        };
        if columns.len() == all.len() {
            return Ok((session, columns));
        }
        let kept = columns.iter().map(|c| c.name.clone()).collect();
        let session = self
            .session(
                request,
                kept,
                restriction,
                snapshot,
                self.limits.max_streams,
            )
            .await?;
        if columns_of(&session_schema(&session)?, request)? != columns {
            return Err(Error::Decode(format!(
                "the session of the kept columns of {} has another schema",
                request.table
            )));
        }
        Ok((session, columns))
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

impl PlanColumn for PlannedColumn {
    fn name(&self) -> &str {
        &self.name
    }

    fn source_type(&self) -> &str {
        &self.source_type
    }

    fn same_type(&self, other: &Self) -> bool {
        self.source_type == other.source_type && self.as_text == other.as_text
    }
}

/// The planned columns of `schema`, with the request's text columns read
/// as text whatever their type.
fn columns_of(schema: &Schema, request: &PlanRequest) -> Result<Vec<PlannedColumn>> {
    let mut columns = plan_columns(schema, request.unknown_types)?;
    for c in &mut columns {
        if request.text_columns.contains(&c.name) {
            c.as_text = true;
        }
    }
    Ok(columns)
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
        let fields = request.columns.clone().unwrap_or_default();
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
                    // Nothing is past the bound yet: a session of no row
                    // still gives the schema the sink is checked against.
                    None => (None, Some(kind)),
                }
            }
        };
        let restriction = match (&window, kind) {
            (Some(w), _) => w.restriction()?,
            (None, Some(_)) => "FALSE".to_owned(),
            (None, None) => String::new(),
        };
        let session = self
            .session(
                request,
                fields,
                restriction.clone(),
                snapshot,
                self.limits.max_streams,
            )
            .await?;
        let schema = session_schema(&session)?;
        if let (Some(w), Some(kind)) = (&window, kind) {
            // A stored bound fixed the kind; a column that changed type
            // since is refused rather than compared across kinds.
            if let Ok(f) = schema.field_with_name(&w.column)
                && kind_of(&schema, &w.column)? != kind
            {
                return Err(Error::SchemaChanged {
                    table: request.table.to_string(),
                    change: SchemaChange::Retyped {
                        column: w.column.clone(),
                        from: format!("{kind:?}").to_ascii_uppercase(),
                        to: f.data_type().to_string(),
                    },
                });
            }
        }
        let (session, columns) = self
            .reconcile(request, session, &schema, restriction, snapshot)
            .await?;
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
        Ok(BigQuerySession {
            api: Arc::clone(&self.api),
            out: plan.output_schema()?,
            plan: Arc::new(plan.clone()),
            permits: Arc::new(Semaphore::new(
                plan.connections.min(self.memory.reads).max(1),
            )),
            max_decoded_bytes: self.memory.max_decoded_bytes,
            stats: Arc::new(ReadStats::default()),
        })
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
    max_decoded_bytes: u64,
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
    max_decoded_bytes: u64,
    retries: u32,
    done: bool,
    _permit: OwnedSemaphorePermit,
}

impl Reading {
    fn decode(&mut self, bytes: Vec<u8>) -> Result<Option<RecordBatch>> {
        // Checked before anything is decompressed, so a response too large
        // for the task's memory fails with its size rather than the task.
        let decoded = crate::ipc::decoded_bytes(&bytes)?;
        if decoded > self.max_decoded_bytes {
            return Err(Error::TooLarge {
                stream: self.stream.clone(),
                bytes: decoded,
                limit: self.max_decoded_bytes,
            });
        }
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
            max_decoded_bytes: self.max_decoded_bytes,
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

#[cfg(test)]
mod tests {
    use super::*;

    fn column(source_type: &str, as_text: bool) -> PlannedColumn {
        PlannedColumn {
            name: "c".into(),
            source_type: source_type.into(),
            as_text,
            nullable: true,
        }
    }

    #[test]
    fn planned_columns_are_the_same_type_only_with_the_same_type_and_reading() {
        let c = column("INT64", false);
        assert_eq!(PlanColumn::source_type(&c), "INT64");
        assert_eq!(PlanColumn::name(&c), "c");
        assert!(c.same_type(&column("INT64", false)));
        assert!(!c.same_type(&column("STRING", false)));
        assert!(!c.same_type(&column("INT64", true)));
        assert!(!c.same_type(&column("STRING", true)));
    }
}
