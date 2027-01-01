//! The Postgres source: discovery, planning and reading against a server.
//!
//! # How a read stays consistent (ADR 0128 item 1)
//!
//! A full refresh, and an incremental stream whose estimate fits the
//! snapshot age, read a *session snapshot*: one connection opens a read only
//! repeatable read transaction, takes an access share lock on the relation
//! (so its schema cannot change until the read ends), checks the schema
//! against the plan, and exports its snapshot. Every split is then read on
//! its own connection inside a transaction that imports that snapshot, so
//! all splits see one state of the relation. With a limit of one connection
//! the holding connection reads the splits itself. The plan allows one data
//! task for this view, because the snapshot dies with the transaction.
//!
//! A *bounded window* read takes no shared snapshot: each split runs in its
//! own repeatable read transaction, with the cursor window of the plan in
//! its predicate, and checks the schema under the same lock first.
//!
//! # Memory
//!
//! A split reader holds one batch in its builders, at most one tuple plus
//! one chunk in its carry buffer, and the batch it last returned while the
//! caller uses it. Nothing is read from the socket until the caller asks for
//! the next batch. [`PostgresSource::declared_memory_bytes`] states the
//! bound for one data task.

use std::collections::HashMap;
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll};
use std::time::Duration;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use dexaflow_engine_core::WorkRegistry;
use futures_util::{Stream, StreamExt};
use tokio::sync::{Mutex as AsyncMutex, OwnedMutexGuard, OwnedSemaphorePermit, Semaphore};
use tokio_postgres::config::SslMode;
use tokio_postgres::error::SqlState;
use tokio_postgres::types::Type;
use tokio_postgres::{Client, Config, CopyOutStream};

use crate::connection::{CostMode, Session, Tls};
use crate::contract::{
    ConnectionLimits, CursorValue, DiscoveredColumn, Estimate, Mode, OnBadValue, Plan, PlanRequest,
    PlannedColumn, PlannedSchema, Relation, SourceCost, Split, UnknownTypes, ViewKind, Window,
};
use crate::decode::{BatchLimits, CopyDecoder, DecodeColumn, RESCUED_DATA};
use crate::error::{Error, Result, SchemaChange};
use crate::plan::{self, KeyStats, RelationStats};
use crate::sql::{self, Cast, SelectColumn, TableRef, quote_ident};
use crate::types::Decoder;
use crate::types::decoder_for;

/// A Postgres server as a stream source.
#[derive(Debug, Clone)]
pub struct PostgresSource {
    config: Config,
    tls: Tls,
    limits: ConnectionLimits,
    batch: BatchLimits,
    cost: CostMode,
    work: Option<Arc<WorkRegistry>>,
}

/// A column as the server describes a query's output.
struct Described {
    name: String,
    ty: Type,
    typmod: i32,
}

impl PostgresSource {
    /// A source on this server with these connection limits. Connections
    /// use TLS with `verify-full` against the public roots unless the config
    /// says `sslmode=disable`; [`Self::with_tls`] sets other roots.
    #[must_use]
    pub fn new(config: Config, limits: ConnectionLimits) -> Self {
        let tls = if config.get_ssl_mode() == SslMode::Disable {
            Tls::disabled()
        } else {
            Tls::verify_full()
        };
        Self {
            config,
            tls,
            limits,
            batch: BatchLimits::default(),
            cost: CostMode::default(),
            work: None,
        }
    }

    /// Registers every connection's running query in `work`, the task's
    /// registry, so a stop can cancel it on the server.
    #[must_use]
    pub fn with_work_registry(mut self, work: Arc<WorkRegistry>) -> Self {
        self.work = Some(work);
        self
    }

    /// Sets the batch limits of every read.
    #[must_use]
    pub fn with_batch_limits(mut self, batch: BatchLimits) -> Self {
        self.batch = batch;
        self
    }

    /// Sets how connections are protected, as [`crate::connection::tls`]
    /// reads it from a connection's extras.
    #[must_use]
    pub fn with_tls(mut self, tls: Tls) -> Self {
        self.tls = tls;
        self
    }

    /// Sets whether the source's CPU is measured.
    #[must_use]
    pub fn with_cost_mode(mut self, cost: CostMode) -> Self {
        self.cost = cost;
        self
    }

    /// Upper bound of the memory one data task of `plan` uses for reading:
    /// per reader connection, the batch being built (its builders may hold
    /// up to twice the batch while they grow), the batch handed to the
    /// caller, and the carry buffer.
    #[must_use]
    pub fn declared_memory_bytes(&self, plan: &Plan) -> u64 {
        let readers = plan::reader_connections(plan.view, self.limits.max_connections)
            .min(plan.splits.len().max(1));
        let per_reader = 4 * u64::try_from(self.batch.bytes).unwrap_or(u64::MAX);
        per_reader.saturating_mul(u64::try_from(readers).unwrap_or(u64::MAX))
    }

    async fn connect(&self) -> Result<Session> {
        Session::connect(&self.config, &self.tls, self.cost, self.work.as_ref()).await
    }

    async fn discover_all(&self) -> Result<Vec<Relation>> {
        let session = self.connect().await?;
        let rows = session
            .client
            .query(
                "SELECT n.nspname, c.relname, c.relkind::text FROM pg_class c \
                 JOIN pg_namespace n ON n.oid = c.relnamespace \
                 WHERE c.relkind IN ('r', 'p', 'v', 'm', 'f') AND NOT c.relispartition \
                 AND n.nspname NOT IN ('pg_catalog', 'information_schema') \
                 AND n.nspname NOT LIKE 'pg\\_toast%' AND n.nspname NOT LIKE 'pg\\_temp%' \
                 AND has_table_privilege(c.oid, 'SELECT') \
                 ORDER BY 1, 2",
                &[],
            )
            .await?;
        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            let table = TableRef::new(row.try_get::<_, String>(0)?, row.try_get::<_, String>(1)?);
            let kind = relkind_name(&row.try_get::<_, String>(2)?);
            // A relation dropped between the listing and its description is
            // no longer there to read: leave it out rather than fail.
            let described = match describe(&session.client, &sql::select_all(&table)).await {
                Err(Error::Postgres(e)) if dropped_meanwhile(e.code()) => continue,
                other => other?,
            };
            let names = format_types(&session.client, &described).await?;
            let columns = described
                .iter()
                .zip(names)
                .map(|(d, source_type)| DiscoveredColumn {
                    name: d.name.clone(),
                    source_type,
                    mapping: decoder_for(&d.ty, d.typmod),
                })
                .collect();
            out.push(Relation {
                table,
                kind: kind.to_string(),
                columns,
            });
        }
        Ok(out)
    }

    async fn plan_stream(&self, req: &PlanRequest) -> Result<Plan> {
        if req.query.is_some() {
            return Err(Error::InvalidRequest(format!(
                "the Postgres source reads tables and views, not a query; create a view \
                 with the query and read it as the table of the stream (stream on {})",
                req.table
            )));
        }
        let session = self.connect().await?;
        let client = &session.client;
        let stats = relation_stats(client, &req.table).await?;
        let all = describe(client, &sql::select_all(&req.table)).await?;
        let wanted = wanted_columns(req, &all)?;
        let schema = plan_schema(client, req, &all, &wanted).await?;
        let window = match &req.mode {
            Mode::FullRefresh => None,
            Mode::Incremental {
                cursor,
                safety_lag,
                previous_bound,
            } => {
                let window = plan_window(
                    client,
                    &req.table,
                    &all,
                    cursor,
                    *safety_lag,
                    *previous_bound,
                )
                .await?;
                if window.is_none() {
                    return Ok(Plan {
                        table: req.table.clone(),
                        schema,
                        view: ViewKind::BoundedWindow,
                        window: None,
                        splits: vec![],
                        max_data_tasks: 1,
                        connections: 0,
                        estimate: Estimate {
                            bytes: 0,
                            rows: 0,
                            seconds: 0,
                        },
                        split_reason: "nothing past the previous bound".into(),
                        planning_cost: session.cost(),
                    });
                }
                window
            }
        };

        // The estimate, from the server's own plan of the read.
        let predicates: Vec<String> = window.iter().map(window_predicate).collect();
        let (rows, bytes) =
            explain_size(client, &sql::select(&req.table, &wanted, &predicates)).await?;
        let snapshot_readers =
            plan::reader_connections(ViewKind::SessionSnapshot, self.limits.max_connections);
        let seconds =
            plan::estimate_seconds(bytes, self.limits.read_bytes_per_second, snapshot_readers);
        let view = view_of(req, window.is_some(), seconds, self.limits.max_snapshot_age)?;
        let readers = plan::reader_connections(view, self.limits.max_connections);
        let count = plan::split_count(bytes, self.limits.target_split_bytes, readers);
        let split_key = split_key(req, &all);
        let key_stats = match (&split_key, plan::needs_key_stats(&stats, view, count)) {
            (Some(key), true) => Some((
                key.as_str(),
                KeyStats {
                    rows: window.is_some().then_some(rows),
                    ..key_stats(client, &req.table, key, &all, &predicates).await?
                },
            )),
            _ => None,
        };
        let (splits, split_reason) = plan::plan_splits(
            &stats,
            view,
            count,
            key_stats.as_ref().map(|(k, s)| (*k, s)),
        );
        Ok(Plan {
            table: req.table.clone(),
            schema,
            view,
            window,
            max_data_tasks: if view.allows_many_data_tasks() {
                splits.len()
            } else {
                1
            },
            connections: plan::task_connections(view, self.limits.max_connections, splits.len()),
            splits,
            estimate: Estimate {
                bytes,
                rows,
                seconds: plan::estimate_seconds(bytes, self.limits.read_bytes_per_second, readers),
            },
            split_reason,
            planning_cost: session.cost(),
        })
    }

    async fn open_session(&self, plan: &Plan) -> Result<PostgresSession> {
        let readers = plan::reader_connections(plan.view, self.limits.max_connections);
        let mut session = PostgresSession {
            plan: Arc::new(plan.clone()),
            config: self.config.clone(),
            tls: self.tls.clone(),
            cost_mode: self.cost,
            work: self.work.clone(),
            batch: self.batch,
            select: select_columns(plan)?,
            holder: None,
            snapshot: None,
            permits: Arc::new(Semaphore::new(readers)),
            costs: Arc::new(Mutex::new(SourceCost::default())),
        };
        if plan.splits.is_empty() || plan.view == ViewKind::BoundedWindow {
            return Ok(session);
        }
        let holder = self.connect().await?;
        // The holder sits idle in its transaction while the readers work, so
        // a server side idle timeout must not end the snapshot under them.
        // The snapshot age is bounded at plan time instead (ADR 0128 item 2).
        holder
            .client
            .batch_execute(&format!(
                "SET idle_in_transaction_session_timeout = 0; \
                 BEGIN ISOLATION LEVEL REPEATABLE READ, READ ONLY; \
                 LOCK TABLE {} IN ACCESS SHARE MODE",
                plan.table.sql()
            ))
            .await?;
        verify_schema(&holder.client, plan).await?;
        if self.limits.max_connections >= 2 {
            let id: String = holder
                .client
                .query_one("SELECT pg_export_snapshot()", &[])
                .await?
                .try_get(0)?;
            session.snapshot = Some(snapshot_literal(&id)?);
        }
        session.holder = Some(Arc::new(AsyncMutex::new(holder)));
        Ok(session)
    }
}

impl dexaflow_engine_core::Source for PostgresSource {
    type Relation = Relation;
    type Request = PlanRequest;
    type Plan = Plan;
    type Session = PostgresSession;
    type Error = Error;

    fn discover(&self) -> impl Future<Output = Result<Vec<Relation>>> + Send {
        self.discover_all()
    }

    fn plan(&self, request: &PlanRequest) -> impl Future<Output = Result<Plan>> + Send {
        self.plan_stream(request)
    }

    fn open(&self, plan: &Plan) -> impl Future<Output = Result<PostgresSession>> + Send {
        self.open_session(plan)
    }
}

impl dexaflow_engine_core::Session for PostgresSession {
    type Split = Split;
    type Error = Error;
    type Reader = SplitReader;

    fn read(&self, split: &Split) -> impl Future<Output = Result<SplitReader>> + Send {
        PostgresSession::read(self, split)
    }

    fn close(self) -> impl Future<Output = Result<SourceCost>> + Send {
        PostgresSession::close(self)
    }
}

/// An open read of one plan, inside one data task.
pub struct PostgresSession {
    plan: Arc<Plan>,
    config: Config,
    tls: Tls,
    cost_mode: CostMode,
    work: Option<Arc<WorkRegistry>>,
    batch: BatchLimits,
    select: Vec<SelectColumn>,
    holder: Option<Arc<AsyncMutex<Session>>>,
    snapshot: Option<String>,
    permits: Arc<Semaphore>,
    costs: Arc<Mutex<SourceCost>>,
}

impl std::fmt::Debug for PostgresSession {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PostgresSession")
            .field("table", &self.plan.table)
            .field("view", &self.plan.view)
            .field("snapshot", &self.snapshot)
            .finish_non_exhaustive()
    }
}

impl PostgresSession {
    /// Starts reading one split of the plan. Waits while every reader
    /// connection of the limit is in use.
    ///
    /// # Errors
    ///
    /// Fails if the split is not one of the plan's, the connection fails, or
    /// the source schema differs from the plan's.
    pub async fn read(&self, split: &Split) -> Result<SplitReader> {
        if !self.plan.splits.contains(split) {
            return Err(Error::InvalidRequest(format!(
                "split {split:?} is not one of the plan's"
            )));
        }
        let permit = Arc::clone(&self.permits)
            .acquire_owned()
            .await
            .map_err(|_| Error::InvalidRequest("the session is closed".into()))?;
        let mut predicates: Vec<String> = self.plan.window.iter().map(window_predicate).collect();
        predicates.extend(split_predicate(split));
        let copy = sql::copy_binary(&sql::select(&self.plan.table, &self.select, &predicates));
        let conn = match (&self.holder, &self.snapshot) {
            (Some(holder), None) => ReaderConn::Holder(Arc::clone(holder).lock_owned().await),
            (_, Some(snapshot)) => {
                let s =
                    Session::connect(&self.config, &self.tls, self.cost_mode, self.work.as_ref())
                        .await?;
                s.client
                    .batch_execute(&format!(
                        "BEGIN ISOLATION LEVEL REPEATABLE READ, READ ONLY; \
                         SET TRANSACTION SNAPSHOT {snapshot}"
                    ))
                    .await?;
                ReaderConn::Own(s)
            }
            (None, None) => {
                let s =
                    Session::connect(&self.config, &self.tls, self.cost_mode, self.work.as_ref())
                        .await?;
                s.client
                    .batch_execute(&format!(
                        "BEGIN ISOLATION LEVEL REPEATABLE READ, READ ONLY; \
                         LOCK TABLE {} IN ACCESS SHARE MODE",
                        self.plan.table.sql()
                    ))
                    .await?;
                verify_schema(&s.client, &self.plan).await?;
                ReaderConn::Own(s)
            }
        };
        let stream = conn.client().copy_out(copy.as_str()).await?;
        let columns: Vec<DecodeColumn> = self
            .plan
            .schema
            .columns
            .iter()
            .map(|c| DecodeColumn {
                name: c.name.clone(),
                decoder: c.decoder.clone(),
            })
            .collect();
        Ok(SplitReader {
            decoder: {
                let d = CopyDecoder::new(&columns, self.batch)?;
                let d = if self.plan.schema.rescue {
                    d.with_rescue()
                } else {
                    d
                };
                d.with_schema(self.plan.schema.arrow_schema())?
            },
            stream: Box::pin(stream),
            conn: Some(conn),
            costs: Arc::clone(&self.costs),
            _permit: permit,
            stream_done: false,
            finished: false,
            failed: false,
        })
    }

    /// Ends the read: releases the snapshot and returns what the source
    /// spent on every connection of the session.
    ///
    /// # Errors
    ///
    /// Fails if the holding connection fails to end its transaction.
    pub async fn close(self) -> Result<SourceCost> {
        if let Some(holder) = &self.holder {
            let h = holder.lock().await;
            h.client.batch_execute("COMMIT").await?;
            let cost = h.cost();
            self.costs
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .add(&cost);
        }
        let total = *self.costs.lock().unwrap_or_else(PoisonError::into_inner);
        Ok(total)
    }
}

enum ReaderConn {
    Own(Session),
    Holder(OwnedMutexGuard<Session>),
}

impl ReaderConn {
    fn client(&self) -> &Client {
        match self {
            Self::Own(s) => &s.client,
            Self::Holder(g) => &g.client,
        }
    }
}

/// Reads one split as Arrow record batches, one at a time.
pub struct SplitReader {
    decoder: CopyDecoder,
    stream: Pin<Box<CopyOutStream>>,
    conn: Option<ReaderConn>,
    costs: Arc<Mutex<SourceCost>>,
    _permit: OwnedSemaphorePermit,
    stream_done: bool,
    finished: bool,
    /// Set by the first error: the read is over, and no batch after it can
    /// be trusted.
    failed: bool,
}

impl std::fmt::Debug for SplitReader {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SplitReader")
            .field("decoder", &self.decoder)
            .field("finished", &self.finished)
            .finish_non_exhaustive()
    }
}

impl SplitReader {
    /// The schema of every batch.
    #[must_use]
    pub fn schema(&self) -> SchemaRef {
        self.decoder.schema()
    }

    /// Rows read so far.
    #[must_use]
    pub fn rows(&self) -> u64 {
        self.decoder.rows()
    }

    /// The next batch, or `None` at the end of the split. The same as the
    /// reader's [`Stream`], for callers that do not want one.
    ///
    /// # Errors
    ///
    /// Fails on a server or connection error, a malformed stream, or a value
    /// its column cannot hold, and on every call after such a failure: a
    /// failed read never looks complete.
    pub async fn next_batch(&mut self) -> Result<Option<RecordBatch>> {
        if self.failed {
            return Err(Error::InvalidRequest("the read failed earlier".into()));
        }
        self.next().await.transpose()
    }

    fn step(&mut self, cx: &mut Context<'_>) -> Poll<Result<Option<RecordBatch>>> {
        while !self.stream_done {
            if let Some(batch) = self.decoder.next_batch()? {
                return Poll::Ready(Ok(Some(batch)));
            }
            match self.stream.as_mut().poll_next(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Some(chunk)) => self.decoder.feed(chunk?),
                Poll::Ready(None) => self.stream_done = true,
            }
        }
        if self.finished {
            return Poll::Ready(Ok(None));
        }
        if let Some(batch) = self.decoder.finish()? {
            return Poll::Ready(Ok(Some(batch)));
        }
        // The read only transaction of an own connection ends with the
        // connection; the holder's ends when the session closes.
        self.finished = true;
        self.account();
        Poll::Ready(Ok(None))
    }

    fn account(&mut self) {
        if let Some(ReaderConn::Own(s)) = self.conn.take() {
            self.costs
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .add(&s.cost());
        }
    }
}

/// The batches of the split, under backpressure: the next chunk is asked of
/// the server only when the caller polls for the next batch. The stream
/// ends after its first error.
impl Stream for SplitReader {
    type Item = Result<RecordBatch>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        if this.failed {
            return Poll::Ready(None);
        }
        match this.step(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Ok(batch)) => Poll::Ready(batch.map(Ok)),
            Poll::Ready(Err(e)) => {
                this.failed = true;
                Poll::Ready(Some(Err(e)))
            }
        }
    }
}

impl Drop for SplitReader {
    fn drop(&mut self) {
        self.account();
    }
}

fn relkind_name(k: &str) -> &'static str {
    match k {
        "r" => "table",
        "p" => "partitioned_table",
        "v" => "view",
        "m" => "materialized_view",
        "f" => "foreign_table",
        _ => "other",
    }
}

async fn describe(client: &Client, query: &str) -> Result<Vec<Described>> {
    let stmt = client.prepare(query).await?;
    Ok(stmt
        .columns()
        .iter()
        .map(|c| Described {
            name: c.name().to_string(),
            ty: c.type_().clone(),
            typmod: c.type_modifier(),
        })
        .collect())
}

async fn format_types(client: &Client, cols: &[Described]) -> Result<Vec<String>> {
    let oids: Vec<u32> = cols.iter().map(|c| c.ty.oid()).collect();
    let mods: Vec<i32> = cols.iter().map(|c| c.typmod).collect();
    let rows = client
        .query(
            "SELECT format_type(o, m) FROM unnest($1::oid[], $2::int4[]) \
             WITH ORDINALITY AS u(o, m, i) ORDER BY i",
            &[&oids, &mods],
        )
        .await?;
    rows.iter()
        .map(|r| r.try_get::<_, String>(0).map_err(Error::from))
        .collect()
}

/// The schema of the read: every wanted column with its decoder, casts
/// applied, reconciled with the previous plan's schema.
async fn plan_schema(
    client: &Client,
    req: &PlanRequest,
    all: &[Described],
    wanted: &[SelectColumn],
) -> Result<PlannedSchema> {
    let read = describe(client, &sql::select(&req.table, wanted, &[])).await?;
    let source_types = format_types(client, all).await?;
    let mut columns = Vec::with_capacity(read.len());
    for (w, out) in wanted.iter().zip(&read) {
        let (i, src) = all
            .iter()
            .enumerate()
            .find(|(_, d)| d.name == w.name)
            .ok_or_else(|| Error::InvalidRequest(format!("unknown column {:?}", w.name)))?;
        let mut column = PlannedColumn {
            name: w.name.clone(),
            source_type: source_types[i].clone(),
            source_oid: src.ty.oid(),
            source_typmod: src.typmod,
            type_oid: out.ty.oid(),
            typmod: out.typmod,
            cast: req.casts.get(&w.name).cloned(),
            decoder: Decoder::Text,
            as_text: false,
        };
        let mapped = if req.text_columns.contains(&w.name) {
            Err(String::new())
        } else {
            decoder_for(&out.ty, out.typmod)
        };
        match mapped {
            Ok(decoder) => column.decoder = decoder,
            // A type the table has no mapping for is read as the server's
            // own text (ADR 0128 item 6, amendment of 2026-12-30), unless
            // the stream named a cast of its own, which must map.
            Err(_)
                if column.cast.is_none()
                    && (req.unknown_types == UnknownTypes::Text
                        || req.text_columns.contains(&w.name)) =>
            {
                column.cast = Some("text".to_owned());
                column.type_oid = Type::TEXT.oid();
                column.typmod = -1;
                column.as_text = true;
            }
            Err(reason) => {
                return Err(Error::Refused {
                    column: w.name.clone(),
                    source_type: source_types[i].clone(),
                    reason,
                });
            }
        }
        columns.push(column);
    }
    // Two columns the sink would store as one name fail every load, the
    // first included, whatever the policy.
    dexaflow_source_contract::check_fold(&columns, req.name_fold).map_err(|change| {
        Error::SchemaChanged {
            table: req.table.sql(),
            change,
        }
    })?;
    let reconciled = match (&req.previous_schema, &req.previous_columns) {
        (Some(prev), _) => Some(plan::reconcile_schema(prev, &columns, req.on_schema_change)),
        (None, Some(names)) => Some(dexaflow_source_contract::reconcile_names(
            names,
            &columns,
            req.on_schema_change,
            req.name_fold,
        )),
        (None, None) => None,
    };
    if let Some(reconciled) = reconciled {
        columns = reconciled.map_err(|change| Error::SchemaChanged {
            table: req.table.sql(),
            change,
        })?;
    }
    let rescue = req.on_bad_value == OnBadValue::Rescue;
    let rescue_name = req.name_fold.apply(RESCUED_DATA);
    if rescue
        && columns
            .iter()
            .any(|c| req.name_fold.apply(&c.name) == rescue_name)
    {
        return Err(Error::InvalidRequest(format!(
            "the stream reads a column named {RESCUED_DATA}, the name of the column that \
             rescues bad values; rename it in a view, or set on_bad_value: fail"
        )));
    }
    Ok(PlannedSchema { columns, rescue })
}

/// The view of a plan: a bounded window for a spread incremental read,
/// since a snapshot cannot cross pods, else the snapshot when it fits.
fn view_of(
    req: &PlanRequest,
    windowed: bool,
    estimate_seconds: u64,
    max_age: Duration,
) -> Result<ViewKind> {
    if req.spread && windowed {
        return Ok(ViewKind::BoundedWindow);
    }
    plan::choose_view(windowed, estimate_seconds, max_age).map_err(
        |(estimate_seconds, max_seconds)| Error::SnapshotTooLong {
            estimate_seconds,
            max_seconds,
        },
    )
}

/// The column the splits cut key ranges on: the request's, or else the
/// integer cursor of an incremental stream. A bounded window reads each
/// split in its own snapshot, and the cursor fits there: a writer moves a
/// row's cursor only upward, past the window's upper bound, so an update
/// between two split reads can leave the row for the next run but never
/// puts it in two splits.
fn split_key(req: &PlanRequest, all: &[Described]) -> Option<String> {
    if req.split_key.is_some() {
        return req.split_key.clone();
    }
    let Mode::Incremental { cursor, .. } = &req.mode else {
        return None;
    };
    all.iter()
        .find(|d| &d.name == cursor)
        .filter(|d| matches!(d.ty, Type::INT2 | Type::INT4 | Type::INT8))
        .map(|d| d.name.clone())
}

/// Whether `v` is a value a column of type `ty` holds as a cursor.
fn holds_kind(v: CursorValue, ty: &Type) -> bool {
    match v {
        CursorValue::Integer(_) => matches!(*ty, Type::INT2 | Type::INT4 | Type::INT8),
        CursorValue::Timestamp(_) => *ty == Type::TIMESTAMP,
        CursorValue::TimestampTz(_) => *ty == Type::TIMESTAMPTZ,
    }
}

/// The cursor window of an incremental stream, `None` when nothing is past
/// the previous bound.
async fn plan_window(
    client: &Client,
    table: &TableRef,
    all: &[Described],
    cursor: &str,
    safety_lag: Duration,
    previous_bound: Option<CursorValue>,
) -> Result<Option<Window>> {
    let ty = &all
        .iter()
        .find(|d| d.name == cursor)
        .ok_or_else(|| Error::InvalidRequest(format!("unknown cursor column {cursor:?}")))?
        .ty;
    if let Some(p) = previous_bound.filter(|p| !holds_kind(*p, ty)) {
        return Err(Error::InvalidRequest(format!(
            "the sink's cursor {p:?} is not a value of cursor column {cursor} ({ty}); \
             the column's type changed since that publish, so write the stream to a new sink path"
        )));
    }
    let lag = i64::try_from(safety_lag.as_micros()).unwrap_or(i64::MAX);
    let (max_seen, clock) = cursor_values(client, table, cursor, ty, lag).await?;
    let lower = plan::lower_bound(previous_bound);
    Ok(match (lower, plan::upper_bound(max_seen, clock)) {
        (_, None) => None,
        // The stored cursor never moves backward (ADR 0127 item 13): a source
        // bound at or below the previous one, after the lag was raised or the
        // clock stepped back, leaves nothing to read yet.
        (_, Some(u)) if previous_bound.is_some_and(|p| u <= p) => None,
        (l, Some(u)) => Some(Window {
            column: cursor.to_string(),
            lower_exclusive: l,
            upper_inclusive: u,
        }),
    })
}

async fn relation_stats(client: &Client, table: &TableRef) -> Result<RelationStats> {
    let row = client
        .query_opt(
            "SELECT c.relkind::text, \
               (pg_relation_size(c.oid) / current_setting('block_size')::int8)::int8, \
               current_setting('server_version_num')::int4, \
               CASE WHEN c.relkind = 'p' THEN \
                 (SELECT COALESCE(sum(GREATEST(p.reltuples, 0)), 0) FROM pg_partition_tree(c.oid) t \
                  JOIN pg_class p ON p.oid = t.relid WHERE t.isleaf) \
               ELSE GREATEST(c.reltuples, 0) END::float8 \
             FROM pg_class c WHERE c.oid = to_regclass($1)",
            &[&table.sql()],
        )
        .await?
        .ok_or_else(|| Error::InvalidRequest(format!("relation {table} does not exist")))?;
    let relkind: String = row.try_get(0)?;
    let blocks: i64 = row.try_get(1)?;
    let version: i32 = row.try_get(2)?;
    let rows: f64 = row.try_get(3)?;
    Ok(RelationStats {
        relkind: relkind.chars().next().unwrap_or('?'),
        heap_blocks: u32::try_from(blocks).unwrap_or(u32::MAX),
        rows: float_to_u64(rows.max(0.0)),
        server_version: u32::try_from(version).unwrap_or(0),
    })
}

/// Rows and bytes the server expects the query to return, from its plan.
async fn explain_size(client: &Client, query: &str) -> Result<(u64, u64)> {
    let row = client
        .query_one(&format!("EXPLAIN (FORMAT JSON) {query}"), &[])
        .await?;
    let text: serde_json::Value = row.try_get(0)?;
    let top = &text[0]["Plan"];
    let rows = top["Plan Rows"].as_f64().unwrap_or(0.0).max(0.0);
    let width = top["Plan Width"].as_f64().unwrap_or(0.0).max(0.0);
    Ok((float_to_u64(rows), float_to_u64(rows * width)))
}

#[allow(
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    clippy::cast_precision_loss
)]
fn float_to_u64(v: f64) -> u64 {
    // Saturating conversion of a planner estimate, already clamped at zero.
    v.min(u64::MAX as f64) as u64
}

fn wanted_columns(req: &PlanRequest, all: &[Described]) -> Result<Vec<SelectColumn>> {
    let names: Vec<String> = match &req.columns {
        Some(c) => c.clone(),
        None => all.iter().map(|d| d.name.clone()).collect(),
    };
    if names.is_empty() {
        return Err(Error::InvalidRequest(
            "a stream reads at least one column".into(),
        ));
    }
    if let Some((_, dup)) = names
        .iter()
        .enumerate()
        .find(|(i, n)| names[..*i].contains(n))
    {
        return Err(Error::InvalidRequest(format!(
            "column {dup:?} is listed twice"
        )));
    }
    for n in &names {
        if !all.iter().any(|d| &d.name == n) {
            return Err(Error::InvalidRequest(format!("unknown column {n:?}")));
        }
    }
    if let Some(c) = req.casts.keys().find(|c| !names.contains(c)) {
        return Err(Error::InvalidRequest(format!(
            "cast for column {c:?}, which the stream does not read"
        )));
    }
    if let Some(c) = req
        .text_columns
        .iter()
        .find(|c| !names.contains(c) || req.casts.contains_key(*c))
    {
        return Err(Error::InvalidRequest(format!(
            "column {c:?} is read as text, but the stream does not read it or casts it"
        )));
    }
    names
        .into_iter()
        .map(|name| {
            let cast = req.casts.get(&name).map(|c| Cast::parse(c)).transpose()?;
            Ok(SelectColumn { name, cast })
        })
        .collect()
}

fn select_columns(plan: &Plan) -> Result<Vec<SelectColumn>> {
    plan.schema
        .columns
        .iter()
        .map(|c| {
            Ok(SelectColumn {
                name: c.name.clone(),
                cast: c.cast.as_deref().map(Cast::parse).transpose()?,
            })
        })
        .collect()
}

/// Checks the source columns against the plan (ADR 0128 item 7).
async fn verify_schema(client: &Client, plan: &Plan) -> Result<()> {
    let now = describe(client, &sql::select_all(&plan.table)).await?;
    let by_name: HashMap<&str, &Described> = now.iter().map(|d| (d.name.as_str(), d)).collect();
    for c in &plan.schema.columns {
        let changed = |change| Error::SchemaChanged {
            table: plan.table.sql(),
            change,
        };
        let Some(d) = by_name.get(c.name.as_str()) else {
            return Err(changed(SchemaChange::Dropped(c.name.clone())));
        };
        if (d.ty.oid(), d.typmod) != (c.source_oid, c.source_typmod) {
            let to = format_types(client, std::slice::from_ref(*d))
                .await?
                .pop()
                .unwrap_or_default();
            return Err(changed(SchemaChange::Retyped {
                column: c.name.clone(),
                from: c.source_type.clone(),
                to,
            }));
        }
    }
    Ok(())
}

/// The highest cursor value and, for time cursors, the source clock minus
/// the lag, in the cursor's unit.
async fn cursor_values(
    client: &Client,
    table: &TableRef,
    cursor: &str,
    ty: &Type,
    lag_micros: i64,
) -> Result<(Option<CursorValue>, Option<CursorValue>)> {
    let col = quote_ident(cursor);
    let t = table.sql();
    match *ty {
        Type::INT2 | Type::INT4 | Type::INT8 => {
            check_writers_visible(client, table).await?;
            let row = client
                .query_one(&format!("SELECT max({col})::int8 FROM {t}"), &[])
                .await?;
            let max: Option<i64> = row.try_get(0)?;
            if max.is_some() {
                wait_for_writers(client, table, lag_micros).await?;
            }
            Ok((max.map(CursorValue::Integer), None))
        }
        Type::TIMESTAMP => {
            // A timestamp without zone is compared with the clock in the
            // database's own TimeZone setting, the zone its writers most
            // likely used.
            let row = client
                .query_one(
                    &format!(
                        "SELECT (extract(epoch FROM max({col})) * 1000000)::int8, \
                         (extract(epoch FROM (clock_timestamp() AT TIME ZONE \
                           (SELECT reset_val FROM pg_settings WHERE name = 'TimeZone')) \
                           - $1::int8 * interval '1 microsecond') * 1000000)::int8 FROM {t}"
                    ),
                    &[&lag_micros],
                )
                .await?;
            Ok((
                row.try_get::<_, Option<i64>>(0)?
                    .map(CursorValue::Timestamp),
                row.try_get::<_, Option<i64>>(1)?
                    .map(CursorValue::Timestamp),
            ))
        }
        Type::TIMESTAMPTZ => {
            let row = client
                .query_one(
                    &format!(
                        "SELECT (extract(epoch FROM max({col})) * 1000000)::int8, \
                         (extract(epoch FROM clock_timestamp() \
                           - $1::int8 * interval '1 microsecond') * 1000000)::int8 FROM {t}"
                    ),
                    &[&lag_micros],
                )
                .await?;
            Ok((
                row.try_get::<_, Option<i64>>(0)?
                    .map(CursorValue::TimestampTz),
                row.try_get::<_, Option<i64>>(1)?
                    .map(CursorValue::TimestampTz),
            ))
        }
        _ => Err(Error::InvalidRequest(format!(
            "cursor column {cursor:?} is {}; a cursor is an integer, timestamp or timestamptz",
            ty.name()
        ))),
    }
}

/// How often the plan checks whether the writers it waits for ended.
const WRITER_POLL: Duration = Duration::from_millis(50);

/// The transactions that hold a write lock on the relation or one of its
/// partitions, other than this session's.
const OPEN_WRITERS: &str = "WITH RECURSIVE rel(oid) AS ( \
       SELECT to_regclass($1::text)::oid \
       UNION SELECT i.inhrelid FROM pg_inherits i JOIN rel ON i.inhparent = rel.oid) \
     SELECT DISTINCT l.virtualtransaction FROM pg_locks l \
     WHERE l.locktype = 'relation' AND l.pid IS DISTINCT FROM pg_backend_pid() \
     AND l.database = (SELECT oid FROM pg_database WHERE datname = current_database()) \
     AND l.mode IN ('RowExclusiveLock', 'ShareRowExclusiveLock', 'ExclusiveLock', 'AccessExclusiveLock') \
     AND l.relation IN (SELECT oid FROM rel)";

/// Refuses an integer cursor where the writers cannot be seen: on a view, a
/// materialized view or a foreign table, whose writers lock other relations
/// or another server, and on a standby, whose `pg_locks` does not show the
/// primary's writers.
async fn check_writers_visible(client: &Client, table: &TableRef) -> Result<()> {
    let row = client
        .query_one(
            "SELECT c.relkind::text, pg_is_in_recovery() FROM pg_class c \
             WHERE c.oid = to_regclass($1::text)",
            &[&table.sql()],
        )
        .await?;
    let relkind: String = row.try_get(0)?;
    let standby: bool = row.try_get(1)?;
    if !matches!(relkind.as_str(), "r" | "p") {
        return Err(Error::InvalidRequest(format!(
            "{table} is not a table, so the plan cannot see its writers; an integer cursor \
             needs a table (read the base table, or use a time cursor)"
        )));
    }
    if standby {
        return Err(Error::InvalidRequest(format!(
            "the connection reaches a standby, which cannot see the primary's writers of {table}; \
             an integer cursor needs the primary (or use a time cursor)"
        )));
    }
    Ok(())
}

/// Waits, for at most `lag_micros` (not at all for a zero lag), until every
/// transaction that was writing to the relation or one of its partitions or
/// inheritance children when the highest cursor value was read has ended.
///
/// An integer cursor has no clock to hold back by the safety lag. A value is
/// taken when a writer inserts and becomes visible when that writer commits,
/// so a writer still open when the plan reads the highest value may hold a
/// lower one that would land below the committed bound and never be read
/// (ADR 0128 item 3). Such a writer took its value before the highest one
/// was read and holds its write lock on the relation until it ends, so it
/// is among the lock holders read right after. Once every one of them has
/// ended, every value at or below the highest one is committed or never
/// will be, and the data tasks, which read later, see all of them. Writers
/// of other relations are never waited for.
///
/// This holds for values handed out in increasing order at insert time, as
/// a sequence with a cache of 1 (the default) or an identity column does
/// when the insert itself takes the value. A value taken by an earlier
/// statement (`nextval()` before the insert, as most ORMs do) or from a
/// cache of values (a sequence cache, an ORM's pooled allocation) is not
/// covered; the crate documentation says so.
async fn wait_for_writers(client: &Client, table: &TableRef, lag_micros: i64) -> Result<()> {
    let relation = table.sql();
    let writers: Vec<String> = client
        .query(OPEN_WRITERS, &[&relation])
        .await?
        .iter()
        .map(|r| r.try_get(0))
        .collect::<std::result::Result<_, _>>()?;
    if writers.is_empty() {
        return Ok(());
    }
    let still_open = format!(
        "SELECT count(*)::int8 FROM ({OPEN_WRITERS}) w WHERE w.virtualtransaction = ANY($2)"
    );
    let lag = Duration::from_micros(u64::try_from(lag_micros).unwrap_or(0));
    let started = std::time::Instant::now();
    loop {
        let open: i64 = client
            .query_one(&still_open, &[&relation, &writers])
            .await?
            .try_get(0)?;
        if open == 0 {
            return Ok(());
        }
        let waited = started.elapsed();
        if waited >= lag {
            return Err(Error::OpenTransactions {
                count: u64::try_from(open).unwrap_or(0),
                waited_seconds: waited.as_secs(),
            });
        }
        tokio::time::sleep(WRITER_POLL.min(lag.saturating_sub(waited))).await;
    }
}

async fn key_stats(
    client: &Client,
    table: &TableRef,
    key: &str,
    all: &[Described],
    predicates: &[String],
) -> Result<KeyStats> {
    let ty = &all
        .iter()
        .find(|d| d.name == key)
        .ok_or_else(|| Error::InvalidRequest(format!("unknown split key {key:?}")))?
        .ty;
    if !matches!(*ty, Type::INT2 | Type::INT4 | Type::INT8) {
        return Err(Error::InvalidRequest(format!(
            "split key {key:?} is {}; a split key is an integer column",
            ty.name()
        )));
    }
    let indexed: bool = client
        .query_one(
            "SELECT EXISTS (SELECT 1 FROM pg_index i \
               JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = i.indkey[0] \
               JOIN pg_class ic ON ic.oid = i.indexrelid JOIN pg_am am ON am.oid = ic.relam \
               WHERE i.indrelid = to_regclass($1) AND a.attname = $2 AND i.indisvalid \
               AND i.indpred IS NULL AND am.amname = 'btree')",
            &[&table.sql(), &key],
        )
        .await?
        .try_get(0)?;
    // A read of a parent reads its children too, so the statistics of the
    // whole tree come first when the relation has them.
    let stats = client
        .query_opt(
            "SELECT null_frac::float8, histogram_bounds::text, most_common_vals::text, \
               most_common_freqs::float8[] \
             FROM pg_stats WHERE schemaname = $1 AND tablename = $2 AND attname = $3 \
             ORDER BY inherited DESC LIMIT 1",
            &[&table.schema, &table.name, &key],
        )
        .await?;
    let mut out = KeyStats {
        indexed,
        ..KeyStats::default()
    };
    if let Some(row) = stats {
        out.null_frac = Some(row.try_get(0)?);
        out.histogram = parse_int_array(row.try_get::<_, Option<String>>(1)?.as_deref())?;
        let values = parse_int_array(row.try_get::<_, Option<String>>(2)?.as_deref())?;
        let freqs: Vec<f64> = row.try_get::<_, Option<Vec<f64>>>(3)?.unwrap_or_default();
        out.common = values.into_iter().zip(freqs).collect();
    }
    let col = quote_ident(key);
    let row = client
        .query_one(
            &format!(
                "SELECT min({col})::int8, max({col})::int8 FROM {}{}",
                table.sql(),
                if predicates.is_empty() {
                    String::new()
                } else {
                    format!(" WHERE {}", predicates.join(" AND "))
                }
            ),
            &[],
        )
        .await?;
    let (min, max): (Option<i64>, Option<i64>) = (row.try_get(0)?, row.try_get(1)?);
    out.min_max = min.zip(max);
    Ok(out)
}

/// Parses the text form of an integer array, `{1,2,3}`.
fn parse_int_array(text: Option<&str>) -> Result<Vec<i64>> {
    let Some(text) = text else {
        return Ok(vec![]);
    };
    let inner = text
        .strip_prefix('{')
        .and_then(|t| t.strip_suffix('}'))
        .ok_or_else(|| Error::Protocol(format!("statistics array {text:?}")))?;
    if inner.is_empty() {
        return Ok(vec![]);
    }
    inner
        .split(',')
        .map(|v| {
            v.trim()
                .parse::<i64>()
                .map_err(|_| Error::Protocol(format!("statistics value {v:?}")))
        })
        .collect()
}

/// The predicate of a cursor window.
fn window_predicate(w: &Window) -> String {
    let col = quote_ident(&w.column);
    let upper = format!("{col} <= {}", cursor_literal(w.upper_inclusive));
    match w.lower_exclusive {
        Some(l) => format!("{col} > {} AND {upper}", cursor_literal(l)),
        None => upper,
    }
}

fn cursor_literal(v: CursorValue) -> String {
    match v {
        CursorValue::Integer(i) => i.to_string(),
        CursorValue::Timestamp(m) => format!("'{}'::timestamp", sql::timestamp_literal(m)),
        CursorValue::TimestampTz(m) => format!(
            "('{}'::timestamp AT TIME ZONE 'UTC')",
            sql::timestamp_literal(m)
        ),
    }
}

/// The predicate of a split, if it has one.
fn split_predicate(split: &Split) -> Option<String> {
    match split {
        Split::Whole => None,
        Split::Blocks { start, end } => Some(match end {
            Some(e) => format!("ctid >= '({start},0)'::tid AND ctid < '({e},0)'::tid"),
            None => format!("ctid >= '({start},0)'::tid"),
        }),
        Split::KeyRange { column, low, high } => {
            let col = quote_ident(column);
            let parts: Vec<String> = low
                .map(|l| format!("{col} >= {l}"))
                .into_iter()
                .chain(high.map(|h| format!("{col} < {h}")))
                .collect();
            if parts.is_empty() {
                None
            } else {
                Some(parts.join(" AND "))
            }
        }
    }
}

/// A snapshot identifier as a SQL literal. The server makes it of hex digits
/// and dashes; anything else is refused rather than quoted.
fn snapshot_literal(id: &str) -> Result<String> {
    if !id.is_empty() && id.chars().all(|c| c.is_ascii_hexdigit() || c == '-') {
        Ok(format!("'{id}'"))
    } else {
        Err(Error::Protocol(format!("snapshot identifier {id:?}")))
    }
}

/// Whether a statement failed because its relation or schema went away.
fn dropped_meanwhile(code: Option<&SqlState>) -> bool {
    code == Some(&SqlState::UNDEFINED_TABLE) || code == Some(&SqlState::INVALID_SCHEMA_NAME)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_relation_or_schema_gone_meanwhile_is_skipped_by_discovery() {
        assert!(dropped_meanwhile(Some(&SqlState::UNDEFINED_TABLE)));
        assert!(dropped_meanwhile(Some(&SqlState::INVALID_SCHEMA_NAME)));
        assert!(!dropped_meanwhile(Some(&SqlState::INSUFFICIENT_PRIVILEGE)));
        assert!(!dropped_meanwhile(None));
    }

    #[test]
    fn split_predicates() {
        assert_eq!(split_predicate(&Split::Whole), None);
        assert_eq!(
            split_predicate(&Split::Blocks {
                start: 4,
                end: Some(8)
            })
            .as_deref(),
            Some("ctid >= '(4,0)'::tid AND ctid < '(8,0)'::tid")
        );
        assert_eq!(
            split_predicate(&Split::Blocks {
                start: 8,
                end: None
            })
            .as_deref(),
            Some("ctid >= '(8,0)'::tid")
        );
        let key = |low, high| Split::KeyRange {
            column: "k\"".into(),
            low,
            high,
        };
        assert_eq!(
            split_predicate(&key(Some(-3), Some(9))).as_deref(),
            Some(r#""k""" >= -3 AND "k""" < 9"#)
        );
        assert_eq!(
            split_predicate(&key(None, Some(9))).as_deref(),
            Some(r#""k""" < 9"#)
        );
        assert_eq!(
            split_predicate(&key(Some(1), None)).as_deref(),
            Some(r#""k""" >= 1"#)
        );
        assert_eq!(split_predicate(&key(None, None)), None);
    }

    #[test]
    fn window_predicates_are_exclusive_below_and_inclusive_above() {
        let w = Window {
            column: "c".into(),
            lower_exclusive: Some(CursorValue::Integer(5)),
            upper_inclusive: CursorValue::Integer(9),
        };
        assert_eq!(window_predicate(&w), r#""c" > 5 AND "c" <= 9"#);
        let w = Window {
            column: "t".into(),
            lower_exclusive: None,
            upper_inclusive: CursorValue::TimestampTz(0),
        };
        assert_eq!(
            window_predicate(&w),
            r#""t" <= ('1970-01-01 00:00:00.000000'::timestamp AT TIME ZONE 'UTC')"#
        );
        assert_eq!(
            cursor_literal(CursorValue::Timestamp(1)),
            "'1970-01-01 00:00:00.000001'::timestamp"
        );
    }

    #[test]
    fn statistics_arrays_parse_or_fail_loudly() {
        assert_eq!(parse_int_array(None).unwrap(), Vec::<i64>::new());
        assert_eq!(parse_int_array(Some("{}")).unwrap(), Vec::<i64>::new());
        assert_eq!(parse_int_array(Some("{1, -2,3}")).unwrap(), vec![1, -2, 3]);
        assert!(parse_int_array(Some("1,2")).is_err());
        assert!(parse_int_array(Some("{a}")).is_err());
    }

    #[test]
    fn snapshot_ids_are_checked_before_use() {
        assert_eq!(
            snapshot_literal("00000003-00000064-1").unwrap(),
            "'00000003-00000064-1'"
        );
        assert!(snapshot_literal("x'; DROP").is_err());
        assert!(snapshot_literal("").is_err());
    }

    #[test]
    fn a_cursor_value_holds_only_its_own_column_type() {
        for (v, ok) in [
            (CursorValue::Integer(1), [true, true, true, false, false]),
            (
                CursorValue::Timestamp(1),
                [false, false, false, true, false],
            ),
            (
                CursorValue::TimestampTz(1),
                [false, false, false, false, true],
            ),
        ] {
            let types = [
                Type::INT2,
                Type::INT4,
                Type::INT8,
                Type::TIMESTAMP,
                Type::TIMESTAMPTZ,
            ];
            for (ty, want) in types.iter().zip(ok) {
                assert_eq!(holds_kind(v, ty), want, "{v:?} {ty}");
            }
            assert!(!holds_kind(v, &Type::TEXT));
        }
    }

    #[test]
    fn relkinds_have_names() {
        for (k, n) in [
            ("r", "table"),
            ("p", "partitioned_table"),
            ("v", "view"),
            ("m", "materialized_view"),
            ("f", "foreign_table"),
            ("i", "other"),
        ] {
            assert_eq!(relkind_name(k), n);
        }
    }

    #[test]
    fn planner_estimates_convert_saturating() {
        assert_eq!(float_to_u64(0.0), 0);
        assert_eq!(float_to_u64(12.9), 12);
        assert_eq!(float_to_u64(1e30), u64::MAX);
    }
}
