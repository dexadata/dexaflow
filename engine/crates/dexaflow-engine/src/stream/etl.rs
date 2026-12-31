//! The dispatch of a stream task: the connectors its connections name, and
//! the role it plays in the commit protocol (ADR 0127).
//!
//! - The plan task reads the sink's head (the truth, item 8), fixes the
//!   generation from its own attempt (item 2), asks the source for a plan
//!   and returns both.
//! - The plan also fixes which data task reads which split
//!   ([`crate::fanout::assign`], ADR 0126 item 11): under a session
//!   snapshot every split goes to the first data task; otherwise they
//!   spread over at most the plan's connection count of tasks.
//! - A data task takes the plan from its upstream values, reads its share of
//!   the splits through one source session, at most its share of the plan's
//!   connection count at once, into attempt scoped staging (item 3), and
//!   returns its done marker (item 4). A task the plan gave nothing skips
//!   itself.
//! - The commit task takes the plan and the data values, checks it has the
//!   marker of every data task with work and no other, and publishes
//!   exactly those markers in the sink's atomic step (items 4 to 9).
//!
//! Every retry of a data or commit task reads the same plan value, so it
//! reads the same rows and publishes under the same commit id.

use std::sync::Arc;
use std::time::Duration;

use arrow_array::RecordBatch;
use dexaflow_engine_commit::{
    AssumeLive, DataTask, NoCopy, PlanTask, run_commit_task, run_data_task, run_plan_task,
};
use dexaflow_engine_core::{
    Attempt, CommitOutcome, CommitPlan, Cursor, Error, Generation, LoadMode, NameFold, NoObserver,
    Session, Sink, SourceCost, SourcePlan, StopReason, StreamRef, WorkRegistry,
};
use dexaflow_sink_parquet::{ParquetSink, WriterOptions};
use dexaflow_source_mysql::MySqlSource;
use dexaflow_source_object_store::ObjectStoreSource;
use dexaflow_source_postgres::PostgresSource;
use dexaflow_source_postgres::decode::RESCUED_DATA;
use futures::{StreamExt, TryFutureExt};
use opentelemetry::trace::{SpanKind, TraceContextExt};
use opentelemetry::{Context, KeyValue};
use serde_json::json;

use crate::fanout::{self, Assignment, View, Work};
use crate::telemetry;

use super::budget::{self, Budget};
use super::connector::{
    BuildContext, Connector, MYSQL_TYPES, POSTGRES_TYPES, Planned, connection_limits,
    is_file_source,
};
use super::endpoint::Credentials;
use super::report::{Counts, Log};
use super::transform::Transform;
use super::values::{CommitOutput, DataOutput, Output, PlanOutput, Upstream, VALUE_VERSION};
use super::{
    Connection, Format, Invocation, Mode, OnBadValue, Role, SchemaChange, StreamSpec, UnknownTypes,
};
use super::{bigquery, postgres};

/// Why a stream task failed after its contract was read.
#[derive(Debug)]
pub enum RunError {
    /// The stream asks for a connector or feature this build lacks.
    Unsupported(String),
    /// The upstream values or a connection are not usable. A retry reads
    /// the same inputs, so it fails the same way.
    Contract(String),
    /// The protocol or a connector failed.
    Failed(Error),
}

impl std::fmt::Display for RunError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Unsupported(why) | Self::Contract(why) => f.write_str(why),
            Self::Failed(e) => write!(f, "{e}"),
        }
    }
}

impl telemetry::ErrorClass for RunError {
    fn error_type(&self) -> String {
        match self {
            Self::Unsupported(_) => "unsupported".to_owned(),
            Self::Contract(_) => "contract".to_owned(),
            Self::Failed(e) => e.error_type(),
        }
    }

    fn status_code(&self) -> Option<String> {
        match self {
            Self::Failed(e) => e.status_code(),
            _ => None,
        }
    }
}

impl From<Error> for RunError {
    /// An error a retry gets again (a broken record, a schema mismatch,
    /// another generation published first, a generation that can no longer
    /// publish) is a contract error; the rest may pass on a retry.
    fn from(e: Error) -> Self {
        match e {
            Error::Invalid(_)
            | Error::SchemaMismatch(_)
            | Error::Conflict
            | Error::Stale(_)
            | Error::LogGap(_) => Self::Contract(e.to_string()),
            Error::Store(_) | Error::NotLive | Error::Stopped => Self::Failed(e),
        }
    }
}

/// How a task that did not fail ended.
pub enum Ended {
    /// It ran: its return value and counts.
    Finished(Box<Finished>),
    /// A data task the plan gave no split: the reason, for the skip file.
    Skipped(String),
}

/// What a finished task reports: its return value and its counts.
pub struct Finished {
    /// The value the agent pushes.
    pub output: Output,
    /// The rows and bytes of the attempt.
    pub counts: Counts,
}

/// How long a stop waits for the servers to accept the cancels of the
/// task's remote work: well inside the agent's default stop grace of 10 s
/// (ADR 0123), so the task still exits before it is killed.
const CANCEL_WITHIN: Duration = Duration::from_secs(3);

/// `stop`, then the cancels of the work in `work`, bounded by
/// [`CANCEL_WITHIN`], recorded on the task's span. The agent does not say
/// yet why it stops a task, so work a retry could pick up is kept.
async fn stopping(
    stop: impl std::future::Future<Output = ()> + Send,
    work: Arc<WorkRegistry>,
    cx: Context,
) {
    stop.await;
    let report = tokio::time::timeout(CANCEL_WITHIN, work.cancel_all(StopReason::Unknown)).await;
    let mut attrs = vec![KeyValue::new("dexaflow.timed_out", report.is_err())];
    if let Ok(r) = report {
        attrs.push(KeyValue::new("dexaflow.cancelled", i64::from(r.cancelled)));
        attrs.push(KeyValue::new("dexaflow.kept", i64::from(r.kept)));
        attrs.push(KeyValue::new("dexaflow.failed", i64::from(r.failed)));
    }
    cx.span().add_event("remote_work.cancel", attrs);
}

/// Runs one stream task to its end. `stop` completes on SIGTERM; then the
/// task cancels the remote work it owns (the source's running queries) and
/// a plan or data task ends as stopped. A commit task runs on: its publish
/// is short and fenced (ADR 0127), and ending it early only delays the run.
///
/// # Errors
///
/// Why the task failed.
pub async fn run(
    inv: &Invocation,
    log: &mut Log<'_>,
    stop: impl std::future::Future<Output = ()> + Send,
    cx: &Context,
) -> Result<Ended, RunError> {
    let conn_type = inv.source_connection().conn_type.as_str();
    if POSTGRES_TYPES.contains(&conn_type) {
        run_with::<PostgresSource>(inv, log, stop, cx).await
    } else if MYSQL_TYPES.contains(&conn_type) {
        run_with::<MySqlSource>(inv, log, stop, cx).await
    } else if is_file_source(conn_type) {
        run_with::<ObjectStoreSource>(inv, log, stop, cx).await
    } else {
        Err(RunError::Unsupported(format!(
            "no source connector for conn_type {conn_type} in this build (supported: {})",
            POSTGRES_TYPES
                .iter()
                .chain(MYSQL_TYPES)
                .chain(super::store::FILE_TYPES)
                .chain(super::store::GCS_TYPES)
                .chain(super::store::S3_TYPES)
                .copied()
                .collect::<Vec<_>>()
                .join(", ")
        )))
    }
}

/// Runs one stream task on the source connector `C`.
async fn run_with<C: Connector>(
    inv: &Invocation,
    log: &mut Log<'_>,
    stop: impl std::future::Future<Output = ()> + Send,
    cx: &Context,
) -> Result<Ended, RunError> {
    let spec = &inv.stream;
    let mode = load_mode(spec)?;
    // Only a data task holds rows: it reads and writes within the memory
    // limit of its pod, and one too small to work in fails here, with a
    // message, where the kernel would kill it without one.
    let budget = match spec.role {
        Role::Data => Budget::of(budget::detect())
            .map_err(|e| RunError::Contract(format!("stream {}: {e}", spec.name)))?,
        Role::Plan | Role::Commit => Budget::unlimited(),
    };
    let work = WorkRegistry::new();
    let source = C::build(
        spec,
        inv.source_connection(),
        &BuildContext {
            budget: &budget,
            connections: connection_limits(inv.limits),
            work: &work,
        },
    )?;
    let stop = stopping(stop, work, cx.clone());
    let stream = StreamRef::new(&tenant(&inv.task.tenant_id), &inv.task.dag_id, &spec.name)
        .map_err(|e| RunError::Contract(e.to_string()))?;
    let conn = inv.sink_connection();
    match spec.sink.format() {
        Format::Parquet => {
            let sink = parquet_sink(inv, budget.writer.clone())?;
            // The tasks after the plan write where the catalog put the
            // table, with the keys it vends when the connection asks for
            // them.
            let sink = match spec.role {
                Role::Plan => sink,
                Role::Data | Role::Commit => sink.at_catalog_table().await?,
            };
            dispatch(inv, &source, &sink, stream, mode, &budget, log, stop, cx).await
        }
        Format::Bigquery if mode == LoadMode::Merge => Err(RunError::Unsupported(
            "mode merge has no BigQuery sink in this build; use format postgres, or mode append or replace"
                .into(),
        )),
        Format::Bigquery => {
            let attempt = (inv.task.try_number, inv.task.attempt_epoch);
            let sink = bigquery::sink(spec, conn, attempt, budget.writer.clone())?;
            dispatch(inv, &source, &sink, stream, mode, &budget, log, stop, cx).await
        }
        Format::Postgres => {
            let sink = postgres::sink(spec, conn)?;
            dispatch(inv, &source, &sink, stream, mode, &budget, log, stop, cx).await
        }
    }
}

/// Runs the task's role against `sink`, whichever sink the stream names.
#[allow(
    clippy::too_many_arguments,
    reason = "the parts of one task invocation, passed through to its role"
)]
async fn dispatch<C: Connector, S: PlanSink>(
    inv: &Invocation,
    source: &C,
    sink: &S,
    stream: StreamRef,
    mode: LoadMode,
    budget: &Budget,
    log: &mut Log<'_>,
    stop: impl std::future::Future<Output = ()> + Send,
    cx: &Context,
) -> Result<Ended, RunError> {
    let spec = &inv.stream;
    match spec.role {
        Role::Plan => tokio::select! {
            r = plan(inv, source, sink, stream, mode, log, cx) => r.map(|f| Ended::Finished(Box::new(f))),
            () = stop => Err(RunError::Failed(Error::Stopped)),
        },
        Role::Data => data(inv, source, sink, stream, budget, log, stop, cx).await,
        Role::Commit => commit(inv, sink, stream, log, cx).await,
    }
}

/// A count as a span attribute value.
fn count(n: u64) -> i64 {
    i64::try_from(n).unwrap_or(i64::MAX)
}

/// Runs `f` inside the span `name`, a child of `cx`, and ends the span with
/// its result.
async fn traced<T, E: telemetry::ErrorClass>(
    cx: &Context,
    name: &'static str,
    kind: SpanKind,
    attrs: Vec<KeyValue>,
    f: impl std::future::Future<Output = Result<T, E>>,
) -> Result<T, E> {
    let span = telemetry::start(cx, name, kind, attrs);
    let r = f.await;
    telemetry::end(&span, &r, Vec::new());
    r
}

/// The tenant of a run outside a multi tenant install is `default`, as the
/// control plane names it; an empty id would not make a stream reference.
fn tenant(id: &str) -> String {
    if id.is_empty() {
        "default".to_owned()
    } else {
        id.to_owned()
    }
}

/// The safety lag of an incremental stream that sets none: a source
/// transaction open longer than this may have its rows skipped
/// (ADR 0128 item 3).
pub const DEFAULT_SAFETY_LAG: Duration = Duration::from_secs(60);

/// The key a merge matches rows on; empty for every other mode.
fn merge_key(spec: &StreamSpec, mode: LoadMode) -> Vec<String> {
    if mode == LoadMode::Merge {
        spec.key.clone()
    } else {
        Vec::new()
    }
}

fn load_mode(spec: &StreamSpec) -> Result<LoadMode, RunError> {
    match (spec.mode(), spec.cursor_column.is_some()) {
        // Only the rows past the stored cursor: every row once (ADR 0127).
        (Mode::Append, true) => Ok(LoadMode::Append),
        // The task file's check refuses a cursor in replace mode.
        (Mode::Replace, _) => Ok(LoadMode::Replace),
        // Without a cursor an append reads the whole table, so every run,
        // and every cleared plan of a run, would add every row again: that
        // breaks "every row once" (ADR 0127).
        (Mode::Append, false) => Err(RunError::Unsupported(
            "mode append needs cursor_column: without it every run would add the whole table again; \
             set cursor_column, or use mode replace"
                .into(),
        )),
        // Upsert by `key`; the plan refuses a sink that cannot merge in
        // one transaction (ADR 0127 amendment of 2026-12-31, item 1).
        (Mode::Merge, _) => Ok(LoadMode::Merge),
    }
}

/// What a plan asks of a sink beyond the core contract before any data
/// task writes, and what a data task asks before it writes. A Parquet sink
/// that publishes through a catalog creates the catalog table there,
/// before any data task writes under its location, and proves its commit
/// path before a row is read; every Parquet sink fixes the field ids of
/// the generation at plan, and its data tasks write under them. A
/// warehouse sink has nothing to prepare or pin.
trait PlanSink: Sink + Sized {
    /// Prepares the table for the stream's `written` schema and answers
    /// with the table schema the data tasks pin, when the sink fixes one.
    fn prepare(
        &self,
        _written: &arrow_schema::SchemaRef,
        _cursor_to: Option<&Cursor>,
    ) -> impl std::future::Future<Output = Result<Option<String>, RunError>> + Send {
        std::future::ready(Ok(None))
    }

    /// The sink a data task writes with under the table schema its plan
    /// fixed, or none when the sink fixes none and writes as it is.
    fn pinned(&self, _table_schema: Option<&str>) -> Result<Option<Self>, RunError> {
        Ok(None)
    }

    /// Warns about a sink setting that is allowed but may be a mistake.
    fn warn_plan(&self, _log: &mut Log<'_>) {}
}

impl PlanSink for ParquetSink {
    async fn prepare(
        &self,
        written: &arrow_schema::SchemaRef,
        cursor_to: Option<&Cursor>,
    ) -> Result<Option<String>, RunError> {
        // A cursor the sink cannot keep fails here, before any data task.
        self.check_cursor(cursor_to)?;
        self.ensure_table(written).await?;
        self.check_catalog().await?;
        Ok(Some(self.table_schema(written).await?))
    }

    fn pinned(&self, table_schema: Option<&str>) -> Result<Option<Self>, RunError> {
        Ok(Some(self.clone().with_table_schema(table_schema)?))
    }

    fn warn_plan(&self, log: &mut Log<'_>) {
        if let Some((set, default)) = self.unreferenced_age_raised() {
            let _ = log.warn(
                "unreferenced_days is above the catalog's default",
                &[
                    ("days", json!(set.as_secs() / 86_400)),
                    ("default_days", json!(default.as_secs() / 86_400)),
                    (
                        "why",
                        json!(
                            "the commit publishes files up to half this age; if the table \
                             removes unreferenced files sooner, a late commit names removed files"
                        ),
                    ),
                ],
            );
        }
    }
}

impl<W: dexaflow_sink_bigquery::Warehouse> PlanSink for dexaflow_sink_bigquery::BigQuerySink<W> {}

impl PlanSink for dexaflow_sink_postgres::PostgresSink {}

/// The sink of `spec` on its connection's store. A file system connection
/// roots the sink at its `path` extra (or its host) joined with the
/// stream's `sink.path`.
///
/// A sink that names a catalog publishes through it: the catalog becomes the
/// table's only pointer (ADR 0127, amendment of 2026-12-30).
fn parquet_sink(inv: &Invocation, options: WriterOptions) -> Result<ParquetSink, RunError> {
    let spec = &inv.stream;
    let sink = store_sink(spec, inv.sink_connection(), options)?;
    match (&spec.sink.catalog, inv.catalog_connection()) {
        (Some(c), Some(conn)) => {
            // The keys a catalog vends go only to the endpoint it vends
            // them for, in the same answer.
            let id = c.conn_id.clone();
            let check = move |url: &str| {
                super::endpoint::check(&id, "s3.endpoint", url, Credentials::Vended)
                    .map_err(|e| Error::Invalid(e.to_string()))
            };
            Ok(sink
                .with_catalog(super::catalog::config(c, conn)?)?
                .with_endpoint_check(Arc::new(check)))
        }
        (Some(c), None) => Err(RunError::Contract(format!(
            "connection {} of the sink catalog was not delivered",
            c.conn_id
        ))),
        (None, _) => Ok(sink),
    }
}

/// The sink on the store of `conn`, with its retention.
fn store_sink(
    spec: &StreamSpec,
    conn: &Connection,
    options: WriterOptions,
) -> Result<ParquetSink, RunError> {
    let opened = super::store::open(spec, conn)?;
    let sink = ParquetSink::new(opened.store, opened.root, &opened.location, options);
    match retention(conn)
        .map_err(|e| RunError::Contract(format!("connection {}: {e}", spec.sink.conn_id)))?
    {
        Some(retention) => sink.with_retention(retention).map_err(|e| {
            RunError::Contract(format!(
                "connection {}: {RETENTION_EXTRA}: {e}",
                spec.sink.conn_id
            ))
        }),
        None => Ok(sink),
    }
}

/// The extra of a sink connection that sets how long the sink keeps what
/// no snapshot names any more, in whole hours.
pub(super) const RETENTION_EXTRA: &str = "retention_hours";

/// The retention the sink connection asks for: `retention_hours`, a whole
/// number of hours as a number or a string. `None` keeps the sink's
/// default.
pub(super) fn retention(conn: &Connection) -> Result<Option<Duration>, String> {
    let hours = match conn.extras.get(RETENTION_EXTRA) {
        None | Some(serde_json::Value::Null) => return Ok(None),
        Some(serde_json::Value::Number(n)) => n.as_u64(),
        Some(serde_json::Value::String(s)) => s.trim().parse::<u64>().ok(),
        Some(_) => None,
    };
    // The value is not echoed: an extra can hold anything.
    let hours = hours.filter(|h| *h <= MAX_RETENTION_HOURS).ok_or_else(|| {
        format!("{RETENTION_EXTRA} must be a whole number of hours, at most {MAX_RETENTION_HOURS}")
    })?;
    Ok(Some(Duration::from_hours(hours)))
}

/// Ten years: a larger retention is a typo, and it keeps the arithmetic on
/// store timestamps far from an overflow.
const MAX_RETENTION_HOURS: u64 = 87_600;

/// Runs the sink's retention sweep when it is due (ADR 0127 item 9), after
/// a publish. The commit task is the only place the product runs it: it is
/// what makes a table grow, and it holds the sink's credentials. A sweep
/// that fails is logged and does not fail the task, whose rows are
/// published: the next commit past the interval tries again.
async fn sweep<S: Sink>(sink: &S, log: &mut Log<'_>, cx: &Context) {
    let swept = traced(cx, "sink.sweep", SpanKind::Client, Vec::new(), async {
        let deleted = sink.maintain().await?;
        if let Some(n) = deleted {
            cx.span()
                .set_attribute(KeyValue::new("dexaflow.sweep.deleted", count(n)));
        }
        Ok::<_, Error>(deleted)
    })
    .await;
    let _ = match swept {
        Ok(None) => Ok(()),
        Ok(Some(deleted)) => log.info("sink swept", &[("deleted", json!(deleted))]),
        Err(e) => log.line(
            "WARN",
            "sink sweep failed; the next commit past the interval tries again",
            &[("error", json!(e.to_string()))],
        ),
    };
}

/// The fields of `schema` that `sink` cannot write, by name.
fn unwritable_fields(sink: &impl Sink, schema: &arrow_schema::Schema) -> Vec<String> {
    schema
        .fields()
        .iter()
        .filter(|f| {
            sink.check_writable(&arrow_schema::Schema::new(vec![std::sync::Arc::clone(f)]))
                .is_err()
        })
        .map(|f| f.name().clone())
        .collect()
}

/// The published table's column names for the stream's schema policy.
/// With a transform the SELECT list decides the columns, so the source's
/// own are not compared; the sink still checks the result.
async fn published_columns<S: Sink>(
    spec: &StreamSpec,
    sink: &S,
) -> Result<Option<Vec<String>>, RunError> {
    Ok(match &spec.transform {
        Some(_) => None,
        None => sink.published_columns().await?,
    })
}

/// The published columns the source compares its own with: the rescue
/// column is the stream's, not the source's, so it is left out. A stream
/// keeps its rescue setting for the life of its table: turning it on adds
/// a column, turning it off drops one, and either fails the plan.
fn with_rescue(
    spec: &StreamSpec,
    published: Option<Vec<String>>,
    fold: NameFold,
) -> Result<Option<Vec<String>>, Error> {
    let Some(mut columns) = published else {
        return Ok(None);
    };
    let rescue = matches!(spec.on_bad_value, Some(OnBadValue::Rescue));
    let stored = fold.apply(RESCUED_DATA);
    match (rescue, columns.iter().any(|c| *c == stored)) {
        (true, false) => Err(Error::SchemaMismatch(format!(
            "on_bad_value: rescue adds the column {RESCUED_DATA}, which the table published at \
             this sink path does not have; write the stream to a new sink path to rescue values"
        ))),
        (false, true) => Err(Error::SchemaMismatch(format!(
            "the table published at this sink path has the column {RESCUED_DATA}, written with \
             on_bad_value: rescue; keep on_bad_value: rescue, or write the stream to a new sink path"
        ))),
        _ => {
            columns.retain(|c| *c != stored);
            Ok(Some(columns))
        }
    }
}

/// Fails the plan, before any data task reads a row, unless the stream's
/// output (the transform's schema, or the read's without one) can be
/// produced, the sink can write each of its columns, and the published
/// table can take it.
async fn check_output<S: Sink>(
    spec: &StreamSpec,
    source: arrow_schema::SchemaRef,
    sink: &S,
) -> Result<arrow_schema::SchemaRef, RunError> {
    let output = match &spec.transform {
        Some(t) => Transform::plan(&t.sql, source)
            .map_err(RunError::Contract)?
            .schema(),
        None => source,
    };
    sink.check_writable(&output)
        .map_err(|e| RunError::Contract(e.to_string()))?;
    // The source applied the policy to its own columns; a transform's
    // SELECT list can still name a column the table lacks, and only
    // add_columns lets one in.
    if spec.transform.is_some()
        && spec.on_schema_change() != SchemaChange::AddColumns
        && let Some(published) = sink.published_columns().await?
    {
        let new: Vec<&str> = output
            .fields()
            .iter()
            .map(|f| f.name().as_str())
            .filter(|n| !published.iter().any(|p| p == n))
            .collect();
        if !new.is_empty() {
            return Err(Error::SchemaMismatch(format!(
                "the transform writes columns the table lacks (new: {}); \
                 set on_schema_change: add_columns to add them",
                new.join(", ")
            ))
            .into());
        }
    }
    sink.accepts(&output).await.map_err(|e| match e {
        Error::SchemaMismatch(m) => Error::SchemaMismatch(format!(
            "{m}; a dropped, retyped or newly nullable column needs a new sink path"
        )),
        e => e,
    })?;
    Ok(output)
}

/// The source's plan of the stream from the cursor `from`. A source column
/// the sink cannot hold is read as the source's own text too, unless the
/// stream is strict (ADR 0128 item 6, amendment of 2026-12-30): the plan
/// asks again with those columns cast to text, and the sink check after it
/// refuses them by name in the strict mode.
async fn plan_source<C: Connector, S: Sink>(
    inv: &Invocation,
    source: &C,
    sink: &S,
    from: Option<Cursor>,
    published: Option<Vec<String>>,
    cx: &Context,
) -> Result<C::Plan, Error> {
    let spec = &inv.stream;
    let conn = inv.source_connection();
    let mut request = C::request(spec, conn, from.as_ref(), published, sink.name_fold()).map_err(
        |e| match e {
            RunError::Failed(e) => e,
            other => Error::Invalid(other.to_string()),
        },
    )?;
    let planned = traced(
        cx,
        "source.plan",
        SpanKind::Client,
        C::client_attributes(conn, "plan"),
        source.plan(&request),
    )
    .await
    .map_err(C::plan_error)?;
    let to_text = match spec.unknown_types() {
        UnknownTypes::Text => unwritable_fields(sink, &planned.arrow_schema()),
        UnknownTypes::Fail => Vec::new(),
    };
    if to_text.is_empty() || !C::read_as_text(&mut request, to_text) {
        return Ok(planned);
    }
    traced(
        cx,
        "source.plan",
        SpanKind::Client,
        C::client_attributes(conn, "plan"),
        source.plan(&request),
    )
    .await
    .map_err(C::plan_error)
}

/// The columns `planned` reads as text, as `name (source type)`, said once,
/// loudly: an unconstrained numeric, common in Postgres, lands as text
/// rather than as a number. One warning line and a span attribute.
fn say_text_columns(planned: &impl Planned, log: &mut Log<'_>, cx: &Context) -> Vec<String> {
    let text_columns = planned.text_columns();
    if !text_columns.is_empty() {
        cx.span().set_attribute(KeyValue::new(
            "dexaflow.text_columns",
            text_columns.join(", "),
        ));
        let _ = log.warn(
            "columns read as text",
            &[
                ("columns", json!(text_columns)),
                (
                    "why",
                    json!(
                        "the source or the sink has no type for them; cast them in a view, \
                         or set unknown_types: fail to refuse them"
                    ),
                ),
            ],
        );
    }
    text_columns
}

async fn plan<C: Connector, S: PlanSink>(
    inv: &Invocation,
    source: &C,
    sink: &S,
    stream: StreamRef,
    mode: LoadMode,
    log: &mut Log<'_>,
    cx: &Context,
) -> Result<Finished, RunError> {
    let spec = &inv.stream;
    let generation = Generation {
        run_id: inv.task.run_id.clone(),
        plan_try: inv.task.try_number,
        plan_epoch: inv.task.attempt_epoch,
    };
    let task = PlanTask {
        stream,
        generation,
        mode,
        cursor_column: spec.cursor_column.clone(),
        unique_key: merge_key(spec, mode),
    };
    // A request the source cannot make fails before the sink is read.
    C::request(spec, inv.source_connection(), None, None, sink.name_fold())?;
    // A store that would let two commits both publish fails the plan
    // before any read (issue #3156).
    sink.check_publish(&task.generation).await?;
    // The sink's head is the truth every plan starts from (ADR 0127 item
    // 8): the driver reads it and plans past its cursor. Dexaflow keeps no
    // copy of the cursor yet, so there is none to repair.
    let published = with_rescue(spec, published_columns(spec, sink).await?, sink.name_fold())?;
    let generated = run_plan_task(sink, &NoCopy, &task, |from| {
        plan_source(inv, source, sink, from, published, cx)
    })
    .await?;
    let planned = &generated.plan;
    let written = check_output(spec, planned.arrow_schema(), sink).await?;
    // A catalog table is created here, before any data task writes under
    // its location, and its commit path is proven before a row is read;
    // the plan fixes the field ids every data task writes.
    let table_schema = sink.prepare(&written, generated.cursor_to.as_ref()).await?;
    sink.warn_plan(log);
    let text_columns = say_text_columns(planned, log, cx);
    let estimate = planned.estimate();
    let assignment = assign_splits(spec, planned)?;
    cx.span().set_attribute(KeyValue::new(
        "dexaflow.splits",
        count(planned.splits().len() as u64),
    ));
    cx.span().set_attribute(KeyValue::new(
        "dexaflow.incremental",
        generated.incremental(),
    ));
    cx.span()
        .set_attribute(KeyValue::new("dexaflow.publish", generated.publish));
    let _ = log.info(
        "stream planned",
        &[
            ("splits", json!(planned.splits().len())),
            ("connections", json!(planned.connections())),
            ("view", json!(planned.view())),
            ("rows_estimate", json!(estimate.rows)),
            ("bytes_estimate", json!(estimate.bytes)),
            ("split_reason", json!(planned.split_reason())),
            ("incremental", json!(generated.incremental())),
            ("cursor_from", json!(generated.from.as_ref().map(|c| &c.0))),
            (
                "cursor_to",
                json!(generated.cursor_to.as_ref().map(|c| &c.0)),
            ),
            ("publish", json!(generated.publish)),
            ("data_tasks", json!(spec.data_tasks())),
            (
                "reading_data_tasks",
                json!(assignment.expected_markers().count()),
            ),
        ],
    );
    let output = PlanOutput {
        version: VALUE_VERSION,
        stream: spec.name.clone(),
        generation: generated.generation.clone(),
        mode,
        expected: generated.expected(),
        cursor_to: generated.cursor_to.clone(),
        cursor_column: generated.cursor_column.clone(),
        unique_key: generated.unique_key.clone(),
        publish: generated.publish,
        splits: planned.splits().len(),
        assignment: assignment.shares().to_vec(),
        rows_estimate: estimate.rows,
        bytes_estimate: estimate.bytes,
        text_columns: text_columns.clone(),
        table_schema,
        source: serde_json::to_value(planned)
            .map_err(|e| RunError::Failed(Error::Invalid(format!("encoding the plan: {e}"))))?,
    };
    Ok(Finished {
        output: Output::Plan(output),
        counts: Counts::default(),
    })
}

/// Spreads the plan's splits over the stream's data tasks. The splits carry
/// no size, so they count as equal and spread by count; the plan's
/// connection count is the most tasks that read, so their shares of it
/// ([`Assignment::connection_share`]) never add up past what the plan chose.
fn assign_splits(spec: &StreamSpec, planned: &impl SourcePlan) -> Result<Assignment, RunError> {
    let view = match planned.view() {
        dexaflow_engine_core::ViewKind::SessionSnapshot => View::Session,
        dexaflow_engine_core::ViewKind::BoundedWindow => View::BoundedWindow,
        dexaflow_engine_core::ViewKind::Immutable => View::Immutable,
    };
    let sizes = vec![1; planned.splits().len()];
    let limit = u32::try_from(planned.connections().max(1)).unwrap_or(u32::MAX);
    fanout::assign(view, &sizes, spec.data_tasks(), Some(limit))
        .map_err(|e| RunError::Contract(format!("stream {}: {e}", spec.name)))
}

/// The plan's assignment, as its value carries it.
fn assignment_of(up: &Upstream) -> Result<Assignment, RunError> {
    Assignment::from_shares(up.plan.assignment.clone(), up.plan.splits)
        .map_err(|e| RunError::Contract(format!("stream {}: {e}", up.plan.stream)))
}

/// The commit protocol's view of this data task attempt (ADR 0127 item 3).
fn data_task(
    inv: &Invocation,
    up: &Upstream,
    stream: StreamRef,
    schema: arrow_schema::SchemaRef,
) -> Result<DataTask, RunError> {
    Ok(DataTask {
        stream,
        generation: up.plan.generation.clone(),
        attempt: Attempt::new(
            &inv.task.task_id,
            inv.task.try_number,
            inv.task.attempt_epoch,
        )?,
        schema,
    })
}

/// What this data task reads of the plan.
enum Share {
    /// These splits, by plan index, at most `width` at once.
    Read { splits: Vec<usize>, width: usize },
    /// Nothing: the reason it skips.
    Skip(String),
}

/// This data task's share of the plan's splits, and its share of the plan's
/// connection count, from the assignment the plan value carries.
fn data_share(
    inv: &Invocation,
    up: &Upstream,
    planned: &impl SourcePlan,
) -> Result<Share, RunError> {
    let spec = &inv.stream;
    if planned.splits().len() != up.plan.splits {
        return Err(RunError::Contract(format!(
            "stream {}: the plan value names {} splits but its source plan has {}",
            spec.name,
            up.plan.splits,
            planned.splits().len()
        )));
    }
    let assignment = assignment_of(up)?;
    if assignment.data_tasks() != spec.data_tasks() {
        return Err(RunError::Contract(format!(
            "stream {}: the plan spread its splits over {} data tasks, this task belongs to {}; clear the plan to start a new generation",
            spec.name,
            assignment.data_tasks(),
            spec.data_tasks()
        )));
    }
    let index = spec.index();
    match assignment
        .work(index)
        .map_err(|e| RunError::Contract(format!("stream {}: {e}", spec.name)))?
    {
        Work::Read(splits) => {
            let limit = u32::try_from(planned.connections().max(1)).unwrap_or(u32::MAX);
            let width = usize::try_from(assignment.connection_share(limit))
                .unwrap_or(1)
                .max(1);
            Ok(Share::Read {
                splits: splits.to_vec(),
                width,
            })
        }
        Work::Skip => Ok(Share::Skip(format!(
            "stream {}: data task {index} of {} has no split",
            spec.name,
            assignment.data_tasks()
        ))),
    }
}

fn upstream(inv: &Invocation) -> Result<Upstream, RunError> {
    Upstream::of(&inv.stream.name, &inv.upstream).map_err(|e| RunError::Contract(e.to_string()))
}

/// The stream's transform, planned on the read's schema, and the schema
/// the data task stages: the transform's, or the read's without one.
fn data_transform(
    inv: &Invocation,
    planned: &impl Planned,
) -> Result<(Option<Transform>, arrow_schema::SchemaRef), RunError> {
    let transform = inv
        .stream
        .transform
        .as_ref()
        .map(|t| Transform::plan(&t.sql, planned.arrow_schema()))
        .transpose()
        .map_err(RunError::Contract)?;
    let schema = transform
        .as_ref()
        .map_or_else(|| planned.arrow_schema(), Transform::schema);
    Ok((transform, schema))
}

#[allow(
    clippy::too_many_arguments,
    reason = "the parts of one task invocation and the budget it reads within"
)]
async fn data<C: Connector, S: PlanSink>(
    inv: &Invocation,
    source: &C,
    sink: &S,
    stream: StreamRef,
    budget: &Budget,
    log: &mut Log<'_>,
    stop: impl std::future::Future<Output = ()> + Send,
    cx: &Context,
) -> Result<Ended, RunError> {
    let up = upstream(inv)?;
    let planned: C::Plan = serde_json::from_value(up.plan.source.clone())
        .map_err(|e| RunError::Contract(format!("the plan value does not decode: {e}")))?;
    let index = inv.stream.index();
    if !up.plan.publish {
        return Ok(Ended::Skipped(nothing_past(&up)));
    }
    let (share, width) = match data_share(inv, &up, &planned)? {
        Share::Read { splits, width } => (splits, budget.read_width(width)),
        Share::Skip(reason) => return Ok(Ended::Skipped(reason)),
    };
    let mut fields = budget.fields(width);
    // The allocator setting the budget counts on, as this process got it.
    let allocator = std::env::var(budget::ALLOCATOR_ENV.0).ok();
    fields.push(("malloc_mmap_threshold", json!(allocator)));
    let _ = log.info("memory budget", &fields);
    let (transform, schema) = data_transform(inv, &planned)?;
    let shaping = Arc::new(Shaping::new(transform));
    let task = data_task(inv, &up, stream, schema)?;
    let pinned = sink.pinned(up.plan.table_schema.as_deref())?;
    let sink = pinned.as_ref().unwrap_or(sink);
    let conn = inv.source_connection();
    let session = traced(
        cx,
        "source.open",
        SpanKind::Client,
        C::client_attributes(conn, "open"),
        source.open(&planned),
    )
    .await
    .map_err(|e| RunError::Failed(Error::store(e)))?;
    let stage = telemetry::start(cx, "sink.stage", SpanKind::Internal, Vec::new());
    let marker = {
        let session = &session;
        let stage = &stage;
        let splits = planned.splits();
        let batches = futures::stream::iter(share.iter().map(|&i| (i, &splits[i])))
            // A split's read starts only when the flatten takes it, so at
            // most `width` are open at once: the task's share of the plan's
            // connections. Each read decodes and transforms on a task of
            // its own, and this future is left with the Parquet encode.
            .map(|(i, split)| {
                Box::pin(
                    read_split::<C>(session, split, i, conn, stage, &shaping).try_flatten_stream(),
                )
            })
            .flatten_unordered(width);
        let r = run_data_task(sink, &task, batches, stop, &NoObserver).await;
        telemetry::end(stage, &r, Vec::new());
        r
    };
    // The session is closed whatever the read did, so a snapshot it holds
    // is released before the task exits.
    let cost = session.close().await;
    let marker = marker?;
    let done = sink.read_marker(&marker).await?;
    let (read, rows, bytes) = shaping.counts();
    let rescued = shaping.rescued();
    let values_rescued = say_rescued(&rescued, log, cx);
    let files = done.files.len() as u64;
    let written: u64 = done.files.iter().map(|f| f.bytes).sum();
    let fields = staged_fields(
        [rows, read, files, written, share.len() as u64],
        &marker,
        &cost,
    );
    cx.span()
        .set_attribute(KeyValue::new("dexaflow.rows_read", count(read)));
    cx.span()
        .set_attribute(KeyValue::new("dexaflow.files", count(files)));
    let _ = log.info("stream data staged", &fields);
    Ok(Ended::Finished(Box::new(Finished {
        output: Output::Data(DataOutput {
            version: VALUE_VERSION,
            stream: inv.stream.name.clone(),
            index,
            marker,
            rows,
            files,
            bytes: written,
            rescued,
        }),
        counts: Counts {
            rows_read: read,
            rows_written: rows,
            bytes_read: bytes,
            bytes_written: written,
            values_rescued,
        },
    })))
}

async fn commit<S: Sink>(
    inv: &Invocation,
    sink: &S,
    stream: StreamRef,
    log: &mut Log<'_>,
    cx: &Context,
) -> Result<Ended, RunError> {
    let up = upstream(inv)?;
    if !up.plan.publish {
        return Ok(Ended::Skipped(nothing_past(&up)));
    }
    if up.data.is_empty() {
        return Err(RunError::Contract(format!(
            "no data value of stream {} upstream: the commit task needs one per data task",
            inv.stream.name
        )));
    }
    // Every data task with work must have handed its marker, and none
    // without (ADR 0127 item 4): a missing one would publish without its
    // rows.
    let present: std::collections::BTreeSet<u32> = up.data.iter().map(|(_, d)| d.index).collect();
    if present.len() != up.data.len() {
        return Err(RunError::Contract(format!(
            "stream {}: two data values upstream carry the same data task index",
            inv.stream.name
        )));
    }
    assignment_of(&up)?
        .check_markers(&present)
        .map_err(|e| RunError::Contract(format!("stream {}: {e}", inv.stream.name)))?;
    let markers: Vec<String> = up.data.iter().map(|(_, d)| d.marker.clone()).collect();
    let rows: u64 = up.data.iter().map(|(_, d)| d.rows).sum();
    let plan = CommitPlan {
        stream,
        generation: up.plan.generation.clone(),
        mode: up.plan.mode,
        expected: up.plan.expected.clone(),
        cursor_to: up.plan.cursor_to.clone(),
        cursor_column: up.plan.cursor_column.clone(),
        capture: dexaflow_engine_core::Capture::Cursor,
        unique_key: up.plan.unique_key.clone(),
    };
    let report = traced(
        cx,
        "sink.publish",
        SpanKind::Client,
        vec![KeyValue::new(
            "dexaflow.markers",
            count(markers.len() as u64),
        )],
        run_commit_task(sink, plan, &markers, &AssumeLive, &NoObserver),
    )
    .await?;
    let outcome = match report.outcome {
        CommitOutcome::Applied => "applied",
        CommitOutcome::AlreadyApplied => "already_applied",
    };
    cx.span()
        .set_attribute(KeyValue::new("dexaflow.commit.outcome", outcome));
    // The sink's cost of the publish goes on the span, as attributes only,
    // and on the log line, for a user without tracing.
    let costs = sink.commit_attributes();
    for (name, value) in &costs {
        cx.span().set_attribute(KeyValue::new(*name, count(*value)));
    }
    sweep(sink, log, cx).await;
    let mut fields = vec![
        ("outcome", json!(outcome)),
        ("commit_id", json!(report.commit_id.to_string())),
        ("rows", json!(rows)),
        ("markers", json!(markers.len())),
        ("cleaned", json!(report.cleaned)),
    ];
    fields.extend(
        costs
            .iter()
            .map(|(name, value)| (name.rsplit('.').next().unwrap_or(name), json!(value))),
    );
    let _ = log.info("stream committed", &fields);
    Ok(Ended::Finished(Box::new(Finished {
        output: Output::Commit(CommitOutput {
            version: VALUE_VERSION,
            stream: inv.stream.name.clone(),
            commit_id: report.commit_id.to_string(),
            outcome: outcome.to_owned(),
            rows,
            cleaned: report.cleaned,
        }),
        counts: Counts::default(),
    })))
}

/// Why a data or commit task of a generation with nothing to publish skips.
fn nothing_past(up: &Upstream) -> String {
    format!(
        "stream {}: nothing past the stored cursor; the next run reads from it",
        up.plan.stream
    )
}

/// The fields of the "stream data staged" line: rows written and read,
/// files, bytes written and splits, the marker, and what the source spent.
fn staged_fields<E: std::fmt::Display>(
    [rows, read, files, written, splits]: [u64; 5],
    marker: &str,
    cost: &Result<SourceCost, E>,
) -> Vec<(&'static str, serde_json::Value)> {
    let mut fields = vec![
        ("rows", json!(rows)),
        ("rows_read", json!(read)),
        ("files", json!(files)),
        ("bytes_written", json!(written)),
        ("splits", json!(splits)),
        ("marker", json!(marker)),
    ];
    match cost {
        Ok(c) => {
            fields.push((
                "source_cpu_seconds",
                json!(c.user_seconds + c.system_seconds),
            ));
            fields.push(("source_statements", json!(c.statements)));
        }
        Err(e) => fields.push(("source_cost_error", json!(e.to_string()))),
    }
    fields
}

/// What every split's read does to a batch before the writer takes it: the
/// stream's transform, and the counts of the task. Shared by the read tasks.
struct Shaping {
    transform: Option<Transform>,
    read: std::sync::atomic::AtomicU64,
    kept: std::sync::atomic::AtomicU64,
    bytes: std::sync::atomic::AtomicU64,
    /// Values kept in the rescue column, by source column.
    rescued: std::sync::Mutex<std::collections::BTreeMap<String, u64>>,
}

impl Shaping {
    fn new(transform: Option<Transform>) -> Self {
        Self {
            transform,
            read: 0.into(),
            kept: 0.into(),
            bytes: 0.into(),
            rescued: std::sync::Mutex::default(),
        }
    }

    /// The batch the writer takes for `b`, a batch of the source.
    fn apply(&self, b: RecordBatch) -> Result<RecordBatch, Error> {
        use std::sync::atomic::Ordering::Relaxed;
        self.read.fetch_add(b.num_rows() as u64, Relaxed);
        self.bytes
            .fetch_add(b.get_array_memory_size() as u64, Relaxed);
        count_rescued(&b, &self.rescued);
        let b = match &self.transform {
            Some(t) => t.apply(&b).map_err(Error::Invalid)?,
            None => b,
        };
        self.kept.fetch_add(b.num_rows() as u64, Relaxed);
        Ok(b)
    }

    /// Rows read from the source, rows kept for the sink, and the bytes of
    /// the rows read as Arrow holds them.
    fn counts(&self) -> (u64, u64, u64) {
        use std::sync::atomic::Ordering::Relaxed;
        (
            self.read.load(Relaxed),
            self.kept.load(Relaxed),
            self.bytes.load(Relaxed),
        )
    }

    /// The values each source column sent to the rescue column.
    fn rescued(&self) -> std::collections::BTreeMap<String, u64> {
        self.rescued
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }
}

/// Starts reading split `i` in a client span, a child of `stage`, open from
/// the read's start to its last batch.
async fn read_split<'a, C: Connector>(
    session: &'a C::Session,
    split: &'a <C::Plan as SourcePlan>::Split,
    i: usize,
    conn: &Connection,
    stage: &Context,
    shaping: &Arc<Shaping>,
) -> Result<futures::stream::BoxStream<'a, Result<RecordBatch, Error>>, Error> {
    let mut attrs = C::client_attributes(conn, C::READ_OPERATION);
    attrs.push(KeyValue::new("dexaflow.split", count(i as u64)));
    let span = telemetry::start(stage, "source.read", SpanKind::Client, attrs);
    match session.read(split).await {
        Ok(reader) => {
            let shaping = Arc::clone(shaping);
            let shaped = split_stream(reader, span, C::read_error)
                .map(move |b| b.and_then(|b| shaping.apply(b)));
            Ok(super::offload::on_its_own_task(shaped).boxed())
        }
        Err(e) => {
            telemetry::fail(&span, &e);
            span.span().end();
            Err(C::read_error(e))
        }
    }
}

/// The values rescued in all, said in one warning line and a span
/// attribute when there are any.
fn say_rescued(
    rescued: &std::collections::BTreeMap<String, u64>,
    log: &mut Log<'_>,
    cx: &Context,
) -> u64 {
    let total: u64 = rescued.values().sum();
    if total > 0 {
        cx.span()
            .set_attribute(KeyValue::new("dexaflow.values_rescued", count(total)));
        let _ = log.warn(
            "values rescued",
            &[
                ("values_rescued", json!(total)),
                ("columns", json!(rescued)),
            ],
        );
    }
    total
}

/// Adds the values `b` rescued, by column, to `into`: the keys of each
/// JSON object in its `_rescued_data` column.
fn count_rescued(
    b: &RecordBatch,
    into: &std::sync::Mutex<std::collections::BTreeMap<String, u64>>,
) {
    use arrow_array::Array as _;
    use arrow_array::cast::AsArray as _;
    let Some(column) = b.column_by_name(RESCUED_DATA) else {
        return;
    };
    let Some(texts) = column.as_string_opt::<i32>() else {
        return;
    };
    if texts.null_count() == texts.len() {
        return;
    }
    let mut into = into
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    for text in texts.iter().flatten() {
        if let Ok(serde_json::Value::Object(m)) = serde_json::from_str(text) {
            for k in m.keys() {
                *into.entry(k.clone()).or_default() += 1;
            }
        }
    }
}

/// The batches of one split, as [`Error`]s, with the split's span: the rows
/// it read on success, the error otherwise, ended at the stream's end.
fn split_stream<'a, S, E>(
    reader: S,
    span: Context,
    read_error: fn(E) -> Error,
) -> futures::stream::BoxStream<'a, Result<RecordBatch, Error>>
where
    S: futures::Stream<Item = Result<RecordBatch, E>> + Send + 'a,
    E: std::fmt::Display + telemetry::ErrorClass + Send + 'a,
{
    let rows = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let done = Arc::clone(&rows);
    let at_end = span.clone();
    reader
        .map(move |item| {
            match &item {
                Ok(b) => {
                    rows.fetch_add(b.num_rows() as u64, std::sync::atomic::Ordering::Relaxed);
                }
                Err(e) => telemetry::fail(&span, e),
            }
            item.map_err(read_error)
        })
        .chain(
            futures::stream::once(async move {
                let s = at_end.span();
                let n = count(done.load(std::sync::atomic::Ordering::Relaxed));
                s.set_attribute(KeyValue::new("dexaflow.rows", n));
                s.set_attribute(KeyValue::new("db.response.returned_rows", n));
                s.end();
            })
            .filter_map(|()| async { None }),
        )
        .boxed()
}

#[cfg(test)]
mod tests;
