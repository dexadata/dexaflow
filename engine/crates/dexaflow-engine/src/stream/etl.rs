//! The dispatch of a stream task: the connectors its connections name, and
//! the role it plays in the commit protocol (ADR 0127).
//!
//! - The plan task reads the sink's head (the truth, item 8), fixes the
//!   generation from its own attempt (item 2), asks the source for a plan
//!   and returns both.
//! - A data task takes the plan from its upstream values, reads every split
//!   through one source session, at most the plan's connection count at
//!   once, into attempt scoped staging (item 3), and returns its done
//!   marker (item 4).
//! - The commit task takes the plan and the data values and publishes
//!   exactly those markers in the sink's atomic step (items 4 to 9).
//!
//! Every retry of a data or commit task reads the same plan value, so it
//! reads the same rows and publishes under the same commit id.

use std::sync::Arc;

use arrow_array::RecordBatch;
use dexaflow_engine_commit::{AssumeLive, DataTask, run_commit_task, run_data_task};
use dexaflow_engine_core::{
    Attempt, CommitOutcome, CommitPlan, Error, Expected, Generation, LoadMode, NoObserver, Sink,
    Source, SourcePlan, StreamRef,
};
use dexaflow_sink_parquet::{ParquetSink, WriterOptions};
use dexaflow_source_postgres::{
    ConnectionLimits, OnSchemaChange, Plan as PgPlan, PlanRequest, PostgresSession, PostgresSource,
    contract::Mode as PgMode, contract::Split, sql::TableRef,
};
use futures::{StreamExt, TryStreamExt};
use object_store::ObjectStore;
use object_store::path::Path as StorePath;
use opentelemetry::trace::{SpanKind, TraceContextExt};
use opentelemetry::{Context, KeyValue};
use serde_json::json;

use crate::telemetry;

use super::report::{Counts, Log};
use super::values::{CommitOutput, DataOutput, Output, PlanOutput, Upstream, VALUE_VERSION};
use super::{Connection, Invocation, Mode, Role, SchemaChange, StreamSpec};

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

impl From<Error> for RunError {
    fn from(e: Error) -> Self {
        Self::Failed(e)
    }
}

/// The connection types of the Postgres source.
const POSTGRES_TYPES: &[&str] = &["postgres", "postgresql"];

/// The connection types of a sink on a local file system.
const FILE_TYPES: &[&str] = &["fs", "file"];

/// What a finished task reports: its return value and its counts.
pub struct Finished {
    /// The value the agent pushes.
    pub output: Output,
    /// The rows and bytes of the attempt.
    pub counts: Counts,
}

/// Runs one stream task to its end. `stop` completes on SIGTERM.
///
/// # Errors
///
/// Why the task failed.
pub async fn run(
    inv: &Invocation,
    log: &mut Log<'_>,
    stop: impl std::future::Future<Output = ()> + Send,
    cx: &Context,
) -> Result<Finished, RunError> {
    let spec = &inv.stream;
    let mode = load_mode(spec)?;
    let source = postgres_source(spec, inv.source_connection())?;
    let sink = parquet_sink(spec, inv.sink_connection())?;
    let stream = StreamRef::new(&tenant(&inv.task.tenant_id), &inv.task.dag_id, &spec.name)
        .map_err(|e| RunError::Contract(e.to_string()))?;
    match spec.role {
        Role::Plan => plan(inv, &source, &sink, mode, log, cx).await,
        Role::Data => data(inv, &source, &sink, stream, log, stop, cx).await,
        Role::Commit => commit(inv, &sink, stream, log, cx).await,
    }
}

/// The client attributes of a span to the source database, by the stable
/// database and server semantic conventions. No credential.
fn db_attributes(conn: &Connection, operation: &'static str) -> Vec<KeyValue> {
    let mut attrs = vec![
        KeyValue::new("db.system.name", "postgresql"),
        KeyValue::new("db.operation.name", operation),
        KeyValue::new(
            "db.namespace",
            conn.database
                .clone()
                .unwrap_or_else(|| "postgres".to_owned()),
        ),
    ];
    if let Some(host) = &conn.host {
        attrs.push(KeyValue::new("server.address", host.clone()));
    }
    attrs.push(KeyValue::new(
        "server.port",
        i64::from(conn.port.unwrap_or(5432)),
    ));
    attrs
}

/// A count as a span attribute value.
fn count(n: u64) -> i64 {
    i64::try_from(n).unwrap_or(i64::MAX)
}

/// Runs `f` inside the span `name`, a child of `cx`, and ends the span with
/// its result.
async fn traced<T, E: std::fmt::Display>(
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

fn load_mode(spec: &StreamSpec) -> Result<LoadMode, RunError> {
    if spec.transform.is_some() {
        return Err(RunError::Unsupported(
            "transform.sql has no executor in this build; filter and compute columns in a \
             source view for now"
                .into(),
        ));
    }
    if spec.cursor_column.is_some() {
        return Err(RunError::Unsupported(
            "cursor_column (an incremental stream) is not dispatched by this build yet".into(),
        ));
    }
    match spec.mode() {
        Mode::Replace => Ok(LoadMode::Replace),
        Mode::Append => Ok(LoadMode::Append),
        Mode::Merge => Err(RunError::Unsupported(
            "mode merge has no sink in this build".into(),
        )),
    }
}

fn postgres_source(spec: &StreamSpec, conn: &Connection) -> Result<PostgresSource, RunError> {
    if !POSTGRES_TYPES.contains(&conn.conn_type.as_str()) {
        return Err(RunError::Unsupported(format!(
            "no source connector for conn_type {} in this build (supported: {})",
            conn.conn_type,
            POSTGRES_TYPES.join(", ")
        )));
    }
    let config = dexaflow_source_postgres::config(
        conn.host.as_deref(),
        conn.port,
        conn.database.as_deref().unwrap_or("postgres"),
        conn.user.as_deref().unwrap_or("postgres"),
        conn.secret.as_ref().map(super::Secret::expose),
        &conn.extras,
    )
    .map_err(|e| RunError::Contract(format!("connection {}: {e}", spec.source.conn_id)))?;
    let tls = dexaflow_source_postgres::tls(&conn.extras)
        .map_err(|e| RunError::Contract(format!("connection {}: {e}", spec.source.conn_id)))?;
    Ok(PostgresSource::new(config, ConnectionLimits::default()).with_tls(tls))
}

/// The sink of `spec` on its connection's store. A file system connection
/// roots the sink at its `path` extra (or its host) joined with the
/// stream's `sink.path`.
fn parquet_sink(spec: &StreamSpec, conn: &Connection) -> Result<ParquetSink, RunError> {
    if !FILE_TYPES.contains(&conn.conn_type.as_str()) {
        return Err(RunError::Unsupported(format!(
            "no sink connector for conn_type {} in this build (supported: {})",
            conn.conn_type,
            FILE_TYPES.join(", ")
        )));
    }
    let base = conn
        .extras
        .get("path")
        .and_then(serde_json::Value::as_str)
        .map(str::to_owned)
        .or_else(|| conn.host.clone())
        .filter(|p| p.starts_with('/'))
        .ok_or_else(|| {
            RunError::Contract(format!(
                "connection {}: a file sink needs an absolute directory in its path extra",
                spec.sink.conn_id
            ))
        })?;
    let dir = std::path::Path::new(&base).join(spec.sink.path.trim_matches('/'));
    if dir
        .components()
        .any(|c| matches!(c, std::path::Component::ParentDir))
    {
        return Err(RunError::Contract(format!(
            "sink.path {:?} leaves the connection's directory",
            spec.sink.path
        )));
    }
    let location = dir.to_string_lossy().into_owned();
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::local::LocalFileSystem::new());
    // The store is rooted at `/`, so the sink's root is the directory
    // without its leading slash. No canonicalization: the directory need not
    // exist before the first write creates it.
    let root = StorePath::parse(location.trim_start_matches('/'))
        .map_err(|e| RunError::Contract(format!("sink.path {:?}: {e}", spec.sink.path)))?;
    Ok(ParquetSink::new(
        store,
        root,
        &location,
        WriterOptions::default(),
    ))
}

fn table_of(spec: &StreamSpec) -> Result<TableRef, RunError> {
    let Some(table) = spec.source.table.as_deref() else {
        return Err(RunError::Unsupported(
            "source.query is not read by this build; read a view that holds the query".into(),
        ));
    };
    Ok(match table.split_once('.') {
        Some((schema, name)) => TableRef::new(schema, name),
        None => TableRef::new("public", table),
    })
}

fn schema_policy(spec: &StreamSpec) -> OnSchemaChange {
    match spec.on_schema_change() {
        SchemaChange::Fail => OnSchemaChange::Fail,
        SchemaChange::AddColumns => OnSchemaChange::AddColumns,
        SchemaChange::IgnoreNew => OnSchemaChange::IgnoreNew,
    }
}

async fn plan(
    inv: &Invocation,
    source: &PostgresSource,
    sink: &ParquetSink,
    mode: LoadMode,
    log: &mut Log<'_>,
    cx: &Context,
) -> Result<Finished, RunError> {
    let spec = &inv.stream;
    // The sink's head is the truth every plan starts from (ADR 0127 item 8).
    let head = traced(
        cx,
        "sink.read_cursor",
        SpanKind::Client,
        Vec::new(),
        sink.read_cursor(),
    )
    .await?;
    let expected = Expected::Replaces(head.map(|h| h.commit_id));
    let request = PlanRequest {
        table: table_of(spec)?,
        columns: None,
        casts: std::collections::BTreeMap::new(),
        mode: PgMode::FullRefresh,
        on_schema_change: schema_policy(spec),
        previous_schema: None,
        split_key: None,
        query: spec.source.query.clone(),
    };
    let planned = traced(
        cx,
        "source.plan",
        SpanKind::Client,
        db_attributes(inv.source_connection(), "plan"),
        source.plan(&request),
    )
    .await
    .map_err(|e| RunError::Failed(Error::store(e)))?;
    let estimate = planned.estimate();
    cx.span().set_attribute(KeyValue::new(
        "dexaflow.splits",
        count(planned.splits().len() as u64),
    ));
    let _ = log.info(
        "stream planned",
        &[
            ("splits", json!(planned.splits().len())),
            ("connections", json!(planned.connections())),
            ("view", json!(planned.view())),
            ("rows_estimate", json!(estimate.rows)),
            ("bytes_estimate", json!(estimate.bytes)),
            ("split_reason", json!(planned.split_reason)),
        ],
    );
    let generation = Generation {
        run_id: inv.task.run_id.clone(),
        plan_try: inv.task.try_number,
        plan_epoch: inv.task.attempt_epoch,
    };
    let output = PlanOutput {
        version: VALUE_VERSION,
        stream: spec.name.clone(),
        generation,
        mode,
        expected,
        cursor_to: None,
        splits: planned.splits().len(),
        rows_estimate: estimate.rows,
        bytes_estimate: estimate.bytes,
        source: serde_json::to_value(&planned)
            .map_err(|e| RunError::Failed(Error::Invalid(format!("encoding the plan: {e}"))))?,
    };
    Ok(Finished {
        output: Output::Plan(output),
        counts: Counts::default(),
    })
}

fn upstream(inv: &Invocation) -> Result<Upstream, RunError> {
    Upstream::of(&inv.stream.name, &inv.upstream).map_err(|e| RunError::Contract(e.to_string()))
}

async fn data(
    inv: &Invocation,
    source: &PostgresSource,
    sink: &ParquetSink,
    stream: StreamRef,
    log: &mut Log<'_>,
    stop: impl std::future::Future<Output = ()> + Send,
    cx: &Context,
) -> Result<Finished, RunError> {
    let up = upstream(inv)?;
    let planned: PgPlan = serde_json::from_value(up.plan.source.clone())
        .map_err(|e| RunError::Contract(format!("the plan value does not decode: {e}")))?;
    let task = DataTask {
        stream,
        generation: up.plan.generation.clone(),
        attempt: Attempt::new(
            &inv.task.task_id,
            inv.task.try_number,
            inv.task.attempt_epoch,
        )?,
        schema: planned.schema.arrow_schema(),
    };
    let conn = inv.source_connection();
    let session = traced(
        cx,
        "source.open",
        SpanKind::Client,
        db_attributes(conn, "open"),
        source.open(&planned),
    )
    .await
    .map_err(|e| RunError::Failed(Error::store(e)))?;
    let width = planned.connections().max(1);
    let rows = std::sync::atomic::AtomicU64::new(0);
    let bytes = std::sync::atomic::AtomicU64::new(0);
    let stage = telemetry::start(cx, "sink.stage", SpanKind::Internal, Vec::new());
    let marker = {
        let session = &session;
        let stage = &stage;
        let batches = futures::stream::iter(planned.splits().iter().enumerate())
            .map(|(i, split)| read_split(session, split, i, conn, stage))
            .buffer_unordered(width)
            .try_flatten_unordered(width)
            .inspect_ok(|b: &RecordBatch| {
                use std::sync::atomic::Ordering::Relaxed;
                rows.fetch_add(b.num_rows() as u64, Relaxed);
                bytes.fetch_add(b.get_array_memory_size() as u64, Relaxed);
            });
        let r = run_data_task(sink, &task, batches, stop, &NoObserver).await;
        telemetry::end(stage, &r, Vec::new());
        r
    };
    // The session is closed whatever the read did, so a snapshot it holds
    // is released before the task exits.
    let cost = session.close().await;
    let marker = marker?;
    let done = sink.read_marker(&marker).await?;
    let rows = rows.into_inner();
    let files = done.files.len() as u64;
    let written: u64 = done.files.iter().map(|f| f.bytes).sum();
    let mut fields = vec![
        ("rows", json!(rows)),
        ("files", json!(files)),
        ("bytes_written", json!(written)),
        ("splits", json!(planned.splits().len())),
        ("marker", json!(marker)),
    ];
    match &cost {
        Ok(c) => {
            fields.push((
                "source_cpu_seconds",
                json!(c.user_seconds + c.system_seconds),
            ));
            fields.push(("source_statements", json!(c.statements)));
        }
        Err(e) => fields.push(("source_cost_error", json!(e.to_string()))),
    }
    cx.span()
        .set_attribute(KeyValue::new("dexaflow.rows_read", count(rows)));
    cx.span()
        .set_attribute(KeyValue::new("dexaflow.files", count(files)));
    let _ = log.info("stream data staged", &fields);
    Ok(Finished {
        output: Output::Data(DataOutput {
            version: VALUE_VERSION,
            stream: inv.stream.name.clone(),
            marker,
            rows,
            files,
            bytes: written,
        }),
        counts: Counts {
            rows_read: rows,
            rows_written: rows,
            bytes_read: bytes.into_inner(),
            bytes_written: written,
        },
    })
}

async fn commit(
    inv: &Invocation,
    sink: &ParquetSink,
    stream: StreamRef,
    log: &mut Log<'_>,
    cx: &Context,
) -> Result<Finished, RunError> {
    let up = upstream(inv)?;
    if up.data.is_empty() {
        return Err(RunError::Contract(format!(
            "no data value of stream {} upstream: the commit task needs one per data task",
            inv.stream.name
        )));
    }
    let markers: Vec<String> = up.data.iter().map(|(_, d)| d.marker.clone()).collect();
    let rows: u64 = up.data.iter().map(|(_, d)| d.rows).sum();
    let plan = CommitPlan {
        stream,
        generation: up.plan.generation.clone(),
        mode: up.plan.mode,
        expected: up.plan.expected.clone(),
        cursor_to: up.plan.cursor_to.clone(),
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
    let _ = log.info(
        "stream committed",
        &[
            ("outcome", json!(outcome)),
            ("commit_id", json!(report.commit_id.to_string())),
            ("rows", json!(rows)),
            ("markers", json!(markers.len())),
            ("cleaned", json!(report.cleaned)),
        ],
    );
    Ok(Finished {
        output: Output::Commit(CommitOutput {
            version: VALUE_VERSION,
            stream: inv.stream.name.clone(),
            commit_id: report.commit_id.to_string(),
            outcome: outcome.to_owned(),
            rows,
            cleaned: report.cleaned,
        }),
        counts: Counts::default(),
    })
}

/// Starts reading split `i` in a client span, a child of `stage`, open from
/// the COPY's start to its last batch.
async fn read_split<'a>(
    session: &'a PostgresSession,
    split: &'a Split,
    i: usize,
    conn: &Connection,
    stage: &Context,
) -> Result<futures::stream::BoxStream<'a, Result<RecordBatch, Error>>, Error> {
    let mut attrs = db_attributes(conn, "copy");
    attrs.push(KeyValue::new("dexaflow.split", count(i as u64)));
    let span = telemetry::start(stage, "source.read", SpanKind::Client, attrs);
    match session.read(split).await {
        Ok(reader) => Ok(split_stream(reader, span)),
        Err(e) => {
            telemetry::fail(&span, &e);
            span.span().end();
            Err(Error::store(e))
        }
    }
}

/// The batches of one split, as [`Error`]s, with the split's span: the rows
/// it read on success, the error otherwise, ended at the stream's end.
fn split_stream<'a, S, E>(
    reader: S,
    span: Context,
) -> futures::stream::BoxStream<'a, Result<RecordBatch, Error>>
where
    S: futures::Stream<Item = Result<RecordBatch, E>> + Send + 'a,
    E: std::error::Error + Send + Sync + 'static,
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
            item.map_err(Error::store)
        })
        .chain(
            futures::stream::once(async move {
                let s = at_end.span();
                s.set_attribute(KeyValue::new(
                    "dexaflow.rows",
                    count(done.load(std::sync::atomic::Ordering::Relaxed)),
                ));
                s.end();
            })
            .filter_map(|()| async { None }),
        )
        .boxed()
}
