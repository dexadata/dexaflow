//! The stream mode: the engine's side of the agent's child contract for a
//! `stream` task (ADR 0126 item 3).
//!
//! The agent writes two files and names them in the environment: the task
//! file, with the attempt's identity and the stream spec exactly as
//! `dag.json` holds it, and the connections file, with the typed fields of
//! the connections the task declares (ADR 0129 item 5), which must include
//! the ones the stream names. Both are read
//! whole once at start; they are a few kilobytes, so the cost is one read and
//! one parse each, and nothing here sits on a data path.
//!
//! Nothing in this module shows a credential: `Secret` has no `Display` and a
//! redacted `Debug`, extras show their keys only, and a parse error reports a
//! position, never the text around it. The connections file is removed once
//! it is read, and the process is kept out of core dumps ([`secret`]).

use std::collections::BTreeMap;
use std::fmt;
use std::io::Write;

use crate::EXIT_OK;

use opentelemetry::trace::{SpanKind, TraceContextExt};
use opentelemetry::{Context, KeyValue};
use serde::Deserialize;
use serde_json::{Map, Value};
use zeroize::Zeroizing;

use crate::fanout::MAX_DATA_TASKS;

pub use secret::Secret;

/// Names the task file.
pub const TASK_FILE_ENV: &str = "DEXAFLOW_STREAM_TASK_FILE";

/// Names the connections file.
pub const CONNECTIONS_FILE_ENV: &str = "DEXAFLOW_STREAM_CONNECTIONS_FILE";

/// Names the file a successful run writes its result to; the agent pushes it
/// as the task's return value.
pub const RESULT_FILE_ENV: &str = "DEXAFLOW_STREAM_RESULT_FILE";

/// Names the file a data task the plan left without a split writes its
/// reason to before it exits with [`EXIT_SKIP`]; the agent then reports the
/// attempt skipped (the static fan out of ADR 0126 item 11).
pub const SKIP_FILE_ENV: &str = "DEXAFLOW_STREAM_SKIP_FILE";

/// Names the file the engine writes the reason to when it fails in a way a
/// retry repeats ([`EXIT_CONTRACT`], [`EXIT_UNSUPPORTED`]); the agent then
/// reports the failure as final, so the task's retries are not spent on it.
pub const FINAL_FAILURE_FILE_ENV: &str = "DEXAFLOW_STREAM_FINAL_FAILURE_FILE";

/// The task file shape without limits.
pub const TASK_FILE_VERSION: u32 = 1;

/// The task file shape with a `limits` object. A file that carries limits has
/// this version, so an engine that predates limits refuses it instead of
/// running without the bound; one without limits stays at
/// [`TASK_FILE_VERSION`], so an older agent's file reads as before.
pub const TASK_FILE_VERSION_LIMITS: u32 = 2;

/// The largest connection limit the engine accepts, the same bound the agent
/// checks: past any one task's need, so a typo fails instead of opening
/// thousands of connections.
pub const MAX_CONNECTIONS: u32 = 1024;

/// Exit code of a task or connections file the engine refuses. A retry reads
/// the same files, so it fails the same way.
pub const EXIT_CONTRACT: u8 = 3;

/// Exit code of a stream whose source or sink has no connector in this build.
pub const EXIT_UNSUPPORTED: u8 = 4;

/// Exit code of a stream task that failed while it ran: a connector, the
/// sink's atomic step or a stop. The agent's retries apply.
pub const EXIT_FAILED: u8 = 1;

/// Exit code of a data task that skips itself, with its reason in the skip
/// file. It is the agent's skip code for every task kind; without the file
/// the agent reads it as a failure.
pub const EXIT_SKIP: u8 = 99;

/// One connection's typed fields, as the agent derives them from the
/// connection the task was given. Its text extras are wiped with it.
#[derive(Deserialize)]
#[serde(from = "ConnectionFields")]
pub struct Connection {
    /// The Airflow `conn_type`, which selects the connector.
    pub conn_type: String,
    /// The host, possibly a whole URL.
    pub host: Option<String>,
    /// The port.
    pub port: Option<u16>,
    /// The database, schema or path.
    pub database: Option<String>,
    /// The user or key id.
    pub user: Option<String>,
    /// The password or secret key.
    pub secret: Option<Secret>,
    /// The connection's extra, as a JSON object. A credential among them is
    /// null here and read with [`Connection::secret_extra`].
    pub extras: Zeroizing<secret::Extras>,
    secret_extras: BTreeMap<String, Secret>,
}

/// The fields of a connection as the connections file holds them.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ConnectionFields {
    conn_type: String,
    #[serde(default)]
    host: Option<String>,
    #[serde(default)]
    port: Option<u16>,
    #[serde(default)]
    database: Option<String>,
    #[serde(default)]
    user: Option<String>,
    #[serde(default)]
    secret: Option<Secret>,
    #[serde(default)]
    extras: Map<String, Value>,
}

impl From<ConnectionFields> for Connection {
    fn from(mut f: ConnectionFields) -> Self {
        let secret_extras = secret::lift(&mut f.extras);
        Self {
            conn_type: f.conn_type,
            host: f.host,
            port: f.port,
            database: f.database,
            user: f.user,
            secret: f.secret,
            extras: Zeroizing::new(secret::Extras(f.extras)),
            secret_extras,
        }
    }
}

impl Connection {
    /// The credential the extra `name` holds, as the connection has it.
    #[must_use]
    pub fn secret_extra(&self, name: &str) -> Option<&Secret> {
        self.secret_extras.get(name)
    }
}

impl fmt::Debug for Connection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Connection")
            .field("conn_type", &self.conn_type)
            .field("host", &self.host)
            .field("port", &self.port)
            .field("database", &self.database)
            .field("user", &self.user)
            .field("secret", &self.secret)
            .field("extras", &self.extras.keys().collect::<Vec<_>>())
            .field("secret_extras", &self.secret_extras)
            .finish()
    }
}

/// Who the attempt is: the inputs of the commit protocol's generation and
/// staging paths (ADR 0127 items 2 and 3). Fields a newer agent adds are
/// ignored; they carry identity, not behavior.
#[derive(Debug, Deserialize, Clone, Default)]
pub struct Identity {
    /// The tenant.
    #[serde(default)]
    pub tenant_id: String,
    /// The DAG.
    #[serde(default)]
    pub dag_id: String,
    /// The DAG version the run uses.
    #[serde(default)]
    pub dag_version: String,
    /// The run's internal id.
    #[serde(default)]
    pub run_id: String,
    /// The run's Airflow run id.
    #[serde(default)]
    pub airflow_run_id: String,
    /// The task.
    #[serde(default)]
    pub task_id: String,
    /// The try number.
    #[serde(default)]
    pub try_number: u32,
    /// The attempt epoch of the try (ADR 0051).
    #[serde(default)]
    pub attempt_epoch: u64,
    /// The run's logical date, RFC 3339.
    #[serde(default)]
    pub logical_date: String,
    /// The run's data interval start, RFC 3339.
    #[serde(default)]
    pub data_interval_start: String,
    /// The run's data interval end, RFC 3339.
    #[serde(default)]
    pub data_interval_end: String,
}

/// The part of the commit protocol a task performs (ADR 0127 item 1).
#[derive(Debug, Deserialize, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Role {
    /// Fixes the view, the schema and the splits.
    Plan,
    /// Reads its splits into attempt scoped staging.
    Data,
    /// Publishes the staged files in the sink's atomic step.
    Commit,
}

impl Role {
    /// The name of the task's span: `engine.<role>`.
    #[must_use]
    pub const fn span_name(self) -> &'static str {
        match self {
            Self::Plan => "engine.plan",
            Self::Data => "engine.data",
            Self::Commit => "engine.commit",
        }
    }
}

impl fmt::Display for Role {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Plan => "plan",
            Self::Data => "data",
            Self::Commit => "commit",
        })
    }
}

/// How rows land in the sink (ADR 0127 item 11).
#[derive(Debug, Deserialize, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Mode {
    /// Swap the previous generation's data for the new one.
    Replace,
    /// Add the rows of each window.
    Append,
    /// Upsert by key.
    Merge,
}

/// What a new plan does with a changed source schema (ADR 0128 item 7).
#[derive(Debug, Deserialize, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum SchemaChange {
    /// Fail the plan.
    Fail,
    /// Add the new columns to the sink.
    AddColumns,
    /// Read the planned columns only: dbt's `ignore` (ADR 0134), still read
    /// under its earlier name `ignore_new`.
    #[serde(rename = "ignore", alias = "ignore_new")]
    IgnoreNew,
}

/// What a plan does with a column type that has no mapping in the source's
/// or the sink's type table (ADR 0128 item 6, amendment of 2026-12-30).
#[derive(Debug, Deserialize, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum UnknownTypes {
    /// Read the column as the source's own text.
    Text,
    /// Fail the plan, naming the column and a cast.
    Fail,
}

/// What a read does with a value its column cannot hold (ADR 0128 item 6,
/// amendment of 2026-12-30).
#[derive(Debug, Deserialize, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum OnBadValue {
    /// Keep the row; the value's text goes to `_rescued_data`.
    Rescue,
    /// Fail the read, naming the column and the row.
    Fail,
}

/// What the sink writes: files of a format, or a warehouse table loaded
/// from them.
#[derive(Debug, Deserialize, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Format {
    /// Apache Parquet files, published as a table on object storage.
    Parquet,
    /// A BigQuery table (`sink.table`), loaded from Parquet files staged
    /// under `sink.path` in the connection's Cloud Storage bucket.
    Bigquery,
    /// A Postgres table (`sink.table`, `schema.table`) on the connection's
    /// database, copied into stage tables beside it. No `sink.path`.
    Postgres,
}

/// What a stream reads: a table or a query, exactly one.
#[derive(Debug, Deserialize, Clone)]
#[serde(deny_unknown_fields)]
pub struct Source {
    /// The connection.
    pub conn_id: String,
    /// The table.
    #[serde(default)]
    pub table: Option<String>,
    /// The query.
    #[serde(default)]
    pub query: Option<String>,
}

/// Where a stream writes.
#[derive(Debug, Deserialize, Clone)]
#[serde(deny_unknown_fields)]
pub struct Sink {
    /// The connection.
    pub conn_id: String,
    /// The path under the connection; none with format postgres.
    #[serde(default)]
    pub path: String,
    /// The format; absent is Parquet.
    #[serde(default)]
    pub format: Option<Format>,
    /// The table: `dataset.table` or `project.dataset.table` in BigQuery,
    /// `schema.table` in Postgres; only with those formats.
    #[serde(default)]
    pub table: Option<String>,
    /// How the warehouse table is partitioned, as dbt names it.
    #[serde(default)]
    pub partition_by: Option<PartitionBy>,
    /// The warehouse table's clustering columns, as dbt names them.
    #[serde(default)]
    pub cluster_by: Vec<String>,
    /// The Iceberg REST catalog that publishes the table; absent, the
    /// table's own metadata file does (ADR 0127, amendment of 2026-12-30).
    #[serde(default)]
    pub catalog: Option<SinkCatalog>,
}

/// The partitioning of a warehouse table: a date or timestamp column and
/// its unit (dbt's `partition_by`, whose `data_type` the staged schema
/// gives here).
#[derive(Debug, Deserialize, Clone, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct PartitionBy {
    /// The column.
    pub field: String,
    /// The unit; absent is a day.
    #[serde(default)]
    pub granularity: Option<Granularity>,
}

/// The unit of a time partition.
#[derive(Debug, Deserialize, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Granularity {
    /// An hour.
    Hour,
    /// A day.
    Day,
    /// A month.
    Month,
    /// A year.
    Year,
}

/// The catalog table a sink publishes through.
#[derive(Debug, Deserialize, Clone)]
#[serde(deny_unknown_fields)]
pub struct SinkCatalog {
    /// The catalog's connection (`conn_type` `iceberg_rest`).
    pub conn_id: String,
    /// The table's namespace, one level per element.
    pub namespace: Vec<String>,
    /// The table's name.
    pub table: String,
}

impl Sink {
    /// The format, Parquet when absent.
    #[must_use]
    pub fn format(&self) -> Format {
        self.format.unwrap_or(Format::Parquet)
    }

    fn validate(&self) -> Result<(), String> {
        if self.conn_id.is_empty() {
            return Err("sink.conn_id is empty".into());
        }
        match (self.format(), self.path.is_empty()) {
            (Format::Postgres, false) => {
                return Err(
                    "sink.path is not for format postgres; a postgres sink is its table".into(),
                );
            }
            (Format::Parquet | Format::Bigquery, true) => {
                return Err("sink.path is empty".into());
            }
            _ => {}
        }
        if let Some(c) = &self.catalog {
            if self.format() != Format::Parquet {
                return Err("sink.catalog is only for format parquet".into());
            }
            if c.conn_id.is_empty() {
                return Err("sink.catalog.conn_id is empty".into());
            }
            if c.namespace.is_empty() || c.namespace.iter().any(String::is_empty) {
                return Err("sink.catalog.namespace needs one or more non empty levels".into());
            }
            if c.table.is_empty() {
                return Err("sink.catalog.table is empty".into());
            }
        }
        let layout = self.partition_by.is_some() || !self.cluster_by.is_empty();
        if layout && self.format() != Format::Bigquery {
            return Err(
                "sink.partition_by and sink.cluster_by are only for format bigquery".into(),
            );
        }
        if self
            .partition_by
            .as_ref()
            .is_some_and(|p| p.field.is_empty())
            || self.cluster_by.iter().any(String::is_empty)
        {
            return Err("sink.partition_by and sink.cluster_by name no empty column".into());
        }
        if self.cluster_by.len() > dexaflow_sink_bigquery::MAX_CLUSTER_COLUMNS {
            return Err(format!(
                "sink.cluster_by names {} columns; BigQuery clusters by at most {}",
                self.cluster_by.len(),
                dexaflow_sink_bigquery::MAX_CLUSTER_COLUMNS
            ));
        }
        match (self.format(), self.table.as_deref()) {
            (Format::Parquet, None) => Ok(()),
            (Format::Parquet, Some(_)) => Err(
                "sink.table is only for format bigquery or postgres; a parquet sink is its path"
                    .into(),
            ),
            (Format::Postgres, None) => Err("sink.table is required with format postgres".into()),
            (Format::Postgres, Some(t)) => match t.split_once('.') {
                Some((schema, table))
                    if !schema.is_empty() && !table.is_empty() && !table.contains('.') =>
                {
                    Ok(())
                }
                _ => Err(format!("sink.table {t:?} is not schema.table")),
            },
            (Format::Bigquery, None) => Err("sink.table is required with format bigquery".into()),
            (Format::Bigquery, Some(t)) => {
                let parts: Vec<&str> = t.split('.').collect();
                if (2..=3).contains(&parts.len()) && parts.iter().all(|p| !p.is_empty()) {
                    Ok(())
                } else {
                    Err(format!(
                        "sink.table {t:?} is not dataset.table or project.dataset.table"
                    ))
                }
            }
        }
    }
}

/// The SQL applied between source and sink.
#[derive(Debug, Deserialize, Clone)]
#[serde(deny_unknown_fields)]
pub struct Transform {
    /// The resolved SQL text.
    pub sql: String,
}

/// A stream task's spec, the `stream` property of its `dag.json` task. An
/// unknown field is refused: a field this engine does not know may change
/// what a load does, and ignoring it would do the wrong thing quietly.
#[derive(Debug, Deserialize, Clone)]
#[serde(deny_unknown_fields)]
pub struct StreamSpec {
    /// The stream, also its task group.
    pub name: String,
    /// This task's role.
    pub role: Role,
    /// What the stream reads.
    pub source: Source,
    /// The optional transform.
    #[serde(default)]
    pub transform: Option<Transform>,
    /// Where the stream writes.
    pub sink: Sink,
    /// The load mode; absent is replace.
    #[serde(default)]
    pub mode: Option<Mode>,
    /// The merge key.
    #[serde(default)]
    pub key: Vec<String>,
    /// The cursor column of an incremental stream.
    #[serde(default)]
    pub cursor_column: Option<String>,
    /// The safety lag, in seconds.
    #[serde(default)]
    pub safety_lag_seconds: Option<u64>,
    /// The schema change setting; absent is fail.
    #[serde(default)]
    pub on_schema_change: Option<SchemaChange>,
    /// The unknown type setting; absent is text.
    #[serde(default)]
    pub unknown_types: Option<UnknownTypes>,
    /// The bad value setting; absent is the source's default.
    #[serde(default)]
    pub on_bad_value: Option<OnBadValue>,
    /// The stream's data task count (static fan out); absent is one.
    #[serde(default)]
    pub data_tasks: Option<u32>,
    /// Which data task this is; absent is the first. Only a data task has
    /// one.
    #[serde(default)]
    pub index: Option<u32>,
}

impl StreamSpec {
    /// The load mode, replace when absent.
    #[must_use]
    pub fn mode(&self) -> Mode {
        self.mode.unwrap_or(Mode::Replace)
    }

    /// The schema change setting, fail when absent.
    #[must_use]
    pub fn on_schema_change(&self) -> SchemaChange {
        self.on_schema_change.unwrap_or(SchemaChange::Fail)
    }

    /// The unknown type setting, text when absent.
    #[must_use]
    pub fn unknown_types(&self) -> UnknownTypes {
        self.unknown_types.unwrap_or(UnknownTypes::Text)
    }

    /// The stream's data task count, one when absent.
    #[must_use]
    pub fn data_tasks(&self) -> u32 {
        self.data_tasks.unwrap_or(1)
    }

    /// This data task's index, 0 when absent.
    #[must_use]
    pub fn index(&self) -> u32 {
        self.index.unwrap_or(0)
    }

    /// Checks what the Go side checks at register, since the engine also runs
    /// a stream on its own.
    fn validate(&self) -> Result<(), String> {
        if self.name.is_empty() {
            return Err("the stream name is empty".into());
        }
        if self.source.conn_id.is_empty() {
            return Err("source.conn_id is empty".into());
        }
        if self.source.table.is_some() == self.source.query.is_some() {
            return Err("the source needs exactly one of table or query".into());
        }
        self.sink.validate()?;
        if self.transform.as_ref().is_some_and(|t| t.sql.is_empty()) {
            return Err("transform.sql is empty".into());
        }
        let merge = self.mode() == Mode::Merge;
        if merge == self.key.is_empty() || self.key.iter().any(String::is_empty) {
            return Err(
                "key is required with mode merge, only with it, and has no empty column".into(),
            );
        }
        if self.cursor_column.is_some() && self.mode() == Mode::Replace {
            return Err("cursor_column needs mode append or merge".into());
        }
        if self.safety_lag_seconds.is_some() && self.cursor_column.is_none() {
            return Err("safety_lag_seconds needs cursor_column".into());
        }
        self.validate_fan_out()
    }

    fn validate_fan_out(&self) -> Result<(), String> {
        let n = self.data_tasks();
        if n == 0 || n > MAX_DATA_TASKS {
            return Err(format!(
                "data_tasks {n} is not between 1 and {MAX_DATA_TASKS}"
            ));
        }
        if self.index.is_some() && self.role != Role::Data {
            return Err(format!(
                "a {} task has index {}; only a data task has an index",
                self.role,
                self.index()
            ));
        }
        if self.index() >= n {
            return Err(format!(
                "data task index {} is outside a stream of {n} data tasks",
                self.index()
            ));
        }
        Ok(())
    }
}

/// What the operator lets one task take, where no pool does it for the task
/// (the Local edition). Absent from the task file, every field is `None` and
/// the connector keeps its default.
///
/// Unlike [`Identity`], an unknown field is refused: a limit is behavior, and
/// an engine that does not know one must not run as if it were not set.
#[derive(Debug, Deserialize, Clone, Copy, Default, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Limits {
    /// The most connections the task opens to its source at once, the holder
    /// of a snapshot and its readers together (ADR 0128 item 2).
    #[serde(default)]
    pub max_connections: Option<u32>,
}

impl Limits {
    fn validate(self) -> Result<(), String> {
        match self.max_connections {
            Some(n) if n == 0 || n > MAX_CONNECTIONS => Err(format!(
                "limits.max_connections is {n}; it must be from 1 to {MAX_CONNECTIONS}"
            )),
            _ => Ok(()),
        }
    }
}

/// The task file. Unknown top level fields are ignored, as in [`Identity`]:
/// a newer agent may add descriptive fields. Anything that changes behavior
/// comes with a new version instead, as `limits` did, because an engine that
/// ignored it would run without it.
#[derive(Deserialize)]
struct TaskFile {
    version: u32,
    #[serde(default)]
    task: Identity,
    stream: StreamSpec,
    #[serde(default)]
    limits: Option<Limits>,
    /// The recorded return values of the tasks this one depends on, by
    /// task id: the plan's for a data task, the plan's and the data tasks'
    /// for a commit task. An agent that predates the map sends none.
    #[serde(default)]
    upstream: BTreeMap<String, Value>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ConnectionsFile {
    connections: BTreeMap<String, Connection>,
}

/// Why the engine refuses its contract files. No variant carries a file's
/// content.
#[derive(Debug, PartialEq, Eq)]
pub enum ContractError {
    /// A variable of the contract is unset or empty.
    MissingVariable(&'static str),
    /// A contract file cannot be read.
    Unreadable {
        /// Which file.
        what: &'static str,
        /// Its path.
        path: String,
        /// The read error's kind.
        kind: std::io::ErrorKind,
    },
    /// A contract file does not parse.
    Malformed {
        /// Which file.
        what: &'static str,
        /// Where it stopped, as serde reports it, without the text there.
        line: usize,
        /// The column.
        column: usize,
    },
    /// The task file has a version this engine does not read.
    Version(u32),
    /// The stream spec breaks a rule.
    Invalid(String),
    /// A limit is out of its range.
    Limits(String),
    /// The connections file lacks a connection the stream names.
    MissingConnection(String),
}

impl fmt::Display for ContractError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MissingVariable(name) => write!(f, "{name} is not set"),
            Self::Unreadable { what, path, kind } => {
                write!(f, "cannot read the {what} {path}: {kind}")
            }
            Self::Malformed { what, line, column } => {
                write!(f, "the {what} is not valid at line {line} column {column}")
            }
            Self::Version(v) => write!(
                f,
                "the task file has version {v}; this engine reads version {TASK_FILE_VERSION} \
                 without limits and {TASK_FILE_VERSION_LIMITS} with them"
            ),
            Self::Invalid(why) => write!(f, "the task file's stream is invalid: {why}"),
            Self::Limits(why) => write!(f, "the task file's limits are invalid: {why}"),
            Self::MissingConnection(id) => write!(
                f,
                "the connections file has no connection {id:?}, which the stream names; declare it under the task's connections"
            ),
        }
    }
}

impl std::error::Error for ContractError {}

/// One stream task as the agent hands it over.
#[derive(Debug)]
pub struct Invocation {
    /// The attempt.
    pub task: Identity,
    /// The stream spec.
    pub stream: StreamSpec,
    /// The return values of the tasks this one depends on, by task id.
    pub upstream: BTreeMap<String, Value>,
    /// What the task may take from its connections.
    pub limits: Limits,
    connections: BTreeMap<String, Connection>,
    /// Why the connections file is still there, when it could not be removed.
    connections_file_left: Option<std::io::ErrorKind>,
}

impl Invocation {
    /// Reads and checks the contract files named by `env`, a lookup of the
    /// process environment. The connections file is removed once it is read,
    /// whether or not it parses.
    ///
    /// # Errors
    ///
    /// Returns why the files are refused.
    pub fn load(env: &dyn Fn(&str) -> Option<String>) -> Result<Self, ContractError> {
        let task: TaskFile = read_json(env, TASK_FILE_ENV, "task file")?;
        let want = if task.limits.is_some() {
            TASK_FILE_VERSION_LIMITS
        } else {
            TASK_FILE_VERSION
        };
        if task.version != want {
            return Err(ContractError::Version(task.version));
        }
        let limits = task.limits.unwrap_or_default();
        task.stream.validate().map_err(ContractError::Invalid)?;
        limits.validate().map_err(ContractError::Limits)?;
        let (path, body) = read_file(env, CONNECTIONS_FILE_ENV, "connections file")?;
        let connections_file_left = std::fs::remove_file(path).err().map(|e| e.kind());
        let conns: ConnectionsFile = parse_json(&body, "connections file")?;
        drop(body);
        // The agent hands over every connection the task declares, so a
        // connector that needs a third one (staging, catalog) reads it by
        // name; the two the stream names must be among them.
        let catalog = task.stream.sink.catalog.as_ref().map(|c| &c.conn_id);
        for id in [&task.stream.source.conn_id, &task.stream.sink.conn_id]
            .into_iter()
            .chain(catalog)
        {
            if !conns.connections.contains_key(id) {
                return Err(ContractError::MissingConnection(id.clone()));
            }
        }
        Ok(Self {
            task: task.task,
            stream: task.stream,
            upstream: task.upstream,
            limits,
            connections: conns.connections,
            connections_file_left,
        })
    }

    /// The source's connection.
    ///
    /// # Panics
    ///
    /// Never: `load` refuses a connections file without it.
    #[must_use]
    pub fn source_connection(&self) -> &Connection {
        &self.connections[&self.stream.source.conn_id]
    }

    /// The sink's connection.
    ///
    /// # Panics
    ///
    /// Never: `load` refuses a connections file without it.
    #[must_use]
    pub fn sink_connection(&self) -> &Connection {
        &self.connections[&self.stream.sink.conn_id]
    }

    /// The sink catalog's connection, when the sink names a catalog.
    #[must_use]
    pub fn catalog_connection(&self) -> Option<&Connection> {
        let id = &self.stream.sink.catalog.as_ref()?.conn_id;
        self.connections.get(id)
    }

    /// A connection the task declares, by id.
    #[must_use]
    pub fn connection(&self, id: &str) -> Option<&Connection> {
        self.connections.get(id)
    }
}

fn read_json<T: for<'de> Deserialize<'de>>(
    env: &dyn Fn(&str) -> Option<String>,
    var: &'static str,
    what: &'static str,
) -> Result<T, ContractError> {
    parse_json(&read_file(env, var, what)?.1, what)
}

/// The path `var` names and the file's content, wiped when it is dropped.
fn read_file(
    env: &dyn Fn(&str) -> Option<String>,
    var: &'static str,
    what: &'static str,
) -> Result<(String, Zeroizing<Vec<u8>>), ContractError> {
    let path = env(var)
        .filter(|p| !p.is_empty())
        .ok_or(ContractError::MissingVariable(var))?;
    match std::fs::read(&path) {
        Ok(body) => Ok((path, Zeroizing::new(body))),
        Err(e) => Err(ContractError::Unreadable {
            what,
            path,
            kind: e.kind(),
        }),
    }
}

fn parse_json<T: for<'de> Deserialize<'de>>(
    body: &[u8],
    what: &'static str,
) -> Result<T, ContractError> {
    serde_json::from_slice(body).map_err(|e| ContractError::Malformed {
        what,
        line: e.line(),
        column: e.column(),
    })
}

const UNPROTECTED: &str = "the task's memory is not protected from core dumps and other processes";
const FILE_LEFT: &str = "the connections file could not be removed";

/// Runs one stream task: reads the contract, runs the task's role on its
/// connectors (see [`etl`]), writes the return value to the result file and
/// the counts to the metrics file, and returns the exit code. Every line on
/// `stderr` is a JSON object with the attempt's keys.
///
/// # Errors
///
/// Returns the error of a failed write to `stderr`.
pub fn run(env: &dyn Fn(&str) -> Option<String>, stderr: &mut dyn Write) -> std::io::Result<u8> {
    // Before the credentials are in memory.
    let hardened = secret::harden();
    let inv = match Invocation::load(env) {
        Ok(inv) => inv,
        Err(e) => {
            writeln!(stderr, "stream: {e}")?;
            if let Err(e) = hardened {
                writeln!(stderr, "stream: {UNPROTECTED}: {e}")?;
            }
            // A refusal can come before the file was read.
            let left = env(CONNECTIONS_FILE_ENV).and_then(|p| std::fs::remove_file(p).err());
            if let Some(e) = left.filter(|e| e.kind() != std::io::ErrorKind::NotFound) {
                writeln!(stderr, "stream: {FILE_LEFT}: {}", e.kind())?;
            }
            if let Err(why) = final_failure(env, &e.to_string()) {
                writeln!(stderr, "stream: {why}")?;
            }
            return Ok(EXIT_CONTRACT);
        }
    };
    let mut log = report::Log::new(stderr, &inv.task, &inv.stream.name, inv.stream.role);
    log.info(
        "stream task started",
        &[
            (
                "source_conn_id",
                Value::from(inv.stream.source.conn_id.clone()),
            ),
            (
                "source_conn_type",
                Value::from(inv.source_connection().conn_type.clone()),
            ),
            ("sink_conn_id", Value::from(inv.stream.sink.conn_id.clone())),
            (
                "sink_conn_type",
                Value::from(inv.sink_connection().conn_type.clone()),
            ),
            ("attempt_epoch", Value::from(inv.task.attempt_epoch)),
            ("max_connections", Value::from(inv.limits.max_connections)),
        ],
    )?;
    if let Err(e) = hardened {
        log.line(
            "WARN",
            UNPROTECTED,
            &[("error", Value::from(e.to_string()))],
        )?;
    }
    if let Some(kind) = inv.connections_file_left {
        log.line(
            "WARN",
            FILE_LEFT,
            &[("error", Value::from(kind.to_string()))],
        )?;
    }
    let telemetry = match crate::telemetry::Telemetry::init(env) {
        Ok(t) => t,
        Err(e) => {
            log.line(
                "WARN",
                "tracing is off for this task",
                &[("error", Value::from(e))],
            )?;
            crate::telemetry::Telemetry::off()
        }
    };
    let cx = crate::telemetry::start(
        &crate::telemetry::parent(env),
        inv.stream.role.span_name(),
        SpanKind::Internal,
        span_attributes(&inv),
    );
    let code = execute(env, &inv, &mut log, &cx);
    if let Ok(code) = &code {
        cx.span()
            .set_attribute(KeyValue::new("process.exit.code", i64::from(*code)));
    }
    cx.span().end();
    drop(cx);
    telemetry.shutdown();
    code
}

/// The attributes of the task's span: the attempt keys under `dexaflow.*`.
fn span_attributes(inv: &Invocation) -> Vec<KeyValue> {
    vec![
        KeyValue::new("dexaflow.tenant_id", inv.task.tenant_id.clone()),
        KeyValue::new("dexaflow.dag_id", inv.task.dag_id.clone()),
        KeyValue::new("dexaflow.run_id", inv.task.run_id.clone()),
        KeyValue::new("dexaflow.task_id", inv.task.task_id.clone()),
        KeyValue::new("dexaflow.try_number", i64::from(inv.task.try_number)),
        KeyValue::new(
            "dexaflow.attempt_epoch",
            i64::try_from(inv.task.attempt_epoch).unwrap_or(i64::MAX),
        ),
        KeyValue::new("dexaflow.stream", inv.stream.name.clone()),
        KeyValue::new("dexaflow.stream.role", inv.stream.role.to_string()),
    ]
}

/// Runs the task under `cx` and returns its exit code.
fn execute(
    env: &dyn Fn(&str) -> Option<String>,
    inv: &Invocation,
    log: &mut report::Log<'_>,
    cx: &Context,
) -> std::io::Result<u8> {
    let fail = |log: &mut report::Log<'_>, msg: String| -> std::io::Result<u8> {
        crate::telemetry::fail_as(cx, "internal".to_owned(), None);
        log.error("stream task failed", &msg)?;
        Ok(EXIT_FAILED)
    };
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(e) => return fail(log, format!("starting the runtime: {e}")),
    };
    let started = std::time::Instant::now();
    let result = runtime.block_on(async {
        // Caught from here on, not from the first time the stop is polled:
        // SIGTERM would otherwise kill a data task that is still opening its
        // source, and a commit task, which never polls the stop, anywhere.
        let term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate());
        let stop = async move {
            match term {
                Ok(mut term) => {
                    term.recv().await;
                }
                Err(_) => std::future::pending::<()>().await,
            }
        };
        Box::pin(etl::run(inv, log, stop, cx)).await
    });
    let seconds = started.elapsed().as_secs_f64();
    match result {
        Ok(etl::Ended::Skipped(reason)) => {
            cx.span()
                .set_attribute(KeyValue::new("dexaflow.skipped", true));
            match skip(env, &reason) {
                Ok(()) => {
                    log.info(
                        "stream task skipped",
                        &[
                            ("reason", Value::from(reason)),
                            ("duration_seconds", Value::from(seconds)),
                        ],
                    )?;
                    Ok(EXIT_SKIP)
                }
                Err(why) => {
                    // The agent named no usable skip file: its contract,
                    // which a retry does not change.
                    crate::telemetry::fail_as(cx, "contract".to_owned(), None);
                    log.error("stream task failed", &why)?;
                    mark_final(env, log, &why)?;
                    Ok(EXIT_CONTRACT)
                }
            }
        }
        Ok(etl::Ended::Finished(done)) => {
            if let Err(e) = report::write_metrics(env, done.counts) {
                log.line(
                    "WARN",
                    "writing the outcome metrics failed",
                    &[("error", Value::from(e.to_string()))],
                )?;
            }
            cx.span().set_attribute(KeyValue::new(
                "dexaflow.rows_written",
                i64::try_from(done.counts.rows_written).unwrap_or(i64::MAX),
            ));
            cx.span().set_attribute(KeyValue::new(
                "dexaflow.bytes_written",
                i64::try_from(done.counts.bytes_written).unwrap_or(i64::MAX),
            ));
            let body = match serde_json::to_string(&done.output) {
                Ok(b) => b,
                Err(e) => return fail(log, format!("encoding the result: {e}")),
            };
            if let Some(path) = env(RESULT_FILE_ENV).filter(|p| !p.is_empty())
                && let Err(e) = std::fs::write(&path, body)
            {
                return fail(log, format!("writing the result file: {e}"));
            }
            log.info(
                "stream task succeeded",
                &[("duration_seconds", Value::from(seconds))],
            )?;
            Ok(EXIT_OK)
        }
        Err(e) => failed(env, log, cx, &e, seconds),
    }
}

/// Reports the failure `e` and returns its exit code. A failure a retry
/// repeats is also marked final.
fn failed(
    env: &dyn Fn(&str) -> Option<String>,
    log: &mut report::Log<'_>,
    cx: &Context,
    e: &etl::RunError,
    seconds: f64,
) -> std::io::Result<u8> {
    let code = match e {
        etl::RunError::Unsupported(_) => EXIT_UNSUPPORTED,
        etl::RunError::Contract(_) => EXIT_CONTRACT,
        etl::RunError::Failed(_) => EXIT_FAILED,
    };
    crate::telemetry::fail(cx, e);
    log.line(
        "ERROR",
        "stream task failed",
        &[
            ("error", Value::from(e.to_string())),
            ("exit_code", Value::from(code)),
            ("duration_seconds", Value::from(seconds)),
        ],
    )?;
    if code != EXIT_FAILED {
        mark_final(env, log, &e.to_string())?;
    }
    Ok(code)
}

pub mod bigquery;
pub mod budget;
pub mod catalog;
pub mod connector;
pub mod endpoint;
pub mod etl;
pub mod offload;
pub mod postgres;
pub mod report;
pub mod secret;
pub mod stop;
pub mod store;
pub mod transform;
pub mod values;

/// Skips this data task: writes `reason` to the skip file, so that its exit
/// with [`EXIT_SKIP`] reads as skipped to the agent. A data task does this
/// when the plan gave it no split ([`crate::fanout::Work::Skip`]).
///
/// # Errors
///
/// Why the skip file could not be written: the task then fails, since exit
/// 99 alone reads as a failure.
pub fn skip(env: &dyn Fn(&str) -> Option<String>, reason: &str) -> Result<(), String> {
    let Some(path) = env(SKIP_FILE_ENV).filter(|p| !p.is_empty()) else {
        return Err(format!("{SKIP_FILE_ENV} is not set; cannot skip: {reason}"));
    };
    std::fs::write(&path, reason).map_err(|e| {
        format!(
            "cannot write the skip file {path}: {}; cannot skip: {reason}",
            e.kind()
        )
    })
}

/// Marks this attempt's failure as final: writes `reason` to the final
/// failure file, so that the agent reports a failure the task's retries do
/// not apply to. Without the variable nothing is written and the failure
/// keeps its retries, as under an agent older than the file.
///
/// # Errors
///
/// Why the file could not be written: the failure then keeps its retries.
pub fn final_failure(env: &dyn Fn(&str) -> Option<String>, reason: &str) -> Result<(), String> {
    let Some(path) = env(FINAL_FAILURE_FILE_ENV).filter(|p| !p.is_empty()) else {
        return Ok(());
    };
    std::fs::write(&path, reason).map_err(|e| {
        format!(
            "cannot write the final failure file {path}: {}; the failure keeps its retries",
            e.kind()
        )
    })
}

/// [`final_failure`], with a failed write logged as a warning: the exit code
/// already says what happened, and the task only loses the early stop.
fn mark_final(
    env: &dyn Fn(&str) -> Option<String>,
    log: &mut report::Log<'_>,
    reason: &str,
) -> std::io::Result<()> {
    if let Err(why) = final_failure(env, reason) {
        log.line(
            "WARN",
            "marking the failure final failed",
            &[("error", Value::from(why))],
        )?;
    }
    Ok(())
}

#[cfg(test)]
mod tests;
