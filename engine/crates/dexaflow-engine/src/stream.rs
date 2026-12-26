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
//! position, never the text around it.

use std::collections::BTreeMap;
use std::fmt;
use std::io::Write;

use serde::Deserialize;
use serde_json::{Map, Value};

/// Names the task file.
pub const TASK_FILE_ENV: &str = "DEXAFLOW_STREAM_TASK_FILE";

/// Names the connections file.
pub const CONNECTIONS_FILE_ENV: &str = "DEXAFLOW_STREAM_CONNECTIONS_FILE";

/// Names the file a successful run writes its result to; the agent pushes it
/// as the task's return value.
pub const RESULT_FILE_ENV: &str = "DEXAFLOW_STREAM_RESULT_FILE";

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

/// A credential. It is read from the connections file and handed to a
/// connector; it is never displayed, and its `Debug` is redacted.
#[derive(Deserialize, Clone, PartialEq, Eq)]
#[serde(transparent)]
pub struct Secret(String);

impl Secret {
    /// The credential, for the connector that authenticates with it.
    #[must_use]
    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for Secret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Secret(***)")
    }
}

/// One connection's typed fields, as the agent derives them from the
/// connection the task was given.
#[derive(Deserialize, Clone)]
#[serde(deny_unknown_fields)]
pub struct Connection {
    /// The Airflow `conn_type`, which selects the connector.
    pub conn_type: String,
    /// The host, possibly a whole URL.
    #[serde(default)]
    pub host: Option<String>,
    /// The port.
    #[serde(default)]
    pub port: Option<u16>,
    /// The database, schema or path.
    #[serde(default)]
    pub database: Option<String>,
    /// The user or key id.
    #[serde(default)]
    pub user: Option<String>,
    /// The password or secret key.
    #[serde(default)]
    pub secret: Option<Secret>,
    /// The connection's extra, as a JSON object.
    #[serde(default)]
    pub extras: Map<String, Value>,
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
    /// Read the planned columns only.
    IgnoreNew,
}

/// The file format of a file sink.
#[derive(Debug, Deserialize, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Format {
    /// Apache Parquet.
    Parquet,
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
    /// The path under the connection.
    pub path: String,
    /// The format; absent is Parquet.
    #[serde(default)]
    pub format: Option<Format>,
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
        if self.sink.conn_id.is_empty() {
            return Err("sink.conn_id is empty".into());
        }
        if self.sink.path.is_empty() {
            return Err("sink.path is empty".into());
        }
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

impl fmt::Display for Limits {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.max_connections {
            Some(n) => write!(f, "at most {n} connections to the source"),
            None => f.write_str("the connector's default connections to the source"),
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
    /// What the task may take from its connections.
    pub limits: Limits,
    connections: BTreeMap<String, Connection>,
}

impl Invocation {
    /// Reads and checks the contract files named by `env`, a lookup of the
    /// process environment.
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
        let conns: ConnectionsFile = read_json(env, CONNECTIONS_FILE_ENV, "connections file")?;
        // The agent hands over every connection the task declares, so a
        // connector that needs a third one (staging, catalog) reads it by
        // name; the two the stream names must be among them.
        for id in [&task.stream.source.conn_id, &task.stream.sink.conn_id] {
            if !conns.connections.contains_key(id) {
                return Err(ContractError::MissingConnection(id.clone()));
            }
        }
        Ok(Self {
            task: task.task,
            stream: task.stream,
            limits,
            connections: conns.connections,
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
    let path = env(var)
        .filter(|p| !p.is_empty())
        .ok_or(ContractError::MissingVariable(var))?;
    let body = std::fs::read(&path).map_err(|e| ContractError::Unreadable {
        what,
        path: path.clone(),
        kind: e.kind(),
    })?;
    serde_json::from_slice(&body).map_err(|e| ContractError::Malformed {
        what,
        line: e.line(),
        column: e.column(),
    })
}

/// Runs one stream task: reads the contract, says what it runs on `stderr`,
/// and returns the exit code. This build has no connector yet, so a valid
/// stream ends with [`EXIT_UNSUPPORTED`] naming the one it lacks.
///
/// # Errors
///
/// Returns the error of a failed write to `stderr`.
pub fn run(env: &dyn Fn(&str) -> Option<String>, stderr: &mut dyn Write) -> std::io::Result<u8> {
    let inv = match Invocation::load(env) {
        Ok(inv) => inv,
        Err(e) => {
            writeln!(stderr, "stream: {e}")?;
            return Ok(EXIT_CONTRACT);
        }
    };
    writeln!(
        stderr,
        "stream {}: {} task {}, try {}.{}, source {} ({}) to sink {} ({})",
        inv.stream.name,
        inv.stream.role,
        inv.task.task_id,
        inv.task.try_number,
        inv.task.attempt_epoch,
        inv.stream.source.conn_id,
        inv.source_connection().conn_type,
        inv.stream.sink.conn_id,
        inv.sink_connection().conn_type,
    )?;
    writeln!(stderr, "stream {}: {}", inv.stream.name, inv.limits)?;
    writeln!(
        stderr,
        "stream {}: no source connector for conn_type {} in this build",
        inv.stream.name,
        inv.source_connection().conn_type
    )?;
    Ok(EXIT_UNSUPPORTED)
}

#[cfg(test)]
mod tests;
