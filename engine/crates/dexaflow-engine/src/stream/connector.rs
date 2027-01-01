//! The source connectors the stream dispatch drives, behind one trait: how
//! a connection becomes a source, how a stream's settings become its plan
//! request, and what the dispatch reads off its plan. Everything else goes
//! through the core contract ([`dexaflow_engine_core::Source`]).

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use arrow_schema::SchemaRef;
use dexaflow_engine_core::{Cursor, Error, NameFold, Source, WorkRegistry};
use dexaflow_source_contract::{ConnectionLimits, CursorValue, Mode, OnSchemaChange};
use dexaflow_source_mysql::MySqlSource;
use dexaflow_source_object_store::{Format, ObjectStoreSource};
use dexaflow_source_postgres::PostgresSource;
use opentelemetry::KeyValue;

use super::budget::Budget;
use super::etl::{DEFAULT_SAFETY_LAG, RunError};
use super::{Connection, Limits, OnBadValue, SchemaChange, StreamSpec, UnknownTypes};

/// What the dispatch reads off a source's plan beside the core contract.
pub trait Planned {
    /// The Arrow schema of every batch a read of the plan produces.
    fn arrow_schema(&self) -> SchemaRef;
    /// Why the plan has the splits it has, for the task log.
    fn split_reason(&self) -> &str;
    /// The columns the plan reads as the source's text, as `name (source
    /// type)` (ADR 0128 item 6, amendment of 2026-12-30).
    fn text_columns(&self) -> Vec<String> {
        Vec::new()
    }
}

/// The source connector's limits under the operator's (the task file's
/// `limits`): its connection count when the operator set one, the
/// connector's defaults otherwise. Every role and every connector reads the
/// same limit, so a plan sizes its reads and the data tasks' shares under it.
#[must_use]
pub fn connection_limits(limits: Limits) -> ConnectionLimits {
    let defaults = ConnectionLimits::default();
    ConnectionLimits {
        max_connections: limits
            .max_connections
            .and_then(|n| usize::try_from(n).ok())
            .unwrap_or(defaults.max_connections),
        ..defaults
    }
}

/// What the task gives every source it builds, so a connector takes what it
/// needs and a new field does not change [`Connector::build`].
pub struct BuildContext<'a> {
    /// The task's memory budget: a source reads in batches of
    /// `budget.batch`.
    pub budget: &'a Budget,
    /// The most connections the source opens, under the operator's limit
    /// ([`connection_limits`]).
    pub connections: ConnectionLimits,
    /// The task's registry of running work: a source that can cancel its
    /// queries registers them there, so a stop cancels them on the server
    /// (ADR 0123). A source that cannot ignores it.
    pub work: &'a Arc<WorkRegistry>,
}

/// A source connector of the stream dispatch.
pub trait Connector:
    Source<Plan: Planned, Error: crate::telemetry::ErrorClass> + Sized + 'static
{
    /// The operation name of a split's read.
    const READ_OPERATION: &'static str;

    /// The client attributes of a span of `operation` to the source, by
    /// the semantic conventions of its kind. No credential.
    fn client_attributes(conn: &Connection, operation: &'static str) -> Vec<KeyValue>;

    /// The source of `conn`, built from what the task gives every source
    /// (see [`BuildContext`]).
    ///
    /// # Errors
    ///
    /// [`RunError::Contract`] when the connection is not usable.
    fn build(spec: &StreamSpec, conn: &Connection, cx: &BuildContext<'_>)
    -> Result<Self, RunError>;

    /// The plan request of a stream, past the sink's cursor `from`, with
    /// the column names of the table the sink has published (`None` with a
    /// transform or before the first publish) for the schema policy, in the
    /// spelling of the sink's `fold`.
    ///
    /// # Errors
    ///
    /// [`RunError::Unsupported`] for a setting the source does not read;
    /// [`Error::Invalid`] (as [`RunError::Failed`]) for a stored cursor that
    /// is not this source's.
    fn request(
        spec: &StreamSpec,
        conn: &Connection,
        from: Option<&Cursor>,
        published: Option<Vec<String>>,
        fold: NameFold,
    ) -> Result<Self::Request, RunError>;

    /// Asks `request` to read `columns` as the source's own text, for types
    /// the sink cannot hold. Returns whether the source can; one that
    /// cannot leaves them to the sink check, which refuses them by name.
    fn read_as_text(_request: &mut Self::Request, _columns: Vec<String>) -> bool {
        false
    }

    /// A plan error as the core's: one a retry repeats (a refused schema
    /// change, an invalid request) is a mismatch or invalid, so the task
    /// exits 3.
    fn plan_error(e: Self::Error) -> Error;

    /// A read error as the core's: a value or a schema the plan cannot take
    /// fails every retry the same way (exit 3); a lost connection or a
    /// server error may pass on a retry.
    fn read_error(e: Self::Error) -> Error;
}

/// The connection types of the Postgres source.
pub const POSTGRES_TYPES: &[&str] = &["postgres", "postgresql"];

/// The connection types of the MySQL source.
pub const MYSQL_TYPES: &[&str] = &["mysql"];

/// The client attributes of a span to a source database, by the stable
/// database and server semantic conventions: `system` is its
/// `db.system.name`, `port` and `database` what a connection that names
/// none reaches.
#[must_use]
pub fn database_attributes(
    conn: &Connection,
    operation: &'static str,
    system: &'static str,
    port: u16,
    database: &str,
) -> Vec<KeyValue> {
    let mut attrs = vec![
        KeyValue::new("db.system.name", system),
        KeyValue::new("db.operation.name", operation),
    ];
    let database = conn.database.as_deref().unwrap_or(database);
    if !database.is_empty() {
        attrs.push(KeyValue::new("db.namespace", database.to_owned()));
    }
    if let Some(host) = &conn.host {
        attrs.push(KeyValue::new("server.address", host.clone()));
    }
    attrs.push(KeyValue::new(
        "server.port",
        i64::from(conn.port.unwrap_or(port)),
    ));
    attrs
}

/// The source's read mode: past the sink's cursor `from` for an
/// incremental stream, everything otherwise.
///
/// # Errors
///
/// [`Error::Invalid`] when the stored cursor is not a cursor value.
pub fn read_mode(spec: &StreamSpec, from: Option<&Cursor>) -> Result<Mode, Error> {
    let Some(cursor) = &spec.cursor_column else {
        return Ok(Mode::FullRefresh);
    };
    let previous_bound = from
        .map(CursorValue::from_cursor)
        .transpose()
        .map_err(Error::Invalid)?;
    Ok(Mode::Incremental {
        cursor: cursor.clone(),
        safety_lag: spec
            .safety_lag_seconds
            .map_or(DEFAULT_SAFETY_LAG, Duration::from_secs),
        previous_bound,
    })
}

/// The source's schema policy for the stream's setting.
#[must_use]
pub fn schema_policy(spec: &StreamSpec) -> OnSchemaChange {
    match spec.on_schema_change() {
        SchemaChange::Fail => OnSchemaChange::Fail,
        SchemaChange::AddColumns => OnSchemaChange::AddColumns,
        SchemaChange::IgnoreNew => OnSchemaChange::IgnoreNew,
    }
}

/// The table a stream reads; a source query is not read by this build.
fn table_name(spec: &StreamSpec) -> Result<&str, RunError> {
    spec.source.table.as_deref().ok_or_else(|| {
        RunError::Unsupported(
            "source.query is not read by this build; read a view that holds the query".into(),
        )
    })
}

/// A schema change a plan refused, as the core's mismatch: a retry reads
/// the same schema. The policy decides a new column, so the message says
/// so; it cannot help two columns one name in the sink.
fn schema_mismatch(
    e: &dyn std::fmt::Display,
    change: &dexaflow_source_contract::SchemaChange,
) -> Error {
    match change {
        dexaflow_source_contract::SchemaChange::FoldCollision { .. } => {
            Error::SchemaMismatch(e.to_string())
        }
        _ => Error::SchemaMismatch(format!(
            "{e}; on_schema_change decides what a new column does"
        )),
    }
}

fn contract(spec: &StreamSpec, e: impl std::fmt::Display) -> RunError {
    RunError::Contract(format!("connection {}: {e}", spec.source.conn_id))
}

impl Planned for dexaflow_source_postgres::Plan {
    fn arrow_schema(&self) -> SchemaRef {
        self.schema.arrow_schema()
    }

    fn split_reason(&self) -> &str {
        &self.split_reason
    }

    fn text_columns(&self) -> Vec<String> {
        self.schema
            .columns
            .iter()
            .filter(|c| c.as_text)
            .map(|c| format!("{} ({})", c.name, c.source_type))
            .collect()
    }
}

impl Connector for PostgresSource {
    const READ_OPERATION: &'static str = "copy";

    fn client_attributes(conn: &Connection, operation: &'static str) -> Vec<KeyValue> {
        database_attributes(conn, operation, "postgresql", 5432, "postgres")
    }

    fn build(
        spec: &StreamSpec,
        conn: &Connection,
        cx: &BuildContext<'_>,
    ) -> Result<Self, RunError> {
        let config = dexaflow_source_postgres::config(
            conn.host.as_deref(),
            conn.port,
            conn.database.as_deref().unwrap_or("postgres"),
            conn.user.as_deref().unwrap_or("postgres"),
            conn.secret.as_ref().map(super::Secret::expose),
            &conn.extras,
        )
        .map_err(|e| contract(spec, e))?;
        let tls = dexaflow_source_postgres::tls(&conn.extras).map_err(|e| contract(spec, e))?;
        Ok(Self::new(config, cx.connections)
            .with_tls(tls)
            .with_batch_limits(cx.budget.batch)
            .with_work_registry(Arc::clone(cx.work)))
    }

    fn request(
        spec: &StreamSpec,
        _conn: &Connection,
        from: Option<&Cursor>,
        published: Option<Vec<String>>,
        fold: NameFold,
    ) -> Result<Self::Request, RunError> {
        use dexaflow_source_postgres::sql::TableRef;
        use dexaflow_source_postgres::{
            OnBadValue as PgOnBadValue, UnknownTypes as PgUnknownTypes,
        };
        let table = match table_name(spec)?.split_once('.') {
            Some((schema, name)) => TableRef::new(schema, name),
            None => TableRef::new("public", table_name(spec)?),
        };
        Ok(dexaflow_source_postgres::PlanRequest {
            table,
            columns: None,
            casts: BTreeMap::new(),
            mode: read_mode(spec, from).map_err(RunError::from)?,
            on_schema_change: schema_policy(spec),
            previous_schema: None,
            previous_columns: published,
            split_key: None,
            query: spec.source.query.clone(),
            spread: spec.data_tasks() > 1,
            unknown_types: match spec.unknown_types() {
                UnknownTypes::Text => PgUnknownTypes::Text,
                UnknownTypes::Fail => PgUnknownTypes::Fail,
            },
            text_columns: std::collections::BTreeSet::new(),
            // Postgres yields such a value only for infinities, NaN and
            // values out of the Arrow range, so its default is to fail: its
            // streams keep their schema unless they ask for the rescue
            // column.
            on_bad_value: match spec.on_bad_value {
                Some(OnBadValue::Rescue) => PgOnBadValue::Rescue,
                Some(OnBadValue::Fail) | None => PgOnBadValue::Fail,
            },
            name_fold: fold,
        })
    }

    fn read_as_text(request: &mut Self::Request, columns: Vec<String>) -> bool {
        request.text_columns.extend(columns);
        true
    }

    fn plan_error(e: Self::Error) -> Error {
        match e {
            dexaflow_source_postgres::Error::SchemaChanged { ref change, .. } => {
                schema_mismatch(&e, change)
            }
            e => Error::store(e),
        }
    }

    fn read_error(e: Self::Error) -> Error {
        use dexaflow_source_postgres::Error as PgError;
        match e {
            PgError::Value { .. }
            | PgError::Refused { .. }
            | PgError::SchemaChanged { .. }
            | PgError::InvalidRequest(_) => Error::Invalid(e.to_string()),
            e => Error::store(e),
        }
    }
}

impl Planned for dexaflow_source_mysql::Plan {
    fn arrow_schema(&self) -> SchemaRef {
        dexaflow_source_mysql::Plan::arrow_schema(self)
    }

    fn split_reason(&self) -> &str {
        &self.split_reason
    }
}

impl Connector for MySqlSource {
    const READ_OPERATION: &'static str = "execute";

    fn client_attributes(conn: &Connection, operation: &'static str) -> Vec<KeyValue> {
        database_attributes(conn, operation, "mysql", 3306, "")
    }

    /// The MySQL source does not register its queries yet: a stop ends
    /// the task, and a query the server runs on ends with its connection.
    fn build(
        spec: &StreamSpec,
        conn: &Connection,
        cx: &BuildContext<'_>,
    ) -> Result<Self, RunError> {
        let config = dexaflow_source_mysql::Config::from_connection(
            conn.host.as_deref(),
            conn.port,
            conn.database.as_deref(),
            conn.user.as_deref().unwrap_or("root"),
            conn.secret.as_ref().map(super::Secret::expose),
            &conn.extras,
        )
        .map_err(|e| contract(spec, e))?;
        Ok(Self::new(config, cx.connections).with_batch_limits(cx.budget.batch))
    }

    /// A table is `database.table`, or a table of the connection's
    /// database.
    fn request(
        spec: &StreamSpec,
        conn: &Connection,
        from: Option<&Cursor>,
        published: Option<Vec<String>>,
        fold: NameFold,
    ) -> Result<Self::Request, RunError> {
        use dexaflow_source_mysql::TableRef;
        if spec.on_bad_value == Some(OnBadValue::Rescue) {
            return Err(RunError::Unsupported(
                "on_bad_value: rescue is not read by the MySQL source of this build; \
                 a value its column cannot hold fails the read"
                    .into(),
            ));
        }
        let name = table_name(spec)?;
        let table = match name.split_once('.') {
            Some((database, table)) => TableRef::new(database, table),
            None => match conn.database.as_deref().filter(|d| !d.is_empty()) {
                Some(database) => TableRef::new(database, name),
                None => {
                    return Err(contract(
                        spec,
                        format!(
                            "source.table {name:?} names no database and the connection has none; \
                             write it as database.table"
                        ),
                    ));
                }
            },
        };
        Ok(dexaflow_source_mysql::PlanRequest {
            table,
            columns: None,
            casts: BTreeMap::new(),
            mode: read_mode(spec, from).map_err(RunError::from)?,
            on_schema_change: schema_policy(spec),
            previous_schema: None,
            previous_columns: published,
            name_fold: fold,
            split_key: None,
            spread: spec.data_tasks() > 1,
        })
    }

    fn plan_error(e: Self::Error) -> Error {
        match e {
            dexaflow_source_mysql::Error::SchemaChanged { ref change, .. } => {
                schema_mismatch(&e, change)
            }
            dexaflow_source_mysql::Error::Refused { .. }
            | dexaflow_source_mysql::Error::InvalidRequest(_) => Error::Invalid(e.to_string()),
            e => Error::store(e),
        }
    }

    fn read_error(e: Self::Error) -> Error {
        use dexaflow_source_mysql::Error as MyError;
        match e {
            MyError::Value { .. }
            | MyError::Refused { .. }
            | MyError::SchemaChanged { .. }
            | MyError::DefinitionChanged { .. }
            | MyError::InvalidRequest(_) => Error::Invalid(e.to_string()),
            e => Error::store(e),
        }
    }
}

/// The connection types of the file source: the stores the sink writes to.
#[must_use]
pub fn is_file_source(conn_type: &str) -> bool {
    super::store::is_store(conn_type)
}

impl Planned for dexaflow_source_object_store::Plan {
    fn arrow_schema(&self) -> SchemaRef {
        dexaflow_source_object_store::Plan::arrow_schema(self)
    }

    fn split_reason(&self) -> &'static str {
        "row groups and files packed to the split size"
    }
}

impl Connector for ObjectStoreSource {
    const READ_OPERATION: &'static str = "read";

    /// No database convention applies to a store: the operation, and the
    /// cloud provider of a bucket.
    fn client_attributes(conn: &Connection, operation: &'static str) -> Vec<KeyValue> {
        let mut attrs = vec![KeyValue::new("dexaflow.source.operation", operation)];
        let t = conn.conn_type.as_str();
        if super::store::GCS_TYPES.contains(&t) {
            attrs.push(KeyValue::new("cloud.provider", "gcp"));
        } else if super::store::S3_TYPES.contains(&t) {
            attrs.push(KeyValue::new("cloud.provider", "aws"));
        }
        attrs
    }

    /// The store the connection names, opened as the sink opens it: the
    /// same credentials and the same endpoint rule.
    ///
    /// An object read needs no cancel on the server: a stop drops it.
    fn build(
        spec: &StreamSpec,
        conn: &Connection,
        cx: &BuildContext<'_>,
    ) -> Result<Self, RunError> {
        let opened = super::store::open_at(&file_place(spec)?, conn, "source")?;
        Ok(Self::new(opened.store, cx.connections).with_batch_limits(cx.budget.batch))
    }

    /// `source.table` is the prefix of the files under the connection's
    /// path; their extension names the format. An incremental stream's
    /// cursor is the files' last modified time.
    fn request(
        spec: &StreamSpec,
        conn: &Connection,
        from: Option<&Cursor>,
        published: Option<Vec<String>>,
        fold: NameFold,
    ) -> Result<Self::Request, RunError> {
        use dexaflow_source_object_store::{LAST_MODIFIED, PlanRequest};
        if spec.on_bad_value == Some(OnBadValue::Rescue) {
            return Err(RunError::Unsupported(
                "on_bad_value: rescue is not read by the file source of this build; \
                 a value its column cannot hold fails the read"
                    .into(),
            ));
        }
        let opened = super::store::open_at(&file_place(spec)?, conn, "source")?;
        let dataset = opened.root.as_ref().to_owned();
        let mut request = match &spec.cursor_column {
            None => PlanRequest::full(&dataset, Format::Detect),
            Some(c) if c == LAST_MODIFIED => PlanRequest::incremental(
                &dataset,
                Format::Detect,
                spec.safety_lag_seconds
                    .map_or(DEFAULT_SAFETY_LAG, Duration::from_secs),
                from,
            )
            .map_err(|e| RunError::Failed(Error::Invalid(e.to_string())))?,
            Some(c) => {
                return Err(RunError::Unsupported(format!(
                    "files are read incrementally by their last modified time: set cursor_column \
                     to {LAST_MODIFIED:?}, not {c:?}"
                )));
            }
        };
        request.on_schema_change = schema_policy(spec);
        request.previous_columns = published;
        request.name_fold = fold;
        Ok(request)
    }

    fn plan_error(e: Self::Error) -> Error {
        use dexaflow_source_object_store::Error as FileError;
        match e {
            FileError::SchemaChanged { ref change, .. } => schema_mismatch(&e, change),
            FileError::Format { .. } | FileError::Refused { .. } | FileError::InvalidRequest(_) => {
                Error::Invalid(e.to_string())
            }
            e => Error::store(e),
        }
    }

    /// A file that changed under the plan is gone for every retry of this
    /// plan: the next plan lists the new version.
    fn read_error(e: Self::Error) -> Error {
        use dexaflow_source_object_store::Error as FileError;
        match e {
            FileError::Value { .. }
            | FileError::Format { .. }
            | FileError::Refused { .. }
            | FileError::SchemaChanged { .. }
            | FileError::ObjectChanged { .. }
            | FileError::InvalidRequest(_) => Error::Invalid(e.to_string()),
            e @ FileError::Store(_) => Error::store(e),
        }
    }
}

/// Where a file stream's files are: `source.table` under the connection.
fn file_place(spec: &StreamSpec) -> Result<super::store::Place<'_>, RunError> {
    Ok(super::store::Place {
        conn_id: &spec.source.conn_id,
        field: "source.table",
        path: spec.source.table.as_deref().ok_or_else(|| {
            RunError::Unsupported(
                "a file stream reads the files under source.table; source.query is not read".into(),
            )
        })?,
    })
}

#[cfg(test)]
mod tests;
