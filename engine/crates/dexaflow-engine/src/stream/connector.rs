//! The source connectors the stream dispatch drives, behind one trait: how
//! a connection becomes a source, how a stream's settings become its plan
//! request, and what the dispatch reads off its plan. Everything else goes
//! through the core contract ([`dexaflow_engine_core::Source`]).

use std::collections::BTreeMap;
use std::time::Duration;

use arrow_schema::SchemaRef;
use dexaflow_engine_core::{Cursor, Error, Source};
use dexaflow_source_contract::{ConnectionLimits, CursorValue, Mode, OnSchemaChange};
use dexaflow_source_mysql::MySqlSource;
use dexaflow_source_postgres::PostgresSource;

use super::etl::{DEFAULT_SAFETY_LAG, RunError};
use super::{Connection, SchemaChange, StreamSpec};

/// What the dispatch reads off a source's plan beside the core contract.
pub trait Planned {
    /// The Arrow schema of every batch a read of the plan produces.
    fn arrow_schema(&self) -> SchemaRef;
    /// Why the plan has the splits it has, for the task log.
    fn split_reason(&self) -> &str;
}

/// A source connector of the stream dispatch.
pub trait Connector: Source<Plan: Planned> + Sized + 'static {
    /// The `db.system.name` of its spans.
    const SYSTEM: &'static str;
    /// The port of a connection that names none.
    const DEFAULT_PORT: u16;
    /// The database of a connection that names none.
    const DEFAULT_DATABASE: &'static str;
    /// The `db.operation.name` of a split's read.
    const READ_OPERATION: &'static str;

    /// The source of a stream's connection.
    ///
    /// # Errors
    ///
    /// [`RunError::Contract`] when the connection is not usable.
    fn build(spec: &StreamSpec, conn: &Connection) -> Result<Self, RunError>;

    /// The plan request of a stream, past the sink's cursor `from`.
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
    ) -> Result<Self::Request, RunError>;
}

/// The connection types of the Postgres source.
pub const POSTGRES_TYPES: &[&str] = &["postgres", "postgresql"];

/// The connection types of the MySQL source.
pub const MYSQL_TYPES: &[&str] = &["mysql"];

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
}

impl Connector for PostgresSource {
    const SYSTEM: &'static str = "postgresql";
    const DEFAULT_PORT: u16 = 5432;
    const DEFAULT_DATABASE: &'static str = "postgres";
    const READ_OPERATION: &'static str = "copy";

    fn build(spec: &StreamSpec, conn: &Connection) -> Result<Self, RunError> {
        let config = dexaflow_source_postgres::config(
            conn.host.as_deref(),
            conn.port,
            conn.database.as_deref().unwrap_or(Self::DEFAULT_DATABASE),
            conn.user.as_deref().unwrap_or("postgres"),
            conn.secret.as_ref().map(super::Secret::expose),
            &conn.extras,
        )
        .map_err(|e| contract(spec, e))?;
        let tls = dexaflow_source_postgres::tls(&conn.extras).map_err(|e| contract(spec, e))?;
        Ok(Self::new(config, ConnectionLimits::default()).with_tls(tls))
    }

    fn request(
        spec: &StreamSpec,
        _conn: &Connection,
        from: Option<&Cursor>,
    ) -> Result<Self::Request, RunError> {
        use dexaflow_source_postgres::sql::TableRef;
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
            split_key: None,
            query: spec.source.query.clone(),
            spread: spec.data_tasks() > 1,
        })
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
    const SYSTEM: &'static str = "mysql";
    const DEFAULT_PORT: u16 = 3306;
    const DEFAULT_DATABASE: &'static str = "";
    const READ_OPERATION: &'static str = "execute";

    fn build(spec: &StreamSpec, conn: &Connection) -> Result<Self, RunError> {
        let config = dexaflow_source_mysql::Config::from_connection(
            conn.host.as_deref(),
            conn.port,
            conn.database.as_deref(),
            conn.user.as_deref().unwrap_or("root"),
            conn.secret.as_ref().map(super::Secret::expose),
            &conn.extras,
        )
        .map_err(|e| contract(spec, e))?;
        Ok(Self::new(config, ConnectionLimits::default()))
    }

    /// A table is `database.table`, or a table of the connection's
    /// database.
    fn request(
        spec: &StreamSpec,
        conn: &Connection,
        from: Option<&Cursor>,
    ) -> Result<Self::Request, RunError> {
        use dexaflow_source_mysql::TableRef;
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
            split_key: None,
            spread: spec.data_tasks() > 1,
        })
    }
}

#[cfg(test)]
mod tests;
