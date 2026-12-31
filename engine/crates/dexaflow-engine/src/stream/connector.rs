//! The source connectors the stream dispatch drives, behind one trait: how
//! a connection becomes a source, how a stream's settings become its plan
//! request, and what the dispatch reads off its plan. Everything else goes
//! through the core contract ([`dexaflow_engine_core::Source`]).

use std::collections::BTreeMap;
use std::time::Duration;

use arrow_schema::SchemaRef;
use dexaflow_engine_core::{Cursor, Error, NameFold, Source};
use dexaflow_source_contract::{BatchLimits, ConnectionLimits, CursorValue, Mode, OnSchemaChange};
use dexaflow_source_mongodb::MongoSource;
use dexaflow_source_mysql::MySqlSource;
use dexaflow_source_postgres::PostgresSource;

use super::etl::{DEFAULT_SAFETY_LAG, RunError};
use super::{Connection, OnBadValue, SchemaChange, StreamSpec, UnknownTypes};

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

    /// Whether a stream that names no `on_bad_value` rescues bad values:
    /// a source whose values can miss their column (a schemaless
    /// collection) rescues by default, the others fail (ADR 0128 item 6,
    /// amendment of 2026-12-30).
    const RESCUES_BY_DEFAULT: bool = false;

    /// Whether the plan reads the sink's published schema for the request
    /// ([`Connector::with_published_schema`]): a source without a schema of
    /// its own takes its kinds from it after the first publish.
    const READS_PUBLISHED_SCHEMA: bool = false;

    /// The source of a stream's connection, reading in batches of `limits`.
    ///
    /// # Errors
    ///
    /// [`RunError::Contract`] when the connection is not usable.
    fn build(spec: &StreamSpec, conn: &Connection, limits: BatchLimits) -> Result<Self, RunError>;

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

    /// Gives `request` the schema the sink published, with its field
    /// metadata, when [`Connector::READS_PUBLISHED_SCHEMA`] asks for it.
    fn with_published_schema(_request: &mut Self::Request, _schema: SchemaRef) {}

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

/// The connection types of the MongoDB source: the MongoDB provider's
/// `mongo`, and `mongodb`.
pub const MONGODB_TYPES: &[&str] = &["mongo", "mongodb"];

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
    const SYSTEM: &'static str = "postgresql";
    const DEFAULT_PORT: u16 = 5432;
    const DEFAULT_DATABASE: &'static str = "postgres";
    const READ_OPERATION: &'static str = "copy";

    fn build(spec: &StreamSpec, conn: &Connection, limits: BatchLimits) -> Result<Self, RunError> {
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
        Ok(Self::new(config, ConnectionLimits::default())
            .with_tls(tls)
            .with_batch_limits(limits))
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
    const SYSTEM: &'static str = "mysql";
    const DEFAULT_PORT: u16 = 3306;
    const DEFAULT_DATABASE: &'static str = "";
    const READ_OPERATION: &'static str = "execute";

    fn build(spec: &StreamSpec, conn: &Connection, limits: BatchLimits) -> Result<Self, RunError> {
        let config = dexaflow_source_mysql::Config::from_connection(
            conn.host.as_deref(),
            conn.port,
            conn.database.as_deref(),
            conn.user.as_deref().unwrap_or("root"),
            conn.secret.as_ref().map(super::Secret::expose),
            &conn.extras,
        )
        .map_err(|e| contract(spec, e))?;
        Ok(Self::new(config, ConnectionLimits::default()).with_batch_limits(limits))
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

impl Planned for dexaflow_source_mongodb::Plan {
    fn arrow_schema(&self) -> SchemaRef {
        dexaflow_source_mongodb::Plan::arrow_schema(self)
    }

    fn split_reason(&self) -> &str {
        &self.split_reason
    }
}

impl Connector for MongoSource {
    const SYSTEM: &'static str = "mongodb";
    const DEFAULT_PORT: u16 = 27017;
    const DEFAULT_DATABASE: &'static str = "";
    const READ_OPERATION: &'static str = "find";
    const RESCUES_BY_DEFAULT: bool = true;
    const READS_PUBLISHED_SCHEMA: bool = true;

    fn build(spec: &StreamSpec, conn: &Connection, limits: BatchLimits) -> Result<Self, RunError> {
        let config = dexaflow_source_mongodb::Config::from_connection(
            conn.host.as_deref(),
            conn.port,
            conn.database.as_deref(),
            conn.user.as_deref(),
            conn.secret.as_ref().map(super::Secret::expose),
            &conn.extras,
        )
        .map_err(|e| contract(spec, e))?;
        Ok(Self::new(config, ConnectionLimits::default()).with_batch_limits(limits))
    }

    /// A table is `database.collection`, or a collection of the
    /// connection's database. A database name has no dot, so the first one
    /// splits; the collection's own name may hold more.
    fn request(
        spec: &StreamSpec,
        conn: &Connection,
        from: Option<&Cursor>,
        published: Option<Vec<String>>,
        fold: NameFold,
    ) -> Result<Self::Request, RunError> {
        use dexaflow_source_mongodb::{
            CollectionRef, OnBadValue as MongoOnBadValue, UnknownTypes as MongoUnknownTypes,
        };
        let name = table_name(spec)?;
        let collection = match conn.database.as_deref().filter(|d| !d.is_empty()) {
            Some(database) if !name.contains('.') => CollectionRef::new(database, name),
            _ => match name.split_once('.') {
                Some((database, collection)) => CollectionRef::new(database, collection),
                None => {
                    return Err(contract(
                        spec,
                        format!(
                            "source.table {name:?} names no database and the connection has none; \
                             write it as database.collection"
                        ),
                    ));
                }
            },
        };
        let mut request = dexaflow_source_mongodb::PlanRequest::full(collection);
        request.mode = read_mode(spec, from).map_err(RunError::from)?;
        request.on_schema_change = schema_policy(spec);
        request.published_columns = published;
        request.name_fold = fold;
        request.unknown_types = match spec.unknown_types() {
            UnknownTypes::Text => MongoUnknownTypes::Text,
            UnknownTypes::Fail => MongoUnknownTypes::Fail,
        };
        // A document may hold any type in any field, so the default keeps
        // the row and rescues the value.
        request.on_bad_value = match spec.on_bad_value {
            Some(OnBadValue::Fail) => MongoOnBadValue::Fail,
            Some(OnBadValue::Rescue) | None => MongoOnBadValue::Rescue,
        };
        Ok(request)
    }

    fn with_published_schema(request: &mut Self::Request, schema: SchemaRef) {
        request.published = Some(schema);
    }

    fn plan_error(e: Self::Error) -> Error {
        use dexaflow_source_mongodb::Error as MongoError;
        match e {
            MongoError::SchemaChanged { .. } => Error::SchemaMismatch(e.to_string()),
            e if e.is_deterministic() => Error::Invalid(e.to_string()),
            e => Error::store(e),
        }
    }

    fn read_error(e: Self::Error) -> Error {
        if e.is_deterministic() {
            Error::Invalid(e.to_string())
        } else {
            Error::store(e)
        }
    }
}

#[cfg(test)]
mod tests;
