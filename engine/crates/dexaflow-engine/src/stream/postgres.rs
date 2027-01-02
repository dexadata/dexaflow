//! The Postgres sink a stream with `sink.format: postgres` names (ADR 0127,
//! class *transactional*): the data tasks copy their rows into stage
//! tables beside `sink.table` on the connection's database, and the commit
//! task publishes them, the commit id and the cursor in one transaction.
//!
//! The connection is a Postgres one (`postgres`, `postgresql`), read as a
//! source connection is: host, port, database, login, password, and the
//! `sslmode`, `sslrootcert` and `connect_timeout` extras. The role needs
//! `CREATE` on the table's schema, where the sink keeps its head, log,
//! marker and stage tables. Two more extras belong to the sink:
//!
//! - `retention_hours`: how long a stage no commit published is kept, as
//!   for the other sinks (a week by default, a day at least);
//! - `stage_schema`: a schema, which must exist, for the stage tables
//!   instead of the table's own.

use dexaflow_sink_postgres::PostgresSink;
use dexaflow_source_postgres::TableRef;

use zeroize::Zeroizing;

use super::connector::POSTGRES_TYPES;
use super::etl::{RETENTION_EXTRA, RunError, retention};
use super::secret::Extras;
use super::{Connection, Secret, StreamSpec};

/// The Postgres sink of `spec` on `conn`.
///
/// # Errors
///
/// [`RunError::Unsupported`] for a connection that is not a Postgres one,
/// [`RunError::Contract`] for a bad connection or a table name Postgres
/// would refuse.
pub fn sink(spec: &StreamSpec, conn: &Connection) -> Result<PostgresSink, RunError> {
    if !POSTGRES_TYPES.contains(&conn.conn_type.as_str()) {
        return Err(RunError::Unsupported(format!(
            "a postgres sink needs a Postgres connection ({}), not conn_type {}",
            POSTGRES_TYPES.join(", "),
            conn.conn_type
        )));
    }
    let id = &spec.sink.conn_id;
    let contract = |e: &dyn std::fmt::Display| RunError::Contract(format!("connection {id}: {e}"));
    // The driver reads the connection's extras less the sink's own.
    let mut extras = Zeroizing::new(Extras(serde_json::Map::clone(&conn.extras)));
    extras.0.remove(RETENTION_EXTRA);
    let stage_schema = match extras.0.remove(STAGE_SCHEMA_EXTRA) {
        None | Some(serde_json::Value::Null) => None,
        // An empty name is refused below with the sink's own rule.
        Some(serde_json::Value::String(s)) => Some(s),
        Some(_) => {
            return Err(contract(&format!(
                "{STAGE_SCHEMA_EXTRA} must be the name of a schema"
            )));
        }
    };
    let config = dexaflow_source_postgres::config(
        conn.host.as_deref(),
        conn.port,
        conn.database.as_deref().unwrap_or("postgres"),
        conn.user.as_deref().unwrap_or("postgres"),
        conn.secret.as_ref().map(Secret::expose),
        &extras,
    )
    .map_err(|e| contract(&e))?;
    let tls = dexaflow_source_postgres::tls(&extras).map_err(|e| contract(&e))?;
    let (schema, table) = spec
        .sink
        .table
        .as_deref()
        .and_then(|t| t.split_once('.'))
        .ok_or_else(|| RunError::Contract("sink.table is not schema.table".into()))?;
    let mut sink = PostgresSink::new(config, tls, TableRef::new(schema, table))
        .map_err(|e| RunError::Contract(format!("sink: {e}")))?;
    if let Some(keep) = retention(conn).map_err(|e| contract(&e))? {
        sink = sink
            .with_retention(keep)
            .map_err(|e| contract(&format!("{RETENTION_EXTRA}: {e}")))?;
    }
    if let Some(schema) = stage_schema {
        sink = sink
            .with_stage_schema(&schema)
            .map_err(|e| contract(&format!("{STAGE_SCHEMA_EXTRA}: {e}")))?;
    }
    Ok(sink)
}

/// The extra of a Postgres sink connection that names a schema for the
/// stage tables.
const STAGE_SCHEMA_EXTRA: &str = "stage_schema";

#[cfg(test)]
mod tests;
