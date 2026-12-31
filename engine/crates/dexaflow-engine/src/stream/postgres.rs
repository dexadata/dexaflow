//! The Postgres sink a stream with `sink.format: postgres` names (ADR 0127,
//! class *transactional*): the data tasks copy their rows into stage
//! tables beside `sink.table` on the connection's database, and the commit
//! task publishes them, the commit id and the cursor in one transaction.
//!
//! The connection is a Postgres one (`postgres`, `postgresql`), read as a
//! source connection is: host, port, database, login, password, and the
//! `sslmode`, `sslrootcert` and `connect_timeout` extras. The role needs
//! `CREATE` on the table's schema, where the sink keeps its head, log,
//! marker and stage tables.

use dexaflow_sink_postgres::PostgresSink;
use dexaflow_source_postgres::TableRef;

use super::etl::{POSTGRES_TYPES, RunError};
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
    let config = dexaflow_source_postgres::config(
        conn.host.as_deref(),
        conn.port,
        conn.database.as_deref().unwrap_or("postgres"),
        conn.user.as_deref().unwrap_or("postgres"),
        conn.secret.as_ref().map(Secret::expose),
        &conn.extras,
    )
    .map_err(|e| RunError::Contract(format!("connection {id}: {e}")))?;
    let tls = dexaflow_source_postgres::tls(&conn.extras)
        .map_err(|e| RunError::Contract(format!("connection {id}: {e}")))?;
    let (schema, table) = spec
        .sink
        .table
        .as_deref()
        .and_then(|t| t.split_once('.'))
        .ok_or_else(|| RunError::Contract("sink.table is not schema.table".into()))?;
    PostgresSink::new(config, tls, TableRef::new(schema, table))
        .map_err(|e| RunError::Contract(format!("sink: {e}")))
}

#[cfg(test)]
mod tests;
