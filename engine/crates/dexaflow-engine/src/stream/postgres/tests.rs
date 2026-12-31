#![allow(clippy::panic, clippy::unwrap_used, clippy::expect_used)]

use serde_json::json;

use super::*;

fn spec(table: &str) -> StreamSpec {
    serde_json::from_value(json!({
        "name": "orders",
        "role": "commit",
        "source": {"conn_id": "src", "table": "t"},
        "sink": {"conn_id": "db", "format": "postgres", "table": table},
    }))
    .unwrap()
}

fn conn(v: serde_json::Value) -> Connection {
    serde_json::from_value(v).unwrap()
}

fn err<T>(r: Result<T, RunError>) -> RunError {
    match r {
        Ok(_) => panic!("resolved, want an error"),
        Err(e) => e,
    }
}

#[test]
fn the_sink_writes_the_table_on_the_connection_database() {
    let sink = sink(
        &spec("analytics.orders"),
        &conn(json!({"conn_type": "postgres", "host": "db", "database": "wh", "user": "loader"})),
    )
    .unwrap();
    let tables = sink.tables();
    assert_eq!(tables.target.schema, "analytics");
    assert_eq!(tables.target.name, "orders");
    assert_eq!(tables.head.schema, "analytics");
}

#[test]
fn a_sink_needs_a_postgres_connection() {
    let e = err(sink(
        &spec("analytics.orders"),
        &conn(json!({"conn_type": "gcp"})),
    ));
    assert!(matches!(e, RunError::Unsupported(_)), "{e}");
    assert!(e.to_string().contains("postgres"), "{e}");
}

#[test]
fn a_table_postgres_cannot_name_is_refused() {
    let long = format!("analytics.{}", "x".repeat(64));
    let e = err(sink(
        &spec(&long),
        &conn(json!({"conn_type": "postgres", "host": "db"})),
    ));
    assert!(matches!(e, RunError::Contract(_)), "{e}");
}

#[test]
fn a_bad_connection_extra_names_the_connection() {
    let e = err(sink(
        &spec("analytics.orders"),
        &conn(json!({"conn_type": "postgres", "extras": {"sslmode": "sometimes"}})),
    ));
    assert!(e.to_string().contains("connection db"), "{e}");
}
