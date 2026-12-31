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

#[test]
fn the_sink_extras_set_the_retention_and_the_stage_schema() {
    let sink = sink(
        &spec("analytics.orders"),
        &conn(json!({"conn_type": "postgres", "host": "db",
            "extras": {"retention_hours": 48, "stage_schema": "scratch", "sslmode": "disable"}})),
    )
    .unwrap();
    assert_eq!(sink.retention(), std::time::Duration::from_hours(48));
    assert_eq!(sink.tables().stage_schema, "scratch");
    assert_eq!(sink.tables().head.schema, "analytics");

    let plain = sink_of(&json!({})).unwrap();
    assert_eq!(plain.retention(), dexaflow_sink_postgres::DEFAULT_RETENTION);
    assert_eq!(plain.tables().stage_schema, "analytics");
}

fn sink_of(extras: &serde_json::Value) -> Result<PostgresSink, RunError> {
    sink(
        &spec("analytics.orders"),
        &conn(json!({"conn_type": "postgres", "host": "db", "extras": extras})),
    )
}

#[test]
fn a_bad_sink_extra_is_a_contract_error_naming_it() {
    for (extras, want) in [
        (json!({"retention_hours": 2}), "retention"),
        (json!({"retention_hours": "soon"}), "retention_hours"),
        (json!({"stage_schema": ""}), "stage_schema"),
        (json!({"stage_schema": 7}), "stage_schema"),
        (json!({"bucket": "b"}), "bucket"),
    ] {
        let e = err(sink_of(&extras));
        assert!(matches!(e, RunError::Contract(_)), "{extras}: {e}");
        assert!(e.to_string().contains(want), "{extras}: {e}");
    }
}
