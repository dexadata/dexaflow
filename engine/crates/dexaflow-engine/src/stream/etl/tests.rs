#![allow(clippy::panic, clippy::unwrap_used, clippy::expect_used)]

use serde_json::json;

use dexaflow_source_contract::OnSchemaChange;

use super::*;

#[test]
fn a_count_is_its_value_and_saturates_at_the_largest_attribute() {
    assert_eq!(count(7), 7);
    assert_eq!(count(u64::MAX), i64::MAX);
}

#[test]
fn a_run_without_a_tenant_is_in_the_default_tenant() {
    assert_eq!(tenant(""), "default");
    assert_eq!(tenant("acme"), "acme");
}

#[test]
fn the_schema_setting_maps_to_the_source_policy() {
    for (setting, want) in [
        (None, OnSchemaChange::Fail),
        (Some("fail"), OnSchemaChange::Fail),
        (Some("add_columns"), OnSchemaChange::AddColumns),
        (Some("ignore_new"), OnSchemaChange::IgnoreNew),
    ] {
        let mut v = json!({
            "name": "orders",
            "role": "plan",
            "source": {"conn_id": "pg", "table": "t"},
            "sink": {"conn_id": "lake", "path": "p"},
        });
        if let Some(s) = setting {
            v["on_schema_change"] = json!(s);
        }
        let spec: StreamSpec = serde_json::from_value(v).unwrap();
        assert_eq!(
            super::super::connector::schema_policy(&spec),
            want,
            "{setting:?}"
        );
    }
}

#[test]
fn the_staged_event_carries_the_counts_the_marker_and_the_source_cost() {
    let cost = Ok::<_, String>(SourceCost {
        user_seconds: 1.5,
        system_seconds: 0.5,
        statements: 3,
        unmeasured_connections: 0,
    });
    let fields = staged_fields([10, 12, 2, 4096, 3], "m/1", &cost);
    let got: serde_json::Map<String, serde_json::Value> =
        fields.into_iter().map(|(k, v)| (k.to_owned(), v)).collect();
    assert_eq!(
        serde_json::Value::Object(got),
        json!({
            "rows": 10, "rows_read": 12, "files": 2, "bytes_written": 4096, "splits": 3,
            "marker": "m/1", "source_cpu_seconds": 2.0, "source_statements": 3,
        })
    );
    let failed = staged_fields([0; 5], "m", &Err::<SourceCost, _>("no counter"));
    assert!(failed.contains(&("source_cost_error", json!("no counter"))));
}

#[test]
fn a_span_names_the_database_only_when_the_connection_has_one() {
    let names = |conn: serde_json::Value| -> Vec<String> {
        let conn: Connection = serde_json::from_value(conn).unwrap();
        db_attributes::<MySqlSource>(&conn, "plan")
            .iter()
            .map(|kv| kv.key.to_string())
            .collect()
    };
    assert!(!names(json!({"conn_type": "mysql"})).contains(&"db.namespace".to_owned()));
    assert!(
        names(json!({"conn_type": "mysql", "database": "shop"}))
            .contains(&"db.namespace".to_owned())
    );
    let conn: Connection = serde_json::from_value(json!({"conn_type": "postgres"})).unwrap();
    let attrs = db_attributes::<PostgresSource>(&conn, "copy");
    assert!(
        attrs
            .iter()
            .any(|kv| kv.key.as_str() == "db.namespace" && kv.value.to_string() == "postgres")
    );
}
