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
        (Some("ignore"), OnSchemaChange::IgnoreNew),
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

fn sink_connection(extras: &serde_json::Value) -> Connection {
    serde_json::from_value(json!({"conn_type": "fs", "extras": extras})).unwrap()
}

#[test]
fn the_sink_retention_reads_whole_hours_as_a_number_or_a_string() {
    assert_eq!(retention(&sink_connection(&json!({}))), Ok(None));
    assert_eq!(
        retention(&sink_connection(&json!({"retention_hours": null}))),
        Ok(None)
    );
    assert_eq!(
        retention(&sink_connection(&json!({"retention_hours": 48}))),
        Ok(Some(Duration::from_hours(48)))
    );
    assert_eq!(
        retention(&sink_connection(&json!({"retention_hours": " 72 "}))),
        Ok(Some(Duration::from_hours(72)))
    );
    assert_eq!(
        retention(&sink_connection(&json!({"retention_hours": 87_600}))),
        Ok(Some(Duration::from_hours(87_600)))
    );
}

#[test]
fn a_sink_retention_that_is_not_whole_hours_is_refused_without_its_value() {
    for bad in [
        json!(1.5),
        json!(-1),
        json!("hunter2"),
        json!(true),
        json!([24]),
        json!(87_601),
    ] {
        let e = retention(&sink_connection(&json!({"retention_hours": bad}))).unwrap_err();
        assert!(e.contains("retention_hours must be a whole number"), "{e}");
        assert!(!e.contains("hunter2"), "{e}");
    }
}

#[test]
fn a_sink_retention_below_the_floor_is_a_contract_error_naming_the_connection() {
    let spec: StreamSpec = serde_json::from_value(json!({
        "name": "orders", "role": "commit", "mode": "replace",
        "source": {"conn_id": "pg", "table": "public.orders"},
        "sink": {"conn_id": "lake", "path": "raw/orders"}
    }))
    .unwrap();
    let dir = std::env::temp_dir();
    let conn = |hours: u64| {
        sink_connection(&json!({"path": dir.to_string_lossy(), "retention_hours": hours}))
    };
    let Err(RunError::Contract(e)) = store_sink(&spec, &conn(23), WriterOptions::default()) else {
        panic!("a retention under the floor was accepted");
    };
    assert!(e.contains("connection lake: retention_hours"), "{e}");
    assert!(e.contains("floor"), "{e}");
    assert!(store_sink(&spec, &conn(24), WriterOptions::default()).is_ok());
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

#[test]
fn the_rescue_column_is_found_and_left_out_in_the_sinks_spelling() {
    let spec = |rescue: bool| -> StreamSpec {
        let mut v = json!({
            "name": "orders",
            "role": "plan",
            "source": {"conn_id": "pg", "table": "t"},
            "sink": {"conn_id": "lake", "path": "p"},
        });
        if rescue {
            v["on_bad_value"] = json!("rescue");
        }
        serde_json::from_value(v).unwrap()
    };
    let upper = || Some(vec!["ID".to_owned(), "_RESCUED_DATA".to_owned()]);
    assert_eq!(
        with_rescue(&spec(true), upper(), NameFold::Upper, false).unwrap(),
        Some(vec!["ID".to_owned()])
    );
    assert!(with_rescue(&spec(false), upper(), NameFold::Upper, false).is_err());
    // Under the stream's own spelling the upper case column is another.
    assert!(with_rescue(&spec(true), upper(), NameFold::Exact, false).is_err());
    assert_eq!(
        with_rescue(&spec(true), None, NameFold::Upper, false).unwrap(),
        None
    );
}

#[test]
fn a_source_that_asks_reads_the_published_schema_unless_a_transform_decides() {
    use dexaflow_source_mongodb::MongoSource;
    use dexaflow_source_mysql::MySqlSource;
    let spec = |transform: bool| -> StreamSpec {
        let mut v = json!({
            "name": "orders",
            "role": "plan",
            "source": {"conn_id": "mg", "table": "t"},
            "sink": {"conn_id": "lake", "path": "p"},
        });
        if transform {
            v["transform"] = json!({"sql": "select 1"});
        }
        serde_json::from_value(v).unwrap()
    };
    assert!(reads_published_schema::<MongoSource>(&spec(false)));
    assert!(!reads_published_schema::<MongoSource>(&spec(true)));
    assert!(!reads_published_schema::<MySqlSource>(&spec(false)));
    // A stream that names no on_bad_value keeps the source's default.
    let names = || Some(vec!["_id".to_owned(), "_rescued_data".to_owned()]);
    assert_eq!(
        with_rescue(&spec(false), names(), NameFold::Exact, true).unwrap(),
        Some(vec!["_id".to_owned()])
    );
    assert!(with_rescue(&spec(false), names(), NameFold::Exact, false).is_err());
}
