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

/// A sink of a catalog that removes files no snapshot names, at an address
/// nothing answers on: any request it sent would fail as a store error.
fn removing_sink(unreferenced: Duration) -> ParquetSink {
    let mut c = dexaflow_sink_parquet::CatalogConfig::new(
        "http://127.0.0.1:9/catalog",
        vec!["sales".into()],
        "orders",
    );
    c.unreferenced_after = Some(unreferenced);
    c.timeout = Duration::from_secs(1);
    ParquetSink::new(
        Arc::new(object_store::memory::InMemory::new()),
        object_store::path::Path::from("t"),
        "memory:///t",
        WriterOptions::default(),
    )
    .with_catalog(c)
    .unwrap()
}

#[tokio::test]
async fn a_cursor_the_catalog_would_remove_fails_the_plan_before_any_request() {
    let sink = removing_sink(Duration::from_hours(72));
    let written = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
        "id",
        arrow_schema::DataType::Int64,
        false,
    )]));
    let long = Cursor("x".repeat(4097));
    let Err(RunError::Contract(m)) = sink.prepare(&written, Some(&long)).await else {
        panic!("a long cursor passed the plan")
    };
    assert!(m.contains("longer than 4096 bytes"), "{m}");
    // A cursor the table properties hold goes on to the catalog, which is
    // not there.
    let short = Cursor("x".repeat(4096));
    assert!(matches!(
        sink.prepare(&written, Some(&short)).await,
        Err(RunError::Failed(_))
    ));
}

#[test]
fn an_age_above_the_profiles_default_is_warned_once_at_plan() {
    let warned = |sink: &ParquetSink| {
        let mut out = Vec::new();
        let task = super::super::Identity::default();
        sink.warn_plan(&mut Log::new(
            &mut out,
            &task,
            "orders",
            super::super::Role::Plan,
        ));
        String::from_utf8(out).unwrap()
    };
    let mut c = dexaflow_sink_parquet::CatalogConfig::new(
        "https://dbc-1.cloud.databricks.com/api/2.1/unity-catalog/iceberg-rest",
        vec!["sales".into()],
        "orders",
    );
    c.auth = dexaflow_sink_parquet::CatalogAuth::Token("t0k".into());
    c.maintenance = dexaflow_sink_parquet::Maintenance::Catalog;
    let sink = |c: dexaflow_sink_parquet::CatalogConfig| {
        ParquetSink::new(
            Arc::new(object_store::memory::InMemory::new()),
            object_store::path::Path::from("t"),
            "memory:///t",
            WriterOptions::default(),
        )
        .with_catalog(c)
        .unwrap()
    };
    c.unreferenced_after = Some(Duration::from_hours(8 * 24));
    let line = warned(&sink(c.clone()));
    assert!(
        line.contains("unreferenced_days is above the catalog's default"),
        "{line}"
    );
    assert!(
        line.contains("\"days\":8") && line.contains("\"default_days\":7"),
        "{line}"
    );
    for same_or_lower in [7, 1] {
        c.unreferenced_after = Some(Duration::from_hours(same_or_lower * 24));
        assert_eq!(warned(&sink(c.clone())), "", "{same_or_lower}");
    }
}

#[test]
fn a_span_names_the_database_only_when_the_connection_has_one() {
    let names = |conn: serde_json::Value| -> Vec<String> {
        let conn: Connection = serde_json::from_value(conn).unwrap();
        MySqlSource::client_attributes(&conn, "plan")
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
    let attrs = PostgresSource::client_attributes(&conn, "copy");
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
        with_rescue(&spec(true), upper(), NameFold::Upper).unwrap(),
        Some(vec!["ID".to_owned()])
    );
    assert!(with_rescue(&spec(false), upper(), NameFold::Upper).is_err());
    // Under the stream's own spelling the upper case column is another.
    assert!(with_rescue(&spec(true), upper(), NameFold::Exact).is_err());
    assert_eq!(
        with_rescue(&spec(true), None, NameFold::Upper).unwrap(),
        None
    );
}
