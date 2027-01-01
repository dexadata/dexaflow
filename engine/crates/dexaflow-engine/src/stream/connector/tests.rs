#![allow(clippy::panic, clippy::unwrap_used, clippy::expect_used)]

use serde_json::{Value, json};

use super::*;
use dexaflow_source_contract::BatchLimits;

fn spec(extra: &Value) -> StreamSpec {
    let mut v = json!({
        "name": "orders",
        "role": "plan",
        "source": {"conn_id": "src", "table": "orders"},
        "sink": {"conn_id": "lake", "path": "p"},
        "mode": "replace",
    });
    for (k, x) in extra.as_object().unwrap() {
        v[k] = x.clone();
    }
    serde_json::from_value(v).unwrap()
}

fn conn(v: Value) -> Connection {
    serde_json::from_value(v).unwrap()
}

#[test]
fn a_postgres_request_reads_public_unless_the_table_names_a_schema() {
    let c = conn(json!({"conn_type": "postgres", "host": "h"}));
    let r = PostgresSource::request(&spec(&json!({})), &c, None, None, NameFold::Exact).unwrap();
    assert_eq!(
        (r.table.schema.as_str(), r.table.name.as_str()),
        ("public", "orders")
    );
    assert_eq!(r.mode, Mode::FullRefresh);
    assert!(!r.spread);
    let r = PostgresSource::request(
        &spec(&json!({"source": {"conn_id": "src", "table": "sales.orders"}, "data_tasks": 3})),
        &c,
        None,
        None,
        NameFold::Exact,
    )
    .unwrap();
    assert_eq!(
        (r.table.schema.as_str(), r.table.name.as_str()),
        ("sales", "orders")
    );
    assert!(r.spread);
}

#[test]
fn a_mysql_request_reads_the_connections_database_unless_the_table_names_one() {
    let c = conn(json!({"conn_type": "mysql", "host": "h", "database": "shop"}));
    let r = MySqlSource::request(&spec(&json!({})), &c, None, None, NameFold::Exact).unwrap();
    assert_eq!(
        (r.table.database.as_str(), r.table.name.as_str()),
        ("shop", "orders")
    );
    assert!(!r.spread);
    let r = MySqlSource::request(
        &spec(&json!({"source": {"conn_id": "src", "table": "crm.orders"}, "data_tasks": 2})),
        &c,
        None,
        None,
        NameFold::Exact,
    )
    .unwrap();
    assert_eq!(
        (r.table.database.as_str(), r.table.name.as_str()),
        ("crm", "orders")
    );
    assert!(r.spread);
    for c in [
        conn(json!({"conn_type": "mysql", "host": "h"})),
        conn(json!({"conn_type": "mysql", "host": "h", "database": ""})),
    ] {
        let Err(RunError::Contract(why)) =
            MySqlSource::request(&spec(&json!({})), &c, None, None, NameFold::Exact)
        else {
            panic!("a table without a database must be refused");
        };
        assert!(why.contains("database.table"), "{why}");
        assert!(why.starts_with("connection src:"), "{why}");
    }
}

#[test]
fn a_source_query_is_not_read() {
    let s = spec(&json!({"source": {"conn_id": "src", "query": "SELECT 1"}}));
    for c in [
        conn(json!({"conn_type": "postgres", "host": "h"})),
        conn(json!({"conn_type": "mysql", "host": "h", "database": "d"})),
    ] {
        let pg = PostgresSource::request(&s, &c, None, None, NameFold::Exact).map(|_| ());
        let my = MySqlSource::request(&s, &c, None, None, NameFold::Exact).map(|_| ());
        for r in [pg, my] {
            let Err(RunError::Unsupported(why)) = r else {
                panic!("{r:?}");
            };
            assert!(why.contains("source.query"), "{why}");
        }
    }
}

#[test]
fn an_incremental_request_starts_past_the_stored_cursor() {
    let c = conn(json!({"conn_type": "mysql", "host": "h", "database": "d"}));
    let s = spec(&json!({"mode": "append", "cursor_column": "id", "safety_lag_seconds": 5}));
    let from = CursorValue::Integer(41).to_cursor();
    let r = MySqlSource::request(&s, &c, Some(&from), None, NameFold::Exact).unwrap();
    assert_eq!(
        r.mode,
        Mode::Incremental {
            cursor: "id".into(),
            safety_lag: Duration::from_secs(5),
            previous_bound: Some(CursorValue::Integer(41)),
        }
    );
    let r = MySqlSource::request(
        &spec(&json!({"mode": "append", "cursor_column": "id"})),
        &c,
        None,
        None,
        NameFold::Exact,
    )
    .unwrap();
    assert_eq!(
        r.mode,
        Mode::Incremental {
            cursor: "id".into(),
            safety_lag: DEFAULT_SAFETY_LAG,
            previous_bound: None,
        }
    );
    let Err(RunError::Contract(why)) = MySqlSource::request(
        &s,
        &c,
        Some(&Cursor("not json".into())),
        None,
        NameFold::Exact,
    ) else {
        panic!("a cursor of another source must be refused");
    };
    assert!(why.contains("not a cursor of this source"), "{why}");
}

#[test]
fn connections_build_their_sources_or_say_why_not() {
    let s = spec(&json!({}));
    assert!(
        MySqlSource::build(
            &s,
            &conn(json!({"conn_type": "mysql", "host": "h", "extras": {"ssl-mode": "DISABLED"}})),
            BatchLimits::default(),
            &dexaflow_engine_core::WorkRegistry::new(),
        )
        .is_ok()
    );
    assert!(
        PostgresSource::build(
            &s,
            &conn(json!({"conn_type": "postgres", "host": "h"})),
            BatchLimits::default(),
            &dexaflow_engine_core::WorkRegistry::new(),
        )
        .is_ok()
    );
    for (c, says) in [
        (json!({"conn_type": "mysql"}), "no host"),
        (
            json!({"conn_type": "mysql", "host": "h", "extras": {"ssl-mode": "PREFERRED"}}),
            "PREFERRED",
        ),
        (json!({"conn_type": "postgres"}), "no host"),
    ] {
        let r = if c["conn_type"] == "mysql" {
            MySqlSource::build(
                &s,
                &conn(c),
                BatchLimits::default(),
                &dexaflow_engine_core::WorkRegistry::new(),
            )
            .map(|_| ())
        } else {
            PostgresSource::build(
                &s,
                &conn(c),
                BatchLimits::default(),
                &dexaflow_engine_core::WorkRegistry::new(),
            )
            .map(|_| ())
        };
        let Err(RunError::Contract(why)) = r else {
            panic!("{r:?}");
        };
        assert!(
            why.starts_with("connection src:") && why.contains(says),
            "{why}"
        );
    }
}

fn attrs(v: &[KeyValue]) -> Vec<(String, String)> {
    v.iter()
        .map(|kv| (kv.key.to_string(), kv.value.to_string()))
        .collect()
}

fn pairs(v: &[(&str, &str)]) -> Vec<(String, String)> {
    v.iter()
        .map(|(k, x)| ((*k).to_owned(), (*x).to_owned()))
        .collect()
}

#[test]
fn the_connectors_name_their_systems_for_the_spans() {
    let pg = conn(json!({"conn_type": "postgres", "host": "h"}));
    assert_eq!(
        attrs(&PostgresSource::client_attributes(&pg, "copy")),
        pairs(&[
            ("db.system.name", "postgresql"),
            ("db.operation.name", "copy"),
            ("db.namespace", "postgres"),
            ("server.address", "h"),
            ("server.port", "5432"),
        ])
    );
    // A MySQL connection without a database names none.
    let my = conn(json!({"conn_type": "mysql", "port": 3307}));
    assert_eq!(
        attrs(&MySqlSource::client_attributes(&my, "execute")),
        pairs(&[
            ("db.system.name", "mysql"),
            ("db.operation.name", "execute"),
            ("server.port", "3307"),
        ])
    );
    let my = conn(json!({"conn_type": "mysql", "database": "shop"}));
    assert!(
        attrs(&MySqlSource::client_attributes(&my, "plan"))
            .contains(&("db.namespace".to_owned(), "shop".to_owned()))
    );
    assert_eq!(PostgresSource::READ_OPERATION, "copy");
    assert_eq!(MySqlSource::READ_OPERATION, "execute");
    assert_eq!(ObjectStoreSource::READ_OPERATION, "read");
    // A store has no database: the operation, and a bucket's provider.
    for (t, provider) in [("fs", None), ("gcs", Some("gcp")), ("aws", Some("aws"))] {
        let mut want = vec![("dexaflow.source.operation", "read")];
        want.extend(provider.map(|p| ("cloud.provider", p)));
        assert_eq!(
            attrs(&ObjectStoreSource::client_attributes(
                &conn(json!({"conn_type": t})),
                "read"
            )),
            pairs(&want),
            "{t}"
        );
    }
}

#[test]
fn both_requests_carry_the_published_names_in_the_sinks_fold() {
    let published = || Some(vec!["ID".to_owned(), "AMOUNT".to_owned()]);
    let pg = PostgresSource::request(
        &spec(&json!({})),
        &conn(json!({"conn_type": "postgres", "host": "h"})),
        None,
        published(),
        NameFold::Upper,
    )
    .unwrap();
    assert_eq!(
        (pg.previous_columns, pg.name_fold),
        (published(), NameFold::Upper)
    );
    let my = MySqlSource::request(
        &spec(&json!({"source": {"conn_id": "src", "table": "crm.orders"}})),
        &conn(json!({"conn_type": "mysql", "host": "h"})),
        None,
        published(),
        NameFold::Lower,
    )
    .unwrap();
    assert_eq!(
        (my.previous_columns, my.name_fold),
        (published(), NameFold::Lower)
    );
}

#[test]
fn a_mysql_stream_that_asks_for_the_rescue_column_is_refused() {
    let Err(RunError::Unsupported(why)) = MySqlSource::request(
        &spec(
            &json!({"source": {"conn_id": "src", "table": "crm.orders"}, "on_bad_value": "rescue"}),
        ),
        &conn(json!({"conn_type": "mysql", "host": "h"})),
        None,
        None,
        NameFold::Exact,
    ) else {
        panic!("rescue must be refused");
    };
    assert!(why.contains("on_bad_value: rescue"), "{why}");
}

#[test]
fn a_refused_schema_change_is_a_mismatch_and_only_a_policy_change_names_the_policy() {
    use dexaflow_source_contract::SchemaChange as Change;
    let added = Change::Added("n".into());
    let collision = Change::FoldCollision {
        first: "Amount".into(),
        second: "AMOUNT".into(),
        stored: "AMOUNT".into(),
    };
    let pg = |change| {
        PostgresSource::plan_error(dexaflow_source_postgres::Error::SchemaChanged {
            table: "t".into(),
            change,
        })
    };
    let my = |change| {
        MySqlSource::plan_error(dexaflow_source_mysql::Error::SchemaChanged {
            table: "t".into(),
            change,
        })
    };
    for e in [pg(added.clone()), my(added)] {
        let Error::SchemaMismatch(m) = e else {
            panic!("{e:?}")
        };
        assert!(m.contains("on_schema_change decides"), "{m}");
    }
    for e in [pg(collision.clone()), my(collision)] {
        let Error::SchemaMismatch(m) = e else {
            panic!("{e:?}")
        };
        assert!(m.contains("both stored as \"AMOUNT\""), "{m}");
        assert!(!m.contains("on_schema_change"), "{m}");
    }
}

#[test]
fn only_postgres_reads_a_column_the_sink_cannot_hold_as_its_text() {
    let mut pg = PostgresSource::request(
        &spec(&json!({})),
        &conn(json!({"conn_type": "postgres", "host": "h"})),
        None,
        None,
        NameFold::Exact,
    )
    .unwrap();
    assert!(PostgresSource::read_as_text(&mut pg, vec!["geo".into()]));
    assert!(pg.text_columns.contains("geo"));
    let mut my = MySqlSource::request(
        &spec(&json!({"source": {"conn_id": "src", "table": "crm.orders"}})),
        &conn(json!({"conn_type": "mysql", "host": "h"})),
        None,
        None,
        NameFold::Exact,
    )
    .unwrap();
    let before = my.clone();
    assert!(!MySqlSource::read_as_text(&mut my, vec!["geo".into()]));
    assert_eq!(my, before);
}

fn file_spec(extra: &Value) -> StreamSpec {
    let mut s = json!({"source": {"conn_id": "files", "table": "in/orders"}});
    for (k, x) in extra.as_object().unwrap() {
        s[k] = x.clone();
    }
    spec(&s)
}

fn file_request(
    spec: &StreamSpec,
    conn: &Connection,
    from: Option<&Cursor>,
) -> Result<dexaflow_source_object_store::PlanRequest, RunError> {
    ObjectStoreSource::request(spec, conn, from, None, NameFold::Exact)
}

#[test]
fn a_file_request_reads_the_prefix_under_the_connection_by_its_extension() {
    use dexaflow_source_object_store::{FileCursor, LAST_MODIFIED};
    let dir = conn(json!({"conn_type": "fs", "extras": {"path": "/data/lake"}}));
    let r = file_request(&file_spec(&json!({})), &dir, None).unwrap();
    assert_eq!(r.dataset, "data/lake/in/orders");
    assert_eq!(r.format, Format::Detect);
    assert_eq!(r.mode, Mode::FullRefresh);
    assert_eq!(r.previous_read, vec![]);
    let bucket = conn(
        json!({"conn_type": "aws", "user": "", "extras": {"path": "s3://b/raw", "region_name": "us-east-1"}}),
    );
    let r = file_request(&file_spec(&json!({})), &bucket, None).unwrap();
    assert_eq!(r.dataset, "raw/in/orders");
    // Incremental by the files' own time, past the stored cursor.
    let inc = file_spec(
        &json!({"mode": "append", "cursor_column": LAST_MODIFIED, "safety_lag_seconds": 7, "on_schema_change": "add_columns"}),
    );
    let stored = FileCursor {
        bound: CursorValue::TimestampTz(9),
        read_in_lag: vec![dexaflow_source_object_store::ReadObject {
            path: "data/lake/in/orders/a.parquet".into(),
            version: "e1".into(),
        }],
    };
    let r = file_request(&inc, &dir, Some(&stored.to_cursor())).unwrap();
    assert_eq!(
        r.mode,
        Mode::Incremental {
            cursor: LAST_MODIFIED.into(),
            safety_lag: Duration::from_secs(7),
            previous_bound: Some(CursorValue::TimestampTz(9)),
        }
    );
    assert_eq!(r.previous_read, stored.read_in_lag);
    assert_eq!(r.on_schema_change, OnSchemaChange::AddColumns);
    let r = file_request(&inc, &dir, None).unwrap();
    assert!(matches!(
        r.mode,
        Mode::Incremental { previous_bound: None, safety_lag, .. } if safety_lag == Duration::from_secs(7)
    ));
    // Unset, the lag is the stream default.
    let r = file_request(
        &file_spec(&json!({"mode": "append", "cursor_column": LAST_MODIFIED})),
        &dir,
        None,
    )
    .unwrap();
    assert!(matches!(
        r.mode,
        Mode::Incremental { safety_lag, .. } if safety_lag == DEFAULT_SAFETY_LAG
    ));
}

#[test]
fn a_file_request_refuses_what_files_cannot_be_read_by() {
    let dir = conn(json!({"conn_type": "fs", "extras": {"path": "/data/lake"}}));
    let inc = file_spec(&json!({"mode": "append", "cursor_column": "_last_modified"}));
    // A cursor of another source, another cursor column, a query, a path
    // that leaves the connection, the rescue column.
    let e = file_request(&inc, &dir, Some(&CursorValue::Integer(1).to_cursor())).unwrap_err();
    assert!(matches!(e, RunError::Failed(Error::Invalid(_))), "{e:?}");
    let e = file_request(
        &file_spec(&json!({"mode": "append", "cursor_column": "updated_at"})),
        &dir,
        None,
    )
    .unwrap_err();
    assert!(
        matches!(&e, RunError::Unsupported(w) if w.contains("_last_modified") && w.contains("updated_at")),
        "{e:?}"
    );
    let e = file_request(
        &spec(&json!({"source": {"conn_id": "files", "query": "select 1"}})),
        &dir,
        None,
    )
    .unwrap_err();
    assert!(
        matches!(&e, RunError::Unsupported(w) if w.contains("source.table")),
        "{e:?}"
    );
    let e = file_request(
        &file_spec(&json!({"source": {"conn_id": "files", "table": "../x"}})),
        &dir,
        None,
    )
    .unwrap_err();
    assert!(
        matches!(&e, RunError::Contract(w) if w.contains("source.table")),
        "{e:?}"
    );
    let e = file_request(&file_spec(&json!({"on_bad_value": "rescue"})), &dir, None).unwrap_err();
    assert!(
        matches!(&e, RunError::Unsupported(w) if w.contains("on_bad_value")),
        "{e:?}"
    );
}

#[test]
fn a_file_source_opens_its_store_as_the_sink_does() {
    let dir = conn(json!({"conn_type": "fs", "extras": {"path": "/data/lake"}}));
    assert!(
        ObjectStoreSource::build(
            &file_spec(&json!({})),
            &dir,
            BatchLimits::default(),
            &dexaflow_engine_core::WorkRegistry::new()
        )
        .is_ok()
    );
    let e = ObjectStoreSource::build(
        &file_spec(&json!({})),
        &conn(json!({"conn_type": "ftp"})),
        BatchLimits::default(),
        &dexaflow_engine_core::WorkRegistry::new(),
    )
    .unwrap_err();
    assert!(
        matches!(&e, RunError::Unsupported(w) if w.starts_with("no source connector")),
        "{e:?}"
    );
    // The endpoint rule of the sink: the pod's AWS session credentials
    // take no custom endpoint, a GCS account only a loopback one.
    for c in [
        json!({"conn_type": "aws", "extras": {"path": "s3://b/p", "region_name": "us-east-1", "endpoint_url": "http://127.0.0.1:9000"}}),
        json!({"conn_type": "gcs", "extras": {"path": "gs://b/p", "endpoint_url": "https://storage.example.com"}}),
    ] {
        for e in [
            ObjectStoreSource::build(
                &file_spec(&json!({})),
                &conn(c.clone()),
                BatchLimits::default(),
                &dexaflow_engine_core::WorkRegistry::new(),
            )
            .unwrap_err(),
            file_request(&file_spec(&json!({})), &conn(c), None).unwrap_err(),
        ] {
            assert!(
                matches!(&e, RunError::Contract(w) if w.contains("connection files: the endpoint_url extra")),
                "{e:?}"
            );
        }
    }
    assert!(is_file_source("gcs") && is_file_source("fs") && !is_file_source("mysql"));
}

#[test]
fn a_file_request_carries_the_published_names_in_the_sinks_fold() {
    let dir = conn(json!({"conn_type": "fs", "extras": {"path": "/data/lake"}}));
    let r = ObjectStoreSource::request(
        &file_spec(&json!({})),
        &dir,
        None,
        Some(vec!["ID".to_owned()]),
        NameFold::Upper,
    )
    .unwrap();
    assert_eq!(r.previous_columns, Some(vec!["ID".to_owned()]));
    assert_eq!(r.name_fold, NameFold::Upper);
    assert_eq!(r.previous_schema, None);
    let mut before = r.clone();
    assert!(!ObjectStoreSource::read_as_text(
        &mut before,
        vec!["geo".into()]
    ));
    assert_eq!(before, r);
}

#[test]
fn a_file_error_that_every_retry_repeats_is_invalid_and_a_store_error_is_not() {
    use dexaflow_source_object_store::Error as F;
    let changed = || F::ObjectChanged { path: "a".into() };
    let format = || F::Format {
        path: "a".into(),
        reason: "r".into(),
    };
    let refused = || F::Refused {
        column: "c".into(),
        reason: "r".into(),
    };
    let value = || F::Value {
        path: "a".into(),
        column: "c".into(),
        row: 1,
        reason: "r".into(),
    };
    let schema = || F::SchemaChanged {
        dataset: "d".into(),
        change: dexaflow_source_contract::SchemaChange::Added("n".into()),
    };
    let invalid = || F::InvalidRequest("r".into());
    let store = || {
        F::Store(object_store::Error::NotImplemented {
            operation: "get".into(),
            implementer: "test".into(),
        })
    };
    for e in [format(), refused(), invalid()] {
        assert!(matches!(
            ObjectStoreSource::plan_error(e),
            Error::Invalid(_)
        ));
    }
    assert!(matches!(
        ObjectStoreSource::plan_error(schema()),
        Error::SchemaMismatch(m) if m.contains("on_schema_change decides")
    ));
    for e in [changed(), value()] {
        assert!(!matches!(
            ObjectStoreSource::plan_error(e),
            Error::Invalid(_)
        ));
    }
    assert!(!matches!(
        ObjectStoreSource::plan_error(store()),
        Error::Invalid(_)
    ));
    for e in [changed(), format(), refused(), value(), schema(), invalid()] {
        assert!(matches!(
            ObjectStoreSource::read_error(e),
            Error::Invalid(_)
        ));
    }
    assert!(!matches!(
        ObjectStoreSource::read_error(store()),
        Error::Invalid(_)
    ));
}
