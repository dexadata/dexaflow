#![allow(clippy::panic, clippy::unwrap_used, clippy::expect_used)]

use serde_json::{Value, json};

use super::*;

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
            &Budget::unlimited(),
        )
        .is_ok()
    );
    assert!(
        PostgresSource::build(
            &s,
            &conn(json!({"conn_type": "postgres", "host": "h"})),
            &Budget::unlimited(),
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
            MySqlSource::build(&s, &conn(c), &Budget::unlimited()).map(|_| ())
        } else {
            PostgresSource::build(&s, &conn(c), &Budget::unlimited()).map(|_| ())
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

#[test]
fn the_connectors_name_their_systems_for_the_spans() {
    assert_eq!(
        (PostgresSource::SYSTEM, PostgresSource::DEFAULT_PORT),
        ("postgresql", 5432)
    );
    assert_eq!(
        (MySqlSource::SYSTEM, MySqlSource::DEFAULT_PORT),
        ("mysql", 3306)
    );
    assert_eq!(PostgresSource::READ_OPERATION, "copy");
    assert_eq!(MySqlSource::READ_OPERATION, "execute");
    assert_eq!(PostgresSource::DEFAULT_DATABASE, "postgres");
    assert_eq!(MySqlSource::DEFAULT_DATABASE, "");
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

fn gcp(extras: &Value) -> Connection {
    conn(json!({"conn_type": "google_cloud_platform", "extras": extras}))
}

fn bq_spec(extra: &Value) -> StreamSpec {
    let mut s = json!({"source": {"conn_id": "src", "table": "shop.orders"}});
    for (k, x) in extra.as_object().unwrap() {
        s[k] = x.clone();
    }
    spec(&s)
}

#[test]
fn a_bigquery_request_reads_the_connections_project_unless_the_table_names_one() {
    use dexaflow_source_bigquery::{Mode as BqMode, UnknownTypes as BqUnknown};
    let c = gcp(&json!({"project": "bill"}));
    let r = BigQuerySource::request(&bq_spec(&json!({})), &c, None, None, NameFold::Exact).unwrap();
    assert_eq!(r.table.to_string(), "bill.shop.orders");
    assert_eq!(r.mode, BqMode::FullRefresh);
    assert_eq!(r.unknown_types, BqUnknown::Text);
    let r = BigQuerySource::request(
        &bq_spec(&json!({"source": {"conn_id": "src", "table": "bigquery-public-data.samples.shakespeare"}})),
        &c,
        None,
        None,
        NameFold::Exact,
    )
    .unwrap();
    assert_eq!(
        r.table.to_string(),
        "bigquery-public-data.samples.shakespeare"
    );
    let r = BigQuerySource::request(
        &bq_spec(&json!({"unknown_types": "fail"})),
        &c,
        None,
        Some(vec!["ID".into()]),
        NameFold::Upper,
    )
    .unwrap();
    assert_eq!(r.unknown_types, BqUnknown::Fail);
    assert_eq!(
        (r.previous_columns, r.name_fold),
        (Some(vec!["ID".to_owned()]), NameFold::Upper)
    );
    for (c, s, says) in [
        (gcp(&json!({})), bq_spec(&json!({})), "project extra"),
        (
            c.clone(),
            bq_spec(&json!({"source": {"conn_id": "src", "table": "orders"}})),
            "not dataset.table",
        ),
    ] {
        let Err(RunError::Contract(why)) =
            BigQuerySource::request(&s, &c, None, None, NameFold::Exact)
        else {
            panic!("{says}");
        };
        assert!(why.contains(says), "{why}");
    }
    let Err(RunError::Unsupported(why)) = BigQuerySource::request(
        &bq_spec(&json!({"source": {"conn_id": "src", "query": "SELECT 1"}})),
        &c,
        None,
        None,
        NameFold::Exact,
    ) else {
        panic!("a query must be refused");
    };
    assert!(why.contains("source.query"), "{why}");
    let Err(RunError::Unsupported(why)) = BigQuerySource::request(
        &bq_spec(&json!({"on_bad_value": "rescue"})),
        &c,
        None,
        None,
        NameFold::Exact,
    ) else {
        panic!("rescue must be refused");
    };
    assert!(why.contains("on_bad_value: rescue"), "{why}");
}

#[test]
fn a_bigquery_incremental_request_starts_past_its_own_cursor_only() {
    use dexaflow_source_bigquery::{CursorValue as BqCursor, Mode as BqMode};
    let c = gcp(&json!({"project": "bill"}));
    let s = bq_spec(&json!({"mode": "append", "cursor_column": "ts", "safety_lag_seconds": 60}));
    let from = BqCursor::Timestamp(1_000).to_cursor();
    // An instant is stored under the tag every source gives one.
    assert_eq!(from, CursorValue::TimestampTz(1_000).to_cursor());
    let r = BigQuerySource::request(&s, &c, Some(&from), None, NameFold::Exact).unwrap();
    assert_eq!(
        r.mode,
        BqMode::Incremental {
            cursor: "ts".into(),
            safety_lag: Duration::from_secs(60),
            previous_bound: Some(BqCursor::Timestamp(1_000)),
        }
    );
    let r = BigQuerySource::request(
        &bq_spec(&json!({"mode": "append", "cursor_column": "ts"})),
        &c,
        None,
        None,
        NameFold::Exact,
    )
    .unwrap();
    let BqMode::Incremental { safety_lag, .. } = r.mode else {
        panic!("{:?}", r.mode)
    };
    assert_eq!(safety_lag, DEFAULT_SAFETY_LAG);
    let other = CursorValue::Integer(41).to_cursor();
    let Err(RunError::Contract(why)) =
        BigQuerySource::request(&s, &c, Some(&other), None, NameFold::Exact)
    else {
        panic!("an integer cursor must be refused");
    };
    assert!(why.contains("not a BigQuery cursor"), "{why}");
}

// The client connects lazily, on the runtime the task runs on.
#[tokio::test]
async fn a_bigquery_source_builds_on_a_google_connection_within_the_budget() {
    let s = bq_spec(&json!({}));
    let budget = Budget::of(Some(512 << 20)).unwrap();
    let src = BigQuerySource::build(&s, &gcp(&json!({"project": "bill"})), &budget).unwrap();
    let shown = format!("{src:?}");
    assert!(shown.contains("billing_project: \"bill\""), "{shown}");
    // A 512 MiB pod reads one stream at a time.
    assert!(shown.contains("reads: 1,"), "{shown}");
    let wide =
        BigQuerySource::build(&s, &gcp(&json!({"project": "bill"})), &Budget::unlimited()).unwrap();
    assert!(format!("{wide:?}").contains("reads: 4,"), "{wide:?}");
    for (c, says) in [
        (gcp(&json!({})), "project extra"),
        (
            gcp(&json!({"project": "bill", "bigquery_storage_endpoint": "http://example.com"})),
            "bigquery_storage_endpoint",
        ),
        (
            gcp(&json!({"project": "bill", "keyfile_dict": "{\"not\": \"a key\"}"})),
            "connection src:",
        ),
    ] {
        let Err(RunError::Contract(why)) = BigQuerySource::build(&s, &c, &budget) else {
            panic!("{says}");
        };
        assert!(why.contains(says), "{why}");
    }
    let Err(RunError::Unsupported(why)) = BigQuerySource::build(
        &s,
        &conn(json!({"conn_type": "postgres", "host": "h"})),
        &budget,
    ) else {
        panic!("a Postgres connection must be refused");
    };
    assert!(why.contains("Google Cloud connection"), "{why}");
    BigQuerySource::build(
        &s,
        &gcp(&json!({"project": "bill", "bigquery_storage_endpoint": "http://127.0.0.1:9060"})),
        &budget,
    )
    .unwrap();
    assert_eq!(
        (BigQuerySource::SYSTEM, BigQuerySource::DEFAULT_PORT),
        ("gcp.bigquery", 443)
    );
    assert_eq!(BigQuerySource::READ_OPERATION, "ReadRows");
    assert_eq!(BigQuerySource::DEFAULT_DATABASE, "");
}

#[test]
fn bigquery_errors_a_retry_repeats_exit_3_and_the_others_retry() {
    use dexaflow_source_bigquery::Error as BqError;
    let change = BigQuerySource::plan_error(BqError::SchemaChanged {
        table: "p.d.t".into(),
        change: dexaflow_source_contract::SchemaChange::Added("n".into()),
    });
    let Error::SchemaMismatch(m) = change else {
        panic!("{change:?}")
    };
    assert!(m.contains("on_schema_change decides"), "{m}");
    for e in [
        BqError::InvalidRequest("x".into()),
        BqError::UnsupportedType("x".into()),
        BqError::SessionExpired {
            session: "s".into(),
            expired_at_micros: 0,
        },
        BqError::TooLarge {
            stream: "s".into(),
            bytes: 2,
            limit: 1,
        },
        BqError::Api {
            code: "PermissionDenied".into(),
            message: "no".into(),
            transient: false,
        },
    ] {
        let shown = e.to_string();
        let got = BigQuerySource::read_error(e);
        assert!(matches!(&got, Error::Invalid(m) if *m == shown), "{got:?}");
    }
    for e in [
        BqError::Api {
            code: "Unavailable".into(),
            message: "later".into(),
            transient: true,
        },
        BqError::Credentials("metadata server".into()),
    ] {
        let got = BigQuerySource::plan_error(e);
        assert!(
            !matches!(got, Error::Invalid(_) | Error::SchemaMismatch(_)),
            "{got:?}"
        );
    }
}

#[test]
fn bigquery_reads_a_column_the_sink_cannot_hold_as_text() {
    let mut r = BigQuerySource::request(
        &bq_spec(&json!({})),
        &gcp(&json!({"project": "bill"})),
        None,
        None,
        NameFold::Exact,
    )
    .unwrap();
    assert!(BigQuerySource::read_as_text(&mut r, vec!["t".into()]));
    assert!(r.text_columns.contains("t"));
}

#[tokio::test]
async fn a_bigquery_read_reports_its_bytes_and_warns_off_the_estimate_only_when_whole() {
    use dexaflow_engine_core::{Estimate, Source};
    let src = BigQuerySource::build(
        &bq_spec(&json!({})),
        &gcp(&json!({"project": "bill"})),
        &Budget::unlimited(),
    )
    .unwrap();
    let plan = dexaflow_source_bigquery::Plan {
        table: dexaflow_source_bigquery::TableRef::new("p", "d", "t").unwrap(),
        session: "s".into(),
        expires_micros: i64::MAX,
        snapshot_micros: 0,
        arrow_schema: Vec::new(),
        columns: Vec::new(),
        window: None,
        splits: Vec::new(),
        connections: 1,
        estimate: Estimate {
            rows: 5000,
            ..Estimate::default()
        },
    };
    let session = src.open(&plan).await.unwrap();
    let (fields, warning) = BigQuerySource::read_report(&plan, &session, true);
    let names: Vec<&str> = fields.iter().map(|(k, _)| *k).collect();
    assert_eq!(names, ["wire_bytes", "uncompressed_bytes", "reconnects"]);
    assert!(fields.iter().all(|(_, v)| *v == json!(0)), "{fields:?}");
    let warning = warning.unwrap();
    assert!(
        warning.contains("read 0 rows") && warning.contains("5000"),
        "{warning}"
    );
    // A task that read a share of the splits cannot compare its rows.
    assert_eq!(BigQuerySource::read_report(&plan, &session, false).1, None);
    assert_eq!(
        <dexaflow_source_bigquery::Plan as Planned>::arrow_schema(&plan)
            .fields()
            .len(),
        0
    );
    assert_eq!(
        plan.split_reason(),
        "one split per stream of the read session the service made"
    );
}

#[test]
fn a_bigquery_plan_names_the_columns_it_reads_as_text_with_their_type() {
    use dexaflow_source_bigquery::PlannedColumn;
    let col = |name: &str, source_type: &str, as_text| PlannedColumn {
        name: name.into(),
        source_type: source_type.into(),
        as_text,
        nullable: true,
    };
    let plan = dexaflow_source_bigquery::Plan {
        table: dexaflow_source_bigquery::TableRef::new("p", "d", "t").unwrap(),
        session: String::new(),
        expires_micros: 0,
        snapshot_micros: 0,
        arrow_schema: Vec::new(),
        columns: vec![
            col("id", "INT64", false),
            col("big", "BIGNUMERIC", true),
            col("tags", "ARRAY", true),
        ],
        window: None,
        splits: Vec::new(),
        connections: 1,
        estimate: dexaflow_engine_core::Estimate::default(),
    };
    assert_eq!(plan.text_columns(), ["big (BIGNUMERIC)", "tags (ARRAY)"]);
}
