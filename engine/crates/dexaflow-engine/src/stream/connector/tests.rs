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
fn a_mongodb_request_reads_the_connections_database_unless_the_table_names_one() {
    let c = conn(json!({"conn_type": "mongo", "host": "h", "database": "shop"}));
    let r = MongoSource::request(&spec(&json!({})), &c, None, None, NameFold::Exact).unwrap();
    assert_eq!(
        (r.collection.database.as_str(), r.collection.name.as_str()),
        ("shop", "orders")
    );
    assert_eq!(r.mode, Mode::FullRefresh);
    assert_eq!(r.on_bad_value, dexaflow_source_mongodb::OnBadValue::Rescue);
    assert_eq!(r.unknown_types, dexaflow_source_mongodb::UnknownTypes::Text);
    // The stream's settings, the published names and the sink's fold.
    let r = MongoSource::request(
        &spec(&json!({"on_bad_value": "fail", "unknown_types": "fail"})),
        &c,
        None,
        Some(vec!["_ID".to_owned()]),
        NameFold::Upper,
    )
    .unwrap();
    assert_eq!(r.on_bad_value, dexaflow_source_mongodb::OnBadValue::Fail);
    assert_eq!(r.unknown_types, dexaflow_source_mongodb::UnknownTypes::Fail);
    assert_eq!(r.published_columns, Some(vec!["_ID".to_owned()]));
    assert_eq!(r.name_fold, NameFold::Upper);
    const { assert!(MongoSource::RESCUES_BY_DEFAULT && MongoSource::READS_PUBLISHED_SCHEMA) };
    // A source with a schema of its own keeps the defaults.
    const { assert!(!MySqlSource::RESCUES_BY_DEFAULT && !MySqlSource::READS_PUBLISHED_SCHEMA) };
    let mut my = MySqlSource::request(
        &spec(&json!({})),
        &conn(json!({"conn_type": "mysql", "host": "h", "database": "shop"})),
        None,
        None,
        NameFold::Exact,
    )
    .unwrap();
    MySqlSource::with_published_schema(&mut my, std::sync::Arc::new(arrow_schema::Schema::empty()));
    let mut r = r;
    let schema = std::sync::Arc::new(arrow_schema::Schema::empty());
    MongoSource::with_published_schema(&mut r, schema.clone());
    assert_eq!(r.published, Some(schema));
    let r = MongoSource::request(
        &spec(&json!({"source": {"conn_id": "src", "table": "crm.orders.archive"}})),
        &conn(json!({"conn_type": "mongo", "host": "h"})),
        None,
        None,
        NameFold::Exact,
    )
    .unwrap();
    assert_eq!(
        (r.collection.database.as_str(), r.collection.name.as_str()),
        ("crm", "orders.archive")
    );
    let r = MongoSource::request(
        &spec(&json!({"source": {"conn_id": "src", "table": "crm.orders"}})),
        &c,
        None,
        None,
        NameFold::Exact,
    )
    .unwrap();
    assert_eq!(
        r.collection.database, "crm",
        "a dotted table names its database"
    );
    let Err(RunError::Contract(why)) = MongoSource::request(
        &spec(&json!({})),
        &conn(json!({"conn_type": "mongo", "host": "h"})),
        None,
        None,
        NameFold::Exact,
    ) else {
        panic!("a collection without a database must be refused");
    };
    assert!(why.contains("database.collection"), "{why}");
    let Err(RunError::Contract(why)) = MongoSource::build(
        &spec(&json!({})),
        &conn(json!({"conn_type": "mongo", "host": "h", "extras": {"allow_insecure": true}})),
        BatchLimits::default(),
    ) else {
        panic!("an insecure connection must be refused");
    };
    assert!(why.starts_with("connection src:"), "{why}");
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
        )
        .is_ok()
    );
    assert!(
        PostgresSource::build(
            &s,
            &conn(json!({"conn_type": "postgres", "host": "h"})),
            BatchLimits::default(),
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
            MySqlSource::build(&s, &conn(c), BatchLimits::default()).map(|_| ())
        } else {
            PostgresSource::build(&s, &conn(c), BatchLimits::default()).map(|_| ())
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

#[test]
fn mongodb_errors_a_retry_repeats_exit_3_and_driver_errors_may_pass() {
    use dexaflow_source_mongodb::Error as MongoError;
    let changed = || MongoError::SchemaChanged {
        collection: "db.c".into(),
        change: "column \"b\" was added".into(),
    };
    assert!(matches!(
        MongoSource::plan_error(changed()),
        Error::SchemaMismatch(_)
    ));
    assert!(matches!(
        MongoSource::read_error(changed()),
        Error::Invalid(_)
    ));
    for e in [
        || MongoError::Invalid("x".into()),
        || MongoError::SnapshotTooOld("t".into()),
    ] {
        assert!(matches!(MongoSource::plan_error(e()), Error::Invalid(_)));
        assert!(matches!(MongoSource::read_error(e()), Error::Invalid(_)));
    }
    let driver = || MongoError::Driver("connection reset".into());
    assert!(matches!(MongoSource::plan_error(driver()), Error::Store(_)));
    assert!(matches!(MongoSource::read_error(driver()), Error::Store(_)));
}
