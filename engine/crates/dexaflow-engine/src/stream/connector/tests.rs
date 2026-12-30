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
    let r = PostgresSource::request(&spec(&json!({})), &c, None, None).unwrap();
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
    let r = MySqlSource::request(&spec(&json!({})), &c, None, None).unwrap();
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
        let Err(RunError::Contract(why)) = MySqlSource::request(&spec(&json!({})), &c, None, None)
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
        let pg = PostgresSource::request(&s, &c, None, None).map(|_| ());
        let my = MySqlSource::request(&s, &c, None, None).map(|_| ());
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
    let r = MySqlSource::request(&s, &c, Some(&from), None).unwrap();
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
    let Err(RunError::Contract(why)) =
        MySqlSource::request(&s, &c, Some(&Cursor("not json".into())), None)
    else {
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
