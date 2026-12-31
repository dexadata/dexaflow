//! The Snowflake warehouse operations against hand-written SQL API answers
//! (not a recorded session, ADR 0135 item 3).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "tests"
)]

mod common;

use dexaflow_engine_core::{
    CommitId, Cursor, Error, Expected, LoadMode, StreamIdentity, StreamRef,
};
use dexaflow_engine_credentials::StaticToken;
use dexaflow_sink_snowflake::{Layout, LayoutSpec, Snowflake, SnowflakeTable};
use dexaflow_sink_warehouse::{Publish, PublishOutcome, Tables, Warehouse};
use serde_json::json;

const URL: &str = "s3://bucket/staging";

fn wh(s: &common::Server) -> Snowflake<StaticToken> {
    Snowflake::new(common::api(s), "LAKE.RAW.DEXAFLOW_STAGE", URL).unwrap()
}

#[test]
fn a_table_names_its_database_and_schema() {
    let t = SnowflakeTable::parse(r#"lake."Raw".orders"#).unwrap();
    assert_eq!((t.database(), t.schema()), ("LAKE", "Raw"));
}

fn tables() -> Tables<SnowflakeTable> {
    Tables::of(SnowflakeTable::parse("lake.raw.orders").unwrap()).unwrap()
}

fn id(c: char) -> CommitId {
    CommitId::parse(&c.to_string().repeat(64)).unwrap()
}

fn identity() -> StreamIdentity {
    StreamIdentity {
        stream: StreamRef::new("t", "d", "orders").unwrap(),
        mode: LoadMode::Append,
        cursor_column: Some("id".into()),
    }
}

#[tokio::test]
async fn the_head_row_is_read_back() {
    let s = common::start().await;
    let ident = serde_json::to_string(&identity()).unwrap();
    s.reply(
        200,
        &common::result(&json!([["a".repeat(64), "41", ident]])),
    );
    let head = wh(&s).head(&tables()).await.unwrap().unwrap();
    assert_eq!(head.commit_id, id('a'));
    assert_eq!(head.cursor, Some(Cursor("41".into())));
    assert_eq!(head.identity, Some(identity()));
    assert!(
        s.seen()[0].json()["statement"]
            .as_str()
            .unwrap()
            .contains(r#"FROM "LAKE"."RAW"."_dexaflow_ORDERS_head""#)
    );
}

#[tokio::test]
async fn a_head_before_the_first_publish_is_none() {
    for rows in [json!([]), json!([[null, null, null]])] {
        let s = common::start().await;
        s.reply(200, &common::result(&rows));
        assert_eq!(wh(&s).head(&tables()).await.unwrap(), None, "{rows}");
    }
}

#[tokio::test]
async fn a_bad_head_is_invalid() {
    for rows in [
        json!([[null, null, null], [null, null, null]]),
        json!([["not-an-id", null, null]]),
        json!([["a".repeat(64), null, "{"]]),
    ] {
        let s = common::start().await;
        s.reply(200, &common::result(&rows));
        let e = wh(&s).head(&tables()).await.unwrap_err();
        assert!(matches!(e, Error::Invalid(_)), "{rows}: {e}");
    }
}

#[tokio::test]
async fn statements_without_a_driver_id_get_one_id_for_their_retries() {
    let s = common::start().await;
    s.reply(503, "{}");
    s.reply(200, &common::result(&json!([["1"]])));
    assert!(wh(&s).committed(&tables(), &id('b')).await.unwrap());
    let seen = s.seen();
    assert_eq!(
        seen[0].json()["statement"],
        format!(
            r#"SELECT COUNT(*) FROM "LAKE"."RAW"."_dexaflow_ORDERS_log" WHERE commit_id = '{}'"#,
            "b".repeat(64)
        )
    );
    let first = seen[0].query("requestId").unwrap();
    assert_eq!(seen[1].query("requestId").unwrap(), first);
    assert!(uuid_like(&first), "{first}");

    let s = common::start().await;
    s.reply(200, &common::result(&json!([["0"]])));
    assert!(!wh(&s).committed(&tables(), &id('b')).await.unwrap());
    let s2 = common::start().await;
    s2.reply(200, &common::result(&json!([["0"]])));
    wh(&s2).committed(&tables(), &id('b')).await.unwrap();
    assert_ne!(
        s.seen()[0].query("requestId"),
        s2.seen()[0].query("requestId")
    );
}

fn uuid_like(v: &str) -> bool {
    v.len() == 36 && v.chars().filter(|c| *c == '-').count() == 4
}

#[tokio::test]
async fn load_names_the_files_within_the_stage_and_returns_the_count() {
    let s = common::start().await;
    s.reply(200, &common::result(&json!([["12"]])));
    let stage = tables().stage(&id('c')).unwrap();
    let uris = vec![format!("{URL}/t/d/orders/g1/part-0.parquet")];
    let n = wh(&s)
        .load("the-load-id", &uris, &stage, &Layout::default())
        .await
        .unwrap();
    assert_eq!(n, 12);
    let r = &s.seen()[0];
    assert_eq!(r.query("requestId").as_deref(), Some("the-load-id"));
    let sql = r.json()["statement"].as_str().unwrap().to_owned();
    assert!(
        sql.contains("FROM '@LAKE.RAW.DEXAFLOW_STAGE' FILES = ('t/d/orders/g1/part-0.parquet')"),
        "{sql}"
    );
}

#[tokio::test]
async fn files_outside_the_stage_or_with_odd_names_are_refused_before_any_request() {
    let s = common::start().await;
    let stage = tables().stage(&id('c')).unwrap();
    for uri in ["gs://other/x.parquet", "s3://bucket/staging/a'b.parquet"] {
        let e = wh(&s)
            .load("id", &[uri.to_owned()], &stage, &Layout::default())
            .await
            .unwrap_err();
        assert!(matches!(e, Error::Invalid(_)), "{uri}: {e}");
    }
    assert!(s.seen().is_empty());
    for bad in ["", "LAKE.RAW.\"S\"", "a..b", "LAKE.RAW.S/x"] {
        assert!(Snowflake::new(common::api(&s), bad, URL).is_err(), "{bad}");
    }
    assert!(Snowflake::new(common::api(&s), "S", "").is_err());
}

#[tokio::test]
async fn publish_reads_the_block_value() {
    let p = Publish {
        stage: Some(tables().stage(&id('e')).unwrap()),
        tables: tables(),
        columns: vec!["id".into()],
        mode: LoadMode::Append,
        expected: Expected::Cursor(None),
        commit_id: id('e'),
        cursor_to: Some(Cursor("9".into())),
        identity: identity(),
        stream: "t/d/orders".into(),
        generation: "g".into(),
        rows: 1,
    };
    for (value, want) in [
        ("applied", Ok(PublishOutcome::Applied)),
        ("already_applied", Ok(PublishOutcome::AlreadyApplied)),
        ("maybe", Err(())),
    ] {
        let s = common::start().await;
        s.reply(200, &common::result(&json!([[value]])));
        let got = wh(&s).publish("pub-id", &p).await;
        match want {
            Ok(o) => assert_eq!(got.unwrap(), o),
            Err(()) => assert!(got.unwrap_err().is_retryable()),
        }
        assert_eq!(s.seen()[0].query("requestId").as_deref(), Some("pub-id"));
    }
    let s = common::start().await;
    s.reply(422, &common::failed("100132", "P0001", "dexaflow-conflict"));
    assert!(matches!(
        wh(&s).publish("pub-id", &p).await,
        Err(Error::Conflict)
    ));
}

#[tokio::test]
async fn prepare_and_drop_send_their_statements() {
    let s = common::start().await;
    s.reply(200, &common::result(&json!([["prepared"]])));
    s.reply(200, &common::result(&json!([["done"]])));
    let w = wh(&s);
    let stage = tables().stage(&id('f')).unwrap();
    let layout = w
        .resolve_layout(
            &LayoutSpec {
                cluster_by: vec!["id".into()],
            },
            r#"{"type":"struct","fields":[{"id":1,"name":"id","type":"long"}]}"#,
        )
        .unwrap();
    w.prepare(&tables(), Some(&stage), &layout).await.unwrap();
    w.drop_table(&stage).await.unwrap();
    let seen = s.seen();
    assert!(
        seen[0].json()["statement"]
            .as_str()
            .unwrap()
            .contains(r#"CLUSTER BY ("ID")"#)
    );
    assert_eq!(
        seen[1].json()["statement"],
        format!(
            r#"DROP TABLE IF EXISTS "LAKE"."RAW"."_dexaflow_ORDERS_stage_{}""#,
            "f".repeat(64)
        )
    );
}

#[tokio::test]
async fn layouts_and_ids_are_checked() {
    let s = common::start().await;
    let w = wh(&s);
    let schema = r#"{"fields":[{"name":"id"},{"name":"day"}]}"#;
    assert_eq!(
        w.resolve_layout(&LayoutSpec::default(), "not json")
            .unwrap()
            .cluster_by,
        Vec::<String>::new()
    );
    assert!(
        w.resolve_layout(
            &LayoutSpec {
                cluster_by: vec!["nope".into()]
            },
            schema
        )
        .is_err()
    );
    assert!(
        w.resolve_layout(
            &LayoutSpec {
                cluster_by: vec!["day".into()]
            },
            "not json"
        )
        .is_err()
    );
    assert_eq!(
        w.resolve_layout(
            &LayoutSpec {
                cluster_by: vec!["day".into(), "id".into()]
            },
            schema
        )
        .unwrap()
        .cluster_by,
        vec!["day".to_owned(), "id".to_owned()]
    );
    let a = w.statement_id("load", &id('a'), (1, 2), 0).unwrap();
    assert_eq!(
        a,
        dexaflow_sink_snowflake::statement_id("load", &id('a'), (1, 2), 0)
    );
    assert_ne!(a, w.statement_id("load", &id('a'), (1, 2), 1).unwrap());
    assert!(w.check_column("order id").is_ok());
    assert!(w.check_column("a\"b").is_err());
    assert!(w.add_columns(&tables(), &["x".into()]).await.is_err());
}

#[tokio::test]
async fn columns_are_read_from_the_information_schema() {
    let s = common::start().await;
    s.reply(
        200,
        &common::result(&json!([["ID", "NUMBER"], ["ORDER TOTAL", "FLOAT"]])),
    );
    let cols = wh(&s).columns(&tables().target).await.unwrap().unwrap();
    assert_eq!(
        cols.iter()
            .map(|c| (c.name.as_str(), c.kind.as_str()))
            .collect::<Vec<_>>(),
        [("ID", "NUMBER"), ("ORDER TOTAL", "FLOAT")]
    );
    let sql = s.seen()[0].json()["statement"].as_str().unwrap().to_owned();
    assert!(sql.starts_with(r#"SELECT COLUMN_NAME, DATA_TYPE FROM "LAKE".INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA = HEX_DECODE_STRING('524157') AND TABLE_NAME = HEX_DECODE_STRING('4F5244455253')"#), "{sql}");
    assert!(sql.ends_with("ORDER BY ORDINAL_POSITION"), "{sql}");

    let s = common::start().await;
    s.reply(200, &common::result(&json!([])));
    assert_eq!(wh(&s).columns(&tables().target).await.unwrap(), None);

    let s = common::start().await;
    s.reply(200, &common::result(&json!([["ID", null]])));
    assert!(
        wh(&s)
            .columns(&tables().target)
            .await
            .unwrap_err()
            .is_retryable()
    );
}

fn sink(
    s: &common::Server,
    dir: &std::path::Path,
) -> dexaflow_sink_snowflake::SnowflakeSink<StaticToken> {
    let store =
        std::sync::Arc::new(object_store::local::LocalFileSystem::new_with_prefix(dir).unwrap());
    let staging = dexaflow_sink_parquet::ParquetStaging::new(
        store,
        object_store::path::Path::from("staging"),
        dir.join("staging").to_str().unwrap(),
        dexaflow_sink_parquet::WriterOptions::default(),
    );
    dexaflow_sink_snowflake::SnowflakeSink::new(wh(s), staging, tables().target).unwrap()
}

#[tokio::test]
async fn a_stream_matches_its_upper_case_columns() {
    use arrow_schema::{DataType, Field, Schema};
    use dexaflow_engine_core::Sink as _;
    let dir = tempfile::tempdir().unwrap();
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("order total", DataType::Float64, true),
    ]);
    let s = common::start().await;
    s.reply(
        200,
        &common::result(&json!([["ID", "NUMBER"], ["ORDER TOTAL", "FLOAT"]])),
    );
    sink(&s, dir.path()).accepts(&schema).await.unwrap();

    let s = common::start().await;
    s.reply(
        200,
        &common::result(&json!([["ID", "NUMBER"], ["NOTE", "TEXT"]])),
    );
    let e = sink(&s, dir.path()).accepts(&schema).await.unwrap_err();
    let text = e.to_string();
    assert!(
        text.contains("the stream adds order total") && text.contains("the table also has NOTE"),
        "{text}"
    );
}

#[tokio::test]
async fn columns_that_fold_to_one_name_are_refused_naming_both() {
    use arrow_schema::{DataType, Field, Schema};
    use dexaflow_engine_core::Sink as _;
    let dir = tempfile::tempdir().unwrap();
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("a", DataType::Utf8, true),
        Field::new("A", DataType::Utf8, true),
    ]);
    let s = common::start().await;
    s.reply(
        200,
        &common::result(&json!([["ID", "NUMBER"], ["A", "TEXT"]])),
    );
    let e = sink(&s, dir.path()).accepts(&schema).await.unwrap_err();
    let text = e.to_string();
    assert!(matches!(e, Error::SchemaMismatch(_)), "{text}");
    assert!(text.contains("a and A are both stored as A"), "{text}");
    assert_eq!(sink(&s, dir.path()).stored_name("order_id"), "ORDER_ID");
}

#[tokio::test]
async fn a_quoted_mixed_case_column_is_read_as_stored() {
    use arrow_schema::{DataType, Field, Schema};
    use dexaflow_engine_core::Sink as _;
    let dir = tempfile::tempdir().unwrap();
    let schema = Schema::new(vec![Field::new("order_id", DataType::Int64, false)]);
    let s = common::start().await;
    s.reply(200, &common::result(&json!([["Order_Id", "NUMBER"]])));
    let e = sink(&s, dir.path()).accepts(&schema).await.unwrap_err();
    let text = e.to_string();
    assert!(
        text.contains("the stream adds order_id (stored as ORDER_ID, the table has Order_Id)"),
        "{text}"
    );
    assert!(text.contains("the table also has Order_Id"), "{text}");

    let upper = Schema::new(vec![Field::new("ORDER_ID", DataType::Int64, false)]);
    let s = common::start().await;
    s.reply(200, &common::result(&json!([["Order_Id", "NUMBER"]])));
    let text = sink(&s, dir.path())
        .accepts(&upper)
        .await
        .unwrap_err()
        .to_string();
    assert!(
        text.contains("the stream adds ORDER_ID (the table has Order_Id)"),
        "{text}"
    );

    let s = common::start().await;
    s.reply(200, &common::result(&json!([["ORDER_ID", "NUMBER"]])));
    sink(&s, dir.path()).accepts(&schema).await.unwrap();
}
