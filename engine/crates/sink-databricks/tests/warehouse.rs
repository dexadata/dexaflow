//! The Databricks warehouse operations against hand-written Statement
//! Execution API answers (not a recorded session, ADR 0135 item 3).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "tests"
)]

mod common;

use dexaflow_engine_core::{
    CommitId, Cursor, Error, Expected, LoadMode, Sink as _, StreamIdentity, StreamRef,
};
use dexaflow_engine_credentials::StaticToken;
use dexaflow_sink_databricks::{Databricks, DatabricksSink, DatabricksTable, Layout, LayoutSpec};
use dexaflow_sink_warehouse::{Publish, PublishOutcome, Tables, Warehouse};
use serde_json::json;

fn wh(s: &common::Server) -> Databricks<StaticToken> {
    Databricks::new(common::api(s))
}

fn tables() -> Tables<DatabricksTable> {
    Tables::of(DatabricksTable::parse("main.raw.orders").unwrap()).unwrap()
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

fn statement(s: &common::Server, i: usize) -> String {
    s.seen()[i].json()["statement"].as_str().unwrap().to_owned()
}

#[tokio::test]
async fn the_head_row_is_read_back() {
    let s = common::start().await;
    let ident = serde_json::to_string(&identity()).unwrap();
    s.reply(
        200,
        &common::succeeded(
            &["commit_id", "cursor", "identity"],
            &json!([["a".repeat(64), "41", ident]]),
        ),
    );
    let head = wh(&s).head(&tables()).await.unwrap().unwrap();
    assert_eq!(head.commit_id, id('a'));
    assert_eq!(head.cursor, Some(Cursor("41".into())));
    assert_eq!(head.identity, Some(identity()));
    assert!(statement(&s, 0).contains("FROM `main`.`raw`.`_dexaflow_orders_head`"));

    for rows in [json!([]), json!([[null, null, null]])] {
        let s = common::start().await;
        s.reply(200, &common::succeeded(&["a", "b", "c"], &rows));
        assert_eq!(wh(&s).head(&tables()).await.unwrap(), None, "{rows}");
    }
    for rows in [
        json!([[null, null, null], [null, null, null]]),
        json!([["not-an-id", null, null]]),
        json!([["a".repeat(64), null, "{"]]),
    ] {
        let s = common::start().await;
        s.reply(200, &common::succeeded(&["a", "b", "c"], &rows));
        let e = wh(&s).head(&tables()).await.unwrap_err();
        assert!(matches!(e, Error::Invalid(_)), "{rows}: {e}");
    }
}

#[tokio::test]
async fn committed_counts_the_log() {
    for (n, want) in [("1", true), ("0", false)] {
        let s = common::start().await;
        s.reply(200, &common::succeeded(&["count(1)"], &json!([[n]])));
        assert_eq!(wh(&s).committed(&tables(), &id('b')).await.unwrap(), want);
        assert!(statement(&s, 0).ends_with(&format!("WHERE commit_id = '{}'", "b".repeat(64))));
    }
    for rows in [json!([]), json!([["x"]]), json!([[null]])] {
        let s = common::start().await;
        s.reply(200, &common::succeeded(&["c"], &rows));
        assert!(
            wh(&s)
                .committed(&tables(), &id('b'))
                .await
                .unwrap_err()
                .is_retryable(),
            "{rows}"
        );
    }
}

#[tokio::test]
async fn load_replaces_the_stage_then_counts_it() {
    let s = common::start().await;
    s.reply(
        200,
        &common::succeeded(
            &["num_affected_rows", "num_inserted_rows"],
            &json!([["12", "12"]]),
        ),
    );
    s.reply(200, &common::succeeded(&["count(1)"], &json!([["12"]])));
    let stage = tables().stage(&id('c')).unwrap();
    let uris = vec!["s3://b/staging/t/d/orders/g1/part-0.parquet".to_owned()];
    assert_eq!(
        wh(&s)
            .load("dexaflow_load_x", &uris, &stage, &Layout::default())
            .await
            .unwrap(),
        12
    );
    let first = statement(&s, 0);
    assert!(
        first.starts_with("/* dexaflow_load_x */ CREATE OR REPLACE TABLE "),
        "{first}"
    );
    assert!(
        first.contains("_metadata.file_path IN ('s3://b/staging/t/d/orders/g1/part-0.parquet')"),
        "{first}"
    );
    assert_eq!(
        statement(&s, 1),
        format!("SELECT COUNT(*) FROM {}", stage.sql())
    );

    let s = common::start().await;
    let e = wh(&s)
        .load(
            "id",
            &["s3://b/a'b.parquet".into()],
            &stage,
            &Layout::default(),
        )
        .await
        .unwrap_err();
    assert!(matches!(e, Error::Invalid(_)), "{e}");
    assert!(s.seen().is_empty());
}

fn a_publish() -> Publish<DatabricksTable> {
    Publish {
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
    }
}

#[tokio::test]
async fn publish_reads_its_outcome() {
    let s = common::start().await;
    s.reply(200, &common::succeeded(&[], &json!([])));
    assert_eq!(
        wh(&s)
            .publish("dexaflow_publish_x", &a_publish())
            .await
            .unwrap(),
        PublishOutcome::Applied
    );
    assert!(statement(&s, 0).starts_with("/* dexaflow_publish_x */ BEGIN ATOMIC\n"));

    let s = common::start().await;
    s.reply(
        200,
        &common::failed(
            "BAD_REQUEST",
            "[USER_RAISED_EXCEPTION] dexaflow-already-applied SQLSTATE: 45000",
        ),
    );
    assert_eq!(
        wh(&s).publish("p", &a_publish()).await.unwrap(),
        PublishOutcome::AlreadyApplied
    );

    let s = common::start().await;
    s.reply(
        200,
        &common::failed("BAD_REQUEST", "[USER_RAISED_EXCEPTION] dexaflow-conflict"),
    );
    assert!(matches!(
        wh(&s).publish("p", &a_publish()).await,
        Err(Error::Conflict)
    ));

    let s = common::start().await;
    s.reply(
        200,
        &common::failed("BAD_REQUEST", "[DELTA_CONCURRENT_APPEND] retry"),
    );
    assert!(
        wh(&s)
            .publish("p", &a_publish())
            .await
            .unwrap_err()
            .is_retryable()
    );
}

#[tokio::test]
async fn prepare_and_drop_send_their_statements() {
    let s = common::start().await;
    s.reply(200, &common::succeeded(&[], &json!([])));
    s.reply(200, &common::succeeded(&[], &json!([])));
    let w = wh(&s);
    let stage = tables().stage(&id('f')).unwrap();
    let layout = w
        .resolve_layout(
            &LayoutSpec {
                cluster_by: vec!["id".into()],
            },
            r#"{"fields":[{"name":"id"}]}"#,
        )
        .unwrap();
    w.prepare(&tables(), Some(&stage), &layout).await.unwrap();
    w.drop_table(&stage).await.unwrap();
    assert!(statement(&s, 0).contains("CLUSTER BY (`id`)"));
    assert_eq!(
        statement(&s, 1),
        format!("DROP TABLE IF EXISTS {}", stage.sql())
    );
}

#[tokio::test]
async fn layouts_columns_and_ids_are_checked() {
    let s = common::start().await;
    let w = wh(&s);
    let schema = r#"{"fields":[{"name":"a"},{"name":"b"},{"name":"c"},{"name":"d"},{"name":"e"}]}"#;
    let spec = |cols: &[&str]| LayoutSpec {
        cluster_by: cols.iter().map(|c| (*c).to_owned()).collect(),
    };
    assert_eq!(
        w.resolve_layout(&spec(&[]), "not json").unwrap().cluster_by,
        Vec::<String>::new()
    );
    assert_eq!(
        w.resolve_layout(&spec(&["a", "b", "c", "d"]), schema)
            .unwrap()
            .cluster_by
            .len(),
        4
    );
    assert!(
        w.resolve_layout(&spec(&["a", "b", "c", "d", "e"]), schema)
            .is_err()
    );
    assert!(w.resolve_layout(&spec(&["zz"]), schema).is_err());
    assert!(w.resolve_layout(&spec(&["a"]), "not json").is_err());
    assert!(w.resolve_layout(&spec(&["a b"]), schema).is_err());
    assert_eq!(
        w.statement_id("load", &id('a'), (1, 2), 0).unwrap(),
        dexaflow_sink_databricks::statement_id("load", &id('a'), (1, 2), 0)
    );
    assert!(w.check_column("Order_Id").is_ok());
    assert!(w.check_column("a,b").is_err());
}

#[tokio::test]
async fn columns_are_read_from_the_information_schema() {
    let s = common::start().await;
    s.reply(
        200,
        &common::succeeded(
            &["column_name", "data_type"],
            &json!([["id", "BIGINT"], ["Total", "DOUBLE"]]),
        ),
    );
    let cols = wh(&s).columns(&tables().target).await.unwrap().unwrap();
    assert_eq!(
        cols.iter()
            .map(|c| (c.name.as_str(), c.kind.as_str()))
            .collect::<Vec<_>>(),
        [("id", "BIGINT"), ("Total", "DOUBLE")]
    );
    let s = common::start().await;
    s.reply(200, &common::succeeded(&["a", "b"], &json!([])));
    assert_eq!(wh(&s).columns(&tables().target).await.unwrap(), None);
    let s = common::start().await;
    s.reply(200, &common::succeeded(&["a", "b"], &json!([["id", null]])));
    assert!(
        wh(&s)
            .columns(&tables().target)
            .await
            .unwrap_err()
            .is_retryable()
    );
}

fn sink(s: &common::Server, dir: &std::path::Path) -> DatabricksSink<StaticToken> {
    let store =
        std::sync::Arc::new(object_store::local::LocalFileSystem::new_with_prefix(dir).unwrap());
    let staging = dexaflow_sink_parquet::ParquetStaging::new(
        store,
        object_store::path::Path::from("staging"),
        dir.join("staging").to_str().unwrap(),
        dexaflow_sink_parquet::WriterOptions::default(),
    );
    DatabricksSink::new(wh(s), staging, tables().target).unwrap()
}

#[tokio::test]
async fn a_target_without_catalog_commits_is_refused_at_plan_time() {
    use arrow_schema::{DataType, Field, Schema};
    let dir = tempfile::tempdir().unwrap();
    let schema = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
    let detail = |features: &str| {
        common::succeeded(&["format", "tableFeatures"], &json!([["delta", features]]))
    };

    let s = common::start().await;
    s.reply(
        200,
        &common::succeeded(&["column_name", "data_type"], &json!([["id", "BIGINT"]])),
    );
    s.reply(200, &detail(r#"["appendOnly","catalogManaged"]"#));
    sink(&s, dir.path()).accepts(&schema).await.unwrap();
    assert_eq!(statement(&s, 1), "DESCRIBE DETAIL `main`.`raw`.`orders`");

    let s = common::start().await;
    s.reply(
        200,
        &common::succeeded(&["column_name", "data_type"], &json!([["id", "BIGINT"]])),
    );
    s.reply(200, &detail(r#"["appendOnly"]"#));
    let e = sink(&s, dir.path()).accepts(&schema).await.unwrap_err();
    let text = e.to_string();
    assert!(matches!(e, Error::Invalid(_)), "{text}");
    assert!(text.contains("catalog commits") && text.contains("ALTER TABLE `main`.`raw`.`orders` SET TBLPROPERTIES ('delta.feature.catalogManaged' = 'supported')"), "{text}");

    // No target yet: the sink creates it with catalog commits.
    let s = common::start().await;
    s.reply(
        200,
        &common::succeeded(&["column_name", "data_type"], &json!([])),
    );
    sink(&s, dir.path()).accepts(&schema).await.unwrap();
    assert_eq!(s.seen().len(), 1);
    assert_eq!(sink(&s, dir.path()).stored_name("Order_Id"), "Order_Id");
}
