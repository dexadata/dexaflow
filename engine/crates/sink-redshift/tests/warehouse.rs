//! The Redshift warehouse operations against hand-written Data API answers
//! (not a recorded session, ADR 0135 item 3).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "tests"
)]

mod common;

use dexaflow_engine_core::{
    CommitId, Cursor, Error, LoadMode, Sink as _, StreamIdentity, StreamRef,
};
use dexaflow_sink_redshift::{LayoutSpec, Redshift, RedshiftSink, RedshiftTable};
use dexaflow_sink_warehouse::{Tables, Warehouse};

const ID: &str = "d9b6c0c9-0747-4bf4-b142-e8883122f766";

fn wh(s: &common::Server) -> Redshift {
    Redshift::new(common::api(s), "arn:aws:iam::123456789012:role/load").unwrap()
}

fn tables() -> Tables<RedshiftTable> {
    Tables::of(RedshiftTable::parse("raw.orders").unwrap()).unwrap()
}

fn id(c: char) -> CommitId {
    CommitId::parse(&c.to_string().repeat(64)).unwrap()
}

fn sqls(s: &common::Server, i: usize) -> Vec<String> {
    s.seen()[i].json()["Sqls"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap().to_owned())
        .collect()
}

const SCHEMA: &str = r#"{"type":"struct","fields":[{"id":1,"name":"ID","type":"long"},{"id":2,"name":"note","type":"string"},{"id":3,"name":"amount","type":"decimal(10, 2)"}]}"#;

#[tokio::test]
async fn the_head_row_is_read_back() {
    let ident = StreamIdentity {
        stream: StreamRef::new("t", "d", "orders").unwrap(),
        mode: LoadMode::Append,
        cursor_column: Some("id".into()),
    };
    let json = serde_json::to_string(&ident).unwrap();
    let s = common::start().await;
    common::finishes(
        &s,
        ID,
        1,
        &[&[Some(&"a".repeat(64)), Some("41"), Some(&json)]],
    );
    let head = wh(&s).head(&tables()).await.unwrap().unwrap();
    assert_eq!(head.commit_id, id('a'));
    assert_eq!(head.cursor, Some(Cursor("41".into())));
    assert_eq!(head.identity, Some(ident));

    for rows in [&[][..], &[&[None, None, None][..]][..]] {
        let s = common::start().await;
        common::finishes(&s, ID, 1, rows);
        assert_eq!(wh(&s).head(&tables()).await.unwrap(), None);
    }
    let bad: [&[&[Option<&str>]]; 3] = [
        &[&[None, None, None], &[None, None, None]],
        &[&[Some("x"), None, None]],
        &[&[Some(&"a".repeat(64)), None, Some("{")]],
    ];
    for rows in bad {
        let s = common::start().await;
        common::finishes(&s, ID, 1, rows);
        assert!(matches!(
            wh(&s).head(&tables()).await,
            Err(Error::Invalid(_))
        ));
    }
}

#[tokio::test]
async fn committed_counts_the_log_with_a_parameter() {
    for (n, want) in [("1", true), ("0", false)] {
        let s = common::start().await;
        common::finishes(&s, ID, 1, &[&[Some(n)]]);
        assert_eq!(wh(&s).committed(&tables(), &id('b')).await.unwrap(), want);
        let b = s.seen()[0].json();
        assert_eq!(b["Parameters"][0]["value"], "b".repeat(64));
    }
    for rows in [&[][..], &[&[Some("x")][..]][..], &[&[None][..]][..]] {
        let s = common::start().await;
        common::finishes(&s, ID, 1, rows);
        assert!(
            wh(&s)
                .committed(&tables(), &id('b'))
                .await
                .unwrap_err()
                .is_retryable()
        );
    }
}

#[tokio::test]
async fn load_creates_the_stage_from_the_layout_copies_and_counts() {
    let s = common::start().await;
    let w = wh(&s);
    let layout = w.resolve_layout(&LayoutSpec::default(), SCHEMA).unwrap();
    assert_eq!(
        layout.columns,
        [
            ("ID".to_owned(), "BIGINT".to_owned()),
            ("note".to_owned(), "VARCHAR(65535)".to_owned()),
            ("amount".to_owned(), "DECIMAL(10,2)".to_owned()),
        ]
    );
    let stage = tables().stage(&id('c')).unwrap();
    s.reply(200, &common::started(ID));
    s.reply(
        200,
        &serde_json::json!({"Id": ID, "Status": "FINISHED", "SubStatements": []}).to_string(),
    );
    common::finishes(
        &s,
        "c7b6c0c9-0747-4bf4-b142-e8883122f766",
        1,
        &[&[Some("12")]],
    );
    let uris = vec!["s3://b/staging/t/d/orders/g1/part-0.parquet".to_owned()];
    assert_eq!(w.load("tok", &uris, &stage, &layout).await.unwrap(), 12);
    let seen = s.seen();
    assert_eq!(seen[0].json()["ClientToken"], "tok-0");
    assert_eq!(seen[2].json()["ClientToken"], "tok-count");
    let first = sqls(&s, 0);
    assert_eq!(
        first[1],
        format!(
            r#"CREATE TABLE {} ("id" BIGINT, "note" VARCHAR(65535), "amount" DECIMAL(10,2))"#,
            stage.sql()
        )
    );
    assert_eq!(
        first[2],
        format!(
            "COPY {} FROM 's3://b/staging/t/d/orders/g1/part-0.parquet' IAM_ROLE 'arn:aws:iam::123456789012:role/load' FORMAT AS PARQUET",
            stage.sql()
        )
    );
}

#[tokio::test]
async fn prepare_creates_the_target_only_with_a_stage() {
    let s = common::start().await;
    let w = wh(&s);
    let layout = w
        .resolve_layout(
            &LayoutSpec {
                sort_by: vec!["ID".into()],
            },
            SCHEMA,
        )
        .unwrap();
    for _ in 0..2 {
        s.reply(200, &common::started(ID));
        s.reply(
            200,
            &serde_json::json!({"Id": ID, "Status": "FINISHED", "SubStatements": []}).to_string(),
        );
    }
    let stage = tables().stage(&id('f')).unwrap();
    w.prepare(&tables(), Some(&stage), &layout).await.unwrap();
    w.prepare(&tables(), None, &layout).await.unwrap();
    let with = sqls(&s, 0);
    assert_eq!(with.len(), 5);
    assert!(
        with[4].ends_with(
            r#"("id" BIGINT, "note" VARCHAR(65535), "amount" DECIMAL(10,2)) SORTKEY ("id")"#
        ),
        "{}",
        with[4]
    );
    assert_eq!(sqls(&s, 2).len(), 4);
}

#[tokio::test]
async fn layouts_and_names_are_checked() {
    let s = common::start().await;
    let w = wh(&s);
    let spec = |c: &[&str]| LayoutSpec {
        sort_by: c.iter().map(|x| (*x).to_owned()).collect(),
    };
    assert!(w.resolve_layout(&spec(&["nope"]), SCHEMA).is_err());
    assert!(w.resolve_layout(&spec(&["ID"; 9]), SCHEMA).is_err());
    assert_eq!(
        w.resolve_layout(&spec(&["ID"; 8]), SCHEMA)
            .unwrap()
            .sort_by
            .len(),
        8
    );
    for bad in [
        "not json",
        r#"{"type":"struct"}"#,
        r#"{"fields":[{"type":"long"}]}"#,
        r#"{"fields":[{"name":"a","type":{"type":"list"}}]}"#,
        r#"{"fields":[{"name":"a","type":"uuid"}]}"#,
        r#"{"fields":[{"name":"a\"b","type":"long"}]}"#,
    ] {
        assert!(
            w.resolve_layout(&LayoutSpec::default(), bad).is_err(),
            "{bad}"
        );
    }
    assert_eq!(
        w.statement_id("load", &id('a'), (1, 2), 0).unwrap(),
        dexaflow_sink_redshift::statement_id("load", &id('a'), (1, 2), 0)
    );
    assert!(w.check_column("Order Id").is_ok());
    assert!(w.check_column("a\"b").is_err());
    assert_eq!(w.name_fold(), dexaflow_engine_core::NameFold::Lower);
}

fn sink(s: &common::Server, dir: &std::path::Path) -> RedshiftSink {
    let store =
        std::sync::Arc::new(object_store::local::LocalFileSystem::new_with_prefix(dir).unwrap());
    let staging = dexaflow_sink_parquet::ParquetStaging::new(
        store,
        object_store::path::Path::from("staging"),
        dir.join("staging").to_str().unwrap(),
        dexaflow_sink_parquet::WriterOptions::default(),
    );
    RedshiftSink::new(wh(s), staging, tables().target).unwrap()
}

#[tokio::test]
async fn a_stream_matches_its_lower_case_columns() {
    use arrow_schema::{DataType, Field, Schema};
    let dir = tempfile::tempdir().unwrap();
    let schema = Schema::new(vec![Field::new("Order_Id", DataType::Int64, false)]);
    let s = common::start().await;
    common::finishes(&s, ID, 1, &[&[Some("order_id"), Some("bigint")]]);
    sink(&s, dir.path()).accepts(&schema).await.unwrap();
    assert_eq!(sink(&s, dir.path()).stored_name("Order_Id"), "order_id");
}
