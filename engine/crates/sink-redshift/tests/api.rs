//! The Data API client against hand-written answers (not a recorded
//! session, ADR 0135 item 3): the signed request, the client token,
//! polling, pages, retries and how failures are classified.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "tests"
)]

mod common;

use dexaflow_engine_core::{CommitId, Error, Expected, LoadMode, StreamIdentity, StreamRef};
use dexaflow_sink_redshift::{DataApi, Redshift, RedshiftTable, Target};
use dexaflow_sink_warehouse::{Publish, PublishOutcome, Tables, Warehouse};

const ID: &str = "d9b6c0c9-0747-4bf4-b142-e8883122f766";

fn tables() -> Tables<RedshiftTable> {
    Tables::of(RedshiftTable::parse("raw.orders").unwrap()).unwrap()
}

fn wh(s: &common::Server) -> Redshift {
    Redshift::new(common::api(s), "default").unwrap()
}

fn a_publish() -> Publish<RedshiftTable> {
    let id = CommitId::parse(&"e".repeat(64)).unwrap();
    Publish {
        stage: Some(tables().stage(&id).unwrap()),
        tables: tables(),
        columns: vec!["id".into()],
        mode: LoadMode::Append,
        expected: Expected::Cursor(None),
        commit_id: id,
        cursor_to: None,
        identity: StreamIdentity {
            stream: StreamRef::new("t", "d", "orders").unwrap(),
            mode: LoadMode::Append,
            cursor_column: None,
        },
        stream: "t/d/orders".into(),
        generation: "g".into(),
        rows: 1,
    }
}

#[tokio::test]
async fn a_publish_is_one_signed_batch_under_its_token() {
    let s = common::start().await;
    s.reply(200, &common::started(ID));
    s.reply(200, &common::described(ID, "STARTED", 7, None));
    s.reply(200, &common::described(ID, "FINISHED", 7, None));
    s.reply(200, &common::records(&[&[Some("1")]], None));
    assert_eq!(
        wh(&s).publish("tok-1", &a_publish()).await.unwrap(),
        PublishOutcome::Applied
    );
    let seen = s.seen();
    let actions: Vec<String> = seen.iter().map(common::Seen::action).collect();
    assert_eq!(
        actions,
        [
            "BatchExecuteStatement",
            "DescribeStatement",
            "DescribeStatement",
            "GetStatementResult"
        ]
    );
    let r = &seen[0];
    assert_eq!((r.method.as_str(), r.path.as_str()), ("POST", "/"));
    assert_eq!(r.header("content-type"), Some("application/x-amz-json-1.1"));
    let auth = r.header("authorization").unwrap();
    assert!(
        auth.starts_with("AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/"),
        "{auth}"
    );
    assert!(
        auth.contains("/us-east-1/redshift-data/aws4_request"),
        "{auth}"
    );
    assert!(r.header("x-amz-date").is_some());
    let b = r.json();
    assert_eq!(b["ClientToken"], "tok-1");
    assert_eq!(b["StatementName"], "dexaflow_tok-1");
    assert_eq!(b["Database"], "dev");
    assert_eq!(b["WorkgroupName"], "lake-wg");
    assert!(b.get("ClusterIdentifier").is_none() && b.get("SecretArn").is_none());
    assert_eq!(b["Sqls"].as_array().unwrap().len(), 7);
    let names: Vec<&str> = b["Parameters"]
        .as_array()
        .unwrap()
        .iter()
        .map(|p| p["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, ["commit_id", "identity", "stream", "generation"]);
    assert_eq!(seen[1].json()["Id"], ID);
    assert_eq!(seen[3].json()["Id"], format!("{ID}:7"));
}

#[tokio::test]
async fn publish_outcomes_come_from_the_failed_statement() {
    for (error, want) in [
        (
            "ERROR: invalid input syntax for integer: \"dexaflow-already-applied\"",
            "already",
        ),
        (
            "ERROR: invalid input syntax for integer: \"dexaflow-conflict\"",
            "conflict",
        ),
        (
            "ERROR: invalid input syntax for integer: \"dexaflow-head-is-not-one-row\"",
            "invalid",
        ),
        (
            "ERROR: 1023 DETAIL: Serializable isolation violation on table",
            "store",
        ),
        ("ERROR: deadlock detected", "store"),
        ("ERROR: Query cancelled on user's request", "store"),
        ("ERROR: syntax error at or near \"x\"", "invalid"),
    ] {
        let s = common::start().await;
        s.reply(200, &common::started(ID));
        s.reply(200, &common::described(ID, "FAILED", 3, Some(error)));
        let got = match wh(&s).publish("t", &a_publish()).await {
            Ok(PublishOutcome::AlreadyApplied) => "already",
            Ok(PublishOutcome::Applied) => "applied",
            Err(Error::Conflict) => "conflict",
            Err(Error::Invalid(_)) => "invalid",
            Err(Error::Store(_)) => "store",
            Err(other) => panic!("{other}"),
        };
        assert_eq!(got, want, "{error}");
    }
    // The batch's own error when no statement carries one.
    let s = common::start().await;
    s.reply(200, &common::started(ID));
    s.reply(
        200,
        &serde_json::json!({"Id": ID, "Status": "FAILED", "Error": "dexaflow-conflict", "SubStatements": []}).to_string(),
    );
    assert!(matches!(
        wh(&s).publish("t", &a_publish()).await,
        Err(Error::Conflict)
    ));
    let s = common::start().await;
    s.reply(200, &common::started(ID));
    s.reply(200, &common::described(ID, "ABORTED", 1, None));
    assert!(
        wh(&s)
            .publish("t", &a_publish())
            .await
            .unwrap_err()
            .is_retryable()
    );
}

#[tokio::test]
async fn busy_answers_are_retried_and_refusals_are_not() {
    let s = common::start().await;
    s.reply(
        400,
        r#"{"__type":"ThrottlingException","message":"slow down"}"#,
    );
    s.reply(400, r#"{"__type":"com.amazonaws.redshiftdata#ActiveStatementsExceededException","message":"busy"}"#);
    s.reply(429, "{}");
    s.reply(503, "not json");
    common::finishes(&s, ID, 1, &[&[Some("0")]]);
    assert!(
        !wh(&s)
            .committed(&tables(), &CommitId::parse(&"a".repeat(64)).unwrap())
            .await
            .unwrap()
    );
    let seen = s.seen();
    assert_eq!(seen.len(), 7);
    assert!(
        seen[..5]
            .iter()
            .all(|r| r.action() == "BatchExecuteStatement")
    );

    let s = common::start().await;
    s.reply(
        400,
        r#"{"__type":"ValidationException","message":"bad sql"}"#,
    );
    let e = wh(&s)
        .committed(&tables(), &CommitId::parse(&"a".repeat(64)).unwrap())
        .await
        .unwrap_err();
    assert!(
        matches!(&e, Error::Invalid(m) if m.contains("ValidationException") && m.contains("bad sql")),
        "{e}"
    );

    let s = common::start().await;
    let e = wh(&s)
        .committed(&tables(), &CommitId::parse(&"a".repeat(64)).unwrap())
        .await
        .unwrap_err();
    assert!(
        e.is_retryable() && e.to_string().contains("HTTP 500"),
        "{e}"
    );
    assert_eq!(
        u32::try_from(s.seen().len()).unwrap(),
        dexaflow_sink_redshift::MAX_REQUESTS
    );

    let s = common::start().await;
    s.reply(400, "not json");
    assert!(
        wh(&s)
            .committed(&tables(), &CommitId::parse(&"a".repeat(64)).unwrap())
            .await
            .unwrap_err()
            .is_retryable()
    );
}

#[tokio::test]
async fn results_are_read_page_by_page_with_every_field_kind() {
    let s = common::start().await;
    s.reply(200, &common::started(ID));
    s.reply(200, &common::described(ID, "FINISHED", 1, None));
    s.reply(
        200,
        &common::records(&[&[Some("id"), Some("bigint")]], Some("p2")),
    );
    s.reply(
        200,
        &serde_json::json!({"Records": [
            [{"stringValue": "n"}, {"longValue": 7}],
            [{"stringValue": "d"}, {"doubleValue": 1.5}],
            [{"stringValue": "b"}, {"booleanValue": true}],
        ], "NextToken": ""})
        .to_string(),
    );
    let cols = wh(&s).columns(&tables().target).await.unwrap().unwrap();
    let got: Vec<(&str, &str)> = cols
        .iter()
        .map(|c| (c.name.as_str(), c.kind.as_str()))
        .collect();
    assert_eq!(
        got,
        [("id", "bigint"), ("n", "7"), ("d", "1.5"), ("b", "true")]
    );
    let seen = s.seen();
    assert_eq!(seen.len(), 4);
    assert_eq!(seen[3].json()["NextToken"], "p2");
    assert!(seen[2].json().get("NextToken").is_none());

    let s = common::start().await;
    s.reply(200, &common::started(ID));
    s.reply(200, &common::described(ID, "FINISHED", 1, None));
    s.reply(
        200,
        &serde_json::json!({"Records": [[{"stringValue": "id"}, {"isNull": true}]]}).to_string(),
    );
    assert!(
        wh(&s)
            .columns(&tables().target)
            .await
            .unwrap_err()
            .is_retryable()
    );
}

#[tokio::test]
async fn a_batch_without_a_result_and_odd_answers() {
    let s = common::start().await;
    s.reply(200, &common::started(ID));
    s.reply(
        200,
        &serde_json::json!({"Id": ID, "Status": "FINISHED", "SubStatements": [{"Id": format!("{ID}:1"), "HasResultSet": false}]}).to_string(),
    );
    wh(&s).drop_table(&tables().target).await.unwrap();
    assert_eq!(s.seen().len(), 2);
    assert!(
        s.seen()[0].json().get("ClientToken").is_none(),
        "safe to run twice: no token"
    );

    for first in [
        r#"{"Status":"SUBMITTED"}"#.to_owned(),
        common::started("bad id!"),
    ] {
        let s = common::start().await;
        s.reply(200, &first);
        assert!(
            wh(&s).drop_table(&tables().target).await.is_err(),
            "{first}"
        );
    }

    let s = common::start().await;
    s.reply(200, &common::started(ID));
    for _ in 0..40 {
        s.reply(200, &common::described(ID, "PICKED", 1, None));
    }
    let api = common::api(&s).with_waits(
        std::time::Duration::from_millis(5),
        std::time::Duration::from_millis(30),
    );
    let e = Redshift::new(api, "default")
        .unwrap()
        .drop_table(&tables().target)
        .await
        .unwrap_err();
    assert!(
        e.is_retryable() && e.to_string().contains("ran past"),
        "{e}"
    );
}

#[tokio::test]
async fn waits_double_between_requests() {
    let wait = std::time::Duration::from_millis(400);
    let s = common::start().await;
    s.reply(503, "{}");
    s.reply(503, "{}");
    s.reply(200, &common::started(ID));
    s.reply(200, &common::described(ID, "STARTED", 1, None));
    s.reply(200, &common::described(ID, "STARTED", 1, None));
    s.reply(
        200,
        &serde_json::json!({"Id": ID, "Status": "FINISHED", "SubStatements": []}).to_string(),
    );
    let api = common::api(&s).with_waits(wait, std::time::Duration::from_secs(60));
    let start = std::time::Instant::now();
    Redshift::new(api, "default")
        .unwrap()
        .drop_table(&tables().target)
        .await
        .unwrap();
    // Requests: 400 then 800 ms; polls: 400 then 800 ms. Halving would be
    // 600 ms each.
    assert!(start.elapsed() >= wait * 6, "{:?}", start.elapsed());
}

#[test]
fn names_must_be_plain_and_the_debug_hides_the_keys() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let s = rt.block_on(common::start());
    let text = format!("{:?}", common::api(&s));
    assert!(text.contains("lake-wg") && text.contains("dev"), "{text}");
    assert!(!text.contains("EXAMPLEKEY"), "{text}");
    let signer = || {
        dexaflow_engine_credentials::AwsSigner::new(
            std::sync::Arc::new(object_store::StaticCredentialProvider::new(
                object_store::aws::AwsCredential {
                    key_id: "k".into(),
                    secret_key: "s".into(),
                    token: None,
                },
            )),
            "us-east-1",
            "redshift-data",
        )
        .unwrap()
    };
    let cluster = |id: &str, user: Option<&str>| Target::Cluster {
        id: id.into(),
        db_user: user.map(Into::into),
    };
    assert!(
        DataApi::new(
            &s.url,
            signer(),
            cluster("c1", Some("loader")),
            "dev",
            Some("arn:aws:secretsmanager:us-east-1:1:secret:x")
        )
        .is_ok()
    );
    for (target, db, secret) in [
        (Target::Workgroup(String::new()), "dev", None),
        (Target::Workgroup("a b".into()), "dev", None),
        (cluster("c'1", None), "dev", None),
        (cluster("c1", Some("a b")), "dev", None),
        (Target::Workgroup("w".into()), "", None),
        (Target::Workgroup("w".into()), "dev", Some("x y")),
    ] {
        assert!(
            DataApi::new(&s.url, signer(), target.clone(), db, secret).is_err(),
            "{target:?} {db} {secret:?}"
        );
    }
    assert!(Redshift::new(common::api(&s), "role").is_err());
}

#[tokio::test]
async fn a_cluster_target_names_its_cluster_user_and_secret() {
    let s = common::start().await;
    common::finishes(&s, ID, 1, &[&[Some("0")]]);
    let signer = dexaflow_engine_credentials::AwsSigner::new(
        std::sync::Arc::new(object_store::StaticCredentialProvider::new(
            object_store::aws::AwsCredential {
                key_id: "k".into(),
                secret_key: "s".into(),
                token: None,
            },
        )),
        "us-east-1",
        "redshift-data",
    )
    .unwrap();
    let api = dexaflow_sink_redshift::DataApi::new(
        &s.url,
        signer,
        dexaflow_sink_redshift::Target::Cluster {
            id: "c1".into(),
            db_user: Some("loader".into()),
        },
        "dev",
        Some("arn:aws:secretsmanager:us-east-1:1:secret:x"),
    )
    .unwrap();
    Redshift::new(api, "default")
        .unwrap()
        .committed(&tables(), &CommitId::parse(&"a".repeat(64)).unwrap())
        .await
        .unwrap();
    let b = s.seen()[0].json();
    assert_eq!(b["ClusterIdentifier"], "c1");
    assert_eq!(b["DbUser"], "loader");
    assert_eq!(
        b["SecretArn"],
        "arn:aws:secretsmanager:us-east-1:1:secret:x"
    );
    assert!(b.get("WorkgroupName").is_none());
}
