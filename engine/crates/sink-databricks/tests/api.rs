//! The Statement Execution API client against hand-written answers (not a
//! recorded session, ADR 0135 item 3): the request it sends, polling,
//! chunks, retries, a refused token, and how failures are classified.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "tests"
)]

mod common;

use dexaflow_engine_core::Error;
use serde_json::json;

#[tokio::test]
async fn a_statement_is_sent_to_its_warehouse_with_the_token() {
    let s = common::start().await;
    s.reply(200, &common::succeeded(&["n"], &json!([["1"]])));
    let rows = common::api(&s).run("SELECT 1").await.unwrap();
    assert_eq!(rows.columns, ["n"]);
    assert_eq!(rows.rows, vec![vec![Some("1".to_owned())]]);
    assert_eq!(rows.first("n"), Some("1"));
    assert_eq!(rows.first("m"), None);
    let r = &s.seen()[0];
    assert_eq!(r.method, "POST");
    assert_eq!(r.path, "/api/2.0/sql/statements/");
    assert_eq!(r.header("authorization"), Some("Bearer dapi-secret"));
    assert!(
        r.header("user-agent")
            .unwrap()
            .starts_with("dexaflow-engine/")
    );
    let b = r.json();
    assert_eq!(b["statement"], "SELECT 1");
    assert_eq!(b["warehouse_id"], "abc123");
    assert_eq!(b["wait_timeout"], "30s");
    assert_eq!(b["on_wait_timeout"], "CONTINUE");
    assert_eq!(b["format"], "JSON_ARRAY");
    assert_eq!(b["disposition"], "INLINE");
}

#[tokio::test]
async fn a_running_statement_is_polled_and_its_chunks_read() {
    let s = common::start().await;
    s.reply(200, &common::running("01ef-a"));
    s.reply(200, r#"{"status":{"state":"PENDING"}}"#);
    s.reply(503, "{}");
    s.reply(
        200,
        &json!({
            "statement_id": "01ef-a",
            "status": {"state": "SUCCEEDED"},
            "manifest": {"total_chunk_count": 3, "schema": {"columns": [{"name": "v"}]}},
            "result": {"data_array": [["a"]]},
        })
        .to_string(),
    );
    s.reply(200, r#"{"data_array":[["b"],[null]]}"#);
    s.reply(200, r#"{"data_array":[["c"]]}"#);
    let rows = common::api(&s).run("SELECT v").await.unwrap();
    assert_eq!(
        rows.rows,
        vec![
            vec![Some("a".into())],
            vec![Some("b".into())],
            vec![None],
            vec![Some("c".into())]
        ]
    );
    let paths: Vec<String> = s.seen().iter().map(|r| r.path.clone()).collect();
    assert_eq!(
        paths,
        [
            "/api/2.0/sql/statements/",
            "/api/2.0/sql/statements/01ef-a",
            "/api/2.0/sql/statements/01ef-a",
            "/api/2.0/sql/statements/01ef-a",
            "/api/2.0/sql/statements/01ef-a/result/chunks/1",
            "/api/2.0/sql/statements/01ef-a/result/chunks/2",
        ]
    );
}

#[tokio::test]
async fn ids_that_cannot_be_named_in_a_path_are_refused() {
    for body in [
        common::running("../x"),
        r#"{"status":{"state":"RUNNING"}}"#.to_owned(),
    ] {
        let s = common::start().await;
        s.reply(200, &body);
        let e = common::api(&s).run("X").await.unwrap_err();
        assert_eq!(s.seen().len(), 1, "{body}: {e}");
    }
}

#[tokio::test]
async fn busy_answers_are_sent_again_and_a_service_that_stays_down_ends() {
    let s = common::start().await;
    s.reply(429, "{}");
    s.reply(500, "{}");
    s.reply(200, &common::succeeded(&["n"], &json!([["1"]])));
    common::api(&s).run("SELECT 1").await.unwrap();
    assert_eq!(s.seen().len(), 3);

    let s = common::start().await;
    let e = common::api(&s).run("SELECT 1").await.unwrap_err();
    assert!(
        e.is_retryable() && e.to_string().contains("HTTP 500"),
        "{e}"
    );
    assert_eq!(
        u32::try_from(s.seen().len()).unwrap(),
        dexaflow_sink_databricks::MAX_REQUESTS
    );

    let s = common::start().await;
    s.reply(200, &common::running("01ef-b"));
    let e = tokio::time::timeout(std::time::Duration::from_secs(10), common::api(&s).run("X"))
        .await
        .expect("polling must give up")
        .unwrap_err();
    assert!(e.is_retryable(), "{e}");
    assert_eq!(
        u32::try_from(s.seen().len()).unwrap(),
        1 + dexaflow_sink_databricks::MAX_REQUESTS
    );
}

#[tokio::test]
async fn a_statement_that_runs_too_long_is_given_up() {
    let s = common::start().await;
    for _ in 0..50 {
        s.reply(200, &common::running("01ef-c"));
    }
    let api = common::api(&s).with_waits(
        std::time::Duration::from_millis(5),
        std::time::Duration::from_millis(30),
    );
    let e = api.run("X").await.unwrap_err();
    assert!(
        e.is_retryable() && e.to_string().contains("ran past"),
        "{e}"
    );
    assert!(s.seen().len() < 10, "{}", s.seen().len());
}

#[tokio::test]
async fn waits_double_between_requests() {
    let wait = std::time::Duration::from_millis(400);
    let s = common::start().await;
    s.reply(503, "{}");
    s.reply(503, "{}");
    s.reply(200, &common::succeeded(&["n"], &json!([["1"]])));
    let start = std::time::Instant::now();
    common::api(&s)
        .with_waits(wait, std::time::Duration::from_secs(60))
        .run("X")
        .await
        .unwrap();
    // 400 ms then 800 ms; halving would be 400 then 200.
    assert!(start.elapsed() >= wait * 3, "{:?}", start.elapsed());

    let s = common::start().await;
    s.reply(200, &common::running("01ef-d"));
    s.reply(200, &common::running("01ef-d"));
    s.reply(200, &common::succeeded(&["n"], &json!([["1"]])));
    let start = std::time::Instant::now();
    common::api(&s)
        .with_waits(wait, std::time::Duration::from_secs(60))
        .run("X")
        .await
        .unwrap();
    assert!(start.elapsed() >= wait * 3, "{:?}", start.elapsed());
}

#[tokio::test]
async fn a_refused_token_is_read_again_once() {
    let s = common::start().await;
    s.reply(401, "{}");
    s.reply(200, &common::succeeded(&["n"], &json!([["1"]])));
    common::api(&s).run("SELECT 1").await.unwrap();
    assert_eq!(s.seen().len(), 2);

    let s = common::start().await;
    s.reply(401, "{}");
    s.reply(401, "{}");
    let e = common::api(&s).run("SELECT 1").await.unwrap_err();
    assert!(!e.is_retryable() && e.to_string().contains("401"), "{e}");
}

#[tokio::test]
async fn failures_are_classified() {
    let cases = [
        (
            common::failed("BAD_REQUEST", "[USER_RAISED_EXCEPTION] dexaflow-conflict"),
            "conflict",
        ),
        (
            common::failed("BAD_REQUEST", "dexaflow-head-is-not-one-row"),
            "invalid",
        ),
        (
            common::failed("BAD_REQUEST", "dexaflow-already-applied"),
            "store",
        ),
        (
            common::failed("BAD_REQUEST", "[DELTA_CONCURRENT_APPEND] files were added"),
            "store",
        ),
        (
            common::failed("BAD_REQUEST", "[TRANSACTION_CONFLICT] retry"),
            "store",
        ),
        (common::failed("TEMPORARILY_UNAVAILABLE", "x"), "store"),
        (common::failed("RESOURCE_EXHAUSTED", "x"), "store"),
        (common::failed("DEADLINE_EXCEEDED", "x"), "store"),
        (common::failed("ABORTED", "x"), "store"),
        (
            common::failed("BAD_REQUEST", "[PARSE_SYNTAX_ERROR] near x"),
            "invalid",
        ),
        (
            r#"{"statement_id":"s","status":{"state":"CANCELED"}}"#.to_owned(),
            "store",
        ),
        (
            r#"{"statement_id":"s","status":{"state":"CLOSED"}}"#.to_owned(),
            "store",
        ),
        (
            r#"{"statement_id":"s","status":{"state":"ODD"}}"#.to_owned(),
            "store",
        ),
    ];
    for (body, want) in cases {
        let s = common::start().await;
        s.reply(200, &body);
        let e = common::api(&s).run("X").await.unwrap_err();
        let got = match &e {
            Error::Conflict => "conflict",
            Error::Invalid(_) => "invalid",
            Error::Store(_) => "store",
            other => panic!("{other}"),
        };
        assert_eq!(got, want, "{body}: {e}");
    }
    let s = common::start().await;
    s.reply(
        200,
        &common::failed("BAD_REQUEST", "[PARSE_SYNTAX_ERROR] near x"),
    );
    let text = common::api(&s).run("X").await.unwrap_err().to_string();
    assert!(
        text.contains("BAD_REQUEST") && text.contains("PARSE_SYNTAX_ERROR"),
        "{text}"
    );

    let s = common::start().await;
    s.reply(403, r#"{"error_code":"PERMISSION_DENIED","message":"no"}"#);
    let e = common::api(&s).run("X").await.unwrap_err();
    assert!(
        matches!(&e, Error::Invalid(m) if m.contains("403") && m.contains("PERMISSION_DENIED")),
        "{e}"
    );

    let s = common::start().await;
    s.reply(200, "not json");
    assert!(common::api(&s).run("X").await.unwrap_err().is_retryable());
}

#[test]
fn a_warehouse_id_must_be_plain_and_the_debug_hides_the_token() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let s = rt.block_on(common::start());
    let text = format!("{:?}", common::api(&s));
    assert!(text.contains(&s.url) && text.contains("abc123"), "{text}");
    assert!(!text.contains("dapi-secret"), "{text}");
    let creds = std::sync::Arc::new(dexaflow_engine_credentials::Refreshing::new(
        dexaflow_engine_credentials::StaticToken::new(
            "databricks_pat",
            dexaflow_engine_credentials::SecretSource::Inline(
                dexaflow_engine_credentials::SecretString::new("t"),
            ),
        ),
    ));
    for bad in ["", "a/b", "a b"] {
        assert!(
            dexaflow_sink_databricks::StatementApi::new(&s.url, bad, creds.clone()).is_err(),
            "{bad}"
        );
    }
}
