//! The SQL API client against hand-written answers (not a recorded
//! session, ADR 0135 item 3): the request it sends, polling, retries under
//! the same request id, a refused token, and how failures are classified.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "tests"
)]

mod common;

use dexaflow_engine_core::Error;
use serde_json::json;

const ID: &str = "0b7f3c5e-1d2a-8c4b-9e6f-0a1b2c3d4e5f";

#[tokio::test]
async fn a_statement_is_sent_with_its_request_id_context_and_token() {
    let s = common::start().await;
    s.reply(200, &common::result(&json!([["applied"]])));
    let rows = common::api(&s).run(ID, "SELECT 1").await.unwrap();
    assert_eq!(rows, vec![vec![Some("applied".to_owned())]]);
    let seen = s.seen();
    assert_eq!(seen.len(), 1);
    let r = &seen[0];
    assert_eq!(r.method, "POST");
    assert!(r.path.starts_with("/api/v2/statements?"), "{}", r.path);
    assert_eq!(r.query("requestId").as_deref(), Some(ID));
    assert_eq!(r.query("retry").as_deref(), Some("true"));
    assert_eq!(r.header("authorization"), Some("Bearer pat-secret"));
    assert_eq!(
        r.header("x-snowflake-authorization-token-type"),
        Some("PROGRAMMATIC_ACCESS_TOKEN")
    );
    assert_eq!(r.header("accept"), Some("application/json"));
    assert!(
        r.header("user-agent")
            .unwrap()
            .starts_with("dexaflow-engine/")
    );
    let body = r.json();
    assert_eq!(body["statement"], "SELECT 1");
    assert_eq!(body["warehouse"], "LOAD_WH");
    assert_eq!(body["role"], "LOADER");
    assert_eq!(body["timeout"], 3600);
    assert_eq!(body["parameters"]["query_tag"], "dexaflow");
}

#[tokio::test]
async fn a_running_statement_is_polled_on_its_handle() {
    let s = common::start().await;
    s.reply(202, r#"{"code":"333334","statementHandle":"01b2-abc_9"}"#);
    s.reply(202, r#"{"code":"333334","statementHandle":"01b2-abc_9"}"#);
    s.reply(503, "{}");
    s.reply(200, &common::result(&json!([["7"]])));
    let rows = common::api(&s).run(ID, "COPY").await.unwrap();
    assert_eq!(rows, vec![vec![Some("7".to_owned())]]);
    let seen = s.seen();
    assert_eq!(seen.len(), 4);
    for r in &seen[1..] {
        assert_eq!(r.method, "GET");
        assert_eq!(r.path, "/api/v2/statements/01b2-abc_9");
    }
}

#[tokio::test]
async fn a_handle_that_cannot_be_named_in_a_path_is_refused() {
    let s = common::start().await;
    s.reply(202, r#"{"statementHandle":"../x"}"#);
    let e = common::api(&s).run(ID, "COPY").await.unwrap_err();
    assert!(matches!(e, Error::Invalid(_)), "{e}");
    assert_eq!(s.seen().len(), 1);
}

#[tokio::test]
async fn busy_and_failing_answers_are_retried_under_the_same_request_id() {
    let s = common::start().await;
    s.reply(429, "{}");
    s.reply(500, "{}");
    s.reply(200, &common::result(&json!([["1"]])));
    common::api(&s).run(ID, "SELECT 1").await.unwrap();
    let seen = s.seen();
    assert_eq!(seen.len(), 3);
    assert!(
        seen.iter()
            .all(|r| r.query("requestId").as_deref() == Some(ID))
    );
}

#[tokio::test]
async fn a_service_that_stays_down_is_a_store_error_after_max_requests() {
    let s = common::start().await;
    for _ in 0..dexaflow_sink_snowflake::MAX_REQUESTS + 2 {
        s.reply(503, "{}");
    }
    let e = common::api(&s).run(ID, "SELECT 1").await.unwrap_err();
    assert!(e.is_retryable(), "{e}");
    assert!(e.to_string().contains("HTTP 503"), "{e}");
    assert_eq!(
        u32::try_from(s.seen().len()).unwrap(),
        dexaflow_sink_snowflake::MAX_REQUESTS
    );
}

#[tokio::test]
async fn a_refused_token_is_read_again_once() {
    let s = common::start().await;
    s.reply(401, "{}");
    s.reply(200, &common::result(&json!([["1"]])));
    common::api(&s).run(ID, "SELECT 1").await.unwrap();
    assert_eq!(s.seen().len(), 2);

    let s = common::start().await;
    s.reply(401, "{}");
    s.reply(401, "{}");
    let e = common::api(&s).run(ID, "SELECT 1").await.unwrap_err();
    assert!(!e.is_retryable(), "{e}");
    assert!(e.to_string().contains("401"), "{e}");
}

#[tokio::test]
async fn failures_are_classified() {
    let cases = [
        (
            common::failed(
                "100132",
                "P0001",
                "Uncaught exception of type 'CONFLICT': dexaflow-conflict",
            ),
            "conflict",
        ),
        (
            common::failed("100132", "P0001", "dexaflow-head-is-not-one-row"),
            "invalid",
        ),
        (
            common::failed("000625", "57014", "Statement was aborted"),
            "store",
        ),
        (
            common::failed("000603", "XX000", "Deadlock detected"),
            "store",
        ),
        (common::failed("000001", "40001", "serialization"), "store"),
        (
            common::failed("001003", "42000", "SQL compilation error: syntax error"),
            "invalid",
        ),
    ];
    for (body, want) in cases {
        let s = common::start().await;
        s.reply(422, &body);
        let e = common::api(&s).run(ID, "X").await.unwrap_err();
        let got = match e {
            Error::Conflict => "conflict",
            Error::Invalid(_) => "invalid",
            Error::Store(_) => "store",
            other => panic!("{other}"),
        };
        assert_eq!(got, want, "{body}");
    }
    let s = common::start().await;
    s.reply(
        422,
        &common::failed("001003", "42000", "syntax error near 'x'"),
    );
    let e = common::api(&s).run(ID, "X").await.unwrap_err();
    let text = e.to_string();
    assert!(
        text.contains("001003") && text.contains("42000") && text.contains("syntax error"),
        "{text}"
    );
}

#[tokio::test]
async fn a_cancelled_statement_and_a_refused_request_differ() {
    let s = common::start().await;
    s.reply(408, r#"{"code":"000630"}"#);
    let e = common::api(&s).run(ID, "X").await.unwrap_err();
    assert!(e.is_retryable(), "{e}");

    let s = common::start().await;
    s.reply(403, r#"{"code":"390186"}"#);
    let e = common::api(&s).run(ID, "X").await.unwrap_err();
    assert!(
        matches!(&e, Error::Invalid(m) if m.contains("403") && m.contains("390186")),
        "{e}"
    );

    let s = common::start().await;
    s.reply(200, "not json");
    let e = common::api(&s).run(ID, "X").await.unwrap_err();
    assert!(e.is_retryable(), "{e}");
}

#[tokio::test]
async fn a_partitioned_result_is_read_whole() {
    let s = common::start().await;
    s.reply(
        200,
        &json!({
            "statementHandle": "01b2-part",
            "resultSetMetaData": {"partitionInfo": [{}, {}, {}]},
            "data": [["a"]],
        })
        .to_string(),
    );
    s.reply(200, r#"{"data":[["b"],[null]]}"#);
    s.reply(200, r#"{"data":[["c"]]}"#);
    let rows = common::api(&s).run(ID, "SELECT").await.unwrap();
    assert_eq!(
        rows,
        vec![
            vec![Some("a".into())],
            vec![Some("b".into())],
            vec![None],
            vec![Some("c".into())]
        ]
    );
    let seen = s.seen();
    assert_eq!(seen[1].path, "/api/v2/statements/01b2-part?partition=1");
    assert_eq!(seen[2].path, "/api/v2/statements/01b2-part?partition=2");
}

#[tokio::test]
async fn waits_double_between_requests_and_polls() {
    let wait = std::time::Duration::from_millis(400);
    let s = common::start().await;
    s.reply(503, "{}");
    s.reply(503, "{}");
    s.reply(200, &common::result(&json!([["1"]])));
    let start = std::time::Instant::now();
    common::api(&s)
        .with_first_wait(wait)
        .run(ID, "X")
        .await
        .unwrap();
    // 400 ms then 800 ms; halving would be 400 then 200, short of
    // 1200 ms even on a loaded machine.
    assert!(start.elapsed() >= wait * 3, "{:?}", start.elapsed());

    let s = common::start().await;
    s.reply(202, r#"{"statementHandle":"h1"}"#);
    s.reply(202, r#"{"statementHandle":"h1"}"#);
    s.reply(200, &common::result(&json!([["1"]])));
    let start = std::time::Instant::now();
    common::api(&s)
        .with_first_wait(wait)
        .run(ID, "X")
        .await
        .unwrap();
    assert!(start.elapsed() >= wait * 3, "{:?}", start.elapsed());
}

#[tokio::test]
async fn polling_a_service_that_stays_down_ends() {
    let s = common::start().await;
    s.reply(202, r#"{"statementHandle":"h1"}"#);
    // Every later request gets the server's default 500.
    let e = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        common::api(&s).run(ID, "X"),
    )
    .await
    .expect("polling must give up")
    .unwrap_err();
    assert!(e.is_retryable(), "{e}");
    assert_eq!(
        u32::try_from(s.seen().len()).unwrap(),
        1 + dexaflow_sink_snowflake::MAX_REQUESTS
    );
}

#[tokio::test]
async fn each_transient_sign_alone_makes_a_failure_retryable() {
    for (state, message) in [
        ("40001", "x"),
        ("57014", "x"),
        ("08001", "x"),
        ("XX000", "Deadlock found"),
        ("XX000", "lock wait timeout"),
        ("XX000", "Statement was aborted"),
    ] {
        let s = common::start().await;
        s.reply(422, &common::failed("1", state, message));
        let e = common::api(&s).run(ID, "X").await.unwrap_err();
        assert!(e.is_retryable(), "{state} {message}: {e}");
    }
}

#[test]
fn the_client_debug_names_the_account_but_not_the_token() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let s = rt.block_on(common::start());
    let text = format!("{:?}", common::api(&s));
    assert!(text.contains(&s.url), "{text}");
    assert!(text.contains("LOAD_WH"), "{text}");
    assert!(!text.contains("pat-secret"), "{text}");
}
