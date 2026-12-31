//! Token endpoints: what is sent, how answers are read, and that no secret
//! reaches an error or a `Debug`.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::io::Write;
use std::time::{Duration, SystemTime};

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use dexaflow_engine_credentials::{
    ClientCredentials, Error, Fetch, Refreshing, SecretSource, SecretString, SnowflakeOAuth,
    StaticToken, TokenType,
};

const SECRET: &str = "s3cr3t-client-value";

fn inline(s: &str) -> SecretSource {
    SecretSource::Inline(SecretString::new(s))
}

#[tokio::test]
async fn databricks_m2m_posts_the_client_credentials_grant_with_basic_auth() {
    let srv = common::start().await;
    srv.reply(
        200,
        r#"{"access_token":"dbx-token","token_type":"Bearer","expires_in":3600}"#,
    );
    let f = ClientCredentials::databricks(
        "https://adb-1.azuredatabricks.net/",
        "sp-id",
        inline(SECRET),
    )
    .unwrap()
    .with_token_url(&srv.url);
    let before = SystemTime::now();
    let got = f.fetch().await.unwrap();
    assert_eq!(got.value.token.expose(), "dbx-token");
    assert_eq!(got.value.token_type, None);
    let exp = got.expires_at.unwrap();
    assert!(
        exp >= before + Duration::from_secs(3600)
            && exp <= SystemTime::now() + Duration::from_secs(3600)
    );
    let seen = &srv.seen()[0];
    assert_eq!(seen.method, "POST");
    assert_eq!(
        seen.form("grant_type").as_deref(),
        Some("client_credentials")
    );
    assert_eq!(seen.form("scope").as_deref(), Some("all-apis"));
    assert_eq!(seen.form("client_secret"), None, "basic auth, not the body");
    let basic = STANDARD.encode(format!("sp-id:{SECRET}"));
    assert_eq!(
        seen.header("authorization"),
        Some(format!("Basic {basic}").as_str())
    );
    assert_eq!(
        seen.header("content-type"),
        Some("application/x-www-form-urlencoded")
    );
}

#[test]
fn databricks_names_the_workspace_token_endpoint() {
    let f =
        ClientCredentials::databricks("adb-1.azuredatabricks.net", "sp", inline(SECRET)).unwrap();
    assert!(format!("{f:?}").contains(r#"url: "https://adb-1.azuredatabricks.net/oidc/v1/token""#));
    for bad in ["", "http://x", "x/y", "u@x", "https://x/path"] {
        assert!(
            matches!(
                ClientCredentials::databricks(bad, "sp", inline(SECRET)),
                Err(Error::Invalid { .. })
            ),
            "{bad}"
        );
    }
    assert!(ClientCredentials::databricks("x", "", inline(SECRET)).is_err());
}

#[tokio::test]
async fn entra_sends_the_client_in_the_body_with_the_scope() {
    let srv = common::start().await;
    srv.reply(200, r#"{"access_token":"entra-token","expires_in":"3599"}"#);
    let f = ClientCredentials::entra(
        "contoso.onmicrosoft.com",
        "app",
        inline(SECRET),
        "https://storage.azure.com/.default",
    )
    .unwrap()
    .with_token_url(&srv.url);
    let got = f.fetch().await.unwrap();
    assert_eq!(got.value.token.expose(), "entra-token");
    assert!(got.expires_at.is_some(), "a string expires_in is read");
    let seen = &srv.seen()[0];
    assert_eq!(seen.form("client_id").as_deref(), Some("app"));
    assert_eq!(seen.form("client_secret").as_deref(), Some(SECRET));
    assert_eq!(
        seen.form("scope").as_deref(),
        Some("https://storage.azure.com/.default")
    );
    assert_eq!(seen.header("authorization"), None);
}

#[test]
fn entra_names_the_tenant_endpoint_and_refuses_odd_tenants() {
    let f = ClientCredentials::entra("tid-1", "app", inline(SECRET), "s").unwrap();
    assert!(
        format!("{f:?}").contains(r#""https://login.microsoftonline.com/tid-1/oauth2/v2.0/token""#)
    );
    assert!(ClientCredentials::entra("a/b", "app", inline(SECRET), "s").is_err());
    assert!(ClientCredentials::entra("", "app", inline(SECRET), "s").is_err());
    assert!(ClientCredentials::entra("t", "app", inline(SECRET), "").is_err());
}

#[tokio::test]
async fn a_refusal_keeps_the_plain_error_code_and_nothing_else() {
    let srv = common::start().await;
    srv.reply(
        401,
        &format!(r#"{{"error":"invalid_client","error_description":"bad secret {SECRET}"}}"#),
    );
    let f = ClientCredentials::databricks("h", "sp", inline(SECRET))
        .unwrap()
        .with_token_url(&srv.url);
    let err = f.fetch().await.unwrap_err();
    assert_eq!(
        err,
        Error::Refused {
            provider: "databricks_oauth_m2m",
            status: 401,
            code: Some("invalid_client".to_owned())
        }
    );
    assert!(!err.to_string().contains(SECRET));
    assert!(!format!("{err:?}").contains(SECRET));
}

#[tokio::test]
async fn an_error_code_that_is_not_plain_is_dropped() {
    let srv = common::start().await;
    srv.reply(400, &format!(r#"{{"error":"{SECRET} with spaces"}}"#));
    let f = ClientCredentials::databricks("h", "sp", inline(SECRET))
        .unwrap()
        .with_token_url(&srv.url);
    assert_eq!(
        f.fetch().await.unwrap_err(),
        Error::Refused {
            provider: "databricks_oauth_m2m",
            status: 400,
            code: None
        }
    );
}

#[tokio::test]
async fn throttling_and_server_errors_may_pass() {
    for status in [408, 429, 500, 503] {
        let srv = common::start().await;
        srv.reply(status, "{}");
        let f = ClientCredentials::databricks("h", "sp", inline(SECRET))
            .unwrap()
            .with_token_url(&srv.url);
        let err = f.fetch().await.unwrap_err();
        assert!(err.is_retryable(), "{status}: {err}");
        assert_eq!(err.class(), "credentials_unavailable");
    }
}

#[tokio::test]
async fn an_answer_without_a_token_is_invalid() {
    for body in [
        r#"{"token_type":"Bearer"}"#,
        r#"{"access_token":""}"#,
        "not json",
    ] {
        let srv = common::start().await;
        srv.reply(200, body);
        let f = ClientCredentials::databricks("h", "sp", inline(SECRET))
            .unwrap()
            .with_token_url(&srv.url);
        assert!(
            matches!(f.fetch().await.unwrap_err(), Error::Invalid { .. }),
            "{body}"
        );
    }
}

#[tokio::test]
async fn an_unreachable_endpoint_is_unavailable_without_its_url() {
    let f = ClientCredentials::databricks("h", "sp", inline(SECRET))
        .unwrap()
        .with_token_url("http://127.0.0.1:1/token?k=leak");
    let err = f.fetch().await.unwrap_err();
    assert!(err.is_retryable());
    assert!(!err.to_string().contains("leak"));
}

#[test]
fn no_fetcher_shows_a_secret_in_debug() {
    let shown = [
        format!(
            "{:?}",
            ClientCredentials::databricks("h", "sp", inline(SECRET)).unwrap()
        ),
        format!(
            "{:?}",
            ClientCredentials::entra("t", "a", inline(SECRET), "s").unwrap()
        ),
        format!("{:?}", StaticToken::snowflake_pat(inline(SECRET))),
        format!(
            "{:?}",
            SnowflakeOAuth::new(
                "acct.snowflakecomputing.com",
                "c",
                inline(SECRET),
                inline(SECRET)
            )
            .unwrap()
        ),
        format!("{:?}", SecretString::new(SECRET)),
        format!("{:?}", inline(SECRET)),
        format!(
            "{:?}",
            Refreshing::new(StaticToken::snowflake_pat(inline(SECRET)))
        ),
    ];
    for s in shown {
        assert!(!s.contains(SECRET), "{s}");
    }
}

#[tokio::test]
async fn a_static_token_file_is_read_again_after_a_401() {
    let mut file = tempfile::NamedTempFile::new().unwrap();
    writeln!(file, "pat-one").unwrap();
    let cache = Refreshing::new(StaticToken::snowflake_pat(SecretSource::File(
        file.path().to_owned(),
    )));
    let first = cache.get().await.unwrap();
    assert_eq!(
        first.value.token.expose(),
        "pat-one",
        "the trailing newline is dropped"
    );
    assert_eq!(
        first.value.token_type,
        Some(TokenType::ProgrammaticAccessToken)
    );
    std::fs::write(file.path(), "pat-two\n").unwrap();
    assert_eq!(
        cache.get().await.unwrap().value.token.expose(),
        "pat-one",
        "no refresh without a reason"
    );
    cache.invalidate(first.generation).await;
    assert_eq!(cache.get().await.unwrap().value.token.expose(), "pat-two");
}

#[tokio::test]
async fn a_static_token_can_be_read_again_on_an_interval() {
    let f = StaticToken::new("databricks_pat", inline("t")).reread_every(Duration::from_secs(600));
    let got = f.fetch().await.unwrap();
    assert!(got.expires_at.unwrap() > SystemTime::now() + Duration::from_secs(590));
    assert!(
        StaticToken::new("k", inline("t"))
            .fetch()
            .await
            .unwrap()
            .expires_at
            .is_none()
    );
}

#[tokio::test]
async fn a_missing_or_empty_secret_file_names_the_path_only() {
    let dir = tempfile::tempdir().unwrap();
    let missing = dir.path().join("nope");
    let err = StaticToken::new("k", SecretSource::File(missing.clone()))
        .fetch()
        .await
        .unwrap_err();
    assert!(matches!(err, Error::Invalid { .. }));
    assert!(err.to_string().contains(&missing.display().to_string()));
    let empty = dir.path().join("empty");
    std::fs::write(&empty, "\n").unwrap();
    assert!(
        StaticToken::new("k", SecretSource::File(empty))
            .fetch()
            .await
            .is_err()
    );
}

#[tokio::test]
async fn snowflake_oauth_keeps_a_rotated_refresh_token() {
    let srv = common::start().await;
    srv.reply(
        200,
        r#"{"access_token":"a1","expires_in":600,"refresh_token":"r2"}"#,
    );
    srv.reply(200, r#"{"access_token":"a2","expires_in":600}"#);
    srv.reply(200, r#"{"access_token":"a3","expires_in":600}"#);
    let f = SnowflakeOAuth::new(
        "https://myorg-acct.snowflakecomputing.com",
        "client",
        inline(SECRET),
        inline("r1"),
    )
    .unwrap()
    .with_token_url(&srv.url);
    let got = f.fetch().await.unwrap();
    assert_eq!(got.value.token.expose(), "a1");
    assert_eq!(got.value.token_type, Some(TokenType::OAuth));
    f.fetch().await.unwrap();
    f.fetch().await.unwrap();
    let seen = srv.seen();
    assert_eq!(seen[0].form("grant_type").as_deref(), Some("refresh_token"));
    assert_eq!(seen[0].form("refresh_token").as_deref(), Some("r1"));
    assert_eq!(seen[1].form("refresh_token").as_deref(), Some("r2"));
    assert_eq!(
        seen[2].form("refresh_token").as_deref(),
        Some("r2"),
        "kept when not rotated again"
    );
    let basic = STANDARD.encode(format!("client:{SECRET}"));
    assert_eq!(
        seen[0].header("authorization"),
        Some(format!("Basic {basic}").as_str())
    );
}

#[test]
fn snowflake_oauth_names_the_account_token_endpoint() {
    let f = SnowflakeOAuth::new(
        "myorg-acct.snowflakecomputing.com",
        "c",
        inline(SECRET),
        inline("r"),
    )
    .unwrap();
    assert!(
        format!("{f:?}")
            .contains(r#""https://myorg-acct.snowflakecomputing.com/oauth/token-request""#)
    );
}

#[test]
fn bearer_sets_the_snowflake_token_type_header() {
    let b = dexaflow_engine_credentials::Bearer {
        token: SecretString::new("jwt"),
        token_type: Some(TokenType::KeypairJwt),
    };
    let req = b
        .apply(reqwest::Client::new().get("http://127.0.0.1/"))
        .build()
        .unwrap();
    let auth = req.headers().get("authorization").unwrap();
    assert_eq!(auth, "Bearer jwt");
    assert!(auth.is_sensitive());
    assert_eq!(
        req.headers()
            .get("x-snowflake-authorization-token-type")
            .unwrap(),
        "KEYPAIR_JWT"
    );
    let plain = dexaflow_engine_credentials::Bearer {
        token: SecretString::new("t"),
        token_type: None,
    };
    let req = plain
        .apply(reqwest::Client::new().get("http://127.0.0.1/"))
        .build()
        .unwrap();
    assert!(
        req.headers()
            .get("x-snowflake-authorization-token-type")
            .is_none()
    );
    assert!(!format!("{b:?}").contains("jwt"));
}

#[tokio::test]
async fn a_token_endpoint_that_accepts_and_never_answers_times_out() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((sock, _)) = listener.accept().await {
            held.push(sock);
        }
    });
    let f = ClientCredentials::databricks("h", "sp", inline(SECRET))
        .unwrap()
        .with_token_url(&format!("http://{addr}/token"));
    let cache = Refreshing::new(f).with_fetch_timeout(Duration::from_millis(200));
    let started = std::time::Instant::now();
    let err = cache.get().await.unwrap_err();
    assert!(err.is_retryable(), "{err}");
    assert!(started.elapsed() < Duration::from_secs(5));
}

#[test]
fn the_token_clients_have_their_own_timeouts() {
    assert_eq!(
        dexaflow_engine_credentials::TOKEN_CONNECT_TIMEOUT,
        Duration::from_secs(10)
    );
    assert_eq!(
        dexaflow_engine_credentials::TOKEN_REQUEST_TIMEOUT,
        Duration::from_secs(30)
    );
}

#[tokio::test]
async fn the_token_client_timeout_alone_ends_a_hung_request() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((sock, _)) = listener.accept().await {
            held.push(sock);
        }
    });
    let f = ClientCredentials::databricks("h", "sp", inline(SECRET))
        .unwrap()
        .with_token_url(&format!("http://{addr}/token"))
        .with_timeouts(Duration::from_millis(100), Duration::from_millis(100));
    let started = std::time::Instant::now();
    let err = tokio::time::timeout(Duration::from_secs(5), f.fetch())
        .await
        .expect("the client's own timeout ends the request, not this guard")
        .unwrap_err();
    assert_eq!(
        err,
        Error::Unavailable {
            provider: "databricks_oauth_m2m",
            reason: "timeout".to_owned()
        }
    );
    assert!(started.elapsed() < Duration::from_secs(2));
}
