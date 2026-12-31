//! What each type shows of itself: redacted secrets, but enough to tell
//! credentials apart in a log, and the kind each fetcher reports.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::path::PathBuf;
use std::sync::Arc;

use dexaflow_engine_credentials::{
    AwsSigner, Bearer, ClientCredentials, Fetch, Lease, Refreshing, SecretSource, SecretString,
    SnowflakeKeyPair, SnowflakeOAuth, StaticToken, TokenType,
};
use object_store::StaticCredentialProvider;
use object_store::aws::AwsCredential;

fn inline() -> SecretSource {
    SecretSource::Inline(SecretString::new("x"))
}

#[test]
fn secrets_show_as_redacted_markers() {
    assert_eq!(format!("{:?}", SecretString::new("v")), "SecretString(***)");
    assert_eq!(format!("{:?}", inline()), "Inline(***)");
    assert_eq!(
        format!(
            "{:?}",
            SecretSource::File(PathBuf::from("/run/secrets/key"))
        ),
        r#"File("/run/secrets/key")"#
    );
    let b = Bearer {
        token: SecretString::new("v"),
        token_type: Some(TokenType::OAuth),
    };
    assert_eq!(
        format!("{b:?}"),
        "Bearer { token: SecretString(***), token_type: Some(OAuth) }"
    );
    let lease = Lease {
        value: 1,
        generation: 7,
    };
    assert_eq!(format!("{lease:?}"), "Lease { generation: 7, .. }");
}

#[test]
fn fetchers_show_what_tells_them_apart() {
    let kp = SnowflakeKeyPair::new("acct.us-east-1", "etl", inline()).unwrap();
    let s = format!("{kp:?}");
    assert!(
        s.contains(r#"account: "ACCT""#)
            && s.contains(r#"user: "ETL""#)
            && s.contains("Inline(***)"),
        "{s}"
    );
    let s = format!("{:?}", StaticToken::snowflake_pat(inline()));
    assert!(
        s.starts_with("StaticToken") && s.contains("snowflake_pat") && s.contains("Inline(***)"),
        "{s}"
    );
    let s = format!(
        "{:?}",
        Refreshing::new(StaticToken::snowflake_pat(inline()))
    );
    assert!(
        s.starts_with("Refreshing") && s.contains("snowflake_pat") && s.contains("300s"),
        "{s}"
    );
    let cred = AwsCredential {
        key_id: "k".into(),
        secret_key: "s".into(),
        token: None,
    };
    let signer = AwsSigner::new(
        Arc::new(StaticCredentialProvider::new(cred)),
        "eu-west-1",
        "redshift-data",
    )
    .unwrap();
    let s = format!("{signer:?}");
    assert!(
        s.contains("eu-west-1") && s.contains("redshift-data"),
        "{s}"
    );
}

#[test]
fn each_fetcher_reports_its_kind() {
    assert_eq!(
        SnowflakeKeyPair::new("a", "u", inline()).unwrap().kind(),
        "snowflake_key_pair"
    );
    assert_eq!(
        SnowflakeOAuth::new("a.snowflakecomputing.com", "c", inline(), inline())
            .unwrap()
            .kind(),
        "snowflake_oauth"
    );
    assert_eq!(StaticToken::snowflake_pat(inline()).kind(), "snowflake_pat");
    assert_eq!(
        StaticToken::new("databricks_pat", inline()).kind(),
        "databricks_pat"
    );
    assert_eq!(
        ClientCredentials::databricks("h", "c", inline())
            .unwrap()
            .kind(),
        "databricks_oauth_m2m"
    );
    assert_eq!(
        ClientCredentials::entra("t", "c", inline(), "s")
            .unwrap()
            .kind(),
        "entra_client_credentials"
    );
    assert_eq!(
        Refreshing::new(StaticToken::new("k1", inline())).kind(),
        "k1"
    );
}
