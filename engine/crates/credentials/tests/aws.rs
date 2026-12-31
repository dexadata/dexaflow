//! `SigV4` for the Redshift Data API over `object_store`'s credential chain.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::sync::Arc;

use dexaflow_engine_credentials::AwsSigner;
use http::{HeaderMap, HeaderValue, Method};
use object_store::StaticCredentialProvider;
use object_store::aws::AwsCredential;

const SECRET_KEY: &str = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY";

fn signer(token: Option<&str>) -> AwsSigner {
    let cred = AwsCredential {
        key_id: "AKIDEXAMPLE".to_owned(),
        secret_key: SECRET_KEY.to_owned(),
        token: token.map(str::to_owned),
    };
    AwsSigner::new(
        Arc::new(StaticCredentialProvider::new(cred)),
        "us-east-1",
        "redshift-data",
    )
    .unwrap()
}

fn data_api_headers() -> HeaderMap {
    let mut h = HeaderMap::new();
    h.insert(
        "content-type",
        HeaderValue::from_static("application/x-amz-json-1.1"),
    );
    h.insert(
        "x-amz-target",
        HeaderValue::from_static("RedshiftData.ExecuteStatement"),
    );
    h
}

#[tokio::test]
async fn a_data_api_request_is_signed_for_its_service_and_region() {
    let body = br#"{"WorkgroupName":"wg","Database":"dev","Sql":"select 1"}"#;
    let out = signer(Some("session-token"))
        .sign(
            Method::POST,
            "https://redshift-data.us-east-1.amazonaws.com/",
            &data_api_headers(),
            body,
        )
        .await
        .unwrap();
    let auth = out.get("authorization").unwrap();
    assert!(auth.is_sensitive());
    let auth = auth.to_str().unwrap();
    assert!(
        auth.starts_with("AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/"),
        "{auth}"
    );
    assert!(
        auth.contains("/us-east-1/redshift-data/aws4_request"),
        "{auth}"
    );
    assert!(
        auth.contains(
            "content-type;host;x-amz-content-sha256;x-amz-date;x-amz-security-token;x-amz-target"
        ),
        "{auth}"
    );
    assert!(!auth.contains(SECRET_KEY));
    let token = out.get("x-amz-security-token").unwrap();
    assert_eq!(token, "session-token");
    assert!(token.is_sensitive());
    assert!(out.get("x-amz-date").is_some());
    assert_eq!(
        out.get("x-amz-content-sha256")
            .unwrap()
            .to_str()
            .unwrap()
            .len(),
        64,
        "the body's digest"
    );
    assert!(out.get("x-amz-target").is_none(), "only the headers to add");
}

#[tokio::test]
async fn static_keys_without_a_session_send_no_token() {
    let out = signer(None)
        .sign(
            Method::POST,
            "https://redshift-data.us-east-1.amazonaws.com/",
            &data_api_headers(),
            b"{}",
        )
        .await
        .unwrap();
    assert!(out.get("x-amz-security-token").is_none());
}

#[test]
fn the_signer_shows_no_key_and_needs_a_region() {
    let s = format!("{:?}", signer(Some("tok")));
    assert!(
        !s.contains(SECRET_KEY) && !s.contains("AKIDEXAMPLE") && !s.contains("tok\""),
        "{s}"
    );
    let cred = AwsCredential {
        key_id: "k".into(),
        secret_key: "s".into(),
        token: None,
    };
    let p = Arc::new(StaticCredentialProvider::new(cred));
    assert!(AwsSigner::new(p.clone(), "", "redshift-data").is_err());
    assert!(AwsSigner::new(p, "us-east-1", "").is_err());
}
