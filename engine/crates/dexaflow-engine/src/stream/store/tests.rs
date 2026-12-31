#![allow(clippy::panic, clippy::unwrap_used, clippy::expect_used)]

use serde_json::json;

use super::*;
use crate::stream::StreamSpec;

fn spec(path: &str) -> StreamSpec {
    serde_json::from_value(json!({
        "name": "orders",
        "role": "data",
        "source": {"conn_id": "pg", "table": "t"},
        "sink": {"conn_id": "lake", "path": path},
    }))
    .unwrap()
}

fn conn(v: serde_json::Value) -> Connection {
    serde_json::from_value(v).unwrap()
}

fn opened(path: &str, c: serde_json::Value) -> Result<Opened, RunError> {
    open(&spec(path), &conn(c))
}

fn err(r: Result<Opened, RunError>) -> RunError {
    match r {
        Ok(o) => panic!("opened {}", o.location),
        Err(e) => e,
    }
}

#[test]
fn a_directory_sink_is_rooted_at_its_absolute_path() {
    let o = opened(
        "raw/orders",
        json!({"conn_type": "fs", "extras": {"path": "/lake"}}),
    )
    .unwrap();
    assert_eq!(o.location, "/lake/raw/orders");
    assert_eq!(o.root.as_ref(), "lake/raw/orders");
}

#[test]
fn a_relative_directory_is_a_contract_error() {
    let e = err(opened(
        "p",
        json!({"conn_type": "fs", "extras": {"path": "lake"}}),
    ));
    assert!(matches!(e, RunError::Contract(_)), "{e}");
}

#[test]
fn a_sink_path_that_leaves_its_connection_is_refused_on_every_store() {
    for c in [
        json!({"conn_type": "fs", "extras": {"path": "/lake"}}),
        json!({"conn_type": "google_cloud_platform", "extras": {"path": "gs://b/p", "anonymous": true}}),
        json!({"conn_type": "aws", "extras": {"path": "s3://b/p", "region_name": "us-east-1"}}),
    ] {
        let e = err(opened("raw/../../etc", c.clone()));
        assert!(e.to_string().contains("leaves the connection"), "{c}: {e}");
    }
}

#[test]
fn a_gcs_sink_takes_bucket_and_prefix_from_its_path_extra() {
    let o = opened(
        "raw/orders",
        json!({"conn_type": "google_cloud_platform", "extras": {"path": "gs://lake-bucket/team", "anonymous": true}}),
    )
    .unwrap();
    assert_eq!(o.location, "gs://lake-bucket/team/raw/orders");
    assert_eq!(o.root.as_ref(), "team/raw/orders");
}

#[test]
fn a_bare_bucket_and_the_bucket_extra_name_the_bucket_too() {
    let o = opened(
        "t",
        json!({"conn_type": "gcs", "extras": {"bucket": "lake", "anonymous": true}}),
    )
    .unwrap();
    assert_eq!(o.location, "gs://lake/t");
    let o = opened(
        "t",
        json!({"conn_type": "s3", "extras": {"path": "lake/pre", "region_name": "eu-west-1"}}),
    )
    .unwrap();
    assert_eq!(o.location, "s3://lake/pre/t");
}

#[test]
fn a_url_of_the_other_cloud_is_a_contract_error() {
    let e = err(opened(
        "t",
        json!({"conn_type": "aws", "extras": {"path": "gs://b"}}),
    ));
    assert!(e.to_string().contains("gs:// URL"), "{e}");
}

#[test]
fn a_bucket_connection_without_a_bucket_is_a_contract_error() {
    for t in ["google_cloud_platform", "aws"] {
        let e = err(opened("t", json!({"conn_type": t})));
        assert!(matches!(e, RunError::Contract(_)), "{t}: {e}");
        assert!(e.to_string().contains("needs the bucket"), "{t}: {e}");
    }
}

#[test]
fn an_s3_access_key_without_its_secret_is_a_contract_error() {
    let e = err(opened(
        "t",
        json!({"conn_type": "aws", "user": "AKIA1", "extras": {"path": "s3://b", "region_name": "us-east-1"}}),
    ));
    assert!(e.to_string().contains("without its secret"), "{e}");
}

#[test]
fn an_assumed_role_is_unsupported_and_says_what_works() {
    let e = err(opened(
        "t",
        json!({"conn_type": "aws", "extras": {"path": "s3://b", "role_arn": "arn:aws:iam::1:role/r"}}),
    ));
    assert!(matches!(e, RunError::Unsupported(_)), "{e}");
    assert!(e.to_string().contains("AWS_WEB_IDENTITY_TOKEN_FILE"), "{e}");
}

#[test]
fn an_unknown_type_is_unsupported_and_names_the_ones_there_are() {
    let e = err(opened("t", json!({"conn_type": "wasb"})));
    assert!(matches!(e, RunError::Unsupported(_)), "{e}");
    for t in ["fs", "google_cloud_platform", "aws"] {
        assert!(e.to_string().contains(t), "{e}");
    }
}

#[test]
fn no_error_carries_the_secret() {
    let e = err(opened(
        "../x",
        json!({"conn_type": "aws", "user": "AKIA1", "secret": "hunter2", "extras": {"path": "s3://b"}}),
    ));
    assert!(!e.to_string().contains("hunter2"), "{e}");
}

#[test]
fn an_empty_s3_login_is_no_access_key_and_the_pods_credentials_apply() {
    let o = opened(
        "t",
        json!({"conn_type": "aws", "user": "", "extras": {"path": "s3://b", "region_name": "us-east-1"}}),
    );
    assert!(o.is_ok(), "{:?}", o.err());
}

#[test]
fn a_flag_extra_is_true_as_a_boolean_or_as_text() {
    for (v, want) in [
        (json!(true), true),
        (json!(" TRUE "), true),
        (json!("yes"), false),
        (json!(1), false),
    ] {
        let c = conn(json!({"conn_type": "google_cloud_platform", "extras": {"anonymous": v}}));
        assert_eq!(flag(&c, "anonymous"), want, "{v}");
    }
    assert!(!flag(
        &conn(json!({"conn_type": "google_cloud_platform"})),
        "anonymous"
    ));
}

#[test]
fn a_gcs_endpoint_with_credentials_must_be_loopback() {
    for extras in [
        json!({"path": "gs://b/p", "endpoint_url": "https://storage.example.com"}),
        json!({"path": "gs://b/p", "endpoint_url": "http://localtest.me:4443", "key_path": "/var/run/key.json"}),
        json!({"path": "gs://b/p", "endpoint_url": "http://localhost.:4443"}),
    ] {
        let e = err(opened(
            "t",
            json!({"conn_type": "google_cloud_platform", "extras": extras}),
        ));
        assert!(matches!(e, RunError::Contract(_)), "{e}");
        assert!(
            e.to_string()
                .contains("connection lake: the endpoint_url extra"),
            "{e}"
        );
    }
}

#[test]
fn a_gcs_endpoint_is_free_for_an_anonymous_connection_or_on_loopback() {
    for extras in [
        json!({"path": "gs://b/p", "anonymous": true, "endpoint_url": "http://fake-gcs:4443"}),
        json!({"path": "gs://b/p", "endpoint_url": "http://127.0.0.1:4443"}),
        json!({"path": "gs://b/p", "endpoint_url": "http://[::1]:4443"}),
    ] {
        opened("t", json!({"conn_type": "gcs", "extras": extras})).unwrap();
    }
}

#[test]
fn an_s3_endpoint_takes_static_keys_or_anonymous_never_the_pod_credentials() {
    // The session token header survives a redirect to another host
    // (tests/endpoint_redirects.rs), so not even a loopback endpoint.
    for url in ["https://s3.example.com", "http://127.0.0.1:9000"] {
        let e = err(opened(
            "t",
            json!({"conn_type": "aws", "extras": {"path": "s3://b/p", "region_name": "us-east-1", "endpoint_url": url}}),
        ));
        assert!(matches!(e, RunError::Contract(_)), "{e}");
        assert!(e.to_string().contains("endpoint_url"), "{e}");
    }
    for c in [
        json!({"conn_type": "aws", "user": "AKID", "secret": "s", "extras": {"path": "s3://b/p", "region_name": "us-east-1", "endpoint_url": "http://minio:9000"}}),
        json!({"conn_type": "aws", "extras": {"path": "s3://b/p", "region_name": "us-east-1", "anonymous": true, "endpoint_url": "http://minio:9000"}}),
    ] {
        opened("t", c).unwrap();
    }
}
