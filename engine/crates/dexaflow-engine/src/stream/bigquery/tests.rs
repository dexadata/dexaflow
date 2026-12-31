#![allow(clippy::panic, clippy::unwrap_used, clippy::expect_used)]

use serde_json::json;

use super::*;

fn spec(table: &str) -> StreamSpec {
    serde_json::from_value(json!({
        "name": "orders",
        "role": "commit",
        "source": {"conn_id": "pg", "table": "t"},
        "sink": {"conn_id": "wh", "path": "staging/orders", "format": "bigquery", "table": table},
    }))
    .unwrap()
}

fn conn(v: serde_json::Value) -> Connection {
    serde_json::from_value(v).unwrap()
}

fn gcp(extras: &serde_json::Value) -> Connection {
    conn(json!({"conn_type": "google_cloud_platform", "extras": extras}))
}

fn err<T>(r: Result<T, RunError>) -> RunError {
    match r {
        Ok(_) => panic!("resolved, want an error"),
        Err(e) => e,
    }
}

#[test]
fn the_target_is_the_table_in_the_connection_project() {
    let t = target(
        &spec("lake.orders"),
        &gcp(&json!({"project": "acme", "path": "gs://b/p", "location": "EU"})),
    )
    .unwrap();
    assert_eq!(t.job_project, "acme");
    assert_eq!(t.table.key(), "acme.lake.orders");
    assert_eq!(t.location.as_deref(), Some("EU"));
    assert_eq!(t.endpoint, None);
}

#[test]
fn a_table_that_names_its_project_keeps_it_and_jobs_bill_the_connection() {
    let t = target(
        &spec("data-proj.lake.orders"),
        &gcp(&json!({"extra__google_cloud_platform__project": "billing", "path": "gs://b"})),
    )
    .unwrap();
    assert_eq!(t.table.key(), "data-proj.lake.orders");
    assert_eq!(t.job_project, "billing");
    // Without a project on the connection, jobs run in the table's.
    let t = target(
        &spec("data-proj.lake.orders"),
        &gcp(&json!({"path": "gs://b"})),
    )
    .unwrap();
    assert_eq!(t.job_project, "data-proj");
}

#[test]
fn a_table_without_a_project_anywhere_is_a_contract_error() {
    let e = err(target(
        &spec("lake.orders"),
        &gcp(&json!({"path": "gs://b"})),
    ));
    assert!(matches!(e, RunError::Contract(_)), "{e}");
    assert!(e.to_string().contains("project"), "{e}");
}

#[test]
fn a_bad_table_name_is_a_contract_error() {
    let e = err(target(
        &spec("lake.orders;drop"),
        &gcp(&json!({"project": "acme", "path": "gs://b"})),
    ));
    assert!(matches!(e, RunError::Contract(_)), "{e}");
}

#[test]
fn only_a_google_cloud_connection_reaches_bigquery() {
    for t in ["aws", "fs", "postgres"] {
        let e = err(target(
            &spec("lake.orders"),
            &conn(json!({"conn_type": t, "extras": {"project": "acme"}})),
        ));
        assert!(matches!(e, RunError::Unsupported(_)), "{t}: {e}");
        assert!(e.to_string().contains("google_cloud_platform"), "{t}: {e}");
    }
}

#[test]
fn an_endpoint_extra_points_the_client_elsewhere() {
    let t = target(
        &spec("lake.orders"),
        &gcp(&json!({"project": "acme", "path": "gs://b", "bigquery_endpoint": "http://127.0.0.1:9050/bigquery/v2"})),
    )
    .unwrap();
    assert_eq!(
        t.endpoint.as_deref(),
        Some("http://127.0.0.1:9050/bigquery/v2")
    );
}

#[test]
fn the_sink_stages_under_the_connection_bucket_and_path() {
    let s = sink(
        &spec("lake.orders"),
        &gcp(&json!({"project": "acme", "path": "gs://lake-bucket/team", "anonymous": true})),
        (2, 5),
        WriterOptions::default(),
    )
    .unwrap();
    let shown = format!("{s:?}");
    assert!(
        shown.contains("gs://lake-bucket/team/staging/orders"),
        "{shown}"
    );
    assert!(shown.contains("acme.lake.orders"), "{shown}");
}

#[test]
fn the_sink_carries_the_layout_the_stream_asks_for() {
    let mut spec = spec("lake.orders");
    spec.sink.partition_by = Some(crate::stream::PartitionBy {
        field: "at".into(),
        granularity: Some(Granularity::Month),
    });
    spec.sink.cluster_by = vec!["id".into()];
    let s = sink(
        &spec,
        &gcp(&json!({"project": "acme", "path": "gs://b", "anonymous": true})),
        (1, 1),
        WriterOptions::default(),
    )
    .unwrap();
    let shown = format!("{s:?}");
    assert!(
        shown.contains(r#"field: "at", granularity: Month"#),
        "{shown}"
    );
    assert!(shown.contains(r#"cluster: ["id"]"#), "{shown}");
    // Absent, the unit is a day.
    spec.sink.partition_by = Some(crate::stream::PartitionBy {
        field: "at".into(),
        granularity: None,
    });
    let s = sink(
        &spec,
        &gcp(&json!({"project": "acme", "path": "gs://b", "anonymous": true})),
        (1, 1),
        WriterOptions::default(),
    )
    .unwrap();
    assert!(format!("{s:?}").contains("granularity: Day"));
    // A column the service would refuse is a contract error of the stream.
    spec.sink.cluster_by = vec!["a`b".into()];
    let e = err(sink(
        &spec,
        &gcp(&json!({"project": "acme", "path": "gs://b", "anonymous": true})),
        (1, 1),
        WriterOptions::default(),
    ));
    assert!(matches!(e, RunError::Contract(_)), "{e}");
}

#[test]
fn an_endpoint_extra_off_loopback_is_refused_since_every_request_carries_a_token() {
    for extras in [
        json!({"project": "acme", "path": "gs://b", "bigquery_endpoint": "https://bq.example.com/bigquery/v2"}),
        json!({"project": "acme", "path": "gs://b", "anonymous": true, "bigquery_endpoint": "http://bq-emulator:9050"}),
    ] {
        let e = err(target(&spec("lake.orders"), &gcp(&extras)));
        assert!(matches!(e, RunError::Contract(_)), "{e}");
        assert!(e.to_string().contains("bigquery_endpoint"), "{e}");
    }
}

#[test]
fn the_staging_bucket_endpoint_follows_the_same_rule() {
    let e = err(sink(
        &spec("lake.orders"),
        &gcp(
            &json!({"project": "acme", "path": "gs://b", "endpoint_url": "https://gcs.example.com"}),
        ),
        (1, 1),
        WriterOptions::default(),
    ));
    assert!(matches!(e, RunError::Contract(_)), "{e}");
    assert!(e.to_string().contains("endpoint_url"), "{e}");
}
