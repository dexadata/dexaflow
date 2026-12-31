//! The source against the real service. It runs only when
//! `DEXAFLOW_ENGINE_TEST_BIGQUERY_SOURCE` names the project the read
//! sessions bill (it needs the BigQuery Storage API enabled and
//! `roles/bigquery.readSessionUser`):
//!
//! ```sh
//! export DEXAFLOW_ENGINE_TEST_BIGQUERY_SOURCE="project=my-proj"
//! ```
//!
//! Credentials come from the environment the way Cloud Storage clients find
//! them (`GOOGLE_APPLICATION_CREDENTIALS`, application default credentials,
//! or the metadata server). It reads the public table
//! `bigquery-public-data.samples.shakespeare` (about 6 MiB, 164,656 rows),
//! which the Storage Read API's free 300 TiB per month covers.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    missing_docs,
    reason = "tests"
)]
#![allow(clippy::print_stderr, reason = "a skipped live test says why")]

use std::collections::BTreeSet;
use std::sync::Arc;

use dexaflow_source_bigquery::{
    BigQuerySource, DEFAULT_ENDPOINT, GrpcReadApi, Mode, NameFold, OnSchemaChange, PlanRequest,
    Session, Source, SourcePlan, TableRef, UnknownTypes,
};
use futures::StreamExt;
use object_store::gcp::GoogleCloudStorageBuilder;

const ENV: &str = "DEXAFLOW_ENGINE_TEST_BIGQUERY_SOURCE";

fn project() -> Option<String> {
    let Ok(raw) = std::env::var(ENV) else {
        eprintln!("{ENV} is not set: skipping");
        return None;
    };
    raw.split_whitespace()
        .filter_map(|kv| kv.split_once('='))
        .find(|(k, _)| *k == "project")
        .map(|(_, v)| v.to_owned())
}

#[tokio::test]
async fn reads_a_public_table_whole() {
    let Some(project) = project() else { return };
    // The bucket is never touched: the client is built for its credentials.
    let gcs = GoogleCloudStorageBuilder::from_env()
        .with_bucket_name("unused")
        .build()
        .unwrap();
    let api = GrpcReadApi::new(DEFAULT_ENDPOINT, Arc::clone(gcs.credentials())).unwrap();
    let source = BigQuerySource::new(Arc::new(api), &project);
    let request = PlanRequest {
        table: TableRef::new("bigquery-public-data", "samples", "shakespeare").unwrap(),
        columns: Some(vec!["word".into(), "word_count".into(), "corpus".into()]),
        mode: Mode::FullRefresh,
        on_schema_change: OnSchemaChange::Fail,
        previous_columns: None,
        name_fold: NameFold::Exact,
        unknown_types: UnknownTypes::Text,
        text_columns: BTreeSet::new(),
    };
    let plan = source.plan(&request).await.unwrap();
    eprintln!(
        "session {} streams {} estimate {:?}",
        plan.session,
        plan.splits().len(),
        plan.estimate()
    );
    assert_ne!(plan.splits().len(), 0);
    let types: Vec<&str> = plan
        .columns
        .iter()
        .map(|c| c.source_type.as_str())
        .collect();
    assert_eq!(types, vec!["STRING", "INT64", "STRING"]);

    let session = source.open(&plan).await.unwrap();
    let mut rows = 0usize;
    for split in plan.splits() {
        let mut r = session.read(split).await.unwrap();
        while let Some(b) = r.next().await {
            rows += b.unwrap().num_rows();
        }
    }
    assert_eq!(rows, 164_656);
    let stats = session.stats();
    eprintln!("read {stats:?}");
    session.close().await.unwrap();
}
