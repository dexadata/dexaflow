//! `ParquetStaging`, the staging half that warehouse sinks load from:
//! markers, verification, the URIs a loader reads and the deletes.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "tests"
)]

use std::sync::Arc;

use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use dexaflow_engine_core::{Attempt, Error, Generation, StagedWriter, StreamRef};
use dexaflow_sink_parquet::{DEFAULT_RETENTION, ParquetStaging, WriterOptions};
use futures::TryStreamExt;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]))
}

fn generation(run: &str) -> Generation {
    Generation {
        run_id: run.into(),
        plan_try: 1,
        plan_epoch: 1,
    }
}

fn stream() -> StreamRef {
    StreamRef::new("t", "d", "s").unwrap()
}

fn fixture() -> (Arc<dyn ObjectStore>, ParquetStaging) {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let staging = ParquetStaging::new(
        Arc::clone(&store),
        Path::from("root"),
        "gs://bucket/root",
        WriterOptions::default(),
    );
    (store, staging)
}

/// Writes one attempt of `generation` and returns its marker location.
async fn stage(staging: &ParquetStaging, generation: &Generation, task: &str) -> String {
    let mut w = staging
        .open(
            &stream(),
            generation,
            &Attempt::new(task, 1, 1).unwrap(),
            schema(),
        )
        .await
        .unwrap();
    let b =
        RecordBatch::try_new(schema(), vec![Arc::new(Int64Array::from(vec![1, 2, 3]))]).unwrap();
    w.write(&b).await.unwrap();
    w.prepare().await.unwrap()
}

async fn objects(store: &Arc<dyn ObjectStore>) -> Vec<String> {
    let mut all: Vec<String> = store
        .list(Some(&Path::from("root")))
        .map_ok(|m| m.location.to_string())
        .try_collect()
        .await
        .unwrap();
    all.sort();
    all
}

#[tokio::test]
async fn staged_files_verify_and_are_named_by_the_loader_uri() {
    let (store, staging) = fixture();
    let g = generation("r1");
    let location = stage(&staging, &g, "data").await;
    let marker = staging.read_marker(&location).await.unwrap();
    assert_eq!(marker.files.len(), 1);
    assert_eq!(marker.files[0].rows, 3);
    staging.verify(&marker.files).await.unwrap();

    let rel = &marker.files[0].path;
    let uri = staging.uri(rel);
    assert_eq!(uri, format!("gs://bucket/root/{rel}"));
    // The URI names the object the store holds.
    assert!(objects(&store).await.contains(&format!("root/{rel}")));
    assert!(format!("{staging:?}").contains("gs://bucket/root"));

    // A file gone from the store fails verification.
    store
        .delete(&Path::from(format!("root/{rel}")))
        .await
        .unwrap();
    let err = staging.verify(&marker.files).await.unwrap_err();
    assert!(matches!(err, Error::Stale(_)), "{err:?}");
}

#[tokio::test]
async fn abort_removes_one_attempt_and_delete_removes_the_generation() {
    let (store, staging) = fixture();
    let g = generation("r1");
    let other = generation("r2");
    let kept = stage(&staging, &g, "kept").await;
    // Everything of a generation is under one directory, the one above
    // the attempt's.
    let rel = staging.read_marker(&kept).await.unwrap().files[0]
        .path
        .clone();
    let dir = format!("root/{}/", rel.rsplitn(4, '/').nth(3).unwrap());
    stage(&staging, &g, "aborted").await;
    stage(&staging, &other, "data").await;
    let before = objects(&store).await;

    staging
        .abort(&g, &Attempt::new("aborted", 1, 1).unwrap())
        .await
        .unwrap();
    let after_abort = objects(&store).await;
    assert!(after_abort.len() < before.len(), "{after_abort:?}");
    assert!(after_abort.iter().any(|p| p.contains("kept")));
    assert!(!after_abort.iter().any(|p| p.contains("aborted")));

    let of_g = after_abort.iter().filter(|p| p.starts_with(&dir)).count();
    assert!(of_g > 0, "{after_abort:?}");
    let deleted = staging.delete_generation(&g).await.unwrap();
    assert_eq!(deleted, u64::try_from(of_g).unwrap());
    let left = objects(&store).await;
    assert!(!left.iter().any(|p| p.starts_with(&dir)), "{left:?}");
    // The other generation is untouched.
    assert_eq!(
        left,
        after_abort
            .into_iter()
            .filter(|p| !p.starts_with(&dir))
            .collect::<Vec<_>>()
    );
    assert_eq!(staging.delete_generation(&g).await.unwrap(), 0);
}

#[tokio::test]
async fn the_staging_sweeps_what_no_publish_took_once_past_the_retention() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let ahead = Arc::new(std::sync::Mutex::new(std::time::Duration::ZERO));
    let by = Arc::clone(&ahead);
    let staging = ParquetStaging::new(
        Arc::clone(&store),
        Path::from("staging"),
        "gs://bucket/staging",
        WriterOptions::default(),
    )
    .with_clock(Arc::new(move || {
        std::time::SystemTime::now() + *by.lock().unwrap()
    }));
    let marker = stage(&staging, &generation("r1"), "a").await;
    assert_eq!(
        staging.sweep_if_due().await.unwrap(),
        Some(0),
        "nothing old"
    );
    assert_eq!(staging.sweep_if_due().await.unwrap(), None, "not due");
    *ahead.lock().unwrap() = DEFAULT_RETENTION + std::time::Duration::from_secs(60);
    assert_eq!(
        staging.sweep_if_due().await.unwrap(),
        Some(2),
        "the part and its marker"
    );
    assert!(staging.read_marker(&marker).await.is_err());
}

#[test]
fn the_staging_refuses_a_column_it_cannot_write() {
    let (_, staging) = fixture();
    staging.check_writable(&schema()).unwrap();
    let nested = Schema::new(vec![Field::new(
        "tags",
        DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))),
        true,
    )]);
    let err = staging.check_writable(&nested);
    assert!(
        matches!(&err, Err(Error::SchemaMismatch(m)) if m.contains("tags")),
        "{err:?}"
    );
}
