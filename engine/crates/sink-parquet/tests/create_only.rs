//! A plan checks that the store refuses a second create of the same object
//! (issue #3156): a store that ignores `If-None-Match`
//! would let two commits both publish.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "tests"
)]

use std::fmt;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use dexaflow_engine_core::{Error, Generation, Sink};
use dexaflow_sink_parquet::{CatalogConfig, ParquetSink, WriterOptions};
use futures::StreamExt;
use futures::stream::BoxStream;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    ObjectStoreExt, PutMode, PutMultipartOptions, PutOptions, PutPayload, PutResult, Result,
};

/// A store that treats every create only write as an overwrite, as an S3
/// compatible server that ignores `If-None-Match` does.
#[derive(Debug, Default)]
struct IgnoresIfNoneMatch {
    inner: InMemory,
    puts: Mutex<Vec<Path>>,
}

impl fmt::Display for IgnoresIfNoneMatch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("IgnoresIfNoneMatch")
    }
}

#[async_trait]
impl ObjectStore for IgnoresIfNoneMatch {
    async fn put_opts(&self, l: &Path, p: PutPayload, mut o: PutOptions) -> Result<PutResult> {
        self.puts.lock().unwrap().push(l.clone());
        if o.mode == PutMode::Create {
            o.mode = PutMode::Overwrite;
        }
        self.inner.put_opts(l, p, o).await
    }
    async fn put_multipart_opts(
        &self,
        l: &Path,
        o: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(l, o).await
    }
    async fn get_opts(&self, l: &Path, o: GetOptions) -> Result<GetResult> {
        self.inner.get_opts(l, o).await
    }
    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        self.inner.delete_stream(locations)
    }
    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.inner.list(prefix)
    }
    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }
    async fn copy_opts(&self, from: &Path, to: &Path, o: CopyOptions) -> Result<()> {
        self.inner.copy_opts(from, to, o).await
    }
}

fn generation() -> Generation {
    Generation {
        run_id: "run1".into(),
        plan_try: 1,
        plan_epoch: 1,
    }
}

fn sink(store: Arc<dyn ObjectStore>) -> ParquetSink {
    ParquetSink::new(
        store,
        Path::from("lake/orders"),
        "s3://b/lake/orders",
        WriterOptions::default(),
    )
}

async fn objects(store: &dyn ObjectStore) -> usize {
    store.list(None).collect::<Vec<_>>().await.len()
}

#[tokio::test]
async fn a_store_that_honours_create_only_passes_and_keeps_no_probe() {
    let store = Arc::new(InMemory::new());
    sink(store.clone())
        .check_create_only(&generation())
        .await
        .unwrap();
    assert_eq!(objects(store.as_ref()).await, 0, "the probe is deleted");
}

#[tokio::test]
async fn a_sink_that_publishes_through_a_catalog_sends_the_store_no_probe() {
    // The catalog's commit is the compare and set: the store needs no
    // conditional writes, and nothing is written to it here.
    let store = Arc::new(IgnoresIfNoneMatch::default());
    sink(store.clone())
        .with_catalog(CatalogConfig::new(
            "http://127.0.0.1:9/catalog",
            vec!["ns".into()],
            "t",
        ))
        .unwrap()
        .check_publish(&generation())
        .await
        .unwrap();
    assert!(store.puts.lock().unwrap().is_empty());
}

#[tokio::test]
async fn a_store_that_ignores_if_none_match_is_refused_by_name() {
    let store = Arc::new(IgnoresIfNoneMatch::default());
    // Through the sink contract, as the plan calls it.
    let err = sink(store.clone())
        .check_publish(&generation())
        .await
        .unwrap_err();
    assert!(matches!(err, Error::Invalid(_)), "{err:?}");
    let msg = err.to_string();
    assert!(msg.contains("s3://b/lake/orders"), "{msg}");
    assert!(msg.contains("If-None-Match"), "{msg}");
    assert_eq!(objects(store.as_ref()).await, 0, "the probe is deleted");
    // Both writes go to one probe of this generation, in the engine's own
    // folder, which table readers never open.
    let puts = store.puts.lock().unwrap().clone();
    assert_eq!(puts.len(), 2, "{puts:?}");
    assert_eq!(puts[0], puts[1]);
    let prefix = format!("lake/orders/_dexaflow/probe/{}.", generation().key());
    assert!(puts[0].as_ref().starts_with(&prefix), "{puts:?}");
}

#[tokio::test]
async fn a_probe_left_by_an_earlier_plan_does_not_change_the_answer() {
    // Two checks of one generation at one instant name the same probe.
    let store = Arc::new(InMemory::new());
    let at = std::time::UNIX_EPOCH + std::time::Duration::from_secs(1);
    let fixed = sink(store.clone()).with_clock(Arc::new(move || at));
    let probe = Path::from(format!(
        "lake/orders/_dexaflow/probe/{}.{:x}",
        generation().key(),
        1_000_000_000_u128
    ));
    store.put(&probe, "0".into()).await.unwrap();
    fixed.check_create_only(&generation()).await.unwrap();
    let ignores = Arc::new(IgnoresIfNoneMatch::default());
    ignores.put(&probe, "0".into()).await.unwrap();
    let fixed = sink(ignores).with_clock(Arc::new(move || at));
    assert!(fixed.check_create_only(&generation()).await.is_err());
}
