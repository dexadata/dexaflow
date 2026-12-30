//! An abandoned attempt aborts the upload it had in flight (ADR 0127 item
//! 12), seen through a store that counts aborts.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "tests"
)]

use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use async_trait::async_trait;
use dexaflow_engine_core::{Attempt, Generation, Sink, StagedWriter, StreamRef};
use dexaflow_sink_parquet::{ParquetSink, WriterOptions};
use futures::stream::BoxStream;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, Result, UploadPart,
};

#[derive(Debug)]
struct Counting {
    inner: InMemory,
    aborts: Arc<AtomicUsize>,
}

impl fmt::Display for Counting {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Counting")
    }
}

#[derive(Debug)]
struct CountingUpload {
    inner: Box<dyn MultipartUpload>,
    aborts: Arc<AtomicUsize>,
}

#[async_trait]
impl MultipartUpload for CountingUpload {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        self.inner.put_part(data)
    }
    async fn complete(&mut self) -> Result<PutResult> {
        self.inner.complete().await
    }
    async fn abort(&mut self) -> Result<()> {
        self.aborts.fetch_add(1, Ordering::SeqCst);
        self.inner.abort().await
    }
}

#[async_trait]
impl ObjectStore for Counting {
    async fn put_opts(&self, l: &Path, p: PutPayload, o: PutOptions) -> Result<PutResult> {
        self.inner.put_opts(l, p, o).await
    }
    async fn put_multipart_opts(
        &self,
        l: &Path,
        o: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        let inner = self.inner.put_multipart_opts(l, o).await?;
        Ok(Box::new(CountingUpload {
            inner,
            aborts: Arc::clone(&self.aborts),
        }))
    }
    async fn get_opts(&self, l: &Path, o: GetOptions) -> Result<GetResult> {
        self.inner.get_opts(l, o).await
    }
    fn delete_stream(
        &self,
        l: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        self.inner.delete_stream(l)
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

#[tokio::test]
async fn an_abandoned_attempt_aborts_its_upload_in_flight() {
    let aborts = Arc::new(AtomicUsize::new(0));
    let store = Arc::new(Counting {
        inner: InMemory::new(),
        aborts: Arc::clone(&aborts),
    });
    let sink = ParquetSink::new(store, Path::from("x"), "mem://x", WriterOptions::default());
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let g = Generation {
        run_id: "r".into(),
        plan_try: 1,
        plan_epoch: 1,
    };
    let stream = StreamRef::new("t", "d", "s").unwrap();
    let mut w = sink
        .open(
            &stream,
            &g,
            &Attempt::new("a", 1, 1).unwrap(),
            schema.clone(),
        )
        .await
        .unwrap();
    let b = RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![1, 2, 3]))]).unwrap();
    w.write(&b).await.unwrap();
    w.abort().await;
    assert_eq!(aborts.load(Ordering::SeqCst), 1);
}
