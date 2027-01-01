//! The version hint: a lower bound that spares the listing of `metadata/`,
//! repaired whenever it falls behind, never trusted over the table.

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
use dexaflow_engine_core::{
    Attempt, CommitOutcome, CommitPlan, CommitStatus, Cursor, Expected, Generation, LoadMode,
    Manifest, Sink, StagedWriter, StreamRef,
};
use dexaflow_sink_parquet::{ParquetSink, WriterOptions};
use futures::stream::BoxStream;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult, Result,
};

const HINT: &str = "lake/orders/metadata/version-hint.text";

/// A store that counts listings and writes of the hint.
#[derive(Debug, Default)]
struct Counting {
    inner: InMemory,
    lists: AtomicUsize,
    hint_puts: AtomicUsize,
}

impl fmt::Display for Counting {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Counting")
    }
}

#[async_trait]
impl ObjectStore for Counting {
    async fn put_opts(&self, l: &Path, p: PutPayload, o: PutOptions) -> Result<PutResult> {
        if l.as_ref() == HINT {
            self.hint_puts.fetch_add(1, Ordering::SeqCst);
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
        l: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        self.inner.delete_stream(l)
    }
    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.lists.fetch_add(1, Ordering::SeqCst);
        self.inner.list(prefix)
    }
    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.lists.fetch_add(1, Ordering::SeqCst);
        self.inner.list_with_delimiter(prefix).await
    }
    async fn copy_opts(&self, from: &Path, to: &Path, o: CopyOptions) -> Result<()> {
        self.inner.copy_opts(from, to, o).await
    }
}

struct Table {
    store: Arc<Counting>,
    sink: ParquetSink,
}

impl Table {
    fn new() -> Self {
        let store = Arc::new(Counting::default());
        let sink = ParquetSink::new(
            Arc::clone(&store) as Arc<dyn ObjectStore>,
            Path::from("lake/orders"),
            "mem://lake/orders",
            WriterOptions::default(),
        );
        Self { store, sink }
    }

    async fn publish(&self, run: &str) -> Manifest {
        let stream = StreamRef::new("tenant", "dag", "orders").unwrap();
        let g = Generation {
            run_id: run.into(),
            plan_try: 1,
            plan_epoch: 1,
        };
        let a = Attempt::new("read_0", 1, 1).unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let mut w = self
            .sink
            .open(&stream, &g, &a, schema.clone())
            .await
            .unwrap();
        let batch =
            RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![1_i64]))]).unwrap();
        w.write(&batch).await.unwrap();
        let loc = w.prepare().await.unwrap();
        let marker = self.sink.read_marker(&loc).await.unwrap();
        let head = self.sink.read_cursor().await.unwrap();
        let m = Manifest::build(
            CommitPlan {
                stream,
                generation: g,
                mode: LoadMode::Append,
                expected: Expected::Cursor(head.and_then(|h| h.cursor)),
                cursor_to: Some(Cursor(run.into())),
                cursor_column: None,
                capture: dexaflow_engine_core::Capture::Cursor,
                unique_key: Vec::new(),
            },
            vec![marker],
        )
        .unwrap();
        assert_eq!(self.sink.commit(&m).await.unwrap(), CommitOutcome::Applied);
        m
    }

    async fn hint(&self) -> Option<String> {
        match self.store.inner.get(&Path::from(HINT)).await {
            Ok(r) => Some(String::from_utf8(r.bytes().await.unwrap().to_vec()).unwrap()),
            Err(_) => None,
        }
    }

    async fn set_hint(&self, text: &str) {
        self.store
            .inner
            .put(&Path::from(HINT), text.to_owned().into())
            .await
            .unwrap();
    }

    fn counts(&self) -> (usize, usize) {
        (
            self.store.lists.swap(0, Ordering::SeqCst),
            self.store.hint_puts.swap(0, Ordering::SeqCst),
        )
    }

    async fn cursor(&self) -> String {
        self.sink
            .read_cursor()
            .await
            .unwrap()
            .unwrap()
            .cursor
            .unwrap()
            .0
    }
}

#[tokio::test]
async fn a_current_hint_spares_the_listing_and_is_not_rewritten() {
    let t = Table::new();
    for run in ["r1", "r2", "r3"] {
        t.publish(run).await;
    }
    assert_eq!(t.hint().await.as_deref(), Some("3"));
    t.counts();
    assert_eq!(t.cursor().await, "r3");
    assert_eq!(t.counts(), (0, 0), "(listings, hint writes)");
}

#[tokio::test]
async fn a_hint_left_behind_is_followed_forward_and_repaired() {
    let t = Table::new();
    for run in ["r1", "r2", "r3"] {
        t.publish(run).await;
    }
    // A commit killed between its metadata file and its hint.
    t.set_hint("1").await;
    t.counts();
    assert_eq!(t.cursor().await, "r3");
    assert_eq!(t.counts(), (0, 1));
    assert_eq!(t.hint().await.as_deref(), Some("3"));
    // A commit on top of a stale hint finds the real head.
    t.set_hint("2").await;
    t.publish("r4").await;
    assert_eq!(t.hint().await.as_deref(), Some("4"));
    assert_eq!(t.cursor().await, "r4");
}

#[tokio::test]
async fn a_hint_far_behind_gives_way_to_the_listing() {
    let t = Table::new();
    for i in 0..20 {
        t.publish(&format!("r{i:02}")).await;
    }
    t.set_hint("1").await;
    t.counts();
    assert_eq!(t.cursor().await, "r19");
    assert_eq!(t.counts(), (1, 1), "one listing, then the hint is repaired");
    assert_eq!(t.hint().await.as_deref(), Some("20"));
    // Fifteen behind is still followed forward (sixteen probes find the
    // head and the version after it missing).
    t.set_hint("5").await;
    t.counts();
    assert_eq!(t.cursor().await, "r19");
    assert_eq!(t.counts(), (0, 1));
}

#[tokio::test]
async fn an_already_applied_commit_repairs_the_hint() {
    let t = Table::new();
    let m = t.publish("r1").await;
    t.publish("r2").await;
    t.set_hint("1").await;
    assert_eq!(
        t.sink.commit(&m).await.unwrap(),
        CommitOutcome::AlreadyApplied
    );
    assert_eq!(t.hint().await.as_deref(), Some("2"));
    // A retried commit task asks for the status first and stops there.
    t.set_hint("1").await;
    assert_eq!(
        t.sink.status(&m.commit_id).await.unwrap(),
        CommitStatus::Applied
    );
    assert_eq!(t.hint().await.as_deref(), Some("2"));
}

#[tokio::test]
async fn a_broken_or_missing_hint_falls_back_to_the_listing() {
    let t = Table::new();
    for run in ["r1", "r2", "r3"] {
        t.publish(run).await;
    }
    for broken in ["x", "", "03", "-1", "9"] {
        t.set_hint(broken).await;
        t.counts();
        assert_eq!(t.cursor().await, "r3", "hint {broken:?}");
        let (lists, puts) = t.counts();
        assert!(lists >= 1, "hint {broken:?} must not be trusted");
        assert_eq!(puts, 1, "hint {broken:?} is replaced");
        assert_eq!(t.hint().await.as_deref(), Some("3"));
    }
    // A hinted version the sweep removed is not a lower bound either.
    t.set_hint("1").await;
    t.store
        .inner
        .delete(&Path::from("lake/orders/metadata/v1.metadata.json"))
        .await
        .unwrap();
    t.counts();
    assert_eq!(t.cursor().await, "r3");
    assert!(t.counts().0 >= 1);
    t.store.inner.delete(&Path::from(HINT)).await.unwrap();
    assert_eq!(t.cursor().await, "r3");
    assert_eq!(t.hint().await.as_deref(), Some("3"));
}
