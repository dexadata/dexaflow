//! The data and commit task drivers on their failure paths: stop, source
//! errors, a superseded attempt, and markers that vanished under a racing
//! commit.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "tests"
)]

use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use dexaflow_engine_commit::{AssumeLive, DataTask, Liveness, run_commit_task, run_data_task};
use dexaflow_engine_core::{
    Attempt, CommitId, CommitOutcome, CommitPlan, CommitStatus, Cursor, Error, Expected,
    Generation, LoadMode, NoObserver, Sink, StagedWriter, Step, StepObserver, StreamRef,
};
use dexaflow_sink_parquet::{ParquetSink, WriterOptions};
use futures::TryStreamExt;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use tokio::sync::Notify;

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]))
}

fn batch(r: std::ops::Range<i64>) -> RecordBatch {
    RecordBatch::try_new(schema(), vec![Arc::new(Int64Array::from_iter_values(r))]).unwrap()
}

fn stream() -> StreamRef {
    StreamRef::new("t", "d", "s").unwrap()
}

fn generation() -> Generation {
    Generation {
        run_id: "r".into(),
        plan_try: 1,
        plan_epoch: 1,
    }
}

fn task(name: &str, t: u32) -> DataTask {
    DataTask {
        stream: stream(),
        generation: generation(),
        attempt: Attempt::new(name, t, 1).unwrap(),
        schema: schema(),
    }
}

fn plan() -> CommitPlan {
    CommitPlan {
        stream: stream(),
        generation: generation(),
        mode: LoadMode::Append,
        expected: Expected::Cursor(None),
        cursor_to: Some(Cursor("9".into())),
        cursor_column: None,
        capture: dexaflow_engine_core::Capture::Cursor,
        unique_key: Vec::new(),
    }
}

fn fixture() -> (Arc<dyn ObjectStore>, ParquetSink) {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let sink = ParquetSink::new(
        Arc::clone(&store),
        Path::from("root"),
        "mem://root",
        WriterOptions::default(),
    );
    (store, sink)
}

async fn objects(store: &Arc<dyn ObjectStore>) -> Vec<String> {
    store
        .list(Some(&Path::from("root/data")))
        .map_ok(|m| m.location.to_string())
        .try_collect()
        .await
        .unwrap()
}

#[derive(Default)]
struct Record(Mutex<Vec<String>>);

impl StepObserver for Record {
    fn reached(&self, step: Step) {
        self.0.lock().unwrap().push(step.to_string());
    }
}

async fn finished(sink: &ParquetSink, name: &str, t: u32, rows: std::ops::Range<i64>) -> String {
    let src = futures::stream::iter([Ok(batch(rows))]);
    run_data_task(
        sink,
        &task(name, t),
        src,
        futures::future::pending(),
        &NoObserver,
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn a_data_task_reports_its_steps_in_order() {
    let (_, sink) = fixture();
    let rec = Record::default();
    let src = futures::stream::iter([Ok(batch(0..3)), Ok(batch(3..6))]);
    run_data_task(&sink, &task("a", 1), src, futures::future::pending(), &rec)
        .await
        .unwrap();
    // The sink reports its own steps to its observer, not this one.
    assert_eq!(*rec.0.lock().unwrap(), ["data_started"]);
    let rec = Arc::new(Record::default());
    let observed = ParquetSink::new(
        Arc::new(InMemory::new()),
        Path::from("root"),
        "mem://root",
        WriterOptions {
            target_file_bytes: 1,
            ..WriterOptions::default()
        },
    )
    .with_observer(rec.clone());
    let src = futures::stream::iter([Ok(batch(0..3)), Ok(batch(3..6))]);
    run_data_task(
        &observed,
        &task("a", 1),
        src,
        futures::future::pending(),
        rec.as_ref(),
    )
    .await
    .unwrap();
    assert_eq!(
        *rec.0.lock().unwrap(),
        [
            "data_started",
            "batch_written:0",
            "file_finished:0",
            "batch_written:1",
            "file_finished:1",
            "marker_written"
        ]
    );
}

#[tokio::test]
async fn a_stopped_data_task_writes_no_marker_and_leaves_no_file() {
    let (store, sink) = fixture();
    let src = futures::stream::iter([Ok(batch(0..3))]).chain(futures::stream::pending());
    let r = run_data_task(&sink, &task("a", 1), src, async {}, &NoObserver).await;
    assert!(matches!(r, Err(Error::Stopped)), "{r:?}");
    assert_eq!(objects(&store).await.len(), 0);
}

#[tokio::test]
async fn a_stop_ends_a_data_task_whose_sink_does_not_open() {
    let (_, inner) = fixture();
    let sink = RacedSink {
        inner,
        rival: Mutex::new(None),
        open_hangs: true,
        write_waits: None,
    };
    let src = futures::stream::iter([Ok(batch(0..3))]);
    let stop = tokio::time::sleep(Duration::from_millis(10));
    let t = task("a", 1);
    let run = run_data_task(&sink, &t, src, stop, &NoObserver);
    let r = tokio::time::timeout(Duration::from_secs(5), run).await;
    assert!(matches!(r, Ok(Err(Error::Stopped))), "{r:?}");
}

/// The stop cancels the source's queries, so it must run while a write
/// stalls. Here the write ends only after the stop did its work.
#[tokio::test]
async fn a_stop_does_its_work_while_a_write_stalls() {
    let (store, inner) = fixture();
    let cancelled = Arc::new(Notify::new());
    let sink = RacedSink {
        inner,
        rival: Mutex::new(None),
        open_hangs: false,
        write_waits: Some(Arc::clone(&cancelled)),
    };
    let src = futures::stream::iter([Ok(batch(0..3)), Ok(batch(3..6))]);
    let stop = async {
        tokio::time::sleep(Duration::from_millis(10)).await;
        cancelled.notify_one();
    };
    let t = task("a", 1);
    let run = run_data_task(&sink, &t, src, stop, &NoObserver);
    let r = tokio::time::timeout(Duration::from_secs(5), run).await;
    assert!(matches!(r, Ok(Err(Error::Stopped))), "{r:?}");
    assert_eq!(objects(&store).await, Vec::<String>::new());
}

#[tokio::test]
async fn a_stop_after_some_batches_abandons_the_attempt() {
    let (store, sink) = fixture();
    let (tx, rx) = futures::channel::oneshot::channel::<()>();
    let src = futures::stream::iter([Ok(batch(0..3)), Ok(batch(3..6))]).chain(
        futures::stream::once(async move {
            let _ = tx.send(());
            futures::future::pending::<Result<RecordBatch, Error>>().await
        }),
    );
    let stop = async {
        let _ = rx.await;
    };
    let r = run_data_task(&sink, &task("a", 1), src, stop, &NoObserver).await;
    assert!(matches!(r, Err(Error::Stopped)), "{r:?}");
    assert_eq!(objects(&store).await.len(), 0);
}

use futures::StreamExt;

#[tokio::test]
async fn a_source_error_aborts_the_attempt_and_is_returned() {
    let (store, sink) = fixture();
    let src = futures::stream::iter([Ok(batch(0..3)), Err(Error::store("source went away"))]);
    let r = run_data_task(
        &sink,
        &task("a", 1),
        src,
        futures::future::pending(),
        &NoObserver,
    )
    .await;
    assert!(matches!(r, Err(Error::Store(e)) if e.to_string().contains("went away")));
    assert_eq!(objects(&store).await.len(), 0);
}

#[tokio::test]
async fn a_sink_error_aborts_the_attempt_and_is_returned() {
    let (store, sink) = fixture();
    let other = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)]));
    let bad = RecordBatch::try_new(other, vec![Arc::new(Int64Array::from(vec![1]))]).unwrap();
    let src = futures::stream::iter([Ok(batch(0..3)), Ok(bad)]);
    let r = run_data_task(
        &sink,
        &task("a", 1),
        src,
        futures::future::pending(),
        &NoObserver,
    )
    .await;
    assert!(matches!(r, Err(Error::SchemaMismatch(_))), "{r:?}");
    assert_eq!(objects(&store).await.len(), 0);
}

struct Superseded;

impl Liveness for Superseded {
    fn confirm(&self) -> impl std::future::Future<Output = Result<bool, Error>> + Send {
        std::future::ready(Ok(false))
    }
}

struct Unreachable;

impl Liveness for Unreachable {
    fn confirm(&self) -> impl std::future::Future<Output = Result<bool, Error>> + Send {
        std::future::ready(Err(Error::store("control plane down")))
    }
}

#[tokio::test]
async fn a_superseded_commit_attempt_publishes_nothing() {
    let (_, sink) = fixture();
    let m = finished(&sink, "a", 1, 0..3).await;
    let r = run_commit_task(
        &sink,
        plan(),
        std::slice::from_ref(&m),
        &Superseded,
        &NoObserver,
    )
    .await;
    assert!(matches!(r, Err(Error::NotLive)), "{r:?}");
    let r = run_commit_task(
        &sink,
        plan(),
        std::slice::from_ref(&m),
        &Unreachable,
        &NoObserver,
    )
    .await;
    assert!(matches!(r, Err(Error::Store(_))), "{r:?}");
    let id = CommitId::of(&stream(), &generation());
    assert_eq!(sink.status(&id).await.unwrap(), CommitStatus::Absent);
    assert_eq!(sink.visible_files().await.unwrap().len(), 0);
    // The live attempt then publishes.
    let rep = run_commit_task(&sink, plan(), &[m], &AssumeLive, &NoObserver)
        .await
        .unwrap();
    assert_eq!(rep.outcome, CommitOutcome::Applied);
    assert_eq!(rep.commit_id, id);
    assert_eq!(rep.cleaned, 1, "the marker");
}

#[tokio::test]
async fn a_commit_reports_its_steps_in_order() {
    let rec = Arc::new(Record::default());
    let sink = ParquetSink::new(
        Arc::new(InMemory::new()),
        Path::from("root"),
        "mem://root",
        WriterOptions::default(),
    )
    .with_observer(rec.clone());
    let m = finished(&sink, "a", 1, 0..3).await;
    rec.0.lock().unwrap().clear();
    run_commit_task(
        &sink,
        plan(),
        std::slice::from_ref(&m),
        &AssumeLive,
        rec.as_ref(),
    )
    .await
    .unwrap();
    assert_eq!(
        *rec.0.lock().unwrap(),
        [
            "commit_started",
            "markers_read",
            "manifest_written",
            "snapshot_written",
            "published",
            "cleaned_up"
        ]
    );
    rec.0.lock().unwrap().clear();
    let again = run_commit_task(&sink, plan(), &[m], &AssumeLive, rec.as_ref())
        .await
        .unwrap();
    assert_eq!(again.outcome, CommitOutcome::AlreadyApplied);
    assert_eq!(again.cleaned, 0);
    assert_eq!(*rec.0.lock().unwrap(), ["commit_started", "cleaned_up"]);
}

/// A sink that publishes the generation the moment the commit task reads
/// its first marker, as a commit attempt racing on another pod would.
struct RacedSink {
    inner: ParquetSink,
    rival: Mutex<Option<dexaflow_engine_core::Manifest>>,
    open_hangs: bool,
    /// What a write waits for, when it waits.
    write_waits: Option<Arc<Notify>>,
}

/// A writer whose first write waits for the sink's `write_waits`.
struct WaitingWriter(<ParquetSink as Sink>::Writer, Option<Arc<Notify>>);

impl StagedWriter for WaitingWriter {
    async fn write(&mut self, batch: &RecordBatch) -> Result<(), Error> {
        if let Some(n) = self.1.take() {
            n.notified().await;
        }
        self.0.write(batch).await
    }
    async fn prepare(self) -> Result<String, Error> {
        self.0.prepare().await
    }
    async fn abort(self) {
        self.0.abort().await;
    }
}

impl Sink for RacedSink {
    type Writer = WaitingWriter;
    fn class(&self, mode: LoadMode) -> dexaflow_engine_core::SinkClass {
        self.inner.class(mode)
    }
    fn check_writable(&self, schema: &arrow_schema::Schema) -> Result<(), Error> {
        self.inner.check_writable(schema)
    }
    async fn check_publish(&self, g: &Generation) -> Result<(), Error> {
        self.inner.check_publish(g).await
    }
    async fn open(
        &self,
        s: &StreamRef,
        g: &Generation,
        a: &Attempt,
        sc: SchemaRef,
    ) -> Result<Self::Writer, Error> {
        if self.open_hangs {
            std::future::pending::<()>().await;
        }
        let w = self.inner.open(s, g, a, sc).await?;
        Ok(WaitingWriter(w, self.write_waits.clone()))
    }
    async fn read_marker(&self, location: &str) -> Result<dexaflow_engine_core::DoneMarker, Error> {
        let rival = self.rival.lock().unwrap().take();
        if let Some(m) = rival {
            self.inner.commit(&m).await?;
            self.inner.cleanup(&m.generation, &m.commit_id).await?;
        }
        self.inner.read_marker(location).await
    }
    async fn read_cursor(&self) -> Result<Option<dexaflow_engine_core::SinkHead>, Error> {
        self.inner.read_cursor().await
    }
    async fn commit(&self, m: &dexaflow_engine_core::Manifest) -> Result<CommitOutcome, Error> {
        self.inner.commit(m).await
    }
    async fn status(&self, id: &CommitId) -> Result<CommitStatus, Error> {
        self.inner.status(id).await
    }
    async fn abort(&self, g: &Generation, a: &Attempt) -> Result<(), Error> {
        self.inner.abort(g, a).await
    }
    async fn published_columns(&self) -> Result<Option<Vec<String>>, Error> {
        self.inner.published_columns().await
    }
    async fn accepts(&self, schema: &arrow_schema::Schema) -> Result<(), Error> {
        self.inner.accepts(schema).await
    }
    async fn cleanup(&self, g: &Generation, id: &CommitId) -> Result<u64, Error> {
        self.inner.cleanup(g, id).await
    }
}

#[tokio::test]
async fn markers_deleted_by_a_racing_commit_count_as_applied() {
    let (_, inner) = fixture();
    let m = finished(&inner, "a", 1, 0..3).await;
    let marker = inner.read_marker(&m).await.unwrap();
    let manifest = dexaflow_engine_core::Manifest::build(plan(), vec![marker]).unwrap();
    let sink = RacedSink {
        inner,
        rival: Mutex::new(Some(manifest)),
        open_hangs: false,
        write_waits: None,
    };
    let rep = run_commit_task(&sink, plan(), &[m], &AssumeLive, &NoObserver)
        .await
        .unwrap();
    assert_eq!(rep.outcome, CommitOutcome::AlreadyApplied);
}

#[tokio::test]
async fn a_missing_marker_without_a_publish_fails_the_commit() {
    let (store, sink) = fixture();
    let m = finished(&sink, "a", 1, 0..3).await;
    store.delete(&sink.location(&m).unwrap()).await.unwrap();
    let r = run_commit_task(&sink, plan(), &[m], &AssumeLive, &NoObserver).await;
    assert!(matches!(r, Err(Error::Invalid(e)) if e.contains("does not exist")));
}

#[tokio::test]
async fn a_foreign_marker_fails_the_commit_before_any_write() {
    let (_, sink) = fixture();
    let mut other = task("a", 1);
    other.generation.plan_epoch = 2;
    let src = futures::stream::iter([Ok(batch(0..3))]);
    let m = run_data_task(&sink, &other, src, futures::future::pending(), &NoObserver)
        .await
        .unwrap();
    let r = run_commit_task(&sink, plan(), &[m], &AssumeLive, &NoObserver).await;
    assert!(matches!(r, Err(Error::Invalid(e)) if e.contains("another stream or generation")));
    assert!(sink.read_cursor().await.unwrap().is_none());
}
