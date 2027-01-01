//! The plan task of an incremental stream and the cursor copy (ADR 0127
//! item 8, ADR 0128 item 3): the plan reads the cursor from the sink,
//! repairs Dexaflow's copy when the two differ, and plans the next window
//! from the sink's value; the commit task writes the copy after the publish.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::unused_async_trait_impl,
    reason = "tests; the copy is in memory, yet implements the async contract"
)]

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use arrow_array::{Array, Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use dexaflow_engine_commit::{
    AssumeLive, CursorCopy, DataTask, FileCursorCopy, PlanTask, PlannedGeneration, run_commit_task,
    run_commit_task_with_copy, run_data_task, run_plan_task,
};
use dexaflow_engine_core::{
    Attempt, CommitOutcome, Cursor, Error, Estimate, Expected, Generation, LoadMode, NoObserver,
    Sink, SinkHead, SourceCost, SourcePlan, StreamRef, ViewKind,
};
use dexaflow_sink_parquet::{ParquetSink, WriterOptions};
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use serde::{Deserialize, Serialize};

/// A source of rows whose id is the cursor: the plan reads every id above
/// the previous bound.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct IdPlan {
    ids: Vec<i64>,
}

impl SourcePlan for IdPlan {
    type Split = i64;

    fn view(&self) -> ViewKind {
        ViewKind::BoundedWindow
    }

    fn splits(&self) -> &[i64] {
        &self.ids
    }

    fn max_data_tasks(&self) -> usize {
        1
    }

    fn connections(&self) -> usize {
        1
    }

    fn estimate(&self) -> Estimate {
        Estimate::default()
    }

    fn planning_cost(&self) -> SourceCost {
        SourceCost::default()
    }

    fn bound(&self) -> Option<Cursor> {
        self.ids.iter().max().map(|m| Cursor(m.to_string()))
    }
}

fn plan_ids(table: &[i64], from: Option<&Cursor>) -> IdPlan {
    let low = from.map_or(i64::MIN, |c| c.0.parse().unwrap());
    IdPlan {
        ids: table.iter().copied().filter(|i| *i > low).collect(),
    }
}

/// A copy kept in memory, recording every write.
#[derive(Default)]
struct MemoryCopy {
    value: Mutex<BTreeMap<String, Option<SinkHead>>>,
}

impl CursorCopy for MemoryCopy {
    async fn read(&self, stream: &StreamRef) -> Result<Option<SinkHead>, Error> {
        Ok(self
            .value
            .lock()
            .unwrap()
            .get(&key(stream))
            .cloned()
            .flatten())
    }

    async fn write(&self, stream: &StreamRef, head: Option<&SinkHead>) -> Result<(), Error> {
        self.value
            .lock()
            .unwrap()
            .insert(key(stream), head.cloned());
        Ok(())
    }
}

fn key(s: &StreamRef) -> String {
    format!("{}/{}/{}", s.tenant(), s.dag(), s.stream())
}

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]))
}

fn stream() -> StreamRef {
    StreamRef::new("t", "d", "orders").unwrap()
}

fn generation(run: &str) -> Generation {
    Generation {
        run_id: run.into(),
        plan_try: 1,
        plan_epoch: 1,
    }
}

fn plan_task(run: &str, mode: LoadMode, incremental: bool) -> PlanTask {
    PlanTask {
        stream: stream(),
        generation: generation(run),
        mode,
        cursor_column: incremental.then(|| "at".to_owned()),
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

/// Plans, reads the planned ids into one data task and commits, as the
/// three tasks of one run do. Returns the plan.
async fn run_once<C: CursorCopy>(
    sink: &ParquetSink,
    copy: &C,
    table: &[i64],
    run: &str,
) -> PlannedGeneration<IdPlan> {
    let planned = plan(sink, copy, table, run).await;
    if planned.publish {
        let marker = stage(sink, &planned).await;
        let report = run_commit_task_with_copy(
            sink,
            planned.commit_plan(),
            &[marker],
            &AssumeLive,
            copy,
            &NoObserver,
        )
        .await
        .unwrap();
        assert_eq!(report.outcome, CommitOutcome::Applied);
        assert!(report.copied);
    }
    planned
}

async fn plan<C: CursorCopy>(
    sink: &ParquetSink,
    copy: &C,
    table: &[i64],
    run: &str,
) -> PlannedGeneration<IdPlan> {
    let table = table.to_vec();
    run_plan_task(
        sink,
        copy,
        &plan_task(run, LoadMode::Append, true),
        |from| async move { Ok(plan_ids(&table, from.as_ref())) },
    )
    .await
    .unwrap()
}

async fn stage(sink: &ParquetSink, planned: &PlannedGeneration<IdPlan>) -> String {
    let batch = RecordBatch::try_new(
        schema(),
        vec![Arc::new(Int64Array::from(planned.plan.ids.clone()))],
    )
    .unwrap();
    run_data_task(
        sink,
        &DataTask {
            stream: stream(),
            generation: planned.generation.clone(),
            attempt: Attempt::new("orders.data", 1, 1).unwrap(),
            schema: schema(),
        },
        futures::stream::iter([Ok(batch)]),
        futures::future::pending(),
        &NoObserver,
    )
    .await
    .unwrap()
}

async fn visible_ids(store: &Arc<dyn ObjectStore>, sink: &ParquetSink) -> Vec<i64> {
    let mut ids = Vec::new();
    for f in sink.visible_files().await.unwrap() {
        let bytes = store
            .get(&sink.location(&f.path).unwrap())
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        for b in ParquetRecordBatchReaderBuilder::try_new(bytes)
            .unwrap()
            .build()
            .unwrap()
        {
            let b = b.unwrap();
            let col = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            ids.extend(col.values().iter().copied());
            assert_eq!(col.null_count(), 0);
        }
    }
    ids.sort_unstable();
    ids
}

#[tokio::test]
async fn the_second_run_loads_only_the_rows_past_the_first_bound() {
    let (store, sink) = fixture();
    let copy = MemoryCopy::default();

    let first = run_once(&sink, &copy, &[1, 2, 3], "r1").await;
    assert_eq!(first.from, None);
    assert_eq!(first.expected(), Expected::Cursor(None));
    assert_eq!(first.cursor_to, Some(Cursor("3".into())));
    assert!(
        !first.repaired_copy,
        "nothing published, nothing copied yet"
    );

    let second = run_once(&sink, &copy, &[1, 2, 3, 4, 5], "r2").await;
    assert_eq!(second.from, Some(Cursor("3".into())));
    assert_eq!(second.plan.ids, [4, 5]);
    assert_eq!(
        second.expected(),
        Expected::Cursor(Some(Cursor("3".into())))
    );
    assert!(!second.repaired_copy);
    assert_eq!(visible_ids(&store, &sink).await, [1, 2, 3, 4, 5]);

    // The copy follows the sink.
    let head = sink.read_cursor().await.unwrap();
    assert_eq!(copy.read(&stream()).await.unwrap(), head);
    assert_eq!(head.unwrap().cursor, Some(Cursor("5".into())));
}

#[tokio::test]
async fn a_run_with_nothing_new_publishes_nothing_and_keeps_the_cursor() {
    let (store, sink) = fixture();
    let copy = MemoryCopy::default();
    run_once(&sink, &copy, &[1, 2], "r1").await;
    let head = sink.read_cursor().await.unwrap();
    let idle = run_once(&sink, &copy, &[1, 2], "r2").await;
    assert!(!idle.publish);
    assert_eq!(idle.plan.ids, Vec::<i64>::new());
    assert_eq!(idle.cursor_to, idle.from);
    assert_eq!(sink.read_cursor().await.unwrap(), head);
    assert_eq!(visible_ids(&store, &sink).await, [1, 2]);
}

/// A bound equal to the previous one (the source saw nothing newer) is
/// nothing to publish either.
#[tokio::test]
async fn a_bound_equal_to_the_previous_one_publishes_nothing() {
    let (_, sink) = fixture();
    let copy = MemoryCopy::default();
    run_once(&sink, &copy, &[1, 2], "r1").await;
    let planned = run_plan_task(
        &sink,
        &copy,
        &plan_task("r2", LoadMode::Append, true),
        |_| async { Ok(IdPlan { ids: vec![2] }) },
    )
    .await
    .unwrap();
    assert!(!planned.publish);
}

/// ADR 0127 item 8: a commit task killed between the publish and the copy
/// leaves the copy behind; the next plan reads the sink, repairs the copy,
/// and plans from the sink's value, so no window repeats or is skipped.
#[tokio::test]
async fn a_crash_between_publish_and_copy_is_repaired_by_the_next_plan() {
    let (store, sink) = fixture();
    let copy = MemoryCopy::default();
    run_once(&sink, &copy, &[1, 2, 3], "r1").await;

    // Run 2 publishes, and its commit task dies before the copy: the plain
    // commit driver never writes it.
    let planned = plan(&sink, &copy, &[1, 2, 3, 4], "r2").await;
    let marker = stage(&sink, &planned).await;
    run_commit_task(
        &sink,
        planned.commit_plan(),
        &[marker],
        &AssumeLive,
        &NoObserver,
    )
    .await
    .unwrap();
    let stale = copy.read(&stream()).await.unwrap().unwrap();
    assert_eq!(stale.cursor, Some(Cursor("3".into())));

    let third = run_once(&sink, &copy, &[1, 2, 3, 4, 5], "r3").await;
    assert!(third.repaired_copy);
    assert_eq!(
        third.from,
        Some(Cursor("4".into())),
        "planned from the sink"
    );
    assert_eq!(third.plan.ids, [5]);
    assert_eq!(visible_ids(&store, &sink).await, [1, 2, 3, 4, 5]);
    assert_eq!(
        copy.read(&stream()).await.unwrap().unwrap().cursor,
        Some(Cursor("5".into()))
    );
}

/// A copy ahead of the sink (written by hand, or by a bug) never moves the
/// window: the sink is the truth.
#[tokio::test]
async fn a_copy_that_disagrees_with_the_sink_is_overwritten_not_followed() {
    let (_, sink) = fixture();
    let copy = MemoryCopy::default();
    run_once(&sink, &copy, &[1, 2], "r1").await;
    let mut wrong = sink.read_cursor().await.unwrap().unwrap();
    wrong.cursor = Some(Cursor("99".into()));
    copy.write(&stream(), Some(&wrong)).await.unwrap();

    let planned = plan(&sink, &copy, &[1, 2, 3], "r2").await;
    assert!(planned.repaired_copy);
    assert_eq!(planned.from, Some(Cursor("2".into())));
    assert_eq!(planned.plan.ids, [3]);
    assert_eq!(
        copy.read(&stream()).await.unwrap(),
        sink.read_cursor().await.unwrap()
    );
}

/// A commit task retried after a later generation published copies the
/// sink's head, never its own older cursor.
#[tokio::test]
async fn a_late_commit_retry_never_moves_the_copy_backward() {
    let (_, sink) = fixture();
    let copy = MemoryCopy::default();
    let first = plan(&sink, &copy, &[1, 2], "r1").await;
    let marker = stage(&sink, &first).await;
    run_commit_task_with_copy(
        &sink,
        first.commit_plan(),
        std::slice::from_ref(&marker),
        &AssumeLive,
        &copy,
        &NoObserver,
    )
    .await
    .unwrap();
    run_once(&sink, &copy, &[1, 2, 3], "r2").await;

    let report = run_commit_task_with_copy(
        &sink,
        first.commit_plan(),
        &[marker],
        &AssumeLive,
        &copy,
        &NoObserver,
    )
    .await
    .unwrap();
    assert_eq!(report.outcome, CommitOutcome::AlreadyApplied);
    assert_eq!(
        copy.read(&stream()).await.unwrap().unwrap().cursor,
        Some(Cursor("3".into()))
    );
}

#[tokio::test]
async fn a_full_refresh_plans_against_the_last_commit_and_stores_no_cursor() {
    let (_, sink) = fixture();
    let copy = MemoryCopy::default();
    run_once(&sink, &copy, &[1], "r1").await;
    let head = sink.read_cursor().await.unwrap().unwrap();
    let planned = run_plan_task(
        &sink,
        &copy,
        &plan_task("r2", LoadMode::Replace, false),
        |from| async move {
            assert_eq!(from, None, "a full refresh reads from the start");
            Ok(IdPlan { ids: vec![] })
        },
    )
    .await
    .unwrap();
    assert!(planned.publish, "an empty full refresh still replaces");
    assert_eq!(planned.expected(), Expected::Replaces(Some(head.commit_id)));
    assert_eq!(planned.cursor_to, None);
}

#[tokio::test]
async fn an_incremental_replace_is_refused() {
    let (_, sink) = fixture();
    let err = run_plan_task(
        &sink,
        &MemoryCopy::default(),
        &plan_task("r1", LoadMode::Replace, true),
        |_| async { Ok(IdPlan { ids: vec![] }) },
    )
    .await
    .err();
    assert!(matches!(err, Some(Error::Invalid(_))), "{err:?}");
}

/// Merge needs a key, a key needs merge, and only a sink that changes the
/// table and its head in one transaction merges (ADR 0127 amendment of
/// 2026-12-31): the Parquet sink is idempotent, so it refuses a merge at
/// plan time, before any row is read.
#[tokio::test]
async fn a_merge_is_planned_only_with_a_key_on_a_transactional_sink() {
    let (_, sink) = fixture();
    let cases = [
        (LoadMode::Merge, vec![], "needs unique_key"),
        (LoadMode::Merge, vec!["id".to_owned()], "cannot merge"),
        (
            LoadMode::Append,
            vec!["id".to_owned()],
            "unique_key is for mode merge",
        ),
        (
            LoadMode::Replace,
            vec!["id".to_owned()],
            "this stream's mode is replace",
        ),
    ];
    for (mode, key, want) in cases {
        let mut task = plan_task("r1", mode, mode != LoadMode::Replace);
        task.unique_key = key.clone();
        let mut read = false;
        let err = run_plan_task(&sink, &MemoryCopy::default(), &task, |_| {
            read = true;
            async { Ok(IdPlan { ids: vec![] }) }
        })
        .await
        .err();
        assert!(
            matches!(&err, Some(Error::Invalid(m)) if m.contains(want)),
            "{mode:?} {key:?}: {err:?}"
        );
        assert!(!read, "{mode:?} {key:?}: the source was planned");
    }
}

#[tokio::test]
async fn the_plan_round_trips_as_the_plan_task_return_value() {
    let (_, sink) = fixture();
    let planned = plan(&sink, &MemoryCopy::default(), &[7], "r1").await;
    let json = serde_json::to_string(&planned).unwrap();
    let back: PlannedGeneration<IdPlan> = serde_json::from_str(&json).unwrap();
    assert_eq!(back, planned);
}

#[tokio::test]
async fn a_file_copy_survives_a_new_process_and_starts_empty() {
    let dir = tempfile::tempdir().unwrap();
    let copy = FileCursorCopy::new(dir.path());
    assert_eq!(copy.read(&stream()).await.unwrap(), None);
    let (_, sink) = fixture();
    run_once(&sink, &copy, &[1, 2], "r1").await;
    let again = FileCursorCopy::new(dir.path());
    assert_eq!(
        again.read(&stream()).await.unwrap(),
        sink.read_cursor().await.unwrap()
    );
    // Other streams are apart.
    let other = StreamRef::new("t", "d", "items").unwrap();
    assert_eq!(again.read(&other).await.unwrap(), None);
    // Writing "nothing published" clears it.
    again.write(&stream(), None).await.unwrap();
    assert_eq!(again.read(&stream()).await.unwrap(), None);
}

/// A copy that cannot be read or written never stops a plan: the sink is
/// the truth, and the next plan tries the copy again.
#[tokio::test]
async fn a_broken_copy_never_stops_the_plan() {
    struct Broken;
    impl CursorCopy for Broken {
        async fn read(&self, _: &StreamRef) -> Result<Option<SinkHead>, Error> {
            Err(Error::store("unreadable"))
        }
        async fn write(&self, _: &StreamRef, _: Option<&SinkHead>) -> Result<(), Error> {
            Err(Error::store("read only"))
        }
    }
    let (_, sink) = fixture();
    run_once(&sink, &MemoryCopy::default(), &[1], "r1").await;
    let planned = plan(&sink, &Broken, &[1, 2], "r2").await;
    assert!(!planned.repaired_copy);
    assert_eq!(planned.from, Some(Cursor("1".into())));
    assert_eq!(planned.plan.ids, [2]);
    // A copy that cannot be read but can be written is repaired.
    let dir = tempfile::tempdir().unwrap();
    let file = FileCursorCopy::new(dir.path());
    std::fs::create_dir_all(dir.path().join("t/d")).unwrap();
    std::fs::write(dir.path().join("t/d/orders.json"), b"not json").unwrap();
    let planned = plan(&sink, &file, &[1, 2], "r3").await;
    assert!(planned.repaired_copy);
    assert_eq!(
        file.read(&stream()).await.unwrap(),
        sink.read_cursor().await.unwrap()
    );
}

/// A copy whose first write lets a later generation publish before the
/// commit task reads the head again, as a slow copy store would.
struct RacedCopy<'a> {
    sink: &'a ParquetSink,
    inner: MemoryCopy,
    raced: Mutex<bool>,
}

impl CursorCopy for RacedCopy<'_> {
    async fn read(&self, stream: &StreamRef) -> Result<Option<SinkHead>, Error> {
        self.inner.read(stream).await
    }

    async fn write(&self, stream: &StreamRef, head: Option<&SinkHead>) -> Result<(), Error> {
        let first = !std::mem::replace(&mut *self.raced.lock().unwrap(), true);
        if first {
            run_once(self.sink, &self.inner, &[1, 2, 3], "r2").await;
        }
        self.inner.write(stream, head).await
    }
}

/// The commit task reads the head again after writing the copy, so a
/// generation that published meanwhile is what the copy ends with.
#[tokio::test]
async fn a_head_that_moves_while_the_copy_is_written_is_copied_again() {
    let (_, sink) = fixture();
    let copy = RacedCopy {
        sink: &sink,
        inner: MemoryCopy::default(),
        raced: Mutex::new(false),
    };
    let first = plan(&sink, &copy.inner, &[1, 2], "r1").await;
    let marker = stage(&sink, &first).await;
    let report = run_commit_task_with_copy(
        &sink,
        first.commit_plan(),
        &[marker],
        &AssumeLive,
        &copy,
        &NoObserver,
    )
    .await
    .unwrap();
    assert_eq!(report.outcome, CommitOutcome::Applied);
    assert!(report.copied);
    assert_eq!(
        copy.read(&stream()).await.unwrap(),
        sink.read_cursor().await.unwrap()
    );
    assert_eq!(
        copy.read(&stream()).await.unwrap().unwrap().cursor,
        Some(Cursor("3".into()))
    );
}

/// Plans `task` and expects the plan to be refused before the source plans:
/// a cursor means something only to the stream, mode and cursor column that
/// stored it.
async fn refused(sink: &ParquetSink, task: &PlanTask, names: &str) {
    let before = sink.read_cursor().await.unwrap();
    let err = run_plan_task(sink, &MemoryCopy::default(), task, |_| async {
        panic!("the source planned from another stream's head");
        #[allow(unreachable_code)]
        Ok(IdPlan { ids: vec![] })
    })
    .await
    .unwrap_err();
    assert!(
        matches!(&err, Error::Invalid(m) if m.contains(names) && m.contains("new sink path")),
        "{err}"
    );
    assert_eq!(sink.read_cursor().await.unwrap(), before, "the head moved");
}

/// The head records who published it, and the next plan of the same
/// stream takes it.
#[tokio::test]
async fn the_head_records_the_stream_mode_and_cursor_column() {
    let (_, sink) = fixture();
    let copy = MemoryCopy::default();
    run_once(&sink, &copy, &[1, 2], "r1").await;
    let head = sink.read_cursor().await.unwrap().unwrap();
    assert_eq!(
        head.identity,
        Some(plan_task("r1", LoadMode::Append, true).identity())
    );
    let next = run_once(&sink, &copy, &[1, 2, 3], "r2").await;
    assert_eq!(next.from, Some(Cursor("2".into())));
}

/// A stream switched from replace to append on the same sink would read
/// from no cursor and append every row again: refused.
#[tokio::test]
async fn a_stream_switched_from_replace_to_append_is_refused() {
    let (_, sink) = fixture();
    let copy = MemoryCopy::default();
    let full = run_plan_task(
        &sink,
        &copy,
        &plan_task("r1", LoadMode::Replace, false),
        |_| async { Ok(IdPlan { ids: vec![1, 2, 3] }) },
    )
    .await
    .unwrap();
    let marker = stage(&sink, &full).await;
    run_commit_task(
        &sink,
        full.commit_plan(),
        &[marker],
        &AssumeLive,
        &NoObserver,
    )
    .await
    .unwrap();
    refused(
        &sink,
        &plan_task("r2", LoadMode::Append, true),
        "mode replace, no cursor",
    )
    .await;
}

/// A new cursor column would plan from the old column's bound and never
/// load the new rows: refused.
#[tokio::test]
async fn a_new_cursor_column_is_refused() {
    let (_, sink) = fixture();
    run_once(&sink, &MemoryCopy::default(), &[1, 2], "r1").await;
    let mut task = plan_task("r2", LoadMode::Append, true);
    task.cursor_column = Some("n".into());
    refused(&sink, &task, "cursor column at").await;
}

/// A second stream on the same sink would inherit the first's cursor and
/// load nothing: refused, and so is its full refresh, which would replace
/// the first stream's rows.
#[tokio::test]
async fn another_stream_on_the_same_sink_is_refused() {
    let (_, sink) = fixture();
    run_once(&sink, &MemoryCopy::default(), &[1, 2], "r1").await;
    let mut task = plan_task("r1", LoadMode::Append, true);
    task.stream = StreamRef::new("t", "lake_load_copy", "orders").unwrap();
    refused(&sink, &task, "DAG d").await;
    task.mode = LoadMode::Replace;
    task.cursor_column = None;
    refused(&sink, &task, "DAG d").await;
}

/// A full refresh of the same stream replaces everything and reads no
/// cursor, so it may follow an append; the head then records it.
#[tokio::test]
async fn a_full_refresh_of_the_same_stream_follows_any_mode() {
    let (_, sink) = fixture();
    run_once(&sink, &MemoryCopy::default(), &[1, 2], "r1").await;
    let task = plan_task("r2", LoadMode::Replace, false);
    let full = run_plan_task(&sink, &MemoryCopy::default(), &task, |from| async move {
        assert_eq!(from, None);
        Ok(IdPlan { ids: vec![7] })
    })
    .await
    .unwrap();
    let marker = stage(&sink, &full).await;
    run_commit_task(
        &sink,
        full.commit_plan(),
        &[marker],
        &AssumeLive,
        &NoObserver,
    )
    .await
    .unwrap();
    let head = sink.read_cursor().await.unwrap().unwrap();
    assert_eq!(head.identity, Some(task.identity()));
    assert_eq!(head.cursor, None);
}
