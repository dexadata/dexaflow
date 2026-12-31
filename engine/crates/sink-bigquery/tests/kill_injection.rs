//! The kill injection suite of ADR 0127 item 13 for the BigQuery sink,
//! against the file warehouse of `common`. A commit task runs as a child
//! process (this binary, started again in child mode), freezes at the named
//! step and is killed with SIGKILL; the parent retries it with the next try
//! number, as the scheduler would, and checks that the target holds every
//! row exactly once and that the stored cursor never moved backward.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "tests"
)]

mod common;

use std::io::{BufRead, BufReader, Write};
use std::path::{Path as FsPath, PathBuf};
use std::process::{Command, Stdio};
use std::sync::Arc;

use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use common::FileWarehouse;
use dexaflow_engine_commit::{
    AssumeLive, CursorCopy, DataTask, FileCursorCopy, run_commit_task_with_copy, run_data_task,
};
use dexaflow_engine_core::{
    Attempt, Capture, CommitOutcome, CommitPlan, Cursor, Error, Expected, Generation, LoadMode,
    NoObserver, Op, PositionOrder, Step, StepObserver, StreamRef, TableHead,
    changelog_schema as change_schema,
};
use dexaflow_sink_bigquery::{BigQuerySink, TableId};
use dexaflow_sink_parquet::{ParquetStaging, WriterOptions};
use object_store::local::LocalFileSystem;
use object_store::path::Path;
use serde::{Deserialize, Serialize};

const SPEC_ENV: &str = "DEXAFLOW_BQ_KILL_SPEC";
const TAG: &str = "BQKILL";

const COMMIT_STEPS: [&str; 6] = [
    "commit_started",
    "markers_read",
    "snapshot_written",
    "published",
    "cleaned_up",
    "cursor_copied",
];

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Spec {
    root: PathBuf,
    kill_at: Option<String>,
    try_number: u32,
    generation: Generation,
    expected: Expected,
    cursor_to: String,
    markers: Vec<String>,
    #[serde(default)]
    capture: Capture,
    #[serde(default = "append")]
    mode: LoadMode,
    #[serde(default)]
    unique_key: Vec<String>,
}

fn append() -> LoadMode {
    LoadMode::Append
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
enum Outcome {
    Applied,
    AlreadyApplied,
    Conflict,
    Failed(String),
}

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]))
}

fn stream() -> StreamRef {
    StreamRef::new("t", "d", "orders").unwrap()
}

fn target() -> TableId {
    TableId::new("proj", "lake", "orders").unwrap()
}

fn generation(run: &str) -> Generation {
    Generation {
        run_id: run.into(),
        plan_try: 1,
        plan_epoch: 1,
    }
}

fn sink(
    root: &FsPath,
    try_number: u32,
    observer: Arc<dyn StepObserver>,
) -> BigQuerySink<FileWarehouse> {
    let bucket = root.join("bucket");
    std::fs::create_dir_all(&bucket).unwrap();
    let store = Arc::new(LocalFileSystem::new_with_prefix(&bucket).unwrap());
    let staging = ParquetStaging::new(
        store,
        Path::from("staging"),
        bucket.join("staging").to_str().unwrap(),
        WriterOptions::default(),
    );
    BigQuerySink::new(FileWarehouse::new(&root.join("bq")), staging, target())
        .unwrap()
        .with_commit_attempt(try_number, 1)
        .with_observer(observer)
}

async fn execute(spec: &Spec, observer: Arc<dyn StepObserver>) -> Outcome {
    let sink = sink(&spec.root, spec.try_number, Arc::clone(&observer));
    let plan = CommitPlan {
        stream: stream(),
        generation: spec.generation.clone(),
        mode: spec.mode,
        expected: spec.expected.clone(),
        capture: spec.capture,
        unique_key: spec.unique_key.clone(),
        cursor_column: Some("id".into()),
        cursor_to: Some(Cursor(spec.cursor_to.clone())),
    };
    let copy = FileCursorCopy::new(&spec.root.join("copy"));
    match run_commit_task_with_copy(
        &sink,
        plan,
        &spec.markers,
        &AssumeLive,
        &copy,
        observer.as_ref(),
    )
    .await
    {
        Ok(r) if r.outcome == CommitOutcome::Applied => Outcome::Applied,
        Ok(_) => Outcome::AlreadyApplied,
        Err(Error::Conflict) => Outcome::Conflict,
        Err(e) => Outcome::Failed(e.to_string()),
    }
}

struct Freeze(Option<String>);

impl StepObserver for Freeze {
    fn reached(&self, step: Step) {
        let name = step.to_string();
        let mut out = std::io::stdout().lock();
        let _ = writeln!(out, "{TAG} STEP {name}");
        if self.0.as_deref() == Some(name.as_str()) {
            let _ = writeln!(out, "{TAG} HALT {name}");
            let _ = out.flush();
            drop(out);
            loop {
                std::thread::park();
            }
        }
    }
}

#[test]
fn child_process() {
    let Ok(raw) = std::env::var(SPEC_ENV) else {
        return;
    };
    let spec: Spec = serde_json::from_str(&raw).unwrap();
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let outcome = rt.block_on(execute(&spec, Arc::new(Freeze(spec.kill_at.clone()))));
    let mut out = std::io::stdout().lock();
    writeln!(
        out,
        "{TAG} RESULT {}",
        serde_json::to_string(&outcome).unwrap()
    )
    .unwrap();
    out.flush().unwrap();
}

#[derive(Debug, PartialEq, Eq)]
enum End {
    Killed(String),
    Done(Outcome),
}

fn spawn(spec: &Spec) -> std::process::Child {
    Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "child_process",
            "--nocapture",
            "--test-threads=1",
        ])
        .env(SPEC_ENV, serde_json::to_string(spec).unwrap())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .unwrap()
}

fn end(mut child: std::process::Child) -> End {
    let lines = BufReader::new(child.stdout.take().unwrap()).lines();
    let prefix = format!("{TAG} ");
    for line in lines {
        let line = line.unwrap();
        let Some(rest) = line.strip_prefix(&prefix) else {
            continue;
        };
        if let Some(step) = rest.strip_prefix("HALT ") {
            child.kill().unwrap();
            assert!(!child.wait().unwrap().success());
            return End::Killed(step.to_owned());
        }
        if let Some(json) = rest.strip_prefix("RESULT ") {
            assert!(child.wait().unwrap().success());
            return End::Done(serde_json::from_str(json).unwrap());
        }
    }
    panic!("child ended with {} and no result", child.wait().unwrap());
}

fn run(spec: &Spec) -> End {
    end(spawn(spec))
}

async fn stage(root: &FsPath, g: &Generation, ids: impl IntoIterator<Item = i64>) -> String {
    let s = sink(root, 0, Arc::new(NoObserver));
    let batch =
        RecordBatch::try_new(schema(), vec![Arc::new(Int64Array::from_iter_values(ids))]).unwrap();
    run_data_task(
        &s,
        &DataTask {
            stream: stream(),
            generation: g.clone(),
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

fn block_on<F: std::future::Future>(f: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(f)
}

fn spec(root: &FsPath, g: &Generation, expected: Expected, to: &str, markers: Vec<String>) -> Spec {
    Spec {
        root: root.to_owned(),
        kill_at: None,
        try_number: 1,
        generation: g.clone(),
        expected,
        cursor_to: to.into(),
        markers,
        capture: Capture::Cursor,
        mode: LoadMode::Append,
        unique_key: Vec::new(),
    }
}

fn ids(root: &FsPath) -> Vec<i64> {
    FileWarehouse::new(&root.join("bq")).ids(&target())
}

fn cursor_history(root: &FsPath) -> Vec<i64> {
    let s = sink(root, 0, Arc::new(NoObserver));
    FileWarehouse::new(&root.join("bq"))
        .cursors(s.tables())
        .into_iter()
        .map(|c| c.unwrap().parse().unwrap())
        .collect()
}

fn assert_never_backward(root: &FsPath) {
    let h = cursor_history(root);
    assert!(h.windows(2).all(|w| w[0] < w[1]), "{h:?}");
}

#[test]
fn a_commit_killed_at_any_step_then_retried_publishes_once() {
    let published = COMMIT_STEPS.iter().position(|s| *s == "published").unwrap();
    for (i, at) in COMMIT_STEPS.iter().enumerate() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let g1 = generation("r1");
        let m = block_on(stage(root, &g1, 0..100));
        let first = spec(root, &g1, Expected::Cursor(None), "100", vec![m]);
        assert_eq!(run(&first), End::Done(Outcome::Applied));

        let g2 = generation("r2");
        let m = block_on(stage(root, &g2, 100..250));
        let mut second = spec(
            root,
            &g2,
            Expected::Cursor(Some(Cursor("100".into()))),
            "250",
            vec![m],
        );
        second.kill_at = Some((*at).into());
        assert_eq!(run(&second), End::Killed((*at).into()), "kill at {at}");

        // The scheduler retries with the next try number.
        second.kill_at = None;
        second.try_number = 2;
        let want = if i >= published {
            Outcome::AlreadyApplied
        } else {
            Outcome::Applied
        };
        assert_eq!(run(&second), End::Done(want), "kill at {at}");
        assert_eq!(ids(root), (0..250).collect::<Vec<_>>(), "kill at {at}");
        assert_eq!(cursor_history(root), [100, 250], "kill at {at}");
        let copied = block_on(FileCursorCopy::new(&root.join("copy")).read(&stream()))
            .unwrap()
            .and_then(|h| h.cursor);
        assert_eq!(copied, Some(Cursor("250".into())), "kill at {at}");
        assert_never_backward(root);
    }
}

#[test]
fn commit_processes_racing_on_one_generation_publish_once() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let g = generation("r1");
    let m = block_on(stage(root, &g, 0..300));
    let children: Vec<_> = (1..=4)
        .map(|t| {
            let mut s = spec(root, &g, Expected::Cursor(None), "300", vec![m.clone()]);
            s.try_number = t;
            spawn(&s)
        })
        .collect();
    let outcomes: Vec<End> = children.into_iter().map(end).collect();
    let applied = outcomes
        .iter()
        .filter(|o| **o == End::Done(Outcome::Applied))
        .count();
    assert_eq!(applied, 1, "{outcomes:?}");
    assert!(
        outcomes.iter().all(|o| matches!(
            o,
            End::Done(Outcome::Applied | Outcome::AlreadyApplied | Outcome::Failed(_))
        )),
        "{outcomes:?}"
    );
    assert_eq!(ids(root), (0..300).collect::<Vec<_>>());
    assert_eq!(cursor_history(root), [300]);
}

#[test]
fn two_runs_of_one_stream_at_once_publish_one_window_once() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let (ga, gb) = (generation("ra"), generation("rb"));
    let ma = block_on(stage(root, &ga, 0..100));
    let mb = block_on(stage(root, &gb, 0..100));
    let a = spawn(&spec(root, &ga, Expected::Cursor(None), "100", vec![ma]));
    let b = spawn(&spec(root, &gb, Expected::Cursor(None), "100", vec![mb]));
    let outcomes = [end(a), end(b)];
    assert!(
        outcomes.contains(&End::Done(Outcome::Applied))
            && outcomes.contains(&End::Done(Outcome::Conflict)),
        "{outcomes:?}"
    );
    assert_eq!(ids(root), (0..100).collect::<Vec<_>>());
    assert_eq!(cursor_history(root), [100]);
}

// A log capture changelog through the same publish: the head row's
// cursor is the table's log head, and a commit moves it exactly once.

/// Positions are decimal numbers in these tests.
struct Numbers;

impl PositionOrder for Numbers {
    fn compare(&self, a: &str, b: &str) -> Result<std::cmp::Ordering, Error> {
        let n = |s: &str| {
            s.parse::<u64>()
                .map_err(|_| Error::Invalid(format!("position {s}")))
        };
        Ok(n(a)?.cmp(&n(b)?))
    }
}

fn changelog_schema() -> SchemaRef {
    Arc::new(change_schema(&schema(), &["id"]).unwrap())
}

/// Stages one change row per id, inserts at `position`.
async fn stage_changes(
    root: &FsPath,
    g: &Generation,
    ids: std::ops::Range<i64>,
    position: &str,
    first_seq: i64,
) -> String {
    let rows: Vec<(i64, Op)> = ids.map(|id| (id, Op::Insert)).collect();
    stage_ops(root, g, &rows, position, first_seq).await
}

/// Stages one change row per `(id, op)`, in order, at `position`.
async fn stage_ops(
    root: &FsPath,
    g: &Generation,
    rows: &[(i64, Op)],
    position: &str,
    first_seq: i64,
) -> String {
    use arrow_array::{StringArray, TimestampMicrosecondArray};
    let s = sink(root, 0, Arc::new(NoObserver));
    let n = rows.len();
    let schema = changelog_schema();
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.0))),
            Arc::new(StringArray::from_iter_values(
                rows.iter().map(|r| r.1.as_str()),
            )),
            Arc::new(Int64Array::from_iter_values(
                first_seq..first_seq + i64::try_from(n).unwrap(),
            )),
            Arc::new(StringArray::from(vec![position; n])),
            Arc::new(StringArray::from(vec![Some("7"); n])),
            Arc::new(
                TimestampMicrosecondArray::from(vec![Some(1_798_670_000_000_000); n])
                    .with_timezone("UTC"),
            ),
            Arc::new(StringArray::from(vec![None::<&str>; n])),
        ],
    )
    .unwrap();
    run_data_task(
        &s,
        &DataTask {
            stream: stream(),
            generation: g.clone(),
            attempt: Attempt::new("orders.data", 1, 1).unwrap(),
            schema,
        },
        futures::stream::iter([Ok(batch)]),
        futures::future::pending(),
        &NoObserver,
    )
    .await
    .unwrap()
}

fn log_heads(root: &FsPath) -> Vec<TableHead> {
    let s = sink(root, 0, Arc::new(NoObserver));
    FileWarehouse::new(&root.join("bq"))
        .cursors(s.tables())
        .into_iter()
        .map(|c| TableHead::decode(&Cursor(c.unwrap())).unwrap())
        .collect()
}

#[test]
fn a_changelog_commit_killed_at_any_step_then_retried_moves_the_log_head_once() {
    let published = COMMIT_STEPS.iter().position(|s| *s == "published").unwrap();
    let start = TableHead::first("10");
    let h1 = start.advance("100", 100, &Numbers).unwrap();
    let h2 = h1.advance("250", 150, &Numbers).unwrap();
    let text = |h: &TableHead| h.encode().unwrap().0;
    for (i, at) in COMMIT_STEPS.iter().enumerate() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let g1 = generation("r1");
        let m = block_on(stage_changes(root, &g1, 0..100, "100", start.next_seq));
        let mut first = spec(root, &g1, Expected::Cursor(None), &text(&h1), vec![m]);
        first.capture = Capture::Log;
        assert_eq!(run(&first), End::Done(Outcome::Applied));

        let g2 = generation("r2");
        let m = block_on(stage_changes(root, &g2, 100..250, "250", h1.next_seq));
        let mut second = spec(
            root,
            &g2,
            Expected::Cursor(Some(h1.encode().unwrap())),
            &text(&h2),
            vec![m],
        );
        second.capture = Capture::Log;
        second.kill_at = Some((*at).into());
        assert_eq!(run(&second), End::Killed((*at).into()), "kill at {at}");

        second.kill_at = None;
        second.try_number = 2;
        let want = if i >= published {
            Outcome::AlreadyApplied
        } else {
            Outcome::Applied
        };
        assert_eq!(run(&second), End::Done(want), "kill at {at}");
        assert_eq!(ids(root), (0..250).collect::<Vec<_>>(), "kill at {at}");
        assert_eq!(log_heads(root), [h1.clone(), h2.clone()], "kill at {at}");
        let stored = FileWarehouse::new(&root.join("bq")).read();
        let identity = stored
            .identities
            .get(&sink(root, 0, Arc::new(NoObserver)).tables().head.key())
            .unwrap();
        assert!(identity.contains(r#""capture":"log""#), "{identity}");
        // A changelog target keeps every change column, and the change
        // schema plans against it.
        assert_eq!(
            stored.target_columns[&target().key()],
            [
                "id",
                "_op",
                "_seq",
                "_position",
                "_xid",
                "_commit_ts",
                "_unchanged"
            ]
        );
        {
            use dexaflow_engine_core::Sink as _;
            block_on(sink(root, 0, Arc::new(NoObserver)).accepts(&changelog_schema())).unwrap();
        }
    }
}

#[test]
fn a_changelog_commit_planned_from_an_older_log_head_is_a_conflict() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let start = TableHead::first("10");
    let h1 = start.advance("100", 100, &Numbers).unwrap();
    let g1 = generation("r1");
    let m = block_on(stage_changes(root, &g1, 0..100, "100", start.next_seq));
    let mut first = spec(
        root,
        &g1,
        Expected::Cursor(None),
        &h1.encode().unwrap().0,
        vec![m],
    );
    first.capture = Capture::Log;
    assert_eq!(run(&first), End::Done(Outcome::Applied));
    // A second reader that also planned from no head cannot publish the
    // same changes again.
    let g2 = generation("r2");
    let m = block_on(stage_changes(root, &g2, 0..100, "100", start.next_seq));
    let mut again = spec(
        root,
        &g2,
        Expected::Cursor(None),
        &h1.encode().unwrap().0,
        vec![m],
    );
    again.capture = Capture::Log;
    assert_eq!(run(&again), End::Done(Outcome::Conflict));
    assert_eq!(ids(root), (0..100).collect::<Vec<_>>());
    assert_eq!(log_heads(root), [h1]);
}

/// A log capture merge killed at every step and retried leaves the target
/// equal to the changes replayed by key: the newest change of each key,
/// deletes applied, nothing doubled, and the table head moved once.
#[test]
fn a_change_merge_killed_at_any_step_then_retried_mirrors_the_source_by_key() {
    let published = COMMIT_STEPS.iter().position(|s| *s == "published").unwrap();
    let start = TableHead::first("10");
    let h1 = start.advance("100", 100, &Numbers).unwrap();
    // Updates of 50..100 (twice each), deletes of 0..10, inserts of
    // 100..150, and a delete then insert of 20 (a key change back).
    let mut second_rows: Vec<(i64, Op)> = Vec::new();
    second_rows.extend((50..100).map(|id| (id, Op::Update)));
    second_rows.extend((50..100).map(|id| (id, Op::Update)));
    second_rows.extend((0..10).map(|id| (id, Op::Delete)));
    second_rows.extend((100..150).map(|id| (id, Op::Insert)));
    second_rows.extend([(20, Op::Delete), (20, Op::Insert)]);
    let n2 = u64::try_from(second_rows.len()).unwrap();
    let h2 = h1.advance("250", n2, &Numbers).unwrap();
    let text = |h: &TableHead| h.encode().unwrap().0;
    let merge = |s: &mut Spec| {
        s.capture = Capture::Log;
        s.mode = LoadMode::Merge;
        s.unique_key = vec!["id".into()];
    };
    for (i, at) in COMMIT_STEPS.iter().enumerate() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let g1 = generation("r1");
        let m = block_on(stage_changes(root, &g1, 0..100, "100", start.next_seq));
        let mut first = spec(root, &g1, Expected::Cursor(None), &text(&h1), vec![m]);
        merge(&mut first);
        assert_eq!(run(&first), End::Done(Outcome::Applied));

        let g2 = generation("r2");
        let m = block_on(stage_ops(root, &g2, &second_rows, "250", h1.next_seq));
        let mut second = spec(
            root,
            &g2,
            Expected::Cursor(Some(h1.encode().unwrap())),
            &text(&h2),
            vec![m],
        );
        merge(&mut second);
        second.kill_at = Some((*at).into());
        assert_eq!(run(&second), End::Killed((*at).into()), "kill at {at}");

        second.kill_at = None;
        second.try_number = 2;
        let want = if i >= published {
            Outcome::AlreadyApplied
        } else {
            Outcome::Applied
        };
        assert_eq!(run(&second), End::Done(want), "kill at {at}");
        assert_eq!(ids(root), (10..150).collect::<Vec<_>>(), "kill at {at}");
        assert_eq!(log_heads(root), [h1.clone(), h2.clone()], "kill at {at}");
        // Each kept row holds the `_seq` of its newest change.
        let stored = FileWarehouse::new(&root.join("bq")).read();
        let rows = &stored.merged[&target().key()];
        let seq_of = |k: usize| Some(h1.next_seq + i64::try_from(k).unwrap());
        assert_eq!(rows[&60], seq_of(50 + 10), "kill at {at}");
        assert_eq!(rows[&20], seq_of(second_rows.len() - 1), "kill at {at}");
        assert_eq!(rows[&30], Some(start.next_seq + 30), "kill at {at}");
        let identity = stored
            .identities
            .get(&sink(root, 0, Arc::new(NoObserver)).tables().head.key())
            .unwrap();
        assert!(
            identity.contains(r#""mode":"merge""#) && identity.contains(r#""unique_key":["id"]"#),
            "{identity}"
        );
    }
}

/// A batch merge upserts by key on every run, and a replayed commit merges
/// nothing twice.
#[test]
fn a_batch_merge_killed_at_any_step_then_retried_keeps_one_row_per_key() {
    let published = COMMIT_STEPS.iter().position(|s| *s == "published").unwrap();
    for (i, at) in COMMIT_STEPS.iter().enumerate() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let g1 = generation("r1");
        let m = block_on(stage(root, &g1, 0..100));
        let mut first = spec(root, &g1, Expected::Cursor(None), "99", vec![m]);
        first.mode = LoadMode::Merge;
        first.unique_key = vec!["id".into()];
        assert_eq!(run(&first), End::Done(Outcome::Applied));

        let g2 = generation("r2");
        let m = block_on(stage(root, &g2, 50..150));
        let mut second = spec(
            root,
            &g2,
            Expected::Cursor(Some(Cursor("99".into()))),
            "149",
            vec![m],
        );
        second.mode = LoadMode::Merge;
        second.unique_key = vec!["id".into()];
        second.kill_at = Some((*at).into());
        assert_eq!(run(&second), End::Killed((*at).into()), "kill at {at}");
        second.kill_at = None;
        second.try_number = 2;
        let want = if i >= published {
            Outcome::AlreadyApplied
        } else {
            Outcome::Applied
        };
        assert_eq!(run(&second), End::Done(want), "kill at {at}");
        assert_eq!(ids(root), (0..150).collect::<Vec<_>>(), "kill at {at}");
        assert_never_backward(root);
    }
}

/// A batch whose rows hold one key twice fails the commit as a contract
/// error, with the target and the head untouched.
#[test]
fn a_batch_merge_holding_a_key_twice_changes_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let g1 = generation("r1");
    let m = block_on(stage(root, &g1, (0..10).chain([5])));
    let mut first = spec(root, &g1, Expected::Cursor(None), "9", vec![m]);
    first.mode = LoadMode::Merge;
    first.unique_key = vec!["id".into()];
    match run(&first) {
        End::Done(Outcome::Failed(m)) => assert!(m.contains("dexaflow-merge-duplicate-key"), "{m}"),
        other => panic!("{other:?}"),
    }
    assert_eq!(ids(root), [] as [i64; 0]);
    assert_eq!(cursor_history(root), [] as [i64; 0]);
}

/// A target the stream did not create, holding a key twice, is refused on
/// the first merge, before the head moves.
#[test]
fn a_first_merge_into_a_target_holding_a_key_twice_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let w = FileWarehouse::new(&root.join("bq"));
    w.with(|db| {
        db.tables.insert(target().key(), vec![1, 1, 2]);
        db.target_columns.insert(target().key(), vec!["id".into()]);
    });
    let g1 = generation("r1");
    let m = block_on(stage(root, &g1, 0..10));
    let mut first = spec(root, &g1, Expected::Cursor(None), "9", vec![m]);
    first.mode = LoadMode::Merge;
    first.unique_key = vec!["id".into()];
    match run(&first) {
        End::Done(Outcome::Failed(m)) => {
            assert!(m.contains("already holds a key twice"), "{m}");
        }
        other => panic!("{other:?}"),
    }
    assert_eq!(ids(root), [1, 1, 2]);
    assert_eq!(cursor_history(root), [] as [i64; 0]);
}

/// A log capture merge target leaves out the stage only change columns,
/// and the stream's change schema still plans against it.
#[test]
fn a_change_merge_target_holds_the_source_columns_with_seq_and_commit_time() {
    use dexaflow_engine_core::Sink as _;
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let start = TableHead::first("10");
    let h1 = start.advance("100", 3, &Numbers).unwrap();
    let g1 = generation("r1");
    let m = block_on(stage_changes(root, &g1, 0..3, "100", start.next_seq));
    let mut first = spec(
        root,
        &g1,
        Expected::Cursor(None),
        &h1.encode().unwrap().0,
        vec![m],
    );
    first.capture = Capture::Log;
    first.mode = LoadMode::Merge;
    first.unique_key = vec!["id".into()];
    assert_eq!(run(&first), End::Done(Outcome::Applied));
    let stored = FileWarehouse::new(&root.join("bq")).read();
    assert_eq!(
        stored.target_columns[&target().key()],
        ["id", "_seq", "_commit_ts"]
    );
    let s = sink(root, 0, Arc::new(NoObserver));
    block_on(s.accepts(&changelog_schema())).unwrap();
    assert!(matches!(
        block_on(s.accepts(&schema())),
        Err(Error::SchemaMismatch(_))
    ));
}
