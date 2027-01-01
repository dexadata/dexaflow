//! The kill injection suite of ADR 0127 item 13, for the Parquet sink.
//!
//! Each data task or commit task that is to be killed runs as a child
//! process (this test binary, started again in child mode) against a local
//! directory as the object store. The child stops at the named step and the
//! parent kills it with SIGKILL, so nothing in the child gets to clean up:
//! no destructor, no flush, no abort. The parent then plays the control
//! plane: it retries the task, records only the return values of attempts
//! that finished, and checks what a reader that follows the sink's log sees.
//!
//! Every case asserts the same two properties: the sink holds the exact row
//! multiset of the planned view, and the stored cursor never moves backward.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "tests"
)]

use std::io::{BufRead, BufReader, Write};
use std::path::{Path as FsPath, PathBuf};
use std::process::{Command, Stdio};
use std::sync::Arc;

use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use dexaflow_engine_commit::{
    AssumeLive, CursorCopy, DataTask, FileCursorCopy, PlanTask, run_commit_task_with_copy,
    run_data_task, run_plan_task,
};
use dexaflow_engine_core::{
    Attempt, CommitOutcome, CommitPlan, Cursor, Error, Expected, Generation, LoadMode, NoObserver,
    Step, StepObserver, StreamRef,
};
use dexaflow_sink_parquet::{DEFAULT_RETENTION, ParquetSink, WriterOptions};
use object_store::local::LocalFileSystem;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use serde::{Deserialize, Serialize};

const SPEC_ENV: &str = "DEXAFLOW_KILL_SUITE_SPEC";
const TAG: &str = "KILLSUITE";
const ROWS_PER_BATCH: i64 = 100;
const BATCHES_PER_TASK: i64 = 3;

// ---------------------------------------------------------------- model

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Spec {
    root: PathBuf,
    kill_at: Option<String>,
    generation: Generation,
    role: Role,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
enum Role {
    Data {
        task: String,
        try_number: u32,
        epoch: u64,
        first_id: i64,
    },
    Commit {
        mode: LoadMode,
        expected: Expected,
        cursor_to: Option<Cursor>,
        markers: Vec<String>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
enum Outcome {
    Marker(String),
    Applied,
    AlreadyApplied,
    Conflict,
    Failed(String),
}

#[derive(Debug, PartialEq, Eq)]
enum End {
    Killed(String),
    Done(Outcome),
}

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]))
}

fn stream() -> StreamRef {
    StreamRef::new("tenant", "sales", "orders").unwrap()
}

fn generation(run: &str, plan_try: u32) -> Generation {
    Generation {
        run_id: run.into(),
        plan_try,
        plan_epoch: 1,
    }
}

fn sink(root: &FsPath, observer: Arc<dyn StepObserver>) -> ParquetSink {
    let store: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new_with_prefix(root).unwrap());
    // One file per batch, so a kill lands between files as well as inside one.
    let options = WriterOptions {
        target_file_bytes: 1,
        ..WriterOptions::default()
    };
    let location = root.join("lake/orders");
    ParquetSink::new(
        store,
        Path::from("lake/orders"),
        location.to_str().unwrap(),
        options,
    )
    .with_observer(observer)
}

fn batches(first_id: i64) -> Vec<Result<RecordBatch, Error>> {
    (0..BATCHES_PER_TASK)
        .map(|b| {
            let start = first_id + b * ROWS_PER_BATCH;
            Ok(RecordBatch::try_new(
                schema(),
                vec![Arc::new(Int64Array::from_iter_values(
                    start..start + ROWS_PER_BATCH,
                ))],
            )
            .unwrap())
        })
        .collect()
}

async fn execute(spec: &Spec, observer: Arc<dyn StepObserver>) -> Outcome {
    let sink = sink(&spec.root, Arc::clone(&observer));
    match &spec.role {
        Role::Data {
            task,
            try_number,
            epoch,
            first_id,
        } => {
            let t = DataTask {
                stream: stream(),
                generation: spec.generation.clone(),
                attempt: Attempt::new(task, *try_number, *epoch).unwrap(),
                schema: schema(),
            };
            let source = futures::stream::iter(batches(*first_id));
            match run_data_task(
                &sink,
                &t,
                source,
                futures::future::pending(),
                observer.as_ref(),
            )
            .await
            {
                Ok(m) => Outcome::Marker(m),
                Err(e) => Outcome::Failed(e.to_string()),
            }
        }
        Role::Commit {
            mode,
            expected,
            cursor_to,
            markers,
        } => {
            let plan = CommitPlan {
                stream: stream(),
                generation: spec.generation.clone(),
                mode: *mode,
                expected: expected.clone(),
                cursor_to: cursor_to.clone(),
                cursor_column: cursor_to.as_ref().map(|_| "at".to_owned()),
                capture: dexaflow_engine_core::Capture::Cursor,
                unique_key: Vec::new(),
            };
            let copy = FileCursorCopy::new(&spec.root.join("copy"));
            match run_commit_task_with_copy(
                &sink,
                plan,
                markers,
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
    }
}

// ---------------------------------------------------------------- child

/// Reports every step on stdout and freezes at the one to be killed at.
struct Freeze {
    at: Option<String>,
}

impl StepObserver for Freeze {
    fn reached(&self, step: Step) {
        let name = step.to_string();
        let mut out = std::io::stdout().lock();
        let _ = writeln!(out, "{TAG} STEP {name}");
        if self.at.as_deref() == Some(name.as_str()) {
            let _ = writeln!(out, "{TAG} HALT {name}");
            let _ = out.flush();
            drop(out);
            loop {
                std::thread::park();
            }
        }
    }
}

/// The child entry point. Without the spec variable it does nothing, so a
/// plain `cargo test` passes over it.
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
    let observer = Arc::new(Freeze {
        at: spec.kill_at.clone(),
    });
    let outcome = rt.block_on(execute(&spec, observer));
    let mut out = std::io::stdout().lock();
    writeln!(
        out,
        "{TAG} RESULT {}",
        serde_json::to_string(&outcome).unwrap()
    )
    .unwrap();
    out.flush().unwrap();
}

// ---------------------------------------------------------------- parent

struct Running {
    child: std::process::Child,
    lines: std::io::Lines<BufReader<std::process::ChildStdout>>,
    spec: Spec,
}

fn spawn(spec: &Spec) -> Running {
    let mut child = Command::new(std::env::current_exe().unwrap())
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
        .unwrap();
    let lines = BufReader::new(child.stdout.take().unwrap()).lines();
    Running {
        child,
        lines,
        spec: spec.clone(),
    }
}

impl Running {
    /// Waits for the child to halt (then SIGKILLs it) or to finish.
    fn end(mut self) -> End {
        let prefix = format!("{TAG} ");
        for line in self.lines.by_ref() {
            let line = line.unwrap();
            let Some(rest) = line.strip_prefix(&prefix) else {
                continue;
            };
            if let Some(step) = rest.strip_prefix("HALT ") {
                self.child.kill().unwrap();
                let status = self.child.wait().unwrap();
                assert!(!status.success(), "a killed child cannot succeed");
                return End::Killed(step.to_owned());
            }
            if let Some(json) = rest.strip_prefix("RESULT ") {
                let outcome = serde_json::from_str(json).unwrap();
                assert!(self.child.wait().unwrap().success());
                return End::Done(outcome);
            }
        }
        let status = self.child.wait().unwrap();
        panic!(
            "child ended with {status} and no result; spec {:?}",
            self.spec
        );
    }
}

fn run(spec: &Spec) -> End {
    spawn(spec).end()
}

fn killed(spec: &Spec) {
    let at = spec.kill_at.clone().unwrap();
    assert_eq!(run(spec), End::Killed(at), "{spec:?}");
}

fn done(spec: &Spec) -> Outcome {
    match run(spec) {
        End::Done(o) => o,
        End::Killed(s) => panic!("unexpected halt at {s}"),
    }
}

fn data_spec(root: &FsPath, g: &Generation, task: &str, try_number: u32, first_id: i64) -> Spec {
    Spec {
        root: root.to_owned(),
        kill_at: None,
        generation: g.clone(),
        role: Role::Data {
            task: task.into(),
            try_number,
            epoch: 1,
            first_id,
        },
    }
}

fn commit_spec(
    root: &FsPath,
    g: &Generation,
    expected: Expected,
    to: &str,
    markers: &[String],
) -> Spec {
    commit_spec_in(LoadMode::Append, root, g, expected, to, markers)
}

fn commit_spec_in(
    mode: LoadMode,
    root: &FsPath,
    g: &Generation,
    expected: Expected,
    to: &str,
    markers: &[String],
) -> Spec {
    Spec {
        root: root.to_owned(),
        kill_at: None,
        generation: g.clone(),
        role: Role::Commit {
            mode,
            expected,
            cursor_to: Some(Cursor(to.into())),
            markers: markers.to_vec(),
        },
    }
}

fn with_kill(mut s: Spec, at: &str) -> Spec {
    s.kill_at = Some(at.into());
    s
}

/// Runs a spec in this process, without a kill.
fn inline(spec: &Spec) -> Outcome {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(execute(spec, Arc::new(NoObserver)))
}

fn marker(o: Outcome) -> String {
    match o {
        Outcome::Marker(m) => m,
        other => panic!("expected a marker, got {other:?}"),
    }
}

/// The two data tasks of a plan, finished: their recorded return values.
fn stage_both(root: &FsPath, g: &Generation, first_id: i64) -> Vec<String> {
    vec![
        marker(inline(&data_spec(root, g, "read_0", 1, first_id))),
        marker(inline(&data_spec(
            root,
            g,
            "read_1",
            1,
            first_id + ROWS_PER_BATCH * BATCHES_PER_TASK,
        ))),
    ]
}

/// Every id the sink's own table reader sees, sorted.
fn visible_ids(root: &FsPath) -> Vec<i64> {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let s = sink(root, Arc::new(NoObserver));
        let store = LocalFileSystem::new_with_prefix(root).unwrap();
        // Checksums come from the engine's own manifests, which no table
        // reader opens: an independent record of what the writer sent.
        let mut crcs = std::collections::HashMap::new();
        let dir = std::fs::read_dir(root.join("lake/orders/_dexaflow/manifests"));
        for e in dir.into_iter().flatten() {
            let m: serde_json::Value =
                serde_json::from_slice(&std::fs::read(e.unwrap().path()).unwrap()).unwrap();
            for f in m["files"].as_array().unwrap() {
                crcs.insert(
                    f["path"].as_str().unwrap().to_owned(),
                    u32::try_from(f["crc32c"].as_u64().unwrap()).unwrap(),
                );
            }
        }
        let mut ids = Vec::new();
        for f in s.visible_files().await.unwrap() {
            let bytes = store
                .get(&s.location(&f.path).unwrap())
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap();
            assert_eq!(bytes.len() as u64, f.bytes, "{}", f.path);
            assert_eq!(Some(&crc32c(&bytes)), crcs.get(&f.path), "{}", f.path);
            for b in ParquetRecordBatchReaderBuilder::try_new(bytes)
                .unwrap()
                .build()
                .unwrap()
            {
                let b = b.unwrap();
                let col = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
                ids.extend(col.values().iter().copied());
            }
        }
        ids.sort_unstable();
        ids
    })
}

/// Checks that two independent Iceberg readers (`DuckDB` and `PyIceberg`) see
/// exactly `expected` in the table, and that the manifest bounds prune no
/// file holding a visible row. Runs when `DEXAFLOW_ICEBERG_READERS` names a
/// Python interpreter with both installed; the CI job of the engine sets it.
fn assert_readers_agree(root: &FsPath, expected: &[i64]) {
    let Ok(python) = std::env::var("DEXAFLOW_ICEBERG_READERS") else {
        let _ = writeln!(
            std::io::stderr(),
            "DEXAFLOW_ICEBERG_READERS is not set: the Iceberg reader check is skipped"
        );
        return;
    };
    let script = FsPath::new(env!("CARGO_MANIFEST_DIR")).join("../../scripts/iceberg_readers.py");
    let out = Command::new(python)
        .arg("-I")
        .arg(script)
        .arg(root.join("lake/orders"))
        .arg("id")
        .output()
        .unwrap();
    if !out.status.success() {
        if let Ok(keep) = std::env::var("DEXAFLOW_KEEP_FAILED_TABLE") {
            let _ = Command::new("cp").arg("-r").arg(root).arg(&keep).status();
        }
        panic!("readers failed: {}", String::from_utf8_lossy(&out.stderr));
    }
    let v: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    let ids = |x: &serde_json::Value| -> Vec<i64> {
        x.as_array()
            .unwrap()
            .iter()
            .map(|i| i.as_i64().unwrap())
            .collect()
    };
    assert_eq!(ids(&v["duckdb"]), expected, "DuckDB");
    assert_eq!(
        ids(&v["duckdb_by_location"]),
        expected,
        "DuckDB by the table location (version-hint.text)"
    );
    assert_eq!(ids(&v["pyiceberg"]["ids"]), expected, "PyIceberg");
    assert_eq!(v["pyiceberg"]["pruned_below"], 0, "lower bounds");
    assert_eq!(v["pyiceberg"]["pruned_above"], 0, "upper bounds");
}

fn crc32c(bytes: &[u8]) -> u32 {
    // The suite checks the writer's checksum with an independent
    // implementation (bitwise CRC-32C, Castagnoli polynomial).
    let mut crc = !0u32;
    for &b in bytes {
        crc ^= u32::from(b);
        for _ in 0..8 {
            crc = if crc & 1 == 1 {
                (crc >> 1) ^ 0x82F6_3B78
            } else {
                crc >> 1
            };
        }
    }
    !crc
}

/// The cursors of the table metadata versions, in publish order.
fn cursor_history(root: &FsPath) -> Vec<Option<i64>> {
    let dir = root.join("lake/orders/metadata");
    let Ok(rd) = std::fs::read_dir(&dir) else {
        return Vec::new();
    };
    let mut versions: Vec<(u64, PathBuf)> = rd
        .map(|e| e.unwrap().path())
        .filter_map(|p| {
            let name = p.file_name()?.to_str()?;
            let v = name
                .strip_prefix('v')?
                .strip_suffix(".metadata.json")?
                .parse()
                .ok()?;
            Some((v, p))
        })
        .collect();
    versions.sort();
    versions
        .iter()
        .map(|(_, p)| {
            let v: serde_json::Value = serde_json::from_slice(&std::fs::read(p).unwrap()).unwrap();
            v["properties"]["dexaflow.cursor"]
                .as_str()
                .map(|c| c.parse().unwrap())
        })
        .collect()
}

fn assert_never_backward(root: &FsPath) {
    let h = cursor_history(root);
    assert!(
        h.windows(2).all(|w| w[0] <= w[1]),
        "cursor moved backward: {h:?}"
    );
}

/// Objects under one generation. A multipart upload a SIGKILL interrupted
/// leaves a store specific temporary object behind (`name#N` on a local
/// directory) that no listing shows and no reader follows; on a bucket it
/// expires by lifecycle (ADR 0127 item 12). Those are checked apart: they
/// may only belong to the killed attempt.
fn staged_files(root: &FsPath, g: &Generation) -> Vec<String> {
    let (temporary, objects): (Vec<String>, Vec<String>) = all_files(root, g)
        .into_iter()
        .partition(|p| p.contains('#'));
    assert!(
        temporary
            .iter()
            .all(|p| p.contains("/read_0/1.1/") || p.contains("/read_0/3.1/")),
        "an upload was left behind by an attempt that was not killed: {temporary:?}"
    );
    objects
}

fn all_files(root: &FsPath, g: &Generation) -> Vec<String> {
    fn walk(p: &FsPath, out: &mut Vec<String>) {
        let Ok(rd) = std::fs::read_dir(p) else { return };
        for e in rd {
            let path = e.unwrap().path();
            if path.is_dir() {
                walk(&path, out);
            } else {
                out.push(path.to_string_lossy().into_owned());
            }
        }
    }
    let mut out = Vec::new();
    walk(
        &root.join(format!("lake/orders/data/{}", g.key())),
        &mut out,
    );
    out.sort();
    out
}

fn all(n: i64) -> Vec<i64> {
    (0..n).collect()
}

const TASK_ROWS: i64 = ROWS_PER_BATCH * BATCHES_PER_TASK;

fn data_steps() -> Vec<String> {
    let mut v = vec!["data_started".to_owned()];
    for i in 0..BATCHES_PER_TASK {
        v.push(format!("batch_written:{i}"));
        v.push(format!("file_finished:{i}"));
    }
    v.push("marker_written".into());
    v
}

const COMMIT_STEPS: [&str; 7] = [
    "commit_started",
    "markers_read",
    "manifest_written",
    "snapshot_written",
    "published",
    "cleaned_up",
    "cursor_copied",
];

// ---------------------------------------------------------------- cases

#[test]
fn a_data_task_killed_at_any_step_then_retried_loses_and_duplicates_nothing() {
    for at in data_steps() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let g = generation("r1", 1);
        killed(&with_kill(data_spec(root, &g, "read_0", 1, 0), &at));
        // The killed attempt returned nothing; the scheduler retries it.
        let m0 = marker(inline(&data_spec(root, &g, "read_0", 2, 0)));
        let m1 = marker(inline(&data_spec(root, &g, "read_1", 1, TASK_ROWS)));
        let c = commit_spec(root, &g, Expected::Cursor(None), "600", &[m0, m1]);
        assert_eq!(done(&c), Outcome::Applied, "kill at {at}");
        assert_eq!(visible_ids(root), all(2 * TASK_ROWS), "kill at {at}");
        // The debris of the killed attempt is gone, published files stay.
        let left = staged_files(root, &g);
        assert!(
            left.iter().all(|p| !p.contains("/read_0/1.1/")),
            "kill at {at}: {left:?}"
        );
        assert_eq!(
            left.iter().filter(|p| p.ends_with(".parquet")).count(),
            6,
            "kill at {at}: {left:?}"
        );
        assert_never_backward(root);
    }
}

#[test]
fn a_commit_killed_at_any_step_then_retried_publishes_once() {
    let published = COMMIT_STEPS.iter().position(|s| *s == "published").unwrap();
    for (i, first) in COMMIT_STEPS.iter().enumerate() {
        // Kill a second attempt at any step it still reaches (a rerun of an
        // applied commit goes straight to the cleanup), before a third one
        // finishes.
        let reachable: Vec<&str> = if i >= published {
            vec!["commit_started", "cleaned_up", "cursor_copied"]
        } else {
            COMMIT_STEPS.to_vec()
        };
        for second in reachable.into_iter().map(Some).chain([None]) {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path();
            let g = generation("r1", 1);
            // An orphan attempt of a data task, as left by a lost pod.
            inline(&data_spec(root, &g, "read_0", 1, 0));
            let markers = vec![
                marker(inline(&data_spec(root, &g, "read_0", 2, 0))),
                marker(inline(&data_spec(root, &g, "read_1", 1, TASK_ROWS))),
            ];
            let c = commit_spec(root, &g, Expected::Cursor(None), "600", &markers);
            killed(&with_kill(c.clone(), first));
            if let Some(s) = second {
                killed(&with_kill(c.clone(), s));
            }
            let reached = second.map_or(i, |s| COMMIT_STEPS.iter().position(|x| *x == s).unwrap());
            let want = if i.max(reached) >= published {
                Outcome::AlreadyApplied
            } else {
                Outcome::Applied
            };
            assert_eq!(done(&c), want, "kills at {first} then {second:?}");
            assert_eq!(
                visible_ids(root),
                all(2 * TASK_ROWS),
                "kills at {first} then {second:?}"
            );
            assert_eq!(
                cursor_history(root),
                vec![Some(600)],
                "kills at {first} then {second:?}"
            );
            let left = staged_files(root, &g);
            assert!(
                left.iter()
                    .all(|p| p.ends_with(".parquet") && !p.contains("/read_0/1.1/")),
                "{left:?}"
            );
            if second.is_none() {
                assert_readers_agree(root, &all(2 * TASK_ROWS));
            }
        }
    }
}

#[test]
fn a_full_refresh_killed_at_any_step_then_retried_replaces_once() {
    for at in COMMIT_STEPS {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let g1 = generation("r1", 1);
        let first = stage_both(root, &g1, 0);
        let c1 = commit_spec_in(
            LoadMode::Replace,
            root,
            &g1,
            Expected::Replaces(None),
            "1",
            &first,
        );
        assert_eq!(done(&c1), Outcome::Applied);
        let g2 = generation("r2", 1);
        let offset = 10 * TASK_ROWS;
        let second = stage_both(root, &g2, offset);
        let replaces = dexaflow_engine_core::CommitId::of(&stream(), &g1);
        let c2 = commit_spec_in(
            LoadMode::Replace,
            root,
            &g2,
            Expected::Replaces(Some(replaces)),
            "2",
            &second,
        );
        killed(&with_kill(c2.clone(), at));
        let published = COMMIT_STEPS.iter().position(|s| *s == "published").unwrap();
        let reached = COMMIT_STEPS.iter().position(|s| *s == at).unwrap();
        let want = if reached >= published {
            Outcome::AlreadyApplied
        } else {
            Outcome::Applied
        };
        assert_eq!(done(&c2), want, "kill at {at}");
        let expected: Vec<i64> = (offset..offset + 2 * TASK_ROWS).collect();
        assert_eq!(visible_ids(root), expected, "kill at {at}");
        assert_eq!(cursor_history(root), vec![Some(1), Some(2)], "kill at {at}");
        assert_readers_agree(root, &expected);
    }
}

#[test]
fn commit_processes_racing_on_one_generation_publish_once() {
    for round in 0..5 {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let g = generation("r1", 1);
        let markers = stage_both(root, &g, 0);
        let c = commit_spec(root, &g, Expected::Cursor(None), "600", &markers);
        let racers: Vec<Running> = (0..4).map(|_| spawn(&c)).collect();
        let mut outcomes: Vec<Outcome> = racers
            .into_iter()
            .map(|r| match r.end() {
                End::Done(o) => o,
                End::Killed(s) => panic!("halt at {s}"),
            })
            .collect();
        outcomes.sort_by_key(|o| format!("{o:?}"));
        let applied = outcomes.iter().filter(|o| **o == Outcome::Applied).count();
        assert_eq!(applied, 1, "round {round}: {outcomes:?}");
        assert!(
            outcomes
                .iter()
                .all(|o| matches!(o, Outcome::Applied | Outcome::AlreadyApplied)),
            "round {round}: {outcomes:?}"
        );
        assert_eq!(visible_ids(root), all(2 * TASK_ROWS));
        assert_readers_agree(root, &all(2 * TASK_ROWS));
        assert_eq!(cursor_history(root), vec![Some(600)]);
    }
}

#[test]
fn a_data_task_retried_after_the_commit_changes_nothing_visible() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let g = generation("r1", 1);
    let markers = stage_both(root, &g, 0);
    let c = commit_spec(root, &g, Expected::Cursor(None), "600", &markers);
    assert_eq!(done(&c), Outcome::Applied);
    // The data task is cleared and runs again in the same generation, and
    // a pod of it is killed half way as well.
    killed(&with_kill(
        data_spec(root, &g, "read_0", 3, 0),
        "file_finished:1",
    ));
    let late = marker(inline(&data_spec(root, &g, "read_0", 4, 0)));
    // The commit task reruns, with the old markers and with the new one.
    assert_eq!(done(&c), Outcome::AlreadyApplied);
    let c2 = commit_spec(
        root,
        &g,
        Expected::Cursor(None),
        "600",
        &[late, markers[1].clone()],
    );
    assert_eq!(done(&c2), Outcome::AlreadyApplied);
    assert_eq!(visible_ids(root), all(2 * TASK_ROWS));
    assert_readers_agree(root, &all(2 * TASK_ROWS));
    assert_eq!(cursor_history(root), vec![Some(600)]);
    let left = staged_files(root, &g);
    assert!(
        left.iter()
            .all(|p| !p.contains("/read_0/3.1/") && !p.contains("/read_0/4.1/")),
        "{left:?}"
    );
}

#[test]
fn two_runs_of_one_stream_at_once_publish_one_window_once() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    // Two runs planned from the same stored cursor (none) to 600.
    let g1 = generation("run_a", 1);
    let g2 = generation("run_b", 1);
    let c1 = commit_spec(
        root,
        &g1,
        Expected::Cursor(None),
        "600",
        &stage_both(root, &g1, 0),
    );
    let c2 = commit_spec(
        root,
        &g2,
        Expected::Cursor(None),
        "600",
        &stage_both(root, &g2, 0),
    );
    let (r1, r2) = (spawn(&c1), spawn(&c2));
    let mut outcomes = [r1.end(), r2.end()].map(|e| match e {
        End::Done(o) => o,
        End::Killed(s) => panic!("halt at {s}"),
    });
    outcomes.sort_by_key(|o| format!("{o:?}"));
    assert_eq!(outcomes, [Outcome::Applied, Outcome::Conflict]);
    assert_eq!(visible_ids(root), all(2 * TASK_ROWS));
    assert_readers_agree(root, &all(2 * TASK_ROWS));
    assert_eq!(cursor_history(root), vec![Some(600)]);
    // Both commits rerun: the winner finds itself applied, the loser stays
    // a conflict until its plan is cleared.
    let mut again = [done(&c1), done(&c2)];
    let loser = if again[0] == Outcome::Conflict {
        "run_a"
    } else {
        "run_b"
    };
    again.sort_by_key(|o| format!("{o:?}"));
    assert_eq!(again, [Outcome::AlreadyApplied, Outcome::Conflict]);
    // The loser's plan is cleared: a new generation plans from the stored
    // cursor, 600, to 1200.
    let g3 = generation(loser, 2);
    let c3 = commit_spec(
        root,
        &g3,
        Expected::Cursor(Some(Cursor("600".into()))),
        "1200",
        &stage_both(root, &g3, 2 * TASK_ROWS),
    );
    assert_eq!(done(&c3), Outcome::Applied);
    assert_eq!(visible_ids(root), all(4 * TASK_ROWS));
    assert_readers_agree(root, &all(4 * TASK_ROWS));
    // A commit of the old generation that reruns late cannot move the
    // cursor back.
    let stale_gen = if loser == "run_a" { &c1 } else { &c2 };
    assert_eq!(done(stale_gen), Outcome::Conflict);
    assert_eq!(cursor_history(root), vec![Some(600), Some(1200)]);
    assert_never_backward(root);
}

#[test]
fn a_superseded_commit_killed_mid_publish_never_moves_the_cursor_back() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let g1 = generation("run_a", 1);
    let c1 = commit_spec(
        root,
        &g1,
        Expected::Cursor(None),
        "600",
        &stage_both(root, &g1, 0),
    );
    // The first run's commit dies after its manifest, before the log.
    killed(&with_kill(c1.clone(), "manifest_written"));
    // A newer run plans from the stored cursor (still none) and publishes.
    let g2 = generation("run_b", 1);
    let c2 = commit_spec(
        root,
        &g2,
        Expected::Cursor(None),
        "600",
        &stage_both(root, &g2, 0),
    );
    assert_eq!(done(&c2), Outcome::Applied);
    // The old commit retries: its precondition no longer holds.
    assert_eq!(done(&c1), Outcome::Conflict);
    assert_eq!(visible_ids(root), all(2 * TASK_ROWS));
    assert_readers_agree(root, &all(2 * TASK_ROWS));
    assert_eq!(cursor_history(root), vec![Some(600)]);
}

#[test]
fn the_child_reports_a_failed_task_instead_of_hiding_it() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let g = generation("r1", 1);
    let c = commit_spec(
        root,
        &g,
        Expected::Cursor(None),
        "600",
        &["data/x/read_0/1.1/_done.json".into()],
    );
    assert!(matches!(done(&c), Outcome::Failed(e) if e.contains("not a done marker")));
    assert_eq!(visible_ids(root).len(), 0);
}

/// Runs the retention job in this process, with the clock `ahead` of now.
fn sweep(root: &FsPath, ahead: std::time::Duration) -> u64 {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let at = std::time::SystemTime::now() + ahead;
    let s = sink(root, Arc::new(NoObserver)).with_clock(Arc::new(move || at));
    rt.block_on(s.sweep()).unwrap()
}

#[test]
fn a_sweep_after_a_commit_died_never_publishes_a_hole() {
    let past = DEFAULT_RETENTION + std::time::Duration::from_secs(3600);
    for at in ["markers_read", "manifest_written", "published"] {
        for ahead in [std::time::Duration::ZERO, past] {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path();
            let g = generation("r1", 1);
            let c = commit_spec(
                root,
                &g,
                Expected::Cursor(None),
                "600",
                &stage_both(root, &g, 0),
            );
            killed(&with_kill(c.clone(), at));
            let deleted = sweep(root, ahead);
            let outcome = done(&c);
            let what =
                format!("kill at {at}, sweep {ahead:?} ahead, deleted {deleted}: {outcome:?}");
            match (at, ahead.is_zero()) {
                // Nothing was old enough: the retry publishes everything.
                (_, true) => {
                    assert_eq!(deleted, 0, "{what}");
                    assert!(
                        matches!(outcome, Outcome::Applied | Outcome::AlreadyApplied),
                        "{what}"
                    );
                    assert_eq!(visible_ids(root), all(2 * TASK_ROWS), "{what}");
                }
                // Published before the sweep: the visible files are kept.
                ("published", false) => {
                    assert_eq!(outcome, Outcome::AlreadyApplied, "{what}");
                    assert_eq!(visible_ids(root), all(2 * TASK_ROWS), "{what}");
                }
                // The sweep took the staging of a commit frozen past the
                // retention: the retry refuses and nothing is published.
                (_, false) => {
                    assert!(matches!(&outcome, Outcome::Failed(_)), "{what}");
                    assert_eq!(visible_ids(root), Vec::<i64>::new(), "{what}");
                    assert_eq!(cursor_history(root), Vec::<Option<i64>>::new(), "{what}");
                    // A new plan publishes the window once.
                    let g2 = generation("r1", 2);
                    let c2 = commit_spec(
                        root,
                        &g2,
                        Expected::Cursor(None),
                        "600",
                        &stage_both(root, &g2, 0),
                    );
                    assert_eq!(done(&c2), Outcome::Applied, "{what}");
                    assert_eq!(visible_ids(root), all(2 * TASK_ROWS), "{what}");
                }
            }
            assert_never_backward(root);
        }
    }
}

/// The copy of the cursor in Dexaflow, as the commit tasks of the suite
/// keep it.
fn copied_cursor(root: &FsPath) -> Option<Cursor> {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(FileCursorCopy::new(&root.join("copy")).read(&stream()))
        .unwrap()
        .and_then(|h| h.cursor)
}

/// ADR 0127 item 8 under a real kill: a commit task killed after the
/// publish and before the copy leaves the copy behind. The next plan reads
/// the sink, repairs the copy and plans from the sink's cursor; the retried
/// commit finds its generation applied and copies the sink's head.
#[test]
fn a_commit_killed_between_publish_and_copy_leaves_a_copy_the_next_plan_repairs() {
    for at in ["published", "cleaned_up"] {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let g1 = generation("r1", 1);
        let m = stage_both(root, &g1, 0);
        assert_eq!(
            done(&commit_spec(root, &g1, Expected::Cursor(None), "600", &m)),
            Outcome::Applied
        );
        assert_eq!(copied_cursor(root), Some(Cursor("600".into())));

        let g2 = generation("r2", 1);
        let m = stage_both(root, &g2, 2 * TASK_ROWS);
        let c2 = commit_spec(
            root,
            &g2,
            Expected::Cursor(Some(Cursor("600".into()))),
            "1200",
            &m,
        );
        killed(&with_kill(c2.clone(), at));
        assert_eq!(
            copied_cursor(root),
            Some(Cursor("600".into())),
            "kill at {at}"
        );

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let planned = rt
            .block_on(run_plan_task(
                &sink(root, Arc::new(NoObserver)),
                &FileCursorCopy::new(&root.join("copy")),
                &PlanTask {
                    stream: stream(),
                    generation: generation("r3", 1),
                    mode: LoadMode::Append,
                    cursor_column: Some("at".into()),
                    unique_key: Vec::new(),
                },
                |from| async move {
                    // The window starts after the sink's cursor, not the copy's.
                    assert_eq!(from, Some(Cursor("1200".into())));
                    Ok(NothingNew)
                },
            ))
            .unwrap();
        assert!(planned.repaired_copy, "kill at {at}");
        assert!(!planned.publish);
        assert_eq!(
            copied_cursor(root),
            Some(Cursor("1200".into())),
            "kill at {at}"
        );

        // The retry of the killed commit changes nothing and copies the head.
        assert_eq!(done(&c2), Outcome::AlreadyApplied, "kill at {at}");
        assert_eq!(copied_cursor(root), Some(Cursor("1200".into())));
        assert_eq!(visible_ids(root), all(4 * TASK_ROWS), "kill at {at}");
        assert_never_backward(root);
    }
}

/// A source plan with nothing past the cursor.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct NothingNew;

impl dexaflow_engine_core::SourcePlan for NothingNew {
    type Split = ();

    fn view(&self) -> dexaflow_engine_core::ViewKind {
        dexaflow_engine_core::ViewKind::BoundedWindow
    }

    fn splits(&self) -> &[()] {
        &[]
    }

    fn max_data_tasks(&self) -> usize {
        1
    }

    fn connections(&self) -> usize {
        0
    }

    fn estimate(&self) -> dexaflow_engine_core::Estimate {
        dexaflow_engine_core::Estimate::default()
    }

    fn planning_cost(&self) -> dexaflow_engine_core::SourceCost {
        dexaflow_engine_core::SourceCost::default()
    }
}
