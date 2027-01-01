//! The kill injection suite of ADR 0127 item 13 for the capture driver.
//!
//! A capture attempt runs as a child process (this test binary, started
//! again in child mode) against a local directory as the object store. The
//! child freezes at the named step and the parent kills it with SIGKILL, so
//! nothing in the child cleans up. The parent then starts the next attempt
//! and checks what the tables and the heads hold.
//!
//! Every case asserts the same properties: each table holds every change
//! of the log exactly once, its sequence has no gap and no repeat, and the
//! source was told of no position the stream head does not hold.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "tests"
)]

mod support;

use std::io::{BufRead, BufReader, Write};
use std::path::{Path as FsPath, PathBuf};
use std::process::{Command, Stdio};
use std::sync::{Arc, Mutex};

use arrow_array::{Array, Int64Array};
use dexaflow_engine_commit::OnTruncate;
use dexaflow_engine_core::{
    LogEvent, LogTable, NoObserver, Snapshot, Step, StepObserver, StreamHeadStore,
};
use object_store::local::LocalFileSystem;
use object_store::{ObjectStore, ObjectStoreExt};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use support::{Lake, rows, run, source_schema, task, three};

const ROOT_ENV: &str = "DEXAFLOW_CAPTURE_KILL_ROOT";
const AT_ENV: &str = "DEXAFLOW_CAPTURE_KILL_AT";
const FLUSH_ENV: &str = "DEXAFLOW_CAPTURE_KILL_FLUSH";
const LOAD_ENV: &str = "DEXAFLOW_CAPTURE_KILL_LOAD";
const HOLD_ENV: &str = "DEXAFLOW_CAPTURE_KILL_HOLD";
const ACK_FILE: &str = "acknowledged";
const TAG: &str = "CAPTUREKILL";

/// What the scripted stream of an attempt does.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Mode {
    /// Three transactions over two tables.
    Plain,
    /// The same, and the first table is loaded.
    Load,
    /// The same, with one table held and the other truncated.
    Hold,
}

/// Freezes at the nth time a step is reached (`published#2`).
struct Freeze {
    at: String,
    seen: Mutex<std::collections::HashMap<String, u32>>,
}

impl StepObserver for Freeze {
    fn reached(&self, step: Step) {
        let name = step.to_string();
        let count = {
            let mut seen = self.seen.lock().unwrap();
            let n = seen.entry(name.clone()).or_insert(0);
            *n += 1;
            *n
        };
        if format!("{name}#{count}") == self.at {
            let mut out = std::io::stdout().lock();
            let _ = writeln!(out, "{TAG} HALT");
            let _ = out.flush();
            drop(out);
            loop {
                std::thread::park();
            }
        }
    }
}

fn lake(root: &FsPath, observer: Arc<dyn StepObserver>) -> Lake {
    let store: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new_with_prefix(root).unwrap());
    Lake(store, observer, std::time::Duration::ZERO)
}

/// One attempt to the end of the script; the positions the source was told
/// are appended to a file, which survives a kill.
///
/// With `load`, table `a` holds six rows and the stream loads it two rows
/// a chunk.
async fn attempt(
    root: &FsPath,
    epoch: u64,
    flush_rows: u64,
    observer: Arc<dyn StepObserver>,
    mode: Mode,
) {
    let load = mode == Mode::Load;
    let lake = lake(root, observer);
    let mut script = three();
    let mut task = task(epoch, flush_rows);
    if mode == Mode::Hold {
        script.raw = Some(held_and_truncated());
        task.on_truncate = OnTruncate::Apply;
    }
    if load {
        let held = (101..=106).collect();
        script.stored.lock().unwrap().insert("a".to_owned(), held);
        task.snapshot_rows = 2;
    }
    let result = run(&script, &lake, &lake.head(), &task).await;
    let told = script.acknowledged.lock().unwrap().join("\n");
    let mut file = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(root.join(ACK_FILE))
        .unwrap();
    writeln!(file, "{told}").unwrap();
    result.unwrap();
}

/// The three transactions with a table held after the second and the
/// other truncated in the third.
fn held_and_truncated() -> Vec<LogEvent> {
    let shape = |table: &str| {
        LogEvent::Table(LogTable {
            table: table.to_owned(),
            schema: source_schema(),
            key: vec!["id".to_owned()],
        })
    };
    let begin = |position: u64| LogEvent::Begin {
        position: position.to_string(),
        commit_micros: None,
        xid: None,
    };
    let commit = |position: u64| LogEvent::Commit {
        position: position.to_string(),
    };
    let change = |table: &str, ids: &[i64]| LogEvent::Rows {
        table: table.to_owned(),
        batch: rows(ids),
    };
    vec![
        shape("a"),
        shape("b"),
        begin(10),
        change("a", &[1, 2]),
        change("b", &[1]),
        commit(10),
        begin(20),
        change("a", &[3]),
        commit(20),
        LogEvent::Held {
            table: "b".to_owned(),
            reason: "gone".to_owned(),
        },
        begin(30),
        LogEvent::Truncated {
            table: "a".to_owned(),
        },
        change("a", &[4]),
        change("b", &[2, 3, 4]),
        commit(30),
    ]
}

/// The child entry point. Without the variables it does nothing.
#[test]
fn child_process() {
    let (Ok(root), Ok(at), Ok(flush)) = (
        std::env::var(ROOT_ENV),
        std::env::var(AT_ENV),
        std::env::var(FLUSH_ENV),
    ) else {
        return;
    };
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let observer = Arc::new(Freeze {
        at,
        seen: Mutex::new(std::collections::HashMap::new()),
    });
    rt.block_on(attempt(
        &PathBuf::from(root),
        1,
        flush.parse().unwrap(),
        observer,
        if std::env::var(LOAD_ENV).is_ok() {
            Mode::Load
        } else if std::env::var(HOLD_ENV).is_ok() {
            Mode::Hold
        } else {
            Mode::Plain
        },
    ));
    let mut out = std::io::stdout().lock();
    writeln!(out, "{TAG} DONE").unwrap();
    out.flush().unwrap();
}

/// Runs the first attempt as a child and kills it at `at`. `false` when
/// the attempt finished without reaching that step.
fn killed_at(root: &FsPath, at: &str, flush_rows: u64) -> bool {
    killed(root, at, flush_rows, Mode::Plain)
}

fn killed(root: &FsPath, at: &str, flush_rows: u64, mode: Mode) -> bool {
    let mut command = Command::new(std::env::current_exe().unwrap());
    match mode {
        Mode::Plain => {}
        Mode::Load => {
            command.env(LOAD_ENV, "1");
        }
        Mode::Hold => {
            command.env(HOLD_ENV, "1");
        }
    }
    let mut child = command
        .args([
            "--exact",
            "child_process",
            "--nocapture",
            "--test-threads=1",
        ])
        .env(ROOT_ENV, root)
        .env(AT_ENV, at)
        .env(FLUSH_ENV, flush_rows.to_string())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .unwrap();
    let lines = BufReader::new(child.stdout.take().unwrap()).lines();
    for line in lines {
        let line = line.unwrap();
        // The harness prints the test name on the same line first.
        if line.ends_with(&format!("{TAG} HALT")) {
            child.kill().unwrap();
            assert!(!child.wait().unwrap().success());
            return true;
        }
        if line.ends_with(&format!("{TAG} DONE")) {
            assert!(child.wait().unwrap().success());
            return false;
        }
    }
    panic!(
        "the child ended with {} and no result",
        child.wait().unwrap()
    );
}

/// The ids and sequence numbers a reader of the table sees.
async fn visible(lake: &Lake, table: &str) -> (Vec<i64>, Vec<i64>) {
    let sink = lake.sink(table);
    let (mut ids, mut seqs) = (Vec::new(), Vec::new());
    for f in sink.visible_files().await.unwrap() {
        let bytes = lake
            .0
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
            for (name, out) in [("id", &mut ids), ("_seq", &mut seqs)] {
                let col = b.column_by_name(name).unwrap();
                let col = col.as_any().downcast_ref::<Int64Array>().unwrap();
                assert_eq!(col.null_count(), 0);
                out.extend(col.values().iter().copied());
            }
        }
    }
    ids.sort_unstable();
    seqs.sort_unstable();
    (ids, seqs)
}

fn check(root: &FsPath, what: &str) {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        // The next attempt, with a newer epoch, runs to the end.
        attempt(root, 2, 1000, Arc::new(NoObserver), Mode::Plain).await;
        let lake = lake(root, Arc::new(NoObserver));
        assert_eq!(
            visible(&lake, "a").await,
            (vec![1, 2, 3], vec![0, 1, 2]),
            "{what}"
        );
        assert_eq!(
            visible(&lake, "b").await,
            (vec![1, 2, 3, 4], vec![0, 1, 2, 3]),
            "{what}"
        );
        let (stream, _) = lake.head().read().await.unwrap().unwrap();
        assert_eq!(
            (stream.position.as_str(), stream.epoch),
            ("30", 2),
            "{what}"
        );
        assert_eq!(lake.table_head("a").await.next_seq, 3, "{what}");
        assert_eq!(lake.table_head("b").await.next_seq, 4, "{what}");
    });
}

/// A load killed at every step of the publish path: the attempts after it
/// end the load, and the table holds every loaded row and every change
/// once, with no sequence number missing or repeated.
#[test]
fn a_load_killed_at_any_step_then_run_again_loads_every_row_once() {
    let steps = [
        "data_started",
        "marker_written",
        "commit_started",
        "manifest_written",
        "snapshot_written",
        "published",
        "cleaned_up",
        "stream_head_stored",
        "source_acknowledged",
    ];
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let mut kills = 0;
    for flush_rows in [1_u64, 1000] {
        for step in steps {
            for nth in 1..=4 {
                let at = format!("{step}#{nth}");
                let dir = tempfile::tempdir().unwrap();
                if !killed(dir.path(), &at, flush_rows, Mode::Load) {
                    break;
                }
                kills += 1;
                rt.block_on(async {
                    let lake = lake(dir.path(), Arc::new(NoObserver));
                    let mut epoch = 1;
                    loop {
                        epoch += 1;
                        attempt(dir.path(), epoch, 1000, Arc::new(NoObserver), Mode::Load).await;
                        if lake.table_head("a").await.snapshot == Snapshot::Done {
                            break;
                        }
                        assert!(epoch < 20, "the load does not end after {at}");
                    }
                    let (ids, seqs) = visible(&lake, "a").await;
                    assert_eq!(ids, [1, 2, 3, 101, 102, 103, 104, 105, 106], "{at}");
                    assert_eq!(seqs, (0..9).collect::<Vec<_>>(), "{at}");
                    assert_eq!(
                        visible(&lake, "b").await,
                        (vec![1, 2, 3, 4], vec![0, 1, 2, 3]),
                        "{at}"
                    );
                    assert_eq!(lake.table_head("a").await.next_seq, 9, "{at}");
                });
            }
        }
    }
    assert!(kills >= 40, "only {kills} kills ran");
}

/// A stream that holds one table and truncates the other, killed at every
/// step: the attempts after it end with the same tables and the same
/// heads, whatever was stored when the first one died.
#[test]
fn a_hold_and_a_truncate_killed_at_any_step_end_the_same_after_the_next_attempts() {
    let steps = [
        "data_started",
        "marker_written",
        "commit_started",
        "manifest_written",
        "snapshot_written",
        "published",
        "cleaned_up",
        "stream_head_stored",
        "source_acknowledged",
    ];
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let mut kills = 0;
    for flush_rows in [1_u64, 1000] {
        for step in steps {
            for nth in 1..=5 {
                let at = format!("{step}#{nth}");
                let dir = tempfile::tempdir().unwrap();
                if !killed(dir.path(), &at, flush_rows, Mode::Hold) {
                    break;
                }
                kills += 1;
                rt.block_on(async {
                    let lake = lake(dir.path(), Arc::new(NoObserver));
                    for epoch in 2..=3 {
                        attempt(dir.path(), epoch, 1000, Arc::new(NoObserver), Mode::Hold).await;
                    }
                    let what = format!("killed at {at}, flush {flush_rows}");
                    assert_eq!(
                        visible(&lake, "a").await,
                        (vec![1, 2, 3, 4], vec![0, 1, 2, 3]),
                        "{what}"
                    );
                    assert_eq!(visible(&lake, "b").await, (vec![1], vec![0]), "{what}");
                    let a = lake.table_head("a").await;
                    assert_eq!(
                        (a.loaded_from_seq, a.whole_at.as_deref(), a.next_seq),
                        (Some(3), Some("30"), 4),
                        "{what}"
                    );
                    let (stream, _) = lake.head().read().await.unwrap().unwrap();
                    assert_eq!(stream.position, "30", "{what}");
                    let hold = &stream.held["b"];
                    assert_eq!(
                        (hold.at.as_str(), hold.reason.as_str()),
                        ("20", "gone"),
                        "{what}"
                    );
                });
            }
        }
    }
    assert!(kills >= 30, "only {kills} kills ran");
}

/// Killed at every step of the publish path, with one publish for the
/// whole log and with one per transaction: between the table publishes,
/// between the last table and the stream head, between the stream head
/// and the acknowledge, and after it.
#[test]
fn a_capture_killed_at_any_step_then_run_again_publishes_every_change_once() {
    let steps = [
        "data_started",
        "marker_written",
        "commit_started",
        "manifest_written",
        "snapshot_written",
        "published",
        "cleaned_up",
        "stream_head_stored",
        "source_acknowledged",
    ];
    let mut kills = 0;
    for flush_rows in [1_u64, 1000] {
        for step in steps {
            for nth in 1..=4 {
                let at = format!("{step}#{nth}");
                let dir = tempfile::tempdir().unwrap();
                if !killed_at(dir.path(), &at, flush_rows) {
                    // The attempt never reaches this step so often.
                    break;
                }
                kills += 1;
                check(dir.path(), &format!("killed at {at}, flush {flush_rows}"));
            }
        }
    }
    // Both table publishes, the stream head and the acknowledge were hit.
    assert!(kills >= 40, "only {kills} kills ran");
}

/// A kill after the stream head and before the acknowledge: the source
/// was told nothing the stream head does not hold, and the next attempt
/// tells it.
#[test]
fn the_source_is_never_told_a_position_the_stream_head_lacks() {
    let dir = tempfile::tempdir().unwrap();
    assert!(killed_at(dir.path(), "stream_head_stored#1", 1000));
    check(dir.path(), "killed before the acknowledge");
    let told = std::fs::read_to_string(dir.path().join(ACK_FILE)).unwrap();
    assert_eq!(told.lines().last(), Some("30"));
}
