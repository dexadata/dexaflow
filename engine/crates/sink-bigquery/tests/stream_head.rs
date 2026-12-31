//! The stream head of a log capture stream kept in BigQuery, against the
//! file warehouse of `common`: the conditional write, its retries, two
//! attempts racing, an old epoch arriving late, and a writer killed with
//! SIGKILL before and after the write (the kill cases of the design review
//! for every stream head store).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "tests"
)]

mod common;

use std::cmp::Ordering;
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use common::FileWarehouse;
use dexaflow_engine_core::{
    Error, HeadVersion, PositionOrder, StreamHead, StreamHeadStore, StreamRef,
};
use dexaflow_sink_bigquery::{BigQueryStreamHeads, TableId};
use serde::{Deserialize, Serialize};

/// Positions are decimal numbers in these tests.
struct Numbers;

impl PositionOrder for Numbers {
    fn compare(&self, a: &str, b: &str) -> Result<Ordering, Error> {
        let n = |s: &str| {
            s.parse::<u64>()
                .map_err(|_| Error::Invalid(format!("position {s}")))
        };
        Ok(n(a)?.cmp(&n(b)?))
    }
}

fn stream() -> StreamRef {
    StreamRef::new("t", "d", "orders.cdc").unwrap()
}

fn beside() -> TableId {
    TableId::new("proj", "lake", "orders").unwrap()
}

fn heads(root: &Path) -> BigQueryStreamHeads<FileWarehouse> {
    BigQueryStreamHeads::new(FileWarehouse::new(root), &beside(), &stream()).unwrap()
}

fn block_on<F: std::future::Future>(f: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(f)
}

/// Every head the row held, in write order, as (position, epoch, version).
fn history(root: &Path) -> Vec<(String, u64, u64)> {
    let h = heads(root);
    FileWarehouse::new(root)
        .read()
        .stream_head_writes
        .get(&h.table().key())
        .cloned()
        .unwrap_or_default()
        .into_iter()
        .map(|(text, version)| {
            let head = StreamHead::decode(&text).unwrap();
            (head.position, head.epoch, version)
        })
        .collect()
}

/// Reads the head and moves it to `position` as the attempt of `epoch`.
async fn advance(
    store: &impl StreamHeadStore,
    epoch: u64,
    position: &str,
) -> Result<HeadVersion, Error> {
    let found = store.read().await?;
    let next = match &found {
        Some((head, _)) => head.advance(epoch, position, &Numbers)?,
        None => StreamHead::first(epoch, position),
    };
    store.replace(found.as_ref().map(|(_, v)| v), &next).await
}

#[test]
fn each_stream_has_a_table_of_its_own_beside_its_targets() {
    let dir = tempfile::tempdir().unwrap();
    let a = heads(dir.path());
    let name = a.table().table();
    assert!(name.starts_with("_dexaflow_stream_orders_cdc_"), "{name}");
    assert!(name.ends_with("_head"), "{name}");
    assert_eq!((a.table().project(), a.table().dataset()), ("proj", "lake"));
    // Streams whose names flatten alike still get tables of their own.
    let other = StreamRef::new("t", "d", "orders-cdc").unwrap();
    let b = BigQueryStreamHeads::new(FileWarehouse::new(dir.path()), &beside(), &other).unwrap();
    assert_ne!(a.table(), b.table());
    let dag = StreamRef::new("t", "d2", "orders.cdc").unwrap();
    let c = BigQueryStreamHeads::new(FileWarehouse::new(dir.path()), &beside(), &dag).unwrap();
    assert_ne!(a.table(), c.table());
}

#[test]
fn the_head_moves_by_one_conditional_write_per_advance() {
    let dir = tempfile::tempdir().unwrap();
    let store = heads(dir.path());
    block_on(async {
        assert_eq!(store.read().await.unwrap(), None);
        assert_eq!(advance(&store, 1, "100").await.unwrap().0, "1");
        assert_eq!(advance(&store, 1, "250").await.unwrap().0, "2");
        assert_eq!(advance(&store, 2, "250").await.unwrap().0, "3");
        let (head, version) = store.read().await.unwrap().unwrap();
        assert_eq!((head.position.as_str(), head.epoch), ("250", 2));
        assert_eq!(version.0, "3");
    });
    assert_eq!(
        history(dir.path()),
        [
            ("100".into(), 1, 1),
            ("250".into(), 1, 2),
            ("250".into(), 2, 3)
        ]
    );
}

#[test]
fn a_write_from_a_stale_read_is_a_conflict_and_changes_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let store = heads(dir.path());
    block_on(async {
        advance(&store, 1, "100").await.unwrap();
        let (stale, stale_version) = store.read().await.unwrap().unwrap();
        advance(&store, 1, "200").await.unwrap();
        let next = stale.advance(1, "300", &Numbers).unwrap();
        let got = store.replace(Some(&stale_version), &next).await;
        assert!(matches!(got, Err(Error::Conflict)), "{got:?}");
        // Neither may the first write happen twice.
        let got = store.replace(None, &StreamHead::first(1, "5")).await;
        assert!(matches!(got, Err(Error::Conflict)), "{got:?}");
    });
    assert_eq!(
        history(dir.path()),
        [("100".into(), 1, 1), ("200".into(), 1, 2)]
    );
}

#[test]
fn an_old_epoch_that_arrives_late_cannot_move_the_head() {
    let dir = tempfile::tempdir().unwrap();
    let store = heads(dir.path());
    block_on(async {
        advance(&store, 4, "100").await.unwrap();
        // The attempt of epoch 4 read the head; then epoch 5 took over and
        // wrote.
        let (old_read, old_version) = store.read().await.unwrap().unwrap();
        advance(&store, 5, "150").await.unwrap();
        let late = old_read.advance(4, "900", &Numbers).unwrap();
        let got = store.replace(Some(&old_version), &late).await;
        assert!(matches!(got, Err(Error::Conflict)), "{got:?}");
        // Read again, epoch 4 cannot even build its write.
        let got = advance(&store, 4, "900").await;
        assert!(matches!(got, Err(Error::NotLive)), "{got:?}");
        // And the row refuses an older epoch at the version it holds, a
        // second guard behind the one in the head.
        let (now, now_version) = store.read().await.unwrap().unwrap();
        let mut forged = now.clone();
        forged.epoch = 4;
        forged.position = "900".into();
        let got = store.replace(Some(&now_version), &forged).await;
        assert!(matches!(got, Err(Error::Conflict)), "{got:?}");
    });
    assert_eq!(
        history(dir.path()),
        [("100".into(), 4, 1), ("150".into(), 5, 2)]
    );
}

#[test]
fn two_attempts_racing_from_one_read_move_the_head_once() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().to_path_buf();
    block_on(advance(&heads(&root), 1, "100")).unwrap();
    let (base, version) = block_on(heads(&root).read()).unwrap().unwrap();
    let racers: Vec<_> = (0..4)
        .map(|i| {
            let (root, base, version) = (root.clone(), base.clone(), version.clone());
            std::thread::spawn(move || {
                let next = base
                    .advance(2 + i, &format!("{}", 200 + i), &Numbers)
                    .unwrap();
                block_on(heads(&root).replace(Some(&version), &next))
            })
        })
        .collect();
    let results: Vec<_> = racers.into_iter().map(|t| t.join().unwrap()).collect();
    assert_eq!(
        results.iter().filter(|r| r.is_ok()).count(),
        1,
        "{results:?}"
    );
    assert!(
        results
            .iter()
            .all(|r| matches!(r, Ok(_) | Err(Error::Conflict))),
        "{results:?}"
    );
    assert_eq!(history(&root).len(), 2);
}

#[test]
fn a_write_whose_reply_was_lost_is_found_and_not_repeated() {
    let dir = tempfile::tempdir().unwrap();
    let store = heads(dir.path());
    FileWarehouse::new(dir.path()).with(|db| db.lost_stream_head_replies = 1);
    block_on(async {
        assert_eq!(advance(&store, 1, "100").await.unwrap().0, "1");
        FileWarehouse::new(dir.path()).with(|db| db.lost_stream_head_replies = 2);
        assert_eq!(advance(&store, 1, "200").await.unwrap().0, "2");
    });
    assert_eq!(
        history(dir.path()),
        [("100".into(), 1, 1), ("200".into(), 1, 2)]
    );
}

#[test]
fn a_write_whose_job_cannot_be_asked_again_is_read_back() {
    let dir = tempfile::tempdir().unwrap();
    let store = heads(dir.path());
    // The first write commits and loses its reply, and asking for its job
    // fails too: only the row tells it applied.
    FileWarehouse::new(dir.path()).with(|db| {
        db.lost_stream_head_replies = 1;
        db.stream_head_lookup_failures = 1;
    });
    assert_eq!(block_on(advance(&store, 1, "100")).unwrap().0, "1");
    FileWarehouse::new(dir.path()).with(|db| {
        db.lost_stream_head_replies = 1;
        db.stream_head_lookup_failures = 1;
    });
    assert_eq!(block_on(advance(&store, 1, "200")).unwrap().0, "2");
    assert_eq!(
        history(dir.path()),
        [("100".into(), 1, 1), ("200".into(), 1, 2)]
    );
}

#[test]
fn a_write_that_lost_to_a_concurrent_transaction_runs_again() {
    let dir = tempfile::tempdir().unwrap();
    let store = heads(dir.path());
    block_on(advance(&store, 1, "100")).unwrap();
    // Each run is asked twice under its id; three aborts cost two runs.
    FileWarehouse::new(dir.path()).with(|db| db.stream_head_aborts = 3);
    assert_eq!(block_on(advance(&store, 1, "200")).unwrap().0, "2");
    assert_eq!(history(dir.path()).len(), 2);
    // A service that never lets it through fails the write as retryable.
    FileWarehouse::new(dir.path()).with(|db| db.stream_head_aborts = 1_000);
    let got = block_on(advance(&store, 1, "300"));
    assert!(matches!(&got, Err(e) if e.is_retryable()), "{got:?}");
    assert_eq!(history(dir.path()).len(), 2);
}

#[test]
fn a_row_whose_epoch_disagrees_with_its_head_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let store = heads(dir.path());
    block_on(advance(&store, 3, "100")).unwrap();
    let key = store.table().key();
    FileWarehouse::new(dir.path()).with(|db| {
        db.stream_heads.get_mut(&key).unwrap().2 = 9;
    });
    let got = block_on(store.read());
    assert!(
        matches!(&got, Err(Error::Invalid(m)) if m.contains("epoch 9")),
        "{got:?}"
    );
}

// Kill cases: a writer process is frozen right before or right after the
// row is written, killed with SIGKILL, and the next attempt goes on.

const SPEC_ENV: &str = "DEXAFLOW_BQ_HEAD_KILL_SPEC";
const TAG: &str = "BQHEADKILL";

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Spec {
    root: PathBuf,
    epoch: u64,
    position: String,
    /// `before` or `after` the row is written.
    freeze: Option<String>,
}

#[test]
fn child_process() {
    let Ok(raw) = std::env::var(SPEC_ENV) else {
        return;
    };
    let spec: Spec = serde_json::from_str(&raw).unwrap();
    let warehouse = FileWarehouse::new(&spec.root).freezing(spec.freeze.clone(), TAG);
    let store = BigQueryStreamHeads::new(warehouse, &beside(), &stream()).unwrap();
    let got = block_on(advance(&store, spec.epoch, &spec.position));
    let mut out = std::io::stdout().lock();
    writeln!(out, "{TAG} RESULT {}", got.is_ok()).unwrap();
    out.flush().unwrap();
}

/// Runs the writer; `true` when it was killed at its freeze point.
fn run(spec: &Spec) -> bool {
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
    for line in lines {
        let line = line.unwrap();
        // libtest prints the test's name on the same line first.
        let Some(at) = line.find(TAG) else {
            continue;
        };
        let line = &line[at..];
        if line.starts_with(&format!("{TAG} HALT")) {
            child.kill().unwrap();
            assert!(!child.wait().unwrap().success());
            return true;
        }
        if let Some(ok) = line.strip_prefix(&format!("{TAG} RESULT ")) {
            assert!(child.wait().unwrap().success());
            assert_eq!(ok, "true", "the writer failed");
            return false;
        }
    }
    panic!("writer ended with {} and no result", child.wait().unwrap());
}

#[test]
fn a_writer_killed_before_or_after_the_write_loses_and_repeats_nothing() {
    for (freeze, written) in [("before", false), ("after", true)] {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_path_buf();
        let at = |epoch, position: &str, freeze: Option<&str>| Spec {
            root: root.clone(),
            epoch,
            position: position.into(),
            freeze: freeze.map(str::to_owned),
        };
        assert!(!run(&at(1, "100", None)));
        assert!(run(&at(1, "200", Some(freeze))), "{freeze}");
        let after_kill: Vec<_> = history(&root).into_iter().map(|(p, _, _)| p).collect();
        let want: &[&str] = if written { &["100", "200"] } else { &["100"] };
        assert_eq!(after_kill, want, "{freeze}");
        // The next attempt reads what is stored and goes on from it.
        assert!(!run(&at(2, "200", None)), "{freeze}");
        assert!(!run(&at(2, "300", None)), "{freeze}");
        let positions: Vec<_> = history(&root).into_iter().map(|(p, e, _)| (p, e)).collect();
        let mut want: Vec<(String, u64)> = vec![("100".into(), 1)];
        if written {
            want.push(("200".into(), 1));
        }
        want.extend([("200".into(), 2), ("300".into(), 2)]);
        assert_eq!(positions, want, "{freeze}");
        let (head, _) = block_on(heads(&root).read()).unwrap().unwrap();
        assert_eq!((head.position.as_str(), head.epoch), ("300", 2));
    }
}
