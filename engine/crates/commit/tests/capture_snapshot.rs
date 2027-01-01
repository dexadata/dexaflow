//! The initial load of a captured table: chunks read between transactions
//! while the log goes on, staged before the changes read after them, with
//! their progress in the table head.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::unused_async_trait_impl,
    clippy::similar_names,
    clippy::type_complexity,
    reason = "a test fails on the first unexpected result"
)]

mod support;

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use dexaflow_engine_commit::{CaptureTask, LoadRequest, LoadRequests};
use dexaflow_engine_core::{Error, Snapshot, StreamHeadStore};
use support::{Script, lake, run, script, task};

fn loaded(a: &[i64], transactions: Vec<(u64, Vec<(&'static str, Vec<i64>)>)>) -> Script {
    let mut s = script(transactions);
    s.stored.lock().unwrap().insert("a".to_owned(), a.to_vec());
    s.as_of = 5;
    s
}

fn chunked(epoch: u64, flush_rows: u64) -> CaptureTask {
    let mut task = task(epoch, flush_rows);
    task.snapshot_rows = 2;
    task
}

#[tokio::test]
async fn a_table_is_loaded_in_chunks_before_the_changes_read_after_them() {
    let s = loaded(&[1, 2, 3, 4, 5], vec![(10, vec![("a", vec![6])])]);
    let lake = lake();
    run(&s, &lake, &lake.head(), &chunked(1, 1000))
        .await
        .unwrap();

    let changes = lake.changes("a").await;
    let seqs: Vec<i64> = changes.iter().map(|c| c.0).collect();
    assert_eq!(seqs, [0, 1, 2, 3, 4, 5]);
    let ids: Vec<i64> = changes.iter().map(|c| c.1).collect();
    assert_eq!(ids, [1, 2, 3, 4, 5, 6]);
    // A loaded row is a read at the transaction edge it was staged at,
    // with no transaction of its own.
    for row in &changes[..5] {
        assert_eq!(
            (row.2.as_str(), row.3.as_str(), row.4.as_deref()),
            ("read", "0", None)
        );
    }
    assert_eq!(
        (
            changes[5].2.as_str(),
            changes[5].3.as_str(),
            changes[5].4.as_deref()
        ),
        ("insert", "10", Some("x10"))
    );

    // Chunks follow each other by key, and the empty table is asked once.
    assert_eq!(
        *s.chunks.lock().unwrap(),
        [
            ("a".to_owned(), None),
            ("a".to_owned(), Some("2".to_owned())),
            ("a".to_owned(), Some("4".to_owned())),
            ("b".to_owned(), None),
        ]
    );
    let head = lake.table_head("a").await;
    assert_eq!(head.snapshot, Snapshot::Done);
    assert_eq!(head.whole_at.as_deref(), Some("5"));
    assert_eq!((head.next_seq, head.position.as_str()), (6, "10"));
    assert_eq!(lake.head().read().await.unwrap().unwrap().0.position, "10");

    // The next attempt loads nothing again.
    run(&s, &lake, &lake.head(), &chunked(2, 1000))
        .await
        .unwrap();
    assert_eq!(s.chunks.lock().unwrap().len(), 5, "only the empty table");
    assert_eq!(lake.rows("a").await, 6);
}

/// The progress of the load moves with the publish of its rows: a chunk
/// staged and not published is read again, a published one never.
#[tokio::test]
async fn a_load_cut_short_goes_on_from_the_last_published_chunk() {
    let s = loaded(
        &[1, 2, 3, 4, 5, 6, 7],
        vec![(10, vec![("a", vec![100])]), (20, vec![("a", vec![200])])],
    );
    let lake = lake();
    // Events: two tables, a transaction, begin, rows: the read fails.
    *s.fail_after.lock().unwrap() = Some(6);
    let first = run(&s, &lake, &lake.head(), &chunked(1, 1)).await;
    assert!(matches!(first, Err(Error::Store(_))), "{first:?}");
    let head = lake.table_head("a").await;
    assert_eq!(
        head.snapshot,
        Snapshot::Running {
            chunks_done: 3,
            next_key: Some("6".to_owned())
        }
    );
    assert_eq!((head.next_seq, head.whole_at), (7, None));
    // The fourth chunk was staged and dropped with the failed attempt.
    assert_eq!(s.chunks.lock().unwrap().len(), 4);

    run(&s, &lake, &lake.head(), &chunked(2, 1)).await.unwrap();
    assert_eq!(
        s.chunks.lock().unwrap()[4],
        ("a".to_owned(), Some("6".to_owned()))
    );
    let changes = lake.changes("a").await;
    let seqs: Vec<i64> = changes.iter().map(|c| c.0).collect();
    assert_eq!(seqs, (0..9).collect::<Vec<_>>());
    let read: Vec<i64> = changes
        .iter()
        .filter(|c| c.2 == "read")
        .map(|c| c.1)
        .collect();
    assert_eq!(read, [1, 2, 3, 4, 5, 6, 7]);
    // The seventh row was loaded after the first transaction and before
    // the second.
    let ids: Vec<i64> = changes.iter().map(|c| c.1).collect();
    assert_eq!(ids, [1, 2, 3, 4, 5, 6, 100, 7, 200]);
    let head = lake.table_head("a").await;
    assert_eq!(
        (head.snapshot, head.whole_at.as_deref()),
        (Snapshot::Done, Some("5"))
    );
}

#[tokio::test]
async fn a_stream_that_follows_the_log_only_loads_nothing() {
    let s = loaded(&[1, 2, 3], vec![(10, vec![("a", vec![6])])]);
    let lake = lake();
    run(&s, &lake, &lake.head(), &task(1, 1000)).await.unwrap();
    assert_eq!(*s.chunks.lock().unwrap(), []);
    assert_eq!(lake.rows("a").await, 1);
    assert_eq!(lake.table_head("a").await.snapshot, Snapshot::Pending);
}

#[tokio::test]
async fn a_table_without_a_key_is_not_loaded() {
    let mut s = loaded(&[1, 2, 3], vec![(10, vec![("a", vec![6])])]);
    s.keyless = vec!["a"];
    let lake = lake();
    run(&s, &lake, &lake.head(), &chunked(1, 1000))
        .await
        .unwrap();
    assert_eq!(*s.chunks.lock().unwrap(), [("b".to_owned(), None)]);
    assert_eq!(lake.rows("a").await, 1);
}

/// A load larger than one attempt reads: every stop publishes what was
/// staged and the next attempt goes on from there, each row once.
#[tokio::test]
async fn a_load_goes_on_across_attempts_and_publishes_as_it_goes() {
    let s = loaded(&(1..=40).collect::<Vec<_>>(), vec![]);
    let lake = lake();
    let mut attempts = 0;
    loop {
        attempts += 1;
        run(&s, &lake, &lake.head(), &chunked(attempts, 4))
            .await
            .unwrap();
        if lake.table_head("a").await.snapshot == Snapshot::Done {
            break;
        }
        assert!(attempts < 40, "the load does not end");
    }
    assert!(attempts > 1);
    let changes = lake.changes("a").await;
    assert_eq!(
        changes.iter().map(|c| c.1).collect::<Vec<_>>(),
        (1..=40).collect::<Vec<_>>()
    );
    assert_eq!(
        changes.iter().map(|c| c.0).collect::<Vec<_>>(),
        (0..40).collect::<Vec<_>>()
    );
    assert!(changes.iter().all(|c| c.2 == "read"));
    assert_eq!(
        s.chunks
            .lock()
            .unwrap()
            .iter()
            .filter(|c| c.0 == "a")
            .count(),
        20
    );
}

/// The requests an operator made, as the control plane would hold them.
#[derive(Debug, Default)]
struct Asked(Mutex<BTreeMap<String, LoadRequest>>);

impl Asked {
    fn ask(&self, table: &str, number: u32, stop: bool) {
        let request = LoadRequest { number, stop };
        self.0.lock().unwrap().insert(table.to_owned(), request);
    }
}

impl LoadRequests for Asked {
    fn request(&self, table: &str) -> Option<LoadRequest> {
        self.0.lock().unwrap().get(table).copied()
    }
}

fn asking(epoch: u64, asked: &Arc<Asked>) -> CaptureTask {
    let mut task = chunked(epoch, 1000);
    task.loads = Some(Arc::clone(asked) as Arc<dyn LoadRequests>);
    task
}

/// A table already loaded is loaded again when asked: from its first key,
/// its rows reads once more, and the head says which request it took and
/// where the new load starts. The same request is not taken twice.
#[tokio::test]
async fn a_table_is_loaded_again_on_request_once() {
    let mut s = loaded(&[1, 2, 3], vec![(10, vec![("a", vec![9])])]);
    let lake = lake();
    let asked = Arc::new(Asked::default());
    run(&s, &lake, &lake.head(), &asking(1, &asked))
        .await
        .unwrap();
    let first = lake.table_head("a").await;
    assert_eq!((first.next_seq, first.load_request), (4, 0));
    assert_eq!(first.loaded_from_seq, None);

    // The source lost a row and gained one since; then the operator asks.
    s.stored
        .lock()
        .unwrap()
        .insert("a".to_owned(), vec![1, 3, 4]);
    s.as_of = 15;
    asked.ask("a", 1, false);
    // A table that is not captured with a key, or not at all, takes none.
    asked.ask("nowhere", 1, false);
    run(&s, &lake, &lake.head(), &asking(2, &asked))
        .await
        .unwrap();
    let changes = lake.changes("a").await;
    let all: Vec<(i64, &str)> = changes.iter().map(|c| (c.1, c.2.as_str())).collect();
    assert_eq!(
        all,
        [
            (1, "read"),
            (2, "read"),
            (3, "read"),
            (9, "insert"),
            (1, "read"),
            (3, "read"),
            (4, "read")
        ]
    );
    let head = lake.table_head("a").await;
    assert_eq!(
        (head.snapshot.clone(), head.load_request),
        (Snapshot::Done, 1)
    );
    // Rows last changed below this were not in the source at the reload.
    assert_eq!(head.loaded_from_seq, Some(4));
    assert_eq!(head.whole_at.as_deref(), Some("15"));

    let chunks = s.chunks.lock().unwrap().len();
    run(&s, &lake, &lake.head(), &asking(3, &asked))
        .await
        .unwrap();
    assert_eq!(lake.rows("a").await, 7);
    // Only the empty table b is asked again.
    assert_eq!(s.chunks.lock().unwrap().len(), chunks + 1);
    assert_eq!(lake.table_head("a").await, head);
}

/// A load that runs is stopped when asked: no more chunks, and the head
/// says the table is not whole. A later request loads it from the start.
#[tokio::test]
async fn a_running_load_stops_on_request_and_a_later_request_starts_it_again() {
    let mut s = loaded(&(1..=40).collect::<Vec<_>>(), vec![]);
    let lake = lake();
    let asked = Arc::new(Asked::default());
    run(&s, &lake, &lake.head(), &asking(1, &asked))
        .await
        .unwrap();
    assert!(matches!(
        lake.table_head("a").await.snapshot,
        Snapshot::Running { .. }
    ));
    let read = lake.rows("a").await;
    assert!(read > 0 && read < 40);

    asked.ask("a", 1, true);
    let before = s
        .chunks
        .lock()
        .unwrap()
        .iter()
        .filter(|c| c.0 == "a")
        .count();
    // The stop is stored with the table's next rows.
    s.transactions.push((10, vec![("a", vec![100])]));
    run(&s, &lake, &lake.head(), &asking(2, &asked))
        .await
        .unwrap();
    let after = s
        .chunks
        .lock()
        .unwrap()
        .iter()
        .filter(|c| c.0 == "a")
        .count();
    assert_eq!(after, before);
    let head = lake.table_head("a").await;
    assert_eq!(
        (head.snapshot.clone(), head.load_request),
        (Snapshot::Stopped, 1)
    );
    assert_eq!((head.whole_at.clone(), head.loaded_from_seq), (None, None));
    assert_eq!(lake.rows("a").await, read + 1);

    // An older or repeated request changes nothing; a newer one loads.
    asked.ask("a", 2, false);
    let mut epoch = 2;
    loop {
        epoch += 1;
        run(&s, &lake, &lake.head(), &asking(epoch, &asked))
            .await
            .unwrap();
        if lake.table_head("a").await.snapshot == Snapshot::Done {
            break;
        }
        assert!(epoch < 40, "the load does not end");
    }
    let head = lake.table_head("a").await;
    assert_eq!(head.load_request, 2);
    assert_eq!(head.loaded_from_seq, Some(i64::try_from(read).unwrap() + 1));
    let changes = lake.changes("a").await;
    let again: Vec<i64> = changes
        .iter()
        .filter(|c| c.0 > i64::try_from(read).unwrap())
        .map(|c| c.1)
        .collect();
    assert_eq!(again, (1..=40).collect::<Vec<_>>());

    // A stop of a load that ended leaves it ended.
    asked.ask("a", 3, true);
    s.transactions.push((20, vec![("a", vec![200])]));
    run(&s, &lake, &lake.head(), &asking(epoch + 1, &asked))
        .await
        .unwrap();
    let head = lake.table_head("a").await;
    assert_eq!((head.snapshot, head.load_request), (Snapshot::Done, 3));
    assert!(head.whole_at.is_some());
}

/// A stream that loads nothing takes no request, and a table without a key
/// cannot be loaded.
#[tokio::test]
async fn a_request_needs_a_stream_that_loads_and_a_table_with_a_key() {
    let asked = Arc::new(Asked::default());
    asked.ask("a", 1, false);
    let s = loaded(&[1, 2], vec![(10, vec![("a", vec![9])])]);
    let lake = lake();
    let mut task = asking(1, &asked);
    task.snapshot_rows = 0;
    run(&s, &lake, &lake.head(), &task).await.unwrap();
    assert_eq!(lake.table_head("a").await.load_request, 0);

    let mut keyless = loaded(&[1, 2], vec![(10, vec![("a", vec![9])])]);
    keyless.keyless = vec!["a"];
    let lake = self::lake();
    run(&keyless, &lake, &lake.head(), &asking(1, &asked))
        .await
        .unwrap();
    assert_eq!(lake.table_head("a").await.load_request, 0);
    assert_eq!(lake.rows("a").await, 1);
}
