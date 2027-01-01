//! A table the stream cannot go on with is held alone while the others go
//! on, and what a `TRUNCATE` at the source does to its table.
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

use dexaflow_engine_commit::{
    CaptureReport, CaptureTask, LoadRequest, LoadRequests, OnTableError, OnTruncate, run_capture,
};
use dexaflow_engine_core::{Error, LogEvent, LogTable, Snapshot, StreamHeadStore};
use support::{Script, lake, rows, run, script, source_schema, task};

fn shape(table: &str) -> LogEvent {
    LogEvent::Table(LogTable {
        table: table.to_owned(),
        schema: source_schema(),
        key: vec!["id".to_owned()],
    })
}

fn begin(position: u64) -> LogEvent {
    LogEvent::Begin {
        position: position.to_string(),
        commit_micros: None,
        xid: None,
    }
}

fn commit(position: u64) -> LogEvent {
    LogEvent::Commit {
        position: position.to_string(),
    }
}

fn change(table: &str, ids: &[i64]) -> LogEvent {
    LogEvent::Rows {
        table: table.to_owned(),
        batch: rows(ids),
    }
}

fn held(table: &str, reason: &str) -> LogEvent {
    LogEvent::Held {
        table: table.to_owned(),
        reason: reason.to_owned(),
    }
}

fn truncated(table: &str) -> LogEvent {
    LogEvent::Truncated {
        table: table.to_owned(),
    }
}

fn raw(events: Vec<LogEvent>) -> Script {
    let mut s = script(Vec::new());
    let mut all = vec![shape("a"), shape("b")];
    all.extend(events);
    s.raw = Some(all);
    s
}

#[derive(Debug, Default)]
struct Asked(Mutex<BTreeMap<String, LoadRequest>>);

impl Asked {
    fn ask(&self, table: &str, number: u32, stop: bool) {
        self.0
            .lock()
            .unwrap()
            .insert(table.to_owned(), LoadRequest { number, stop });
    }
}

impl LoadRequests for Asked {
    fn request(&self, table: &str) -> Option<LoadRequest> {
        self.0.lock().unwrap().get(table).copied()
    }
}

fn ids(changes: &[(i64, i64, String, String, Option<String>)]) -> Vec<i64> {
    changes.iter().map(|c| c.1).collect()
}

/// A table the log can no longer follow is held between two transactions.
fn gone_after_ten() -> Script {
    raw(vec![
        begin(10),
        change("a", &[1]),
        change("b", &[1]),
        commit(10),
        held("b", "gone"),
        begin(20),
        change("a", &[2]),
        change("b", &[2]),
        commit(20),
    ])
}

#[tokio::test]
async fn a_held_table_stops_alone_and_the_stream_moves_past_it() {
    let s = gone_after_ten();
    let lake = lake();
    let position = run(&s, &lake, &lake.head(), &task(1, 1000)).await.unwrap();
    assert_eq!(position, "20");

    // The whole transaction before the hold is published, nothing after.
    assert_eq!(ids(&lake.changes("a").await), [1, 2]);
    assert_eq!(ids(&lake.changes("b").await), [1]);
    assert_eq!(lake.table_head("b").await.position, "10");

    // The stream head moved past the held table and says so, and the
    // source was told: it keeps no log for the table.
    let head = lake.head().read().await.unwrap().unwrap().0;
    assert_eq!(head.position, "20");
    let hold = &head.held["b"];
    assert_eq!((hold.at.as_str(), hold.reason.as_str()), ("10", "gone"));
    assert_eq!(hold.request, 0);
    assert_eq!(s.acknowledged.lock().unwrap().last().unwrap(), "20");
}

#[tokio::test]
async fn the_report_names_the_held_tables() {
    let s = gone_after_ten();
    let lake = lake();
    let (tx, rx) = futures::channel::oneshot::channel();
    *s.done.lock().unwrap() = Some(tx);
    let report = run_capture(
        &s,
        &lake,
        &lake.head(),
        &task(1, 1000),
        &dexaflow_engine_commit::AssumeLive,
        async move {
            let _ = rx.await;
        },
        lake.1.as_ref(),
    )
    .await
    .unwrap();
    assert_eq!(
        report.held,
        BTreeMap::from([("b".to_owned(), "gone".to_owned())])
    );
    assert_eq!(report.rows, 3);
}

#[tokio::test]
async fn a_held_table_stays_held_over_attempts_and_takes_no_rows() {
    let mut events = gone_after_ten().raw.unwrap();
    events.extend([begin(30), change("b", &[3]), change("a", &[3]), commit(30)]);
    let mut s = gone_after_ten();
    let lake = lake();
    run(&s, &lake, &lake.head(), &task(1, 1000)).await.unwrap();
    s.raw = Some(events);
    let position = run(&s, &lake, &lake.head(), &task(2, 1000)).await.unwrap();
    assert_eq!(position, "30");
    assert_eq!(ids(&lake.changes("a").await), [1, 2, 3]);
    assert_eq!(ids(&lake.changes("b").await), [1]);
    let head = lake.head().read().await.unwrap().unwrap().0;
    assert_eq!(head.held["b"].at, "10");
}

#[tokio::test]
async fn a_hold_inside_a_transaction_that_changed_the_table_drops_what_it_staged() {
    let s = raw(vec![
        begin(10),
        change("b", &[1]),
        commit(10),
        begin(20),
        change("b", &[2]),
        held("b", "replaced"),
        change("b", &[3]),
        change("a", &[1]),
        commit(20),
    ]);
    let lake = lake();
    // Every transaction edge publishes.
    run(&s, &lake, &lake.head(), &task(1, 1)).await.unwrap();
    assert_eq!(ids(&lake.changes("b").await), [1]);
    assert_eq!(ids(&lake.changes("a").await), [1]);
    let head = lake.head().read().await.unwrap().unwrap().0;
    assert_eq!(head.position, "20");
    assert_eq!(head.held["b"].at, "10");

    // Staged and not published: rows of transaction 10 wait for the row
    // limit, so a hold inside transaction 20 cannot tell them apart.
    let lake = support::lake();
    run(&s, &lake, &lake.head(), &task(1, 1000)).await.unwrap();
    assert_eq!(lake.rows("b").await, 0);
    let head = lake.head().read().await.unwrap().unwrap().0;
    assert_eq!(head.held["b"].at, "0");
    assert_eq!(ids(&lake.changes("a").await), [1]);
}

#[tokio::test]
async fn a_strict_stream_fails_instead_of_holding_a_table() {
    let s = gone_after_ten();
    let lake = lake();
    let mut strict = task(1, 1000);
    strict.on_table_error = OnTableError::FailStream;
    let got = run(&s, &lake, &lake.head(), &strict).await;
    assert!(
        matches!(&got, Err(Error::Invalid(m)) if m.contains("table b cannot go on: gone")),
        "{got:?}"
    );
    // Nothing moved: the next attempt starts from the same position.
    assert_eq!(lake.head().read().await.unwrap().unwrap().0.position, "0");
}

fn asking(epoch: u64, asked: &Arc<Asked>, snapshot_rows: u64) -> CaptureTask {
    let mut t = task(epoch, 1000);
    t.snapshot_rows = snapshot_rows;
    t.loads = Some(asked.clone());
    t
}

#[tokio::test]
async fn a_request_brings_a_held_table_back_with_a_new_load() {
    let mut s = gone_after_ten();
    let lake = lake();
    let asked = Arc::new(Asked::default());
    run(&s, &lake, &lake.head(), &asking(1, &asked, 2))
        .await
        .unwrap();
    assert!(
        lake.head()
            .read()
            .await
            .unwrap()
            .unwrap()
            .0
            .held
            .contains_key("b")
    );

    // A request to stop a load does not lift a hold.
    asked.ask("b", 1, true);
    run(&s, &lake, &lake.head(), &asking(2, &asked, 2))
        .await
        .unwrap();
    let head = lake.head().read().await.unwrap().unwrap().0;
    assert!(head.held.contains_key("b"));

    // The source holds rows 1, 2 and 5 of the table now.
    s.stored
        .lock()
        .unwrap()
        .insert("b".to_owned(), vec![1, 2, 5]);
    s.as_of = 20;
    let mut events = s.raw.clone().unwrap();
    events.extend([begin(30), change("b", &[6]), commit(30)]);
    s.raw = Some(events);
    asked.ask("b", 2, false);
    run(&s, &lake, &lake.head(), &asking(3, &asked, 2))
        .await
        .unwrap();

    let changes = lake.changes("b").await;
    assert_eq!(ids(&changes), [1, 1, 2, 5, 6]);
    let ops: Vec<&str> = changes.iter().map(|c| c.2.as_str()).collect();
    assert_eq!(ops, ["insert", "read", "read", "read", "insert"]);
    let table = lake.table_head("b").await;
    assert_eq!(table.load_request, 2);
    assert_eq!(table.loaded_from_seq, Some(1));
    assert_eq!(table.snapshot, Snapshot::Done);
    assert_eq!(table.whole_at.as_deref(), Some("20"));
    let head = lake.head().read().await.unwrap().unwrap().0;
    assert!(head.held.is_empty(), "{head:?}");
    assert_eq!(head.position, "30");
}

#[tokio::test]
async fn a_held_table_of_a_stream_that_loads_nothing_comes_back_marked_not_whole() {
    let mut s = gone_after_ten();
    let lake = lake();
    let asked = Arc::new(Asked::default());
    run(&s, &lake, &lake.head(), &asking(1, &asked, 0))
        .await
        .unwrap();
    let mut events = s.raw.clone().unwrap();
    events.extend([begin(30), change("a", &[3]), commit(30)]);
    s.raw = Some(events.clone());
    asked.ask("b", 1, false);
    run(&s, &lake, &lake.head(), &asking(2, &asked, 0))
        .await
        .unwrap();
    // The table took no row, and its head still says what happened.
    let table = lake.table_head("b").await;
    assert_eq!(table.snapshot, Snapshot::Stopped);
    assert_eq!(table.load_request, 1);
    assert_eq!(ids(&lake.changes("b").await), [1]);
    let head = lake.head().read().await.unwrap().unwrap().0;
    assert!(head.held.is_empty(), "{head:?}");

    events.extend([begin(40), change("b", &[4]), commit(40)]);
    s.raw = Some(events);
    run(&s, &lake, &lake.head(), &asking(3, &asked, 0))
        .await
        .unwrap();
    assert_eq!(ids(&lake.changes("b").await), [1, 4]);
}

fn truncate_script() -> Script {
    raw(vec![
        begin(10),
        change("a", &[1, 2]),
        change("b", &[1]),
        commit(10),
        begin(20),
        change("a", &[3]),
        truncated("a"),
        change("a", &[4]),
        commit(20),
        begin(30),
        truncated("b"),
        commit(30),
    ])
}

#[tokio::test]
async fn a_truncate_keeps_the_rows_by_default_and_the_head_says_since_when() {
    let s = truncate_script();
    let lake = lake();
    run(&s, &lake, &lake.head(), &task(1, 1000)).await.unwrap();
    assert_eq!(ids(&lake.changes("a").await), [1, 2, 3, 4]);
    let a = lake.table_head("a").await;
    assert_eq!(a.truncated_at.as_deref(), Some("20"));
    assert_eq!((a.loaded_from_seq, a.whole_at.clone()), (None, None));
    // A table with no row to publish still records it.
    let b = lake.table_head("b").await;
    assert_eq!(b.truncated_at.as_deref(), Some("30"));
    assert_eq!((b.position.as_str(), b.next_seq), ("30", 1));
    let head = lake.head().read().await.unwrap().unwrap().0;
    assert!(head.held.is_empty());
    assert_eq!(head.position, "30");

    // A second attempt reads nothing again and changes nothing.
    run(&s, &lake, &lake.head(), &task(2, 1000)).await.unwrap();
    assert_eq!(lake.table_head("a").await, a);
    assert_eq!(lake.table_head("b").await, b);
}

#[tokio::test]
async fn an_applied_truncate_empties_the_table_from_its_transaction_on() {
    let s = truncate_script();
    let lake = lake();
    let mut t = task(1, 1000);
    t.on_truncate = OnTruncate::Apply;
    run(&s, &lake, &lake.head(), &t).await.unwrap();
    // The changelog keeps every row; the head says which are gone.
    assert_eq!(ids(&lake.changes("a").await), [1, 2, 3, 4]);
    let a = lake.table_head("a").await;
    assert_eq!(a.loaded_from_seq, Some(3));
    assert_eq!(a.whole_at.as_deref(), Some("20"));
    assert_eq!(a.snapshot, Snapshot::Done);
    assert_eq!(a.truncated_at, None);
    let b = lake.table_head("b").await;
    assert_eq!(b.loaded_from_seq, Some(1));
    assert_eq!(b.whole_at.as_deref(), Some("30"));
}

#[tokio::test]
async fn a_truncate_can_hold_its_table() {
    let s = truncate_script();
    let lake = lake();
    let mut t = task(1, 1);
    t.on_truncate = OnTruncate::Hold;
    run(&s, &lake, &lake.head(), &t).await.unwrap();
    assert_eq!(ids(&lake.changes("a").await), [1, 2]);
    let head = lake.head().read().await.unwrap().unwrap().0;
    assert_eq!(head.held["a"].reason, "truncated at the source");
    assert_eq!(head.held["a"].at, "10");
    // A table the transaction had not changed holds everything up to
    // the transaction before.
    assert_eq!(head.held["b"].at, "20");
    assert_eq!(ids(&lake.changes("b").await), [1]);
    assert_eq!(head.position, "30");
}

#[tokio::test]
async fn a_truncate_of_a_table_the_sink_holds_nothing_of_changes_nothing() {
    let s = raw(vec![
        begin(10),
        truncated("b"),
        change("a", &[1]),
        commit(10),
        begin(20),
        change("b", &[1]),
        commit(20),
    ]);
    for on_truncate in [OnTruncate::Keep, OnTruncate::Apply] {
        let lake = lake();
        let mut t = task(1, 1000);
        t.on_truncate = on_truncate;
        run(&s, &lake, &lake.head(), &t).await.unwrap();
        let b = lake.table_head("b").await;
        assert_eq!(
            (b.truncated_at, b.loaded_from_seq, b.whole_at),
            (None, None, None)
        );
    }
}

#[tokio::test]
async fn a_hold_of_a_table_the_stream_does_not_capture_changes_nothing() {
    let s = raw(vec![
        begin(10),
        change("a", &[1]),
        commit(10),
        held("elsewhere", "gone"),
        begin(20),
        change("a", &[2]),
        commit(20),
    ]);
    let lake = lake();
    run(&s, &lake, &lake.head(), &task(1, 1000)).await.unwrap();
    let head = lake.head().read().await.unwrap().unwrap().0;
    assert_eq!(head.position, "20");
    assert!(head.held.is_empty(), "{:?}", head.held);
}

#[tokio::test]
async fn a_hold_after_the_last_publish_is_stored_though_no_row_follows() {
    let s = raw(vec![
        begin(10),
        change("a", &[1]),
        change("b", &[1]),
        commit(10),
        held("b", "gone"),
    ]);
    let lake = lake();
    // Every transaction is published at its commit: the hold comes with
    // nothing staged and no position to move to.
    run(&s, &lake, &lake.head(), &task(1, 1)).await.unwrap();
    let head = lake.head().read().await.unwrap().unwrap().0;
    assert_eq!(head.position, "10");
    assert_eq!(head.held["b"].reason, "gone");
}

#[tokio::test]
async fn every_change_row_carries_the_commit_time_of_its_transaction() {
    let s = raw(vec![
        LogEvent::Begin {
            position: "10".to_owned(),
            commit_micros: Some(1_700_000_000_000_000),
            xid: None,
        },
        change("a", &[1, 2]),
        commit(10),
        begin(20),
        change("a", &[3]),
        commit(20),
    ]);
    let lake = lake();
    run(&s, &lake, &lake.head(), &task(1, 1000)).await.unwrap();
    assert_eq!(
        lake.commit_times("a").await,
        [
            Some(1_700_000_000_000_000),
            Some(1_700_000_000_000_000),
            None
        ]
    );
}

/// One attempt over `script` to its end, for its report.
async fn report(script: &Script, lake: &support::Lake, task: &CaptureTask) -> CaptureReport {
    let (tx, rx) = futures::channel::oneshot::channel();
    *script.done.lock().unwrap() = Some(tx);
    run_capture(
        script,
        lake,
        &lake.head(),
        task,
        &dexaflow_engine_commit::AssumeLive,
        async move {
            let _ = rx.await;
        },
        lake.1.as_ref(),
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn the_report_names_each_truncated_table_and_where_kept_or_applied() {
    let both = BTreeMap::from([
        ("a".to_owned(), "20".to_owned()),
        ("b".to_owned(), "30".to_owned()),
    ]);
    let s = truncate_script();
    let kept = lake();
    assert_eq!(report(&s, &kept, &task(1, 1000)).await.truncated, both);
    // Told once: the next attempt reads no truncate again.
    let s = truncate_script();
    assert!(report(&s, &kept, &task(2, 1000)).await.truncated.is_empty());

    let s = truncate_script();
    let mut apply = task(1, 1000);
    apply.on_truncate = OnTruncate::Apply;
    assert_eq!(report(&s, &lake(), &apply).await.truncated, both);

    // A held table is named with the held ones.
    let s = truncate_script();
    let mut hold = task(1, 1000);
    hold.on_truncate = OnTruncate::Hold;
    let got = report(&s, &lake(), &hold).await;
    assert!(got.truncated.is_empty(), "{:?}", got.truncated);
    assert_eq!(got.held.len(), 2);
}
