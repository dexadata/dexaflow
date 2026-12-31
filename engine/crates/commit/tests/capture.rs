//! The capture driver against a scripted log, the Parquet sink and the
//! object storage stream head: every change is published once, whatever
//! step a run stops at.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::unused_async_trait_impl,
    clippy::similar_names,
    reason = "a test fails on the first unexpected result"
)]

mod support;

use std::sync::{Arc, Mutex};

use arrow_array::{Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use dexaflow_engine_core::{
    Error, HeadVersion, LogEvent, LogTable, OP, StreamHead, StreamHeadStore, UNCHANGED,
};
use dexaflow_sink_parquet::ObjectStreamHead;
use support::{lake, rows, run, script, source_schema, task, three};

/// A stream head store that fails its next write once, as a run that
/// stops between the table publishes and the stream head.
struct FailOnce {
    inner: ObjectStreamHead,
    armed: Mutex<bool>,
}

impl StreamHeadStore for FailOnce {
    async fn read(&self) -> Result<Option<(StreamHead, HeadVersion)>, Error> {
        self.inner.read().await
    }

    async fn replace(
        &self,
        found: Option<&HeadVersion>,
        next: &StreamHead,
    ) -> Result<HeadVersion, Error> {
        if found.is_some() && std::mem::take(&mut *self.armed.lock().unwrap()) {
            return Err(Error::store("stopped before the stream head"));
        }
        self.inner.replace(found, next).await
    }
}

#[tokio::test]
async fn every_change_is_published_once_and_the_heads_agree() {
    let (s, lake) = (three(), lake());
    let position = run(&s, &lake, &lake.head(), &task(1, 1)).await.unwrap();
    assert_eq!(position, "30");
    assert_eq!((lake.rows("a").await, lake.rows("b").await), (3, 4));
    let (stream, _) = lake.head().read().await.unwrap().unwrap();
    assert_eq!((stream.position.as_str(), stream.epoch), ("30", 1));
    assert_eq!(stream.complete_to_micros, Some(30_000_000));
    assert_eq!(
        stream.tables.iter().map(String::as_str).collect::<Vec<_>>(),
        ["a", "b"]
    );
    // The sequence of a table counts its rows, with no gap.
    assert_eq!(lake.table_head("a").await.next_seq, 3);
    assert_eq!(lake.table_head("b").await.next_seq, 4);
    // The source hears of a position only after the stream head holds it.
    assert_eq!(s.acknowledged.lock().unwrap().last().unwrap(), "30");
}

#[tokio::test]
async fn a_second_run_adds_only_what_is_new() {
    let (mut s, lake) = (three(), lake());
    run(&s, &lake, &lake.head(), &task(1, 1000)).await.unwrap();
    s.transactions.push((40, vec![("a", vec![9])]));
    run(&s, &lake, &lake.head(), &task(2, 1000)).await.unwrap();
    assert_eq!((lake.rows("a").await, lake.rows("b").await), (4, 4));
    let (stream, _) = lake.head().read().await.unwrap().unwrap();
    assert_eq!((stream.position.as_str(), stream.epoch), ("40", 2));
}

/// The run stops after the tables published and before the stream head:
/// the next run reads the same transactions again and the tables skip them.
#[tokio::test]
async fn a_stop_between_the_tables_and_the_stream_head_repeats_nothing() {
    let (s, lake) = (three(), lake());
    let failing = FailOnce {
        inner: lake.head(),
        armed: Mutex::new(true),
    };
    let first = run(&s, &lake, &failing, &task(1, 1000)).await;
    assert!(matches!(first, Err(Error::Store(_))), "{first:?}");
    // The tables are ahead of the stream head, and nothing was acknowledged.
    assert_eq!((lake.rows("a").await, lake.rows("b").await), (3, 4));
    assert_eq!(lake.head().read().await.unwrap().unwrap().0.position, "0");
    // The source heard only of the position the stream head holds.
    assert_eq!(*s.acknowledged.lock().unwrap(), ["0"]);

    run(&s, &lake, &lake.head(), &task(2, 1000)).await.unwrap();
    assert_eq!((lake.rows("a").await, lake.rows("b").await), (3, 4));
    assert_eq!(lake.head().read().await.unwrap().unwrap().0.position, "30");
    assert_eq!(lake.table_head("a").await.next_seq, 3);
}

/// A read that fails in the middle of a transaction publishes nothing of
/// it; the next run starts from the heads.
#[tokio::test]
async fn a_failed_read_is_never_the_end_of_the_data() {
    let (s, lake) = (three(), lake());
    // Events: 2 tables, begin, rows a, rows b, commit, begin, rows a: fail.
    *s.fail_after.lock().unwrap() = Some(7);
    let first = run(&s, &lake, &lake.head(), &task(1, 1)).await;
    assert!(matches!(first, Err(Error::Store(_))), "{first:?}");
    assert_eq!((lake.rows("a").await, lake.rows("b").await), (2, 1));
    run(&s, &lake, &lake.head(), &task(2, 1)).await.unwrap();
    assert_eq!((lake.rows("a").await, lake.rows("b").await), (3, 4));
}

#[tokio::test]
async fn an_attempt_older_than_the_stream_head_does_nothing() {
    let (s, lake) = (three(), lake());
    run(&s, &lake, &lake.head(), &task(5, 1000)).await.unwrap();
    let late = run(&s, &lake, &lake.head(), &task(4, 1000)).await;
    assert!(matches!(late, Err(Error::NotLive)), "{late:?}");
    assert_eq!((lake.rows("a").await, lake.rows("b").await), (3, 4));
}

/// With nothing to publish the stream head still follows the source, and
/// the source is told, which is how an idle database lets go of its log.
#[tokio::test]
async fn an_idle_source_moves_the_stream_head_with_no_rows() {
    let (s, lake) = (script(vec![]), lake());
    run(&s, &lake, &lake.head(), &task(1, 1000)).await.unwrap();
    let mut later = script(vec![(50, vec![("c", vec![1])])]);
    later.acknowledged = Arc::clone(&s.acknowledged);
    // Table c is not captured, so the reader has nothing but its position.
    later.transactions[0].1.clear();
    run(&later, &lake, &lake.head(), &task(2, 1000))
        .await
        .unwrap();
    assert_eq!(lake.head().read().await.unwrap().unwrap().0.position, "50");
    assert_eq!(lake.rows("a").await, 0);
    assert_eq!(s.acknowledged.lock().unwrap().last().unwrap(), "50");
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

fn shape(table: &str, schema: Arc<Schema>) -> LogEvent {
    LogEvent::Table(LogTable {
        table: table.to_owned(),
        schema,
        key: vec!["id".to_owned()],
    })
}

fn change(table: &str, ids: &[i64]) -> LogEvent {
    LogEvent::Rows {
        table: table.to_owned(),
        batch: rows(ids),
    }
}

/// The source schema with one more column, and rows of it.
fn wider() -> (Arc<Schema>, RecordBatch) {
    let source = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("v", DataType::Utf8, true),
        Field::new("w", DataType::Int64, true),
    ]));
    let mut fields: Vec<Field> = source.fields().iter().map(|f| f.as_ref().clone()).collect();
    fields.push(Field::new(OP, DataType::Utf8, false));
    fields.push(Field::new(UNCHANGED, DataType::Utf8, true));
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(fields)),
        vec![
            Arc::new(Int64Array::from(vec![7])),
            Arc::new(StringArray::from(vec![Some("x")])),
            Arc::new(Int64Array::from(vec![Some(1)])),
            Arc::new(StringArray::from(vec!["insert"])),
            Arc::new(StringArray::from(vec![None::<&str>])),
        ],
    )
    .unwrap();
    (source, batch)
}

/// A source that learns a table's new shape inside a transaction (MySQL,
/// at the table map): rows of earlier transactions are published in the
/// old shape first, as long as the open transaction has none of them.
#[tokio::test]
async fn a_shape_learned_inside_a_transaction_publishes_the_earlier_rows_first() {
    let lake = lake();
    let (wide, wide_rows) = wider();
    let mut s = script(vec![]);
    s.raw = Some(vec![
        shape("a", source_schema()),
        shape("b", source_schema()),
        begin(10),
        change("b", &[1]),
        commit(10),
        begin(20),
        change("a", &[1]),
        shape("b", wide.clone()),
    ]);
    // The run ends inside transaction 20: b's row of transaction 10 is
    // published in the old shape, and nothing of transaction 20 is.
    run(&s, &lake, &lake.head(), &task(1, 1000)).await.unwrap();
    assert_eq!((lake.rows("a").await, lake.rows("b").await), (0, 1));
    assert_eq!(lake.table_head("b").await.position, "10");
    assert_eq!(lake.head().read().await.unwrap().unwrap().0.position, "0");

    // A transaction that already changed the table cannot change its shape.
    let mut s = script(vec![]);
    s.raw = Some(vec![
        shape("b", source_schema()),
        begin(30),
        change("b", &[2]),
        shape("b", wide),
        LogEvent::Rows {
            table: "b".to_owned(),
            batch: wide_rows,
        },
    ]);
    let got = run(&s, &lake, &lake.head(), &task(2, 1000)).await;
    assert!(
        matches!(&got, Err(Error::Invalid(m)) if m.contains("changed shape inside")),
        "{got:?}"
    );
}

/// A sink family whose publishes cost per round (a warehouse merge) sets
/// a floor: neither the row limit nor the task's interval publishes more
/// often. A stop still publishes.
#[tokio::test]
async fn a_sink_with_a_minimum_interval_is_not_published_more_often() {
    let (s, mut lake) = (three(), lake());
    lake.2 = std::time::Duration::from_secs(3600);
    let (tx, rx) = futures::channel::oneshot::channel();
    *s.done.lock().unwrap() = Some(tx);
    let report = dexaflow_engine_commit::run_capture(
        &s,
        &lake,
        &lake.head(),
        &task(1, 1),
        &dexaflow_engine_commit::AssumeLive,
        async move {
            let _ = rx.await;
        },
        &dexaflow_engine_core::NoObserver,
    )
    .await
    .unwrap();
    // One publish for three transactions, at the idle answer.
    assert_eq!((report.publishes, report.rows), (1, 7));
    assert_eq!((lake.rows("a").await, lake.rows("b").await), (3, 4));
}
