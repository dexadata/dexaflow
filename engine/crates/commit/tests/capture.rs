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

use dexaflow_engine_core::{Error, HeadVersion, StreamHead, StreamHeadStore};
use dexaflow_sink_parquet::ObjectStreamHead;
use support::{lake, run, script, task, three};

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
