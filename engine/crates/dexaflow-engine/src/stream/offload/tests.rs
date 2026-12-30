#![allow(
    clippy::unwrap_used,
    reason = "a test fails on the first unexpected result"
)]

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use futures::{StreamExt, TryStreamExt};

use super::*;

fn batch(v: i64) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
    RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![v]))]).unwrap()
}

fn value(b: &RecordBatch) -> i64 {
    b.column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .value(0)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_batches_arrive_all_and_in_order_then_the_stream_ends() {
    let source = futures::stream::iter((0..100).map(|v| Ok(batch(v))));
    let mut out = std::pin::pin!(on_its_own_task(source));
    let mut got = Vec::new();
    while let Some(b) = out.next().await {
        got.push(value(&b.unwrap()));
    }
    assert_eq!(got, (0..100).collect::<Vec<_>>());
    assert!(out.next().await.is_none(), "the end is stable");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_error_of_the_stream_is_passed_on_in_its_place() {
    let source = futures::stream::iter(vec![
        Ok(batch(1)),
        Err(Error::Invalid("row 2 is broken".into())),
    ]);
    let got: Vec<_> = on_its_own_task(source).collect().await;
    assert_eq!(got.len(), 2);
    assert_eq!(value(got[0].as_ref().unwrap()), 1);
    assert!(matches!(&got[1], Err(Error::Invalid(m)) if m == "row 2 is broken"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_task_that_panics_ends_the_stream_with_an_error_not_a_short_read() {
    let source = futures::stream::iter(0..3).map(|v| {
        assert!(v < 2, "the decoder broke");
        Ok(batch(v))
    });
    let got: Result<Vec<RecordBatch>, Error> = on_its_own_task(source).try_collect().await;
    let err = got.unwrap_err();
    assert!(
        matches!(&err, Error::Store(e) if e.to_string().contains("a read task ended before its stream did")),
        "{err}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_streams_produce_at_the_same_time() {
    // Each stream's first batch needs the other stream to be producing at
    // the same moment: polled one after the other on one future, as before
    // this module, the barrier would never open.
    let barrier = Arc::new(std::sync::Barrier::new(2));
    let make = |v: i64| {
        let barrier = Arc::clone(&barrier);
        on_its_own_task(futures::stream::iter(0..1).map(move |_| {
            barrier.wait();
            Ok(batch(v))
        }))
        .boxed()
    };
    let both = futures::stream::iter(vec![make(1), make(2)]).flatten_unordered(2);
    let got: Vec<RecordBatch> = tokio::time::timeout(Duration::from_secs(20), both.try_collect())
        .await
        .unwrap()
        .unwrap();
    let mut values: Vec<i64> = got.iter().map(value).collect();
    values.sort_unstable();
    assert_eq!(values, vec![1, 2]);
}

struct Flag(Arc<AtomicBool>);

impl Drop for Flag {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_task_is_one_batch_ahead_and_stops_when_the_reader_goes_away() {
    let made = Arc::new(AtomicUsize::new(0));
    let dropped = Arc::new(AtomicBool::new(false));
    let flag = Flag(Arc::clone(&dropped));
    let count = Arc::clone(&made);
    let source = futures::stream::iter(0..1_000_000).map(move |v| {
        let _held = &flag;
        count.fetch_add(1, Ordering::SeqCst);
        Ok(batch(v))
    });
    let mut out = Box::pin(on_its_own_task(source));
    assert_eq!(value(&out.next().await.unwrap().unwrap()), 0);
    tokio::time::sleep(Duration::from_millis(200)).await;
    // One was taken, one waits in the channel, one is held until there is
    // room: the task did not run ahead of its reader.
    assert!(made.load(Ordering::SeqCst) <= 3, "{made:?}");
    drop(out);
    for _ in 0..200 {
        if dropped.load(Ordering::SeqCst) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(
        dropped.load(Ordering::SeqCst),
        "the source was not released"
    );
    assert!(made.load(Ordering::SeqCst) <= 4, "{made:?}");
}
