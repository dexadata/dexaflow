#![allow(clippy::panic, clippy::unwrap_used, clippy::expect_used)]

use dexaflow_engine_core::{BoxError, Registered, RemoteWork};
use futures::future::BoxFuture;
use tokio::sync::Notify;

use super::*;

/// Work whose cancel takes `takes`, then says so.
struct Query {
    takes: Duration,
    cancelled: Arc<AtomicBool>,
    ended: Arc<Notify>,
}

impl RemoteWork for Query {
    fn reattachable(&self) -> bool {
        false
    }

    fn cancel(&self) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async move {
            tokio::time::sleep(self.takes).await;
            self.cancelled.store(true, Ordering::Relaxed);
            self.ended.notify_one();
            Ok(())
        })
    }
}

fn query(work: &Arc<WorkRegistry>, millis: u64) -> (Registered, Arc<AtomicBool>, Arc<Notify>) {
    let cancelled = Arc::new(AtomicBool::new(false));
    let ended = Arc::new(Notify::new());
    let held = work.register(Arc::new(Query {
        takes: Duration::from_millis(millis),
        cancelled: Arc::clone(&cancelled),
        ended: Arc::clone(&ended),
    }));
    (held, cancelled, ended)
}

/// The read fails as soon as its own query is cancelled, while the cancel
/// of another is on its way: the task still ends as stopped, with both
/// cancelled.
#[tokio::test]
async fn a_read_its_cancel_breaks_does_not_end_the_task_before_the_other_cancels() {
    let work = WorkRegistry::new();
    let (_a, _, broken) = query(&work, 0);
    let (_b, slow, _) = query(&work, 100);
    let mut stop = Stop::new(async {}, work, Context::new());
    let r: Result<(), Error> = stop
        .or(async {
            broken.notified().await;
            Err(Error::store("57014"))
        })
        .await;
    assert!(matches!(r, Err(Error::Stopped)), "{r:?}");
    assert!(slow.load(Ordering::Relaxed), "the other cancel was dropped");
}

#[tokio::test]
async fn a_held_stream_gives_nothing_once_the_stop_has_begun() {
    let work = WorkRegistry::new();
    let (_a, _, broken) = query(&work, 0);
    let (_b, slow, _) = query(&work, 100);
    let items = futures::stream::once(async move {
        broken.notified().await;
        "the error of the cancelled read"
    });
    let (items, stop) = Stop::new(async {}, work, Context::new()).hold(items);
    let mut items = pin!(items);
    match futures::future::select(pin!(stop), items.next()).await {
        futures::future::Either::Left(_) => {}
        futures::future::Either::Right((item, _)) => panic!("read {item:?} during the stop"),
    }
    assert!(slow.load(Ordering::Relaxed), "the other cancel was dropped");
}

#[tokio::test]
async fn work_that_ends_before_a_stop_keeps_its_result() {
    let never = std::future::pending::<()>;
    let mut stop = Stop::new(never(), WorkRegistry::new(), Context::new());
    let r: Result<u8, Error> = stop.or(async { Ok(7) }).await;
    assert!(matches!(r, Ok(7)), "{r:?}");
    let (items, _stop) = stop.hold(futures::stream::iter([1, 2]));
    assert_eq!(items.collect::<Vec<_>>().await, [1, 2]);
}
