//! The registry of remote work a task owns, and what a stop cancels.

#![allow(clippy::unwrap_used, clippy::panic)]

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};

use dexaflow_engine_core::{BoxError, RemoteWork, StopReason, WorkRegistry};
use futures::future::BoxFuture;

/// Remote work that counts the cancels it gets.
struct Work {
    reattachable: bool,
    fails: bool,
    cancels: AtomicU32,
}

impl Work {
    fn new(reattachable: bool, fails: bool) -> Arc<Self> {
        Arc::new(Self {
            reattachable,
            fails,
            cancels: AtomicU32::new(0),
        })
    }

    fn cancelled(&self) -> u32 {
        self.cancels.load(Ordering::Relaxed)
    }
}

impl RemoteWork for Work {
    fn kind(&self) -> &'static str {
        "test"
    }

    fn reattachable(&self) -> bool {
        self.reattachable
    }

    fn cancel(&self) -> BoxFuture<'_, Result<(), BoxError>> {
        self.cancels.fetch_add(1, Ordering::Relaxed);
        let fails = self.fails;
        Box::pin(async move { if fails { Err("refused".into()) } else { Ok(()) } })
    }
}

#[tokio::test]
async fn work_leaves_the_registry_when_its_handle_drops() {
    let registry = WorkRegistry::new();
    let a = registry.register(Work::new(false, false));
    let b = registry.register(Work::new(false, false));
    assert_eq!(registry.len(), 2);
    assert!(!registry.is_empty());
    assert_eq!(format!("{registry:?}"), "WorkRegistry { len: 2 }");
    drop(a);
    assert_eq!(registry.len(), 1);
    drop(b);
    assert!(registry.is_empty());
}

#[tokio::test]
async fn finished_work_is_never_cancelled() {
    let registry = WorkRegistry::new();
    let work = Work::new(false, false);
    drop(registry.register(Arc::clone(&work) as Arc<dyn RemoteWork>));
    let report = registry.cancel_all(StopReason::Requested).await;
    assert_eq!(work.cancelled(), 0);
    assert_eq!(report.cancelled, 0);
}

#[tokio::test]
async fn work_a_retry_cannot_pick_up_is_cancelled_on_every_stop() {
    for reason in [
        StopReason::Requested,
        StopReason::Timeout,
        StopReason::Shutdown,
        StopReason::Unknown,
    ] {
        let registry = WorkRegistry::new();
        let work = Work::new(false, false);
        let _held = registry.register(Arc::clone(&work) as Arc<dyn RemoteWork>);
        let report = registry.cancel_all(reason).await;
        assert_eq!(work.cancelled(), 1, "{reason:?}");
        assert_eq!((report.cancelled, report.kept, report.failed), (1, 0, 0));
    }
}

#[tokio::test]
async fn work_a_retry_picks_up_is_kept_unless_the_stop_is_final() {
    for (reason, cancelled) in [
        (StopReason::Requested, true),
        (StopReason::Timeout, true),
        (StopReason::Shutdown, false),
        (StopReason::Unknown, false),
    ] {
        let registry = WorkRegistry::new();
        let work = Work::new(true, false);
        let _held = registry.register(Arc::clone(&work) as Arc<dyn RemoteWork>);
        let report = registry.cancel_all(reason).await;
        assert_eq!(work.cancelled() == 1, cancelled, "{reason:?}");
        assert_eq!(report.kept, u32::from(!cancelled), "{reason:?}");
    }
}

#[tokio::test]
async fn a_failed_cancel_is_counted_and_the_others_still_run() {
    let registry = WorkRegistry::new();
    let bad = Work::new(false, true);
    let good = Work::new(false, false);
    let _a = registry.register(Arc::clone(&bad) as Arc<dyn RemoteWork>);
    let _b = registry.register(Arc::clone(&good) as Arc<dyn RemoteWork>);
    let report = registry.cancel_all(StopReason::Requested).await;
    assert_eq!((bad.cancelled(), good.cancelled()), (1, 1));
    assert_eq!((report.cancelled, report.failed), (1, 1));
}

#[tokio::test]
async fn a_second_stop_does_not_cancel_twice() {
    let registry = WorkRegistry::new();
    let work = Work::new(false, false);
    let _held = registry.register(Arc::clone(&work) as Arc<dyn RemoteWork>);
    registry.cancel_all(StopReason::Requested).await;
    registry.cancel_all(StopReason::Requested).await;
    assert_eq!(work.cancelled(), 1);
}
