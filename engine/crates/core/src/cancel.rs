//! Remote work a task owns, and what a stop cancels (ADR 0123).
//!
//! A stopped task gets SIGTERM and a grace before it is killed. Work that
//! runs on another system (a query on the source server, a warehouse job)
//! does not stop with the process: a query waiting on a lock or scanning
//! without output runs on until it ends, and a warehouse job keeps billing.
//! So each piece of remote work registers here while it runs, and the stop
//! path cancels what is registered inside the grace.
//!
//! The registry belongs to the task, not to the process: entries leave it
//! when their [`Registered`] handle drops, so finished work is never
//! cancelled. Work a retry can pick up again (a warehouse job named by a
//! deterministic id) is kept on a stop that is not final, such as the
//! agent shutting down, so the retry reattaches instead of starting over.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, PoisonError, Weak};

use futures::future::{BoxFuture, join_all};

use crate::BoxError;

/// One piece of work running on another system.
pub trait RemoteWork: Send + Sync {
    /// A short, fixed name of the work, for telemetry.
    fn kind(&self) -> &'static str;

    /// Whether a retry of the task picks this work up again instead of
    /// starting it over.
    fn reattachable(&self) -> bool;

    /// Asks the other system to stop the work.
    fn cancel(&self) -> BoxFuture<'_, Result<(), BoxError>>;
}

/// Why the task is stopping.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StopReason {
    /// A person or the scheduler asked for the stop: the work is not
    /// wanted any more.
    Requested,
    /// The task ran past its execution timeout.
    Timeout,
    /// The pod or its node is going away; a retry will run.
    Shutdown,
    /// The agent did not say.
    Unknown,
}

impl StopReason {
    /// Whether work a retry could pick up is cancelled too. Only a final
    /// stop cancels it; an unknown reason keeps it, since a cancelled job
    /// cannot be picked up again while a kept one ends on its own.
    #[must_use]
    pub const fn is_final(self) -> bool {
        matches!(self, Self::Requested | Self::Timeout)
    }
}

/// What a stop did with the registered work.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CancelReport {
    /// Work the other system accepted to cancel.
    pub cancelled: u32,
    /// Work kept for a retry to pick up.
    pub kept: u32,
    /// Work whose cancel failed.
    pub failed: u32,
}

/// The remote work of one task.
#[derive(Default)]
pub struct WorkRegistry {
    entries: Mutex<Entries>,
}

#[derive(Default)]
struct Entries {
    next: u64,
    live: BTreeMap<u64, Arc<dyn RemoteWork>>,
}

impl std::fmt::Debug for WorkRegistry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WorkRegistry")
            .field("len", &self.len())
            .finish()
    }
}

impl WorkRegistry {
    /// An empty registry.
    #[must_use]
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Entries> {
        self.entries.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Registers `work` until the returned handle drops.
    #[must_use = "the work leaves the registry when the handle drops"]
    pub fn register(self: &Arc<Self>, work: Arc<dyn RemoteWork>) -> Registered {
        let mut e = self.lock();
        let id = e.next;
        e.next += 1;
        e.live.insert(id, work);
        Registered {
            owner: Arc::downgrade(self),
            id,
        }
    }

    /// Work registered now.
    #[must_use]
    pub fn len(&self) -> usize {
        self.lock().live.len()
    }

    /// Whether no work is registered.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Cancels the registered work a stop for `reason` must cancel, all at
    /// once, and takes it out of the registry so a second stop does not
    /// cancel it again. The caller bounds the wait with the grace.
    pub async fn cancel_all(&self, reason: StopReason) -> CancelReport {
        let mut report = CancelReport::default();
        let doomed: Vec<Arc<dyn RemoteWork>> = {
            let mut e = self.lock();
            let ids: Vec<u64> = e
                .live
                .iter()
                .filter(|(_, w)| {
                    let cancel = !w.reattachable() || reason.is_final();
                    if !cancel {
                        report.kept += 1;
                    }
                    cancel
                })
                .map(|(id, _)| *id)
                .collect();
            ids.iter().filter_map(|id| e.live.remove(id)).collect()
        };
        for outcome in join_all(doomed.iter().map(|w| w.cancel())).await {
            match outcome {
                Ok(()) => report.cancelled += 1,
                Err(_) => report.failed += 1,
            }
        }
        report
    }
}

/// Keeps one piece of work in its registry; dropping it takes it out.
#[derive(Debug)]
pub struct Registered {
    owner: Weak<WorkRegistry>,
    id: u64,
}

impl Drop for Registered {
    fn drop(&mut self) {
        if let Some(r) = self.owner.upgrade() {
            r.lock().live.remove(&self.id);
        }
    }
}
