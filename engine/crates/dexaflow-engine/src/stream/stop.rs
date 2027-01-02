//! The stop of a plan or data task (ADR 0123): SIGTERM, then the cancels
//! of the remote work the task owns, then the end of the task.
//!
//! A cancelled query fails its read, often before the servers have
//! accepted the other cancels. So once the stop has begun the task's own
//! work is held, not polled: it cannot end the task on that error and drop
//! the cancels still on their way, and it starts no query they would miss.

use std::future::Future;
use std::pin::{Pin, pin};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::Poll;
use std::time::Duration;

use dexaflow_engine_core::{Error, StopReason, WorkRegistry};
use futures::{Stream, StreamExt};
use opentelemetry::trace::TraceContextExt;
use opentelemetry::{Context, KeyValue};

/// How long a stop waits for the servers to accept the cancels of the
/// task's remote work: well inside the agent's default stop grace of 10 s
/// (ADR 0123), so the task still exits before it is killed.
const CANCEL_WITHIN: Duration = Duration::from_secs(3);

/// The stop of one task, from the signal to the last cancel.
pub struct Stop<'a> {
    done: Pin<Box<dyn Future<Output = ()> + Send + 'a>>,
    begun: Arc<AtomicBool>,
}

impl<'a> Stop<'a> {
    /// The stop that begins when `signal` completes and then cancels what
    /// `work` holds, within [`CANCEL_WITHIN`], recorded on the task's span.
    /// The agent does not say yet why it stops a task, so work a retry
    /// could pick up is kept.
    pub fn new(
        signal: impl Future<Output = ()> + Send + 'a,
        work: Arc<WorkRegistry>,
        cx: Context,
    ) -> Self {
        let begun = Arc::new(AtomicBool::new(false));
        let begins = Arc::clone(&begun);
        let done = Box::pin(async move {
            signal.await;
            begins.store(true, Ordering::Relaxed);
            let report =
                tokio::time::timeout(CANCEL_WITHIN, work.cancel_all(StopReason::Unknown)).await;
            let mut attrs = vec![KeyValue::new("dexaflow.timed_out", report.is_err())];
            if let Ok(r) = report {
                attrs.push(KeyValue::new("dexaflow.cancelled", i64::from(r.cancelled)));
                attrs.push(KeyValue::new("dexaflow.kept", i64::from(r.kept)));
                attrs.push(KeyValue::new("dexaflow.failed", i64::from(r.failed)));
            }
            cx.span().add_event("remote_work.cancel", attrs);
        });
        Self { done, begun }
    }

    /// Runs `f` unless the task stops first: then `f` is held until the
    /// cancels are done, and dropped.
    ///
    /// # Errors
    ///
    /// The error of `f`, or [`Error::Stopped`].
    pub async fn or<T, E: From<Error>>(
        &mut self,
        f: impl Future<Output = Result<T, E>>,
    ) -> Result<T, E> {
        let mut f = pin!(f);
        std::future::poll_fn(|cx| {
            if self.done.as_mut().poll(cx).is_ready() {
                return Poll::Ready(Err(Error::Stopped.into()));
            }
            if self.begun.load(Ordering::Relaxed) {
                return Poll::Pending;
            }
            f.as_mut().poll(cx)
        })
        .await
    }

    /// `items`, held once the stop has begun, and the stop itself. Whoever
    /// reads the stream polls the stop first, in the same task.
    pub fn hold<S: Stream>(
        self,
        items: S,
    ) -> (
        impl Stream<Item = S::Item>,
        impl Future<Output = ()> + Send + 'a,
    ) {
        let begun = self.begun;
        let mut items = Box::pin(items);
        let held = futures::stream::poll_fn(move |cx| {
            if begun.load(Ordering::Relaxed) {
                return Poll::Pending;
            }
            items.poll_next_unpin(cx)
        });
        (held, self.done)
    }
}

#[cfg(test)]
mod tests;
