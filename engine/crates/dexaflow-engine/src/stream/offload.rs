//! Runs a stream of batches as its own task, so the work of producing them
//! (decoding a split, the transform) takes a core of its own instead of
//! sharing the one that polls the data task's pipeline and encodes Parquet.

use std::pin::Pin;
use std::task::{Context, Poll};

use arrow_array::RecordBatch;
use dexaflow_engine_core::Error;
use futures::{Stream, StreamExt};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

/// The batches of `stream`, produced by a task of its own on the runtime.
///
/// The task is one batch ahead at most: one waits in the channel while the
/// task holds the next until there is room, so the memory of a read stays
/// what it was. The order of the batches is kept. Dropping the returned
/// stream stops the task, which closes what the stream holds (a source
/// connection). A task that panics ends the stream with an error, never
/// with a short read that would publish as a complete one.
pub fn on_its_own_task(
    stream: impl Stream<Item = Result<RecordBatch, Error>> + Send + 'static,
) -> impl Stream<Item = Result<RecordBatch, Error>> + Send {
    let (tx, rx) = mpsc::channel(1);
    let task = tokio::spawn(async move {
        let mut stream = std::pin::pin!(stream);
        while let Some(item) = stream.next().await {
            if tx.send(item).await.is_err() {
                // The reader went away: nobody wants the rest.
                break;
            }
        }
    });
    Offloaded {
        rx,
        task: Some(task),
    }
}

struct Offloaded {
    rx: mpsc::Receiver<Result<RecordBatch, Error>>,
    /// The task, until its end was observed.
    task: Option<JoinHandle<()>>,
}

impl Stream for Offloaded {
    type Item = Result<RecordBatch, Error>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        match this.rx.poll_recv(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Some(item)) => Poll::Ready(Some(item)),
            // The channel closed: the task ended, by finishing its stream or
            // by a panic, and only its handle tells which.
            Poll::Ready(None) => {
                let Some(task) = this.task.as_mut() else {
                    return Poll::Ready(None);
                };
                match Pin::new(task).poll(cx) {
                    Poll::Pending => Poll::Pending,
                    Poll::Ready(ended) => {
                        this.task = None;
                        Poll::Ready(ended.err().map(|e| {
                            Err(Error::store(format!(
                                "a read task ended before its stream did: {e}"
                            )))
                        }))
                    }
                }
            }
        }
    }
}

impl Drop for Offloaded {
    fn drop(&mut self) {
        if let Some(task) = &self.task {
            task.abort();
        }
    }
}

#[cfg(test)]
mod tests;
