//! The drivers of the two task roles that touch a sink in the stream commit
//! protocol (ADR 0127): the data task, which stages files and returns its
//! done marker, and the commit task, which publishes exactly the markers it
//! was given.
//!
//! Both are written against the [`Sink`] trait only, so every sink runs
//! the same protocol and the same kill injection suite.

use std::future::Future;
use std::pin::pin;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use dexaflow_engine_core::{
    Attempt, CommitId, CommitOutcome, CommitPlan, CommitStatus, Error, Generation, Manifest, Sink,
    StagedWriter, Step, StepObserver, StreamRef,
};
use futures::future::{Either, select};
use futures::{Stream, StreamExt};

/// Answers whether this attempt is still the live one, by one fenced write
/// to the task state store (ADR 0127 item 10). It saves work; the sink's
/// atomic step is what makes the protocol correct.
pub trait Liveness: Send + Sync {
    /// `Ok(false)` when the control plane refused the fenced write.
    ///
    /// # Errors
    ///
    /// [`Error::Store`] when the control plane cannot be reached.
    fn confirm(&self) -> impl Future<Output = Result<bool, Error>> + Send;
}

/// A [`Liveness`] that always answers yes, for a stream run outside
/// Dexaflow (tests, the standalone mode).
#[derive(Debug, Default, Clone, Copy)]
pub struct AssumeLive;

impl Liveness for AssumeLive {
    fn confirm(&self) -> impl Future<Output = Result<bool, Error>> + Send {
        std::future::ready(Ok(true))
    }
}

/// Who a data task attempt is and what it writes.
#[derive(Debug, Clone)]
pub struct DataTask {
    /// The stream.
    pub stream: StreamRef,
    /// The generation, from the plan task's return value.
    pub generation: Generation,
    /// This attempt: task id, try number and attempt epoch.
    pub attempt: Attempt,
    /// The schema the plan fixed.
    pub schema: SchemaRef,
}

/// Runs one data task attempt: stages every batch, writes the done marker,
/// and returns its location, the value the task returns (ADR 0127 items 3,
/// 4 and 12).
///
/// When `stop` completes first (SIGTERM), the file being written is
/// abandoned, no marker is written, and the result is [`Error::Stopped`].
///
/// # Errors
///
/// The first error of the source, of the sink, or [`Error::Stopped`]. The
/// attempt is aborted before it is returned.
pub async fn run_data_task<S, B, F>(
    sink: &S,
    task: &DataTask,
    batches: B,
    stop: F,
    observer: &dyn StepObserver,
) -> Result<String, Error>
where
    S: Sink,
    B: Stream<Item = Result<RecordBatch, Error>> + Send,
    F: Future<Output = ()> + Send,
{
    observer.reached(Step::DataStarted);
    let mut writer = sink
        .open(
            &task.stream,
            &task.generation,
            &task.attempt,
            task.schema.clone(),
        )
        .await?;
    let mut batches = pin!(batches);
    let mut stop = pin!(stop);
    loop {
        let failed = match select(stop.as_mut(), batches.next()).await {
            Either::Left(((), _)) => Error::Stopped,
            Either::Right((None, _)) => break,
            Either::Right((Some(Ok(batch)), _)) => match writer.write(&batch).await {
                Ok(()) => continue,
                Err(e) => e,
            },
            Either::Right((Some(Err(e)), _)) => e,
        };
        writer.abort().await;
        return Err(failed);
    }
    writer.prepare().await
}

/// What a commit task did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommitReport {
    /// The commit id of the generation.
    pub commit_id: CommitId,
    /// Whether this attempt published or found the publish done.
    pub outcome: CommitOutcome,
    /// Objects deleted from the generation's staging.
    pub cleaned: u64,
}

/// Runs one commit task attempt (ADR 0127 items 4 to 10).
///
/// `markers` are the return values of the data tasks, as the control plane
/// recorded them: only the live attempt of each task. The commit publishes
/// exactly the files those markers list, then deletes the rest of the
/// generation's staging. A commit whose id is already published succeeds
/// without applying and still cleans up.
///
/// # Errors
///
/// [`Error::Conflict`] when another generation published first (no retry);
/// [`Error::NotLive`] when the attempt was superseded; [`Error::Invalid`]
/// for a marker that breaks the protocol; [`Error::Store`] when the sink
/// fails.
pub async fn run_commit_task<S, L>(
    sink: &S,
    plan: CommitPlan,
    markers: &[String],
    liveness: &L,
    observer: &dyn StepObserver,
) -> Result<CommitReport, Error>
where
    S: Sink,
    L: Liveness,
{
    observer.reached(Step::CommitStarted);
    let commit_id = CommitId::of(&plan.stream, &plan.generation);
    let generation = plan.generation.clone();
    if sink.status(&commit_id).await? == CommitStatus::Applied {
        return finish(
            sink,
            &generation,
            commit_id,
            CommitOutcome::AlreadyApplied,
            observer,
        )
        .await;
    }
    let mut read = Vec::with_capacity(markers.len());
    for location in markers {
        match sink.read_marker(location).await {
            Ok(m) => read.push(m),
            // A commit attempt that raced this one may have published and
            // cleaned up the markers meanwhile.
            Err(e) => {
                return if sink.status(&commit_id).await? == CommitStatus::Applied {
                    finish(
                        sink,
                        &generation,
                        commit_id,
                        CommitOutcome::AlreadyApplied,
                        observer,
                    )
                    .await
                } else {
                    Err(e)
                };
            }
        }
    }
    observer.reached(Step::MarkersRead);
    let manifest = Manifest::build(plan, read)?;
    if !liveness.confirm().await? {
        return Err(Error::NotLive);
    }
    let outcome = sink.commit(&manifest).await?;
    finish(sink, &generation, commit_id, outcome, observer).await
}

async fn finish<S: Sink>(
    sink: &S,
    generation: &Generation,
    commit_id: CommitId,
    outcome: CommitOutcome,
    observer: &dyn StepObserver,
) -> Result<CommitReport, Error> {
    let cleaned = sink.cleanup(generation, &commit_id).await?;
    observer.reached(Step::CleanedUp);
    Ok(CommitReport {
        commit_id,
        outcome,
        cleaned,
    })
}
