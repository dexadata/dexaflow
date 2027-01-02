//! The drivers of the two task roles that touch a sink in the stream commit
//! protocol (ADR 0127): the data task, which stages files and returns its
//! done marker, and the commit task, which publishes exactly the markers it
//! was given.
//!
//! Both are written against the [`Sink`] trait only, so every sink runs
//! the same protocol and the same kill injection suite. The plan task's
//! driver ([`run_plan_task`]) fixes the generation's window from the sink's
//! cursor and keeps Dexaflow's copy of it ([`CursorCopy`]) repaired.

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

mod capture;
mod copy;
mod plan;

pub use capture::{CaptureReport, CaptureTask, TableSinks, run_capture};
pub use copy::{CursorCopy, FileCursorCopy, NoCopy};
pub use plan::{PlanTask, PlannedGeneration, run_plan_task};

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
    let mut stop = pin!(stop);
    let open = pin!(sink.open(
        &task.stream,
        &task.generation,
        &task.attempt,
        task.schema.clone(),
    ));
    let mut writer = match select(stop.as_mut(), open).await {
        Either::Left(((), _)) => return Err(Error::Stopped),
        Either::Right((writer, _)) => writer?,
    };
    let mut batches = pin!(batches);
    loop {
        let failed = match select(stop.as_mut(), batches.next()).await {
            Either::Left(((), _)) => Error::Stopped,
            Either::Right((None, _)) => break,
            Either::Right((Some(Ok(batch)), _)) => {
                let write = pin!(writer.write(&batch));
                // The stop does its work while a write stalls. The write is
                // not dropped halfway: it ends before the attempt is aborted.
                match select(stop.as_mut(), write).await {
                    Either::Left(((), write)) => {
                        let _ = write.await;
                        Error::Stopped
                    }
                    Either::Right((Ok(()), _)) => continue,
                    Either::Right((Err(e), _)) => e,
                }
            }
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
    /// Whether Dexaflow's copy of the cursor was written. A failed copy
    /// does not fail the commit: the next plan repairs it (ADR 0127 item 8).
    pub copied: bool,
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
    commit_and_clean(sink, plan, markers, liveness, observer).await
}

/// [`run_commit_task`], then Dexaflow's copy of the cursor (ADR 0127 item
/// 8): after the publish, or after finding it applied, the copy gets the
/// sink's head as the sink reports it, so a retry that runs after a later
/// generation published never moves the copy backward.
///
/// # Errors
///
/// As [`run_commit_task`]. A failed copy is reported in
/// [`CommitReport::copied`], not as an error.
pub async fn run_commit_task_with_copy<S, L, C>(
    sink: &S,
    plan: CommitPlan,
    markers: &[String],
    liveness: &L,
    copy: &C,
    observer: &dyn StepObserver,
) -> Result<CommitReport, Error>
where
    S: Sink,
    L: Liveness,
    C: CursorCopy,
{
    let stream = plan.stream.clone();
    let mut report = commit_and_clean(sink, plan, markers, liveness, observer).await?;
    report.copied = copy_head(sink, copy, &stream).await;
    if report.copied {
        observer.reached(Step::CursorCopied);
    }
    Ok(report)
}

/// How many times the copy is written when the sink's head keeps moving
/// under it.
const COPY_ROUNDS: usize = 3;

/// Copies the sink's head, then reads the head again and copies it once
/// more if a later generation published meanwhile, so a late retry leaves
/// the newest head rather than its own. A copy that still lags is repaired
/// by the next plan.
async fn copy_head<S: Sink, C: CursorCopy>(sink: &S, copy: &C, stream: &StreamRef) -> bool {
    let Ok(mut head) = sink.read_cursor().await else {
        return false;
    };
    for _ in 0..COPY_ROUNDS {
        if copy.write(stream, head.as_ref()).await.is_err() {
            return false;
        }
        match sink.read_cursor().await {
            Ok(now) if now == head => return true,
            Ok(now) => head = now,
            Err(_) => return false,
        }
    }
    false
}

async fn commit_and_clean<S, L>(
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
        copied: false,
    })
}
