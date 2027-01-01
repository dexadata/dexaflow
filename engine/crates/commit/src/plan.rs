//! The plan task of a stream (ADR 0127 items 2, 6 and 8, ADR 0128 item 3).
//!
//! The plan reads the sink's head, which is the truth, repairs Dexaflow's
//! copy when the two differ, and asks the source for the window past the
//! sink's cursor. Its result is the plan task's return value: the data
//! tasks read the source plan from it, and the commit task its precondition
//! and the cursor to store.

use std::future::Future;

use dexaflow_engine_core::{
    CommitPlan, Cursor, Error, Expected, Generation, LoadMode, Sink, SinkClass, SourcePlan,
    StreamIdentity, StreamRef,
};
use serde::{Deserialize, Serialize};

use crate::CursorCopy;
#[cfg(doc)]
use dexaflow_engine_core::SinkHead;

/// Who a plan task attempt is and what it plans.
#[derive(Debug, Clone)]
pub struct PlanTask {
    /// The stream.
    pub stream: StreamRef,
    /// The generation this attempt starts: run, try and attempt epoch of the
    /// plan task.
    pub generation: Generation,
    /// How the commit changes what a reader sees.
    pub mode: LoadMode,
    /// The cursor column of a stream that reads past a cursor (ADR 0128
    /// item 3); `None` for one that reads everything every run.
    pub cursor_column: Option<String>,
    /// The columns a merge matches rows by; empty for the other modes.
    pub unique_key: Vec<String>,
}

impl PlanTask {
    /// Whether the stream reads past a cursor.
    #[must_use]
    pub fn incremental(&self) -> bool {
        self.cursor_column.is_some()
    }

    /// The identity the sink's head must record for this stream to plan
    /// from it, and that its publish records.
    #[must_use]
    pub fn identity(&self) -> StreamIdentity {
        StreamIdentity {
            stream: self.stream.clone(),
            mode: self.mode,
            cursor_column: self.cursor_column.clone(),
            capture: dexaflow_engine_core::Capture::Cursor,
            unique_key: self.unique_key.clone(),
        }
    }
}

/// What a plan task fixed for its generation: the plan task's return value.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PlannedGeneration<P> {
    /// The stream.
    pub stream: StreamRef,
    /// The generation.
    pub generation: Generation,
    /// Replace or append.
    pub mode: LoadMode,
    /// The cursor column of an incremental stream.
    pub cursor_column: Option<String>,
    /// The unique key of a merge; empty for the other modes.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unique_key: Vec<String>,
    /// The sink's cursor the window starts after; `None` before the first
    /// publish, and for a full refresh.
    pub from: Option<Cursor>,
    /// The sink's last commit, which a full refresh replaces.
    pub replaces: Option<dexaflow_engine_core::CommitId>,
    /// The cursor the commit stores: the window's upper bound, or `from`
    /// when nothing is past it.
    pub cursor_to: Option<Cursor>,
    /// Whether the generation publishes. An incremental run with nothing
    /// past the previous bound publishes nothing and keeps the cursor, so
    /// its data and commit tasks have no work.
    pub publish: bool,
    /// Whether this plan found Dexaflow's copy different from the sink (or
    /// unreadable) and rewrote it.
    pub repaired_copy: bool,
    /// The source's plan.
    pub plan: P,
}

impl<P> PlannedGeneration<P> {
    /// Whether the stream is incremental.
    #[must_use]
    pub fn incremental(&self) -> bool {
        self.cursor_column.is_some()
    }

    /// The precondition of the publish (ADR 0127 item 6).
    #[must_use]
    pub fn expected(&self) -> Expected {
        if self.incremental() {
            Expected::Cursor(self.from.clone())
        } else {
            Expected::Replaces(self.replaces.clone())
        }
    }

    /// What the commit task publishes.
    #[must_use]
    pub fn commit_plan(&self) -> CommitPlan {
        CommitPlan {
            stream: self.stream.clone(),
            generation: self.generation.clone(),
            mode: self.mode,
            expected: self.expected(),
            cursor_to: self.cursor_to.clone(),
            cursor_column: self.cursor_column.clone(),
            capture: dexaflow_engine_core::Capture::Cursor,
            unique_key: self.unique_key.clone(),
        }
    }
}

/// Refuses a merge without a key, a key without a merge, and a merge on a
/// sink that cannot change the target and its head in one step (ADR 0127
/// amendment of 2026-12-31, item 1).
fn check_merge(class: SinkClass, mode: LoadMode, unique_key: &[String]) -> Result<(), Error> {
    match (mode, unique_key.is_empty()) {
        (LoadMode::Merge, true) => Err(Error::Invalid(
            "mode merge needs unique_key: the columns it matches rows by".into(),
        )),
        (LoadMode::Merge, false) if class != SinkClass::Transactional => Err(Error::Invalid(
            "this sink cannot merge: mode merge needs a sink that changes the table and \
                 its head in one transaction; use append or replace"
                .into(),
        )),
        (LoadMode::Replace | LoadMode::Append, false) => Err(Error::Invalid(format!(
            "unique_key is for mode merge; this stream's mode is {}",
            mode.name()
        ))),
        (LoadMode::Merge, false) | (_, true) => Ok(()),
    }
}

/// Runs one plan task attempt.
///
/// `plan_with` is the source's planning, given the sink's cursor (`None` for
/// a full refresh and before the first publish of an incremental stream).
/// For an incremental stream the source must return a plan whose
/// [`SourcePlan::bound`] is above the cursor it was given, or `None` when
/// nothing is past it: the stored cursor never moves backward (ADR 0127
/// item 13), and the Postgres source holds to that.
///
/// # Errors
///
/// [`Error::Invalid`] for an incremental stream in replace mode, on a
/// sink that is at least once for the mode, or on a head another stream,
/// mode or cursor column published ([`SinkHead::check_identity`]); the error of the sink or of
/// `plan_with`. A copy that fails is never an error.
pub async fn run_plan_task<S, C, P, F, Fut>(
    sink: &S,
    copy: &C,
    task: &PlanTask,
    plan_with: F,
) -> Result<PlannedGeneration<P>, Error>
where
    S: Sink,
    C: CursorCopy,
    P: SourcePlan,
    F: FnOnce(Option<Cursor>) -> Fut,
    Fut: Future<Output = Result<P, Error>>,
{
    if task.incremental() && task.mode == LoadMode::Replace {
        return Err(Error::Invalid(
            "an incremental stream appends or merges; replace reads everything every run".into(),
        ));
    }
    if task.incremental() && sink.class(task.mode) == SinkClass::AtLeastOnce {
        return Err(Error::Invalid(
            "an incremental stream needs a sink that publishes exactly once for its mode".into(),
        ));
    }
    check_merge(sink.class(task.mode), task.mode, &task.unique_key)?;
    let head = sink.read_cursor().await?;
    // A cursor means something only to the stream, mode and column that
    // stored it: never plan from another's.
    if let Some(h) = &head {
        h.check_identity(&task.identity())?;
    }
    // The copy is a cache: one that cannot be read is repaired like one that
    // differs, and one that cannot be written never stops the stream.
    let repaired_copy = match copy.read(&task.stream).await {
        Ok(copied) if copied == head => false,
        _ => copy.write(&task.stream, head.as_ref()).await.is_ok(),
    };
    let from = if task.incremental() {
        head.as_ref().and_then(|h| h.cursor.clone())
    } else {
        None
    };
    let plan = plan_with(from.clone()).await?;
    let (cursor_to, publish) = if task.incremental() {
        match plan.bound() {
            Some(b) if Some(&b) != from.as_ref() => (Some(b), true),
            _ => (from.clone(), false),
        }
    } else {
        (None, true)
    };
    Ok(PlannedGeneration {
        stream: task.stream.clone(),
        generation: task.generation.clone(),
        mode: task.mode,
        cursor_column: task.cursor_column.clone(),
        unique_key: task.unique_key.clone(),
        from,
        replaces: head.map(|h| h.commit_id),
        cursor_to,
        publish,
        repaired_copy,
        plan,
    })
}

#[cfg(test)]
#[allow(clippy::unwrap_used, reason = "tests")]
mod tests {
    use dexaflow_engine_core::{LoadMode, SinkClass};

    use super::check_merge;

    #[test]
    fn a_merge_needs_a_key_and_a_transactional_sink() {
        let key = ["id".to_owned()];
        assert!(check_merge(SinkClass::Transactional, LoadMode::Merge, &key).is_ok());
        for class in [SinkClass::Idempotent, SinkClass::AtLeastOnce] {
            let e = check_merge(class, LoadMode::Merge, &key).unwrap_err();
            assert!(e.to_string().contains("cannot merge"), "{class:?}: {e}");
        }
        let e = check_merge(SinkClass::Transactional, LoadMode::Merge, &[]).unwrap_err();
        assert!(e.to_string().contains("needs unique_key"), "{e}");
        for mode in [LoadMode::Append, LoadMode::Replace] {
            assert!(check_merge(SinkClass::Transactional, mode, &[]).is_ok());
            let e = check_merge(SinkClass::Transactional, mode, &key).unwrap_err();
            assert!(e.to_string().contains("for mode merge"), "{mode:?}: {e}");
        }
    }
}
