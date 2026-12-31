//! The named steps of the commit protocol, and the hook that sees each one.
//!
//! Every step is reported after it completed, so "before step N" is "after
//! step N - 1". The kill injection suite (ADR 0127 item 13) stops a process
//! at each of them; a production build reports them to logs and metrics.

use std::fmt;

/// One step of a data task or a commit task.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Step {
    /// A data task started, before it touched storage.
    DataStarted,
    /// A data task wrote one more batch into its current file.
    BatchWritten(u64),
    /// A data task finished file number N (its footer is written).
    FileFinished(u64),
    /// A data task wrote its done marker; next it returns the marker path.
    MarkerWritten,
    /// A commit task started.
    CommitStarted,
    /// A commit task read every marker it was given.
    MarkersRead,
    /// The sink wrote the generation's manifest; nothing is visible yet.
    ManifestWritten,
    /// The sink wrote everything the new state of the sink needs except
    /// the one write that publishes it; still nothing is visible.
    SnapshotWritten,
    /// The sink published: readers now see the generation.
    Published,
    /// The commit task deleted the generation's orphans.
    CleanedUp,
    /// The commit task wrote Dexaflow's copy of the sink's cursor (ADR 0127
    /// item 8).
    CursorCopied,
    /// A capture task stored the stream head: every table reached its
    /// position. The source is not told yet.
    StreamHeadStored,
    /// A capture task told the source that the stream head's position is
    /// stored.
    SourceAcknowledged,
}

impl fmt::Display for Step {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::DataStarted => f.write_str("data_started"),
            Self::BatchWritten(n) => write!(f, "batch_written:{n}"),
            Self::FileFinished(n) => write!(f, "file_finished:{n}"),
            Self::MarkerWritten => f.write_str("marker_written"),
            Self::CommitStarted => f.write_str("commit_started"),
            Self::MarkersRead => f.write_str("markers_read"),
            Self::ManifestWritten => f.write_str("manifest_written"),
            Self::SnapshotWritten => f.write_str("snapshot_written"),
            Self::Published => f.write_str("published"),
            Self::CleanedUp => f.write_str("cleaned_up"),
            Self::CursorCopied => f.write_str("cursor_copied"),
            Self::StreamHeadStored => f.write_str("stream_head_stored"),
            Self::SourceAcknowledged => f.write_str("source_acknowledged"),
        }
    }
}

/// Sees every step as it completes. It must not fail and should be cheap.
pub trait StepObserver: Send + Sync {
    /// Called once each time `step` completes.
    fn reached(&self, step: Step);
}

/// An observer that does nothing.
#[derive(Debug, Default, Clone, Copy)]
pub struct NoObserver;

impl StepObserver for NoObserver {
    fn reached(&self, _step: Step) {}
}

#[cfg(test)]
mod tests {
    use super::{NoObserver, Step, StepObserver};

    #[test]
    fn steps_have_distinct_stable_names() {
        let names: Vec<String> = [
            Step::DataStarted,
            Step::BatchWritten(0),
            Step::BatchWritten(1),
            Step::FileFinished(0),
            Step::MarkerWritten,
            Step::CommitStarted,
            Step::MarkersRead,
            Step::ManifestWritten,
            Step::SnapshotWritten,
            Step::Published,
            Step::CleanedUp,
            Step::CursorCopied,
        ]
        .iter()
        .map(ToString::to_string)
        .collect();
        assert_eq!(
            names,
            [
                "data_started",
                "batch_written:0",
                "batch_written:1",
                "file_finished:0",
                "marker_written",
                "commit_started",
                "markers_read",
                "manifest_written",
                "snapshot_written",
                "published",
                "cleaned_up",
                "cursor_copied"
            ]
        );
        NoObserver.reached(Step::Published);
    }
}
