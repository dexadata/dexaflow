//! Dexa Engine core: the identities and records of the stream commit
//! protocol (ADR 0127) and the connector contract (ADR 0129).
//!
//! Nothing here touches storage. A sink crate implements [`Sink`], a source
//! crate implements [`Source`], and the drivers of the data and commit tasks
//! are written against the two traits only.

mod change;
mod error;
mod ids;
mod log_head;
mod log_source;
mod observer;
mod records;
mod sink;
mod source;

pub use change::{COMMIT_TS, OP, Op, POSITION, SEQ, UNCHANGED, XID, changelog_schema};
pub use error::{BoxError, Error};
pub use ids::{Attempt, CommitId, Generation, StreamRef, check_name};
pub use log_head::{
    HeadVersion, LOG_HEAD_MAX_BYTES, LOG_HEAD_WARN_BYTES, PositionOrder, Snapshot, StreamHead,
    StreamHeadStore, TableHead,
};
pub use log_source::{LogEvent, LogReader, LogSource, LogTable};
pub use observer::{NoObserver, Step, StepObserver};
pub use records::{
    Capture, ColumnStats, CommitPlan, Cursor, DoneMarker, Expected, FORMAT, LoadMode, Manifest,
    SinkHead, StagedFile, StreamIdentity, schema_fingerprint,
};
pub use sink::{CommitOutcome, CommitStatus, Sink, SinkClass, StagedWriter};
pub use source::{Estimate, Session, Source, SourceCost, SourcePlan, ViewKind};
