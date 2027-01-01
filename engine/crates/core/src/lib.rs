//! Dexa Engine core: the identities and records of the stream commit
//! protocol (ADR 0127) and the connector contract (ADR 0129).
//!
//! Nothing here touches storage. A sink crate implements [`Sink`], a source
//! crate implements [`Source`], and the drivers of the data and commit tasks
//! are written against the two traits only.

mod cancel;
mod change;
mod error;
mod ids;
mod log_head;
mod log_shape;
mod log_source;
mod names;
mod observer;
mod records;
mod sink;
mod source;

pub use cancel::{CancelReport, Registered, RemoteWork, StopReason, WorkRegistry};
pub use change::{COMMIT_TS, OP, Op, POSITION, SEQ, UNCHANGED, XID, changelog_schema};
pub use error::{BoxError, Error};

/// Field metadata key naming the source's own type of a column the source
/// read as text because its type table has no mapping for it (ADR 0128
/// item 6, amendment of 2026-12-30). A sink records it with the column.
pub const SOURCE_TYPE_KEY: &str = "dexaflow.source_type";
pub use ids::{Attempt, CommitId, Generation, StreamRef, check_name};
pub use log_head::{
    HeadVersion, Hold, LOG_HEAD_MAX_BYTES, LOG_HEAD_WARN_BYTES, PositionOrder, Snapshot,
    StreamHead, StreamHeadStore, TableHead,
};
pub use log_shape::{HeadColumn, columns_schema, fit, head_columns, widens};
pub use log_source::{LogChunk, LogEvent, LogReader, LogSource, LogTable};
pub use names::NameFold;
pub use observer::{NoObserver, Step, StepObserver};
pub use records::{
    Capture, ColumnStats, CommitPlan, Cursor, DoneMarker, Expected, FORMAT, LoadMode, Manifest,
    SinkHead, StagedFile, StreamIdentity, schema_fingerprint,
};
pub use sink::{CommitOutcome, CommitStatus, Sink, SinkClass, StagedWriter};
pub use source::{Estimate, Session, Source, SourceCost, SourcePlan, ViewKind};
