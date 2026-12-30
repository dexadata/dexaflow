//! Dexa Engine core: the identities and records of the stream commit
//! protocol (ADR 0127) and the connector contract (ADR 0129).
//!
//! Nothing here touches storage. A sink crate implements [`Sink`], a source
//! crate implements [`Source`], and the drivers of the data and commit tasks
//! are written against the two traits only.

mod cancel;
mod error;
mod ids;
mod observer;
mod records;
mod sink;
mod source;

pub use cancel::{CancelReport, Registered, RemoteWork, StopReason, WorkRegistry};
pub use error::{BoxError, Error};

/// Field metadata key naming the source's own type of a column the source
/// read as text because its type table has no mapping for it (ADR 0128
/// item 6, amendment of 2026-12-30). A sink records it with the column.
pub const SOURCE_TYPE_KEY: &str = "dexaflow.source_type";
pub use ids::{Attempt, CommitId, Generation, StreamRef, check_name};
pub use observer::{NoObserver, Step, StepObserver};
pub use records::{
    ColumnStats, CommitPlan, Cursor, DoneMarker, Expected, FORMAT, LoadMode, Manifest, SinkHead,
    StagedFile, StreamIdentity, schema_fingerprint,
};
pub use sink::{CommitOutcome, CommitStatus, Sink, SinkClass, StagedWriter};
pub use source::{Estimate, Session, Source, SourceCost, SourcePlan, ViewKind};
