//! The object storage source of Dexa Engine (ADR 0128, ADR 0129): Parquet
//! and CSV files under a prefix of a bucket, a container or a local folder.
//!
//! A plan lists the dataset's files once with their versions and fixes the
//! schema and the splits ([`source::Plan`]); every read is pinned to the
//! listed version, so a file rewritten after the plan fails the read
//! instead of changing it ([`store`]). Parquet is decoded by the Arrow
//! reader of the `parquet` crate, one range of row groups at a time; CSV
//! streams through the record decoder of `arrow-csv` and every declared
//! column is parsed strictly ([`types`]). Incremental streams select files
//! by their last modified time: the top of the window is the store's newest
//! time or the clock minus the safety lag, and files inside the lag before
//! the previous bound are read again (ADR 0128 item 3), so an append sink
//! sees them twice unless it merges by key. The lag must cover the longest
//! upload (S3 dates a multipart upload by its start) and the skew between
//! this clock and the store's.
//!
//! Experimental: nothing in Dexaflow calls it yet. Compressed CSV is not
//! read yet.
#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used, clippy::panic))]

pub mod csv;
pub mod error;
pub mod plan;
pub mod source;
pub mod store;
pub mod types;

pub use csv::CsvOptions;
/// The connector contract of the engine core, which this crate implements.
pub use dexaflow_engine_core::{
    Estimate, NameFold, Session, Source, SourceCost, SourcePlan, ViewKind,
};
pub use dexaflow_source_contract::{
    BatchLimits, ConnectionLimits, CursorValue, Mode, OnSchemaChange, Window,
};
pub use error::{Error, Result};
pub use object_store;
pub use plan::{FileKind, Part, Split};
pub use source::{
    FileCursor, Format, LAST_MODIFIED, MAX_READ_IN_LAG, ObjectStoreSession, ObjectStoreSource,
    Plan, PlanRequest, Relation, SplitReader,
};
pub use store::{PlannedObject, ReadObject, Store};
pub use types::{CsvType, PlannedColumn};
