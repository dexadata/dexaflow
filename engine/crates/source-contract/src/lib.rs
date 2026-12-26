//! The source side of the connector contract of Dexa Engine (ADR 0129 item
//! 1), shared by the sources: the values a plan records, the pure decisions
//! every source makes the same way (ADR 0128 items 2, 3 and 7), and the
//! trait a source implements.
//!
//! A source keeps what only it knows: its split type, its column type
//! table and how it gathers statistics. Everything here is serializable,
//! because the plan task writes the plan to the stream's manifest and the
//! data task reads it back. When the engine's core crate owns the contract
//! for every connector, this crate moves there unchanged.
//!
//! Experimental: nothing in Dexaflow calls it yet.
#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used, clippy::panic))]

pub mod civil;
mod decide;
mod schema;
mod values;

pub use decide::{
    choose_view, estimate_seconds, lower_bound, reader_connections, split_count, task_connections,
    upper_bound,
};
pub use schema::{PlanColumn, SchemaChange, first_difference, reconcile_schema};
pub use values::{
    BatchLimits, ConnectionLimits, CursorValue, Estimate, Mode, OnSchemaChange, SourceCost,
    ViewKind, Window,
};

use std::future::Future;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;

/// A source of the engine (ADR 0129 item 1): `discover`, `plan`, and the
/// reads of a plan through a session.
pub trait Source {
    /// What a stream asks to read.
    type Request;
    /// A relation or dataset the source can read, with its columns.
    type Relation;
    /// What a plan fixed for every read of the stream.
    type Plan;
    /// An open read of one plan; splits are read through it.
    type Session;
    /// The error of every call.
    type Error: std::error::Error + Send + Sync + 'static;

    /// Lists what the source can read and the schemas.
    fn discover(&self) -> impl Future<Output = Result<Vec<Self::Relation>, Self::Error>> + Send;

    /// Fixes the view, the schema and the splits of one stream.
    fn plan(
        &self,
        request: &Self::Request,
    ) -> impl Future<Output = Result<Self::Plan, Self::Error>> + Send;

    /// Opens the read of a plan.
    fn open(
        &self,
        plan: &Self::Plan,
    ) -> impl Future<Output = Result<Self::Session, Self::Error>> + Send;
}

/// The read of one split: Arrow batches pulled one at a time, so the caller
/// sets the pace (backpressure) and the reader never holds more than its
/// declared memory.
pub trait SplitRead {
    /// The error of every call.
    type Error: std::error::Error + Send + Sync + 'static;

    /// The schema of every batch: the plan's.
    fn schema(&self) -> SchemaRef;

    /// The next batch, or `None` at the end of the split.
    fn next_batch(
        &mut self,
    ) -> impl Future<Output = Result<Option<RecordBatch>, Self::Error>> + Send;

    /// Rows handed out so far.
    fn rows(&self) -> u64;
}
