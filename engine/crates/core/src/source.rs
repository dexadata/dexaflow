//! The source side of the connector contract (ADR 0129 item 1).

use std::future::Future;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use futures::stream::BoxStream;

use crate::{Cursor, Error};

/// One table or object a source offers, with its schema.
#[derive(Debug, Clone)]
pub struct Discovered {
    /// The table or object name, as the source spells it.
    pub name: String,
    /// Its schema in Arrow types (the type table of ADR 0128).
    pub schema: SchemaRef,
}

/// How every data task and retry reads the same rows (ADR 0128).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum View {
    /// One snapshot, named by the source.
    Snapshot(String),
    /// A window bounded by cursors: rows after `from`, up to `to`.
    Window {
        /// Exclusive lower bound, `None` from the start.
        from: Option<Cursor>,
        /// Inclusive upper bound: the cursor the stream commits.
        to: Cursor,
    },
    /// The input does not change (files that are never rewritten).
    Immutable,
}

/// What `plan` fixes: the view, the schema and the splits.
#[derive(Debug, Clone)]
pub struct Plan<S> {
    /// The view every split reads.
    pub view: View,
    /// The schema every batch has.
    pub schema: SchemaRef,
    /// The cursor the stream commits: the plan's bound, never a value a
    /// read happened to reach.
    pub cursor_to: Option<Cursor>,
    /// The splits, one per data task or per parallel read.
    pub splits: Vec<S>,
}

/// A source connector.
pub trait Source: Send + Sync {
    /// One unit of reading, serialized into the plan task's return value.
    type Split: Send + Sync;

    /// Lists the tables or objects and their schemas.
    ///
    /// # Errors
    ///
    /// [`Error::Store`] when the source fails.
    fn discover(&self) -> impl Future<Output = Result<Vec<Discovered>, Error>> + Send;

    /// Fixes the view and the schema from the sink's stored cursor, chooses
    /// the upper bound, and cuts splits.
    ///
    /// # Errors
    ///
    /// [`Error::Store`] when the source fails.
    fn plan(
        &self,
        stored: Option<&Cursor>,
    ) -> impl Future<Output = Result<Plan<Self::Split>, Error>> + Send;

    /// Reads one split as Arrow batches, under backpressure and within
    /// [`Source::memory_budget`].
    ///
    /// # Errors
    ///
    /// [`Error::SchemaMismatch`] when the source no longer has the plan's
    /// schema; [`Error::Store`] when the source fails.
    fn read(
        &self,
        split: &Self::Split,
        view: &View,
        schema: SchemaRef,
    ) -> impl Future<Output = Result<BoxStream<'static, Result<RecordBatch, Error>>, Error>> + Send;

    /// The most memory, in bytes, one read holds.
    fn memory_budget(&self) -> u64;
}
