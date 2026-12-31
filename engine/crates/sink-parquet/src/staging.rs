//! The staging half of the Parquet sink, for sinks that load staged Parquet
//! files into another system (a warehouse) instead of publishing them as a
//! table: data task attempts write and mark files exactly as for the
//! Parquet sink (ADR 0127 items 3 and 4), and the other sink publishes.

use std::sync::Arc;

use arrow_schema::SchemaRef;
use dexaflow_engine_core::{
    Attempt, DoneMarker, Error, Generation, Sink, StagedFile, StepObserver, StreamRef,
};
use object_store::ObjectStore;
use object_store::path::Path;

use crate::layout::Layout;
use crate::{Clock, ParquetSink, ParquetWriter, WriterOptions};

/// Attempt scoped staging of Parquet files under one prefix of an object
/// store.
pub struct ParquetStaging {
    sink: ParquetSink,
}

impl ParquetStaging {
    /// Staging under `root` in `store`; `location` is the URI the loading
    /// system reads `root` by (`gs://bucket/prefix`).
    #[must_use]
    pub fn new(
        store: Arc<dyn ObjectStore>,
        root: Path,
        location: &str,
        options: WriterOptions,
    ) -> Self {
        Self {
            sink: ParquetSink::new(store, root, location, options),
        }
    }

    /// Reports the data task steps to `observer`.
    #[must_use]
    pub fn with_observer(mut self, observer: Arc<dyn StepObserver>) -> Self {
        self.sink = self.sink.with_observer(observer);
        self
    }

    /// Reads the time from `clock`, for the sweep's retention.
    #[must_use]
    pub fn with_clock(mut self, clock: Clock) -> Self {
        self.sink = self.sink.with_clock(clock);
        self
    }

    /// Deletes what attempts that never published left staged longer than
    /// the retention ago, when no sweep ran within the sweep interval, and
    /// returns what it deleted, or `None` when it is not due. As
    /// [`ParquetSink::sweep_if_due`]: the staging holds no table, so every
    /// staged file past the retention is an orphan.
    ///
    /// # Errors
    ///
    /// [`Error::Store`] when the backend fails.
    pub async fn sweep_if_due(&self) -> Result<Option<u64>, Error> {
        self.sink.sweep_if_due().await
    }

    /// Checks that the staging writes every column of `schema`, with the
    /// Parquet sink's type table (ADR 0128 item 6).
    ///
    /// # Errors
    ///
    /// As [`Sink::check_writable`].
    pub fn check_writable(&self, schema: &arrow_schema::Schema) -> Result<(), Error> {
        self.sink.check_writable(schema)
    }

    /// The writer of one data task attempt.
    ///
    /// # Errors
    ///
    /// As [`Sink::open`].
    pub async fn open(
        &self,
        stream: &StreamRef,
        generation: &Generation,
        attempt: &Attempt,
        schema: SchemaRef,
    ) -> Result<ParquetWriter, Error> {
        self.sink.open(stream, generation, attempt, schema).await
    }

    /// The done marker a data task returned.
    ///
    /// # Errors
    ///
    /// As [`Sink::read_marker`].
    pub async fn read_marker(&self, location: &str) -> Result<DoneMarker, Error> {
        self.sink.read_marker(location).await
    }

    /// Discards the staging of one attempt.
    ///
    /// # Errors
    ///
    /// As [`Sink::abort`].
    pub async fn abort(&self, generation: &Generation, attempt: &Attempt) -> Result<(), Error> {
        self.sink.abort(generation, attempt).await
    }

    /// Checks that every file exists with the size and checksum its marker
    /// recorded.
    ///
    /// # Errors
    ///
    /// [`Error::Stale`] when a file is missing or differs.
    pub async fn verify(&self, files: &[StagedFile]) -> Result<(), Error> {
        self.sink.verify(files).await
    }

    /// The URI of a staged file, as the loading system reads it.
    #[must_use]
    pub fn uri(&self, rel: &str) -> String {
        self.sink.layout.uri(rel)
    }

    /// Deletes everything `generation` staged, once the loading system holds
    /// a copy, and returns how many objects it deleted.
    ///
    /// # Errors
    ///
    /// [`Error::Store`] when the backend fails.
    pub async fn delete_generation(&self, generation: &Generation) -> Result<u64, Error> {
        let paths = self
            .sink
            .list_under(&Layout::generation_dir(generation))
            .await?;
        self.sink.delete_all(paths).await
    }
}

impl std::fmt::Debug for ParquetStaging {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ParquetStaging")
            .field("location", &self.sink.layout.location())
            .finish_non_exhaustive()
    }
}
