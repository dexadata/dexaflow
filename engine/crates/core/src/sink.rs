//! The sink side of the connector contract (ADR 0129 item 2).

use std::future::Future;

use arrow_array::RecordBatch;
use arrow_schema::{Schema, SchemaRef};

use crate::{
    Attempt, CommitId, DoneMarker, Error, Generation, LoadMode, Manifest, SinkHead, StreamRef,
};

/// What a sink guarantees for one load mode (ADR 0127 item 7).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SinkClass {
    /// Data, commit id and cursor are written in one transaction.
    Transactional,
    /// The publish is one conditional write that carries the commit id.
    Idempotent,
    /// Neither: a superseded commit attempt can apply twice. Merge and
    /// incremental modes are refused on it.
    AtLeastOnce,
}

/// What a commit did (ADR 0127 item 6).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CommitOutcome {
    /// This call published the generation.
    Applied,
    /// The commit id was already recorded; nothing changed.
    AlreadyApplied,
}

/// Whether a commit id is recorded in the sink.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommitStatus {
    /// The generation is published.
    Applied,
    /// A publish was attempted and the sink reports it failed for good.
    Failed,
    /// The sink has no record of the commit id.
    Absent,
}

/// The writer of one data task attempt.
pub trait StagedWriter: Send {
    /// Accepts one batch. It waits while the sink is busy (backpressure).
    ///
    /// # Errors
    ///
    /// [`Error::SchemaMismatch`] when the batch's schema is not the plan's;
    /// [`Error::Store`] when the backend fails.
    fn write(&mut self, batch: &RecordBatch) -> impl Future<Output = Result<(), Error>> + Send;

    /// Finishes every file, writes the done marker, and returns the
    /// marker's location: the value the data task returns.
    ///
    /// # Errors
    ///
    /// [`Error::Store`] when the backend fails.
    fn prepare(self) -> impl Future<Output = Result<String, Error>> + Send;

    /// Abandons the attempt: the file being written is dropped and no
    /// marker is written. Cleanup is best effort.
    fn abort(self) -> impl Future<Output = ()> + Send;
}

/// A sink connector.
pub trait Sink: Send + Sync {
    /// The writer of one attempt.
    type Writer: StagedWriter;

    /// The class this sink guarantees for `mode`.
    fn class(&self, mode: LoadMode) -> SinkClass;

    /// Checks that the sink writes every column of `schema`, the rows a
    /// stream's data tasks will stage, so a plan refuses what they could
    /// not write before any of them reads a row (ADR 0128 item 6). Every
    /// sink answers with its own type table.
    ///
    /// # Errors
    ///
    /// [`Error::SchemaMismatch`] naming every column the sink has no type
    /// for, with its type and a cast that works.
    fn check_writable(&self, schema: &arrow_schema::Schema) -> Result<(), Error>;

    /// Checks, before the plan of `generation` reads a row, that the
    /// backend gives the atomic publish this sink relies on, such as an
    /// object store that refuses to create an object that exists. Leaves
    /// nothing behind.
    ///
    /// # Errors
    ///
    /// [`Error::Invalid`] when the backend does not, naming it;
    /// [`Error::Store`] when the backend fails.
    fn check_publish(
        &self,
        generation: &Generation,
    ) -> impl Future<Output = Result<(), Error>> + Send;

    /// Prepares staging for one data task attempt. Every batch must have
    /// `schema`.
    ///
    /// # Errors
    ///
    /// [`Error::Store`] when the backend fails.
    fn open(
        &self,
        stream: &StreamRef,
        generation: &Generation,
        attempt: &Attempt,
        schema: SchemaRef,
    ) -> impl Future<Output = Result<Self::Writer, Error>> + Send;

    /// Reads the done marker at `location`, as a data task returned it.
    ///
    /// # Errors
    ///
    /// [`Error::Invalid`] when the location is not a marker of this sink;
    /// [`Error::Store`] when the backend fails.
    fn read_marker(&self, location: &str)
    -> impl Future<Output = Result<DoneMarker, Error>> + Send;

    /// The latest publish stored in the sink, or `None` before the first.
    ///
    /// # Errors
    ///
    /// [`Error::Store`] when the backend fails.
    fn read_cursor(&self) -> impl Future<Output = Result<Option<SinkHead>, Error>> + Send;

    /// Publishes `manifest` in one atomic step that applies only if its
    /// commit id is new and its precondition holds (ADR 0127 item 6).
    ///
    /// # Errors
    ///
    /// [`Error::Conflict`] when another generation published first;
    /// [`Error::Invalid`] when a listed file is missing or differs;
    /// [`Error::Store`] when the backend fails.
    fn commit(
        &self,
        manifest: &Manifest,
    ) -> impl Future<Output = Result<CommitOutcome, Error>> + Send;

    /// Whether `commit_id` is recorded.
    ///
    /// # Errors
    ///
    /// [`Error::Store`] when the backend fails.
    fn status(
        &self,
        commit_id: &CommitId,
    ) -> impl Future<Output = Result<CommitStatus, Error>> + Send;

    /// Discards the staging of one attempt.
    ///
    /// # Errors
    ///
    /// [`Error::Store`] when the backend fails.
    fn abort(
        &self,
        generation: &Generation,
        attempt: &Attempt,
    ) -> impl Future<Output = Result<(), Error>> + Send;

    /// Reclaims what the sink no longer needs (ADR 0127 item 9), when the
    /// sink's own schedule says it is due: the commit task calls this after
    /// every publish, so a sink must bound how often the work runs. Returns
    /// how many objects it deleted, or `None` when nothing ran. The default
    /// is a sink with nothing to reclaim.
    ///
    /// # Errors
    ///
    /// [`Error::Store`] when the backend fails.
    fn maintain(&self) -> impl Future<Output = Result<Option<u64>, Error>> + Send {
        async { Ok(None) }
    }

    /// What the last publish of this sink cost, as metric attributes the
    /// commit task sets on its span: name and value, such as the bytes a
    /// warehouse billed. The default is a sink that reports none.
    fn commit_attributes(&self) -> Vec<(&'static str, u64)> {
        Vec::new()
    }

    /// How the sink spells the column names it stores. A plan compares the
    /// names of [`Sink::published_columns`] with the source's through it.
    /// The default stores names as the stream spells them.
    fn name_fold(&self) -> crate::NameFold {
        crate::NameFold::Exact
    }

    /// The column names of the table the sink has published, in order, or
    /// `None` when it has published nothing. A plan reads them to apply the
    /// stream's schema policy before any row is read (ADR 0128 item 7).
    ///
    /// # Errors
    ///
    /// [`Error::Store`] when the backend fails.
    fn published_columns(&self) -> impl Future<Output = Result<Option<Vec<String>>, Error>> + Send;

    /// The Arrow schema of the table the sink has published, with the
    /// source type of each column in its field metadata
    /// ([`crate::SOURCE_TYPE_KEY`]) where the table keeps one, or `None`
    /// when it has published nothing or keeps no Arrow types (a warehouse
    /// table, whose types are the warehouse's own). A source without a
    /// schema of its own (MongoDB) takes its column kinds from it after the
    /// first publish (ADR 0128 item 7), so two samples that disagree do not
    /// retype a column.
    ///
    /// # Errors
    ///
    /// [`Error::Store`] when the backend fails.
    fn published_schema(&self) -> impl Future<Output = Result<Option<SchemaRef>, Error>> + Send {
        std::future::ready(Ok(None))
    }

    /// Fails unless the published table can take rows of `schema`, the
    /// schema a plan fixed for its data tasks. A sink that has published
    /// nothing takes any schema it can write. The plan calls this before
    /// any row is read, so a stream whose columns the table cannot take
    /// fails then and not at its commit.
    ///
    /// # Errors
    ///
    /// [`Error::SchemaMismatch`] naming the columns that differ;
    /// [`Error::Store`] when the backend fails.
    fn accepts(&self, schema: &Schema) -> impl Future<Output = Result<(), Error>> + Send;

    /// Deletes everything `generation` staged except the files its
    /// published manifest lists (ADR 0127 item 9), and returns how many
    /// objects it deleted.
    ///
    /// # Errors
    ///
    /// [`Error::Invalid`] when `commit_id` is not published, so nothing is
    /// deleted before a publish; [`Error::Store`] when the backend fails.
    fn cleanup(
        &self,
        generation: &Generation,
        commit_id: &CommitId,
    ) -> impl Future<Output = Result<u64, Error>> + Send;
}

#[cfg(test)]
#[allow(
    clippy::unused_async_trait_impl,
    reason = "a stand-in sink whose methods answer at once"
)]
mod tests {
    use super::*;

    /// A sink with nothing behind it, to read the trait's defaults.
    struct Bare;

    struct NoWriter;

    impl StagedWriter for NoWriter {
        async fn write(&mut self, _: &RecordBatch) -> Result<(), Error> {
            Ok(())
        }
        async fn prepare(self) -> Result<String, Error> {
            Ok(String::new())
        }
        async fn abort(self) {}
    }

    impl Sink for Bare {
        type Writer = NoWriter;
        fn class(&self, _: LoadMode) -> SinkClass {
            SinkClass::Transactional
        }
        fn check_writable(&self, _: &Schema) -> Result<(), Error> {
            Ok(())
        }
        fn check_publish(&self, _: &Generation) -> impl Future<Output = Result<(), Error>> + Send {
            std::future::ready(Ok(()))
        }
        async fn open(
            &self,
            _: &StreamRef,
            _: &Generation,
            _: &Attempt,
            _: SchemaRef,
        ) -> Result<NoWriter, Error> {
            Ok(NoWriter)
        }
        async fn read_marker(&self, l: &str) -> Result<DoneMarker, Error> {
            Err(Error::Invalid(l.to_owned()))
        }
        async fn read_cursor(&self) -> Result<Option<SinkHead>, Error> {
            Ok(None)
        }
        async fn commit(&self, _: &Manifest) -> Result<CommitOutcome, Error> {
            Ok(CommitOutcome::Applied)
        }
        async fn status(&self, _: &CommitId) -> Result<CommitStatus, Error> {
            Ok(CommitStatus::Absent)
        }
        async fn abort(&self, _: &Generation, _: &Attempt) -> Result<(), Error> {
            Ok(())
        }
        async fn published_columns(&self) -> Result<Option<Vec<String>>, Error> {
            Ok(None)
        }
        async fn accepts(&self, _: &Schema) -> Result<(), Error> {
            Ok(())
        }
        async fn cleanup(&self, _: &Generation, _: &CommitId) -> Result<u64, Error> {
            Ok(0)
        }
    }

    #[test]
    fn a_sink_that_reports_nothing_has_no_commit_attributes() {
        assert_eq!(Bare.commit_attributes(), Vec::new());
    }

    #[test]
    fn a_sink_without_arrow_types_publishes_no_schema() {
        let mut f = std::pin::pin!(Bare.published_schema());
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        assert!(matches!(
            f.as_mut().poll(&mut cx),
            std::task::Poll::Ready(Ok(None))
        ));
    }
}
