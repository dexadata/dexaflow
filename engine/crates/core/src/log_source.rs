//! The source side of a log capture stream: a reader of the source's
//! transaction log that the capture driver consumes. Every source (the
//! Postgres WAL, the MySQL binlog, ...) implements these two traits and
//! nothing else; batching, heads, publishing and acknowledging belong to
//! the driver.

use std::future::Future;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;

use crate::{Error, PositionOrder};

/// A captured table as the reader sees it now.
#[derive(Debug, Clone, PartialEq)]
pub struct LogTable {
    /// The source's qualified name, as the stream head records it.
    pub table: String,
    /// The table's columns, with the source's own nullability, in the
    /// engine's type map: the same types the scheduled read of the table
    /// gives.
    pub schema: SchemaRef,
    /// The key columns, in key order; empty when the table has none.
    pub key: Vec<String>,
}

/// One step of the log, in commit order.
#[derive(Debug, Clone, PartialEq)]
pub enum LogEvent {
    /// A table's shape, sent before the first rows of the table and again
    /// whenever it changes.
    Table(LogTable),
    /// A transaction that committed starts. A reader sends only
    /// transactions that committed, whole, one after the other, never
    /// interleaved: `Begin`, its rows, `Commit`.
    Begin {
        /// The commit position: a reader started from here sends nothing
        /// of this transaction or an earlier one. Known at the start so
        /// the driver can skip what a table already holds.
        position: String,
        /// The source's commit time, microseconds since the Unix epoch.
        commit_micros: Option<i64>,
        /// The source's transaction id (Postgres xid, MySQL GTID).
        xid: Option<String>,
    },
    /// Rows the open transaction changed in one table. The batch has the
    /// columns of the last [`LogEvent::Table`] of that table, then
    /// [`crate::OP`] and [`crate::UNCHANGED`]; the driver adds the other
    /// change columns. A key change is a delete row with the old key
    /// followed by an insert row.
    Rows {
        /// The table.
        table: String,
        /// The rows, in the order the transaction made them.
        batch: RecordBatch,
    },
    /// The open transaction is whole.
    Commit {
        /// The position its `Begin` gave.
        position: String,
    },
    /// Nothing of the captured tables is pending up to `position`. The
    /// driver may move the stream head there with no rows, which is how
    /// an idle source lets go of its log.
    Idle {
        /// The position reached.
        position: String,
    },
}

/// An open read of the log.
///
/// The driver drops a [`LogReader::next`] it is still waiting on when it
/// is told to stop, and calls [`LogReader::consumed`] after that. A reader
/// therefore loses nothing when `next` is dropped unfinished: an event is
/// either returned or still to come from the next call.
pub trait LogReader: Send {
    /// The next event. It waits while the log has nothing new, and
    /// answers [`LogEvent::Idle`] from time to time while it waits.
    ///
    /// # Errors
    ///
    /// [`Error::Store`] when the connection fails: the driver starts
    /// again from the heads. A failed read is never the end of the data.
    /// [`Error::LogGap`] when the source dropped log the reader needs.
    fn next(&mut self) -> impl Future<Output = Result<LogEvent, Error>> + Send;

    /// Tells the source that everything up to `position` is stored, so it
    /// may drop that log. The driver calls it only after the stream head
    /// holds `position`. A source that keeps its log by time, not by
    /// reader, does nothing.
    ///
    /// # Errors
    ///
    /// [`Error::Store`] when the connection fails.
    fn consumed(&mut self, position: &str) -> impl Future<Output = Result<(), Error>> + Send;
}

/// A source whose transaction log can be captured. It orders its own
/// positions ([`PositionOrder`]).
pub trait LogSource: PositionOrder + Send + Sync {
    /// The open read.
    type Reader: LogReader;

    /// The position a stream with no head starts from: the end of the log
    /// now. Everything committed after it is sent by a reader started
    /// from it.
    ///
    /// # Errors
    ///
    /// [`Error::Store`] when the connection fails; [`Error::Invalid`] when
    /// the source is not set up for capture, naming what to change.
    fn start_position(&self) -> impl Future<Output = Result<String, Error>> + Send;

    /// Opens the log after `from` for `tables`.
    ///
    /// # Errors
    ///
    /// [`Error::LogGap`] when the source no longer holds the log after
    /// `from`: the stream stops for good and waits for a new snapshot.
    /// [`Error::Store`] when the connection fails.
    fn open(
        &self,
        from: &str,
        tables: &[String],
    ) -> impl Future<Output = Result<Self::Reader, Error>> + Send;
}
