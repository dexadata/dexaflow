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
    /// Every row of `table` was removed at the source at once
    /// (`TRUNCATE`), inside the open transaction. Rows of the table
    /// before this event in the transaction were removed by it; rows
    /// after it were written to the empty table.
    Truncated {
        /// The table.
        table: String,
    },
    /// The log can no longer give the changes of `table`: it was renamed,
    /// dropped or replaced, or rows left it without being logged. The
    /// reader sends no more rows of it. The other tables go on.
    Held {
        /// The table.
        table: String,
        /// Why, in a few words an operator reads: `gone`, `replaced`,
        /// `rows removed without a log record`.
        reason: String,
    },
}

/// One chunk of a table's initial load.
#[derive(Debug, Clone, PartialEq)]
pub struct LogChunk {
    /// Rows of the table in key order, in the layout of
    /// [`LogEvent::Rows`], every one with the operation
    /// [`crate::Op::Read`].
    pub batch: RecordBatch,
    /// The key the next chunk starts after, as the source writes it;
    /// `None` when this chunk reached the end of the table.
    pub next: Option<String>,
    /// A log position the chunk was read before: every transaction the
    /// rows show committed before it.
    pub as_of: String,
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

    /// The shape of `table` now, as a reader would send it: the driver
    /// asks before an initial load, when the log may not have named the
    /// table yet.
    ///
    /// # Errors
    ///
    /// [`Error::Invalid`] when the table cannot be captured;
    /// [`Error::Store`] when the connection fails.
    fn table(&self, table: &str) -> impl Future<Output = Result<LogTable, Error>> + Send;

    /// Reads up to `rows` rows of `table` in key order, after the key
    /// `after` (from the start without it), as the table is now: a plain
    /// read, with no lock and no write on the source. The driver calls it
    /// only between transactions and stages the rows before any change it
    /// reads afterwards, so the log replayed over the chunks gives the
    /// table. Only a table with a key is read in chunks.
    ///
    /// # Errors
    ///
    /// [`Error::Invalid`] when `after` is not a key of the table;
    /// [`Error::Store`] when the connection fails, or when the table
    /// changed shape since `table` was taken: the next attempt asks for
    /// its shape again.
    fn chunk(
        &self,
        table: &LogTable,
        after: Option<&str>,
        rows: u64,
    ) -> impl Future<Output = Result<LogChunk, Error>> + Send;
}
