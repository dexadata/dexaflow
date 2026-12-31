//! What the sink asks of BigQuery, as operations rather than SQL, so the
//! protocol is tested against an in memory warehouse with the same rules
//! and the SQL against the real service (`tests/live.rs`).

use std::future::Future;

use dexaflow_engine_core::{CommitId, Cursor, Error, Expected, LoadMode, SinkHead, StreamIdentity};

use crate::TableId;

/// The tables of one target: the target itself, its head (one row: the
/// last commit and the stored cursor) and its commit log.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Tables {
    /// The table readers query.
    pub target: TableId,
    /// `_dexaflow_<table>_head`.
    pub head: TableId,
    /// `_dexaflow_<table>_log`.
    pub log: TableId,
}

impl Tables {
    /// The tables of `target`. Each target has its own head and log, so
    /// publishes to different targets never conflict.
    ///
    /// # Errors
    ///
    /// [`Error::Invalid`] when the derived names are too long.
    pub fn of(target: TableId) -> Result<Self, Error> {
        let head = target.sibling(&format!("_dexaflow_{}_head", target.table()))?;
        let log = target.sibling(&format!("_dexaflow_{}_log", target.table()))?;
        Ok(Self { target, head, log })
    }

    /// The staging table of one commit.
    ///
    /// # Errors
    ///
    /// [`Error::Invalid`] when the derived name is too long.
    pub fn stage(&self, commit_id: &CommitId) -> Result<TableId, Error> {
        self.target.sibling(&format!(
            "_dexaflow_{}_stage_{}",
            self.target.table(),
            commit_id
        ))
    }
}

/// The time unit of a partition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Granularity {
    /// One partition per hour (timestamp and datetime columns only).
    Hour,
    /// One partition per day.
    Day,
    /// One partition per month.
    Month,
    /// One partition per year.
    Year,
}

impl Granularity {
    /// The name BigQuery gives it, in SQL and in `timePartitioning.type`.
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::Hour => "HOUR",
            Self::Day => "DAY",
            Self::Month => "MONTH",
            Self::Year => "YEAR",
        }
    }
}

/// The time type of a partition column, from the staged schema.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TimeType {
    /// `DATE`.
    Date,
    /// `TIMESTAMP` (Arrow timestamp with a zone).
    Timestamp,
    /// `DATETIME` (Arrow timestamp without a zone).
    Datetime,
}

/// Time unit column partitioning of the target.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Partition {
    /// The column (dbt's `field`).
    pub field: String,
    /// Its time type.
    pub kind: TimeType,
    /// The partition unit.
    pub granularity: Granularity,
}

/// How the target is laid out when the sink creates it. An empty layout
/// leaves a target the sink finds as it is.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Layout {
    /// The partitioning, if any.
    pub partition: Option<Partition>,
    /// The clustering columns, at most four, in order.
    pub cluster: Vec<String>,
    /// Stage columns the target leaves out: the change columns a log
    /// capture merge keeps in the stage only (ADR 0127 amendment of
    /// 2026-12-31, item 6).
    pub omit: Vec<String>,
}

impl Layout {
    /// Whether the stream asks for nothing.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.partition.is_none() && self.cluster.is_empty()
    }
}

/// One publish: the transaction of ADR 0127 item 6.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Publish {
    /// The tables.
    pub tables: Tables,
    /// The loaded stage, or `None` for a generation without rows.
    pub stage: Option<TableId>,
    /// The columns, in the order the stage has them.
    pub columns: Vec<String>,
    /// Replace or append.
    pub mode: LoadMode,
    /// The precondition, checked against the head row.
    pub expected: Expected,
    /// The commit id, recorded in the log.
    pub commit_id: CommitId,
    /// The cursor the head row stores.
    pub cursor_to: Option<Cursor>,
    /// Who publishes, which the head row records (ADR 0127 amendment of
    /// 2026-12-30).
    pub identity: StreamIdentity,
    /// `tenant/dag/stream`, for the log.
    pub stream: String,
    /// The generation key, for the log.
    pub generation: String,
    /// Rows the generation publishes.
    pub rows: u64,
    /// How a merge matches its rows, for [`LoadMode::Merge`] only.
    pub merge: Option<MergeBy>,
}

/// How a merge publish matches the staged rows to the target's (ADR 0127
/// amendment of 2026-12-31).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MergeBy {
    /// The key columns, in order.
    pub key: Vec<String>,
    /// Whether the stage holds log changes (`_op`, `_seq`, `_unchanged`
    /// and the rest) rather than rows of a batch.
    pub changes: bool,
    /// The partition column to bound the merge by, when no row can change
    /// partition: it is a key column, or the stream declares it immutable.
    pub prune: Option<Partition>,
}

/// What a publish did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PublishOutcome {
    /// This transaction published.
    Applied,
    /// The log already had the commit id; nothing changed.
    AlreadyApplied,
}

/// What one job used, as BigQuery bills it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct JobCost {
    /// The bytes billed on demand (`statistics.query.totalBytesBilled`).
    pub bytes_billed: u64,
    /// The slot time in milliseconds (`statistics.totalSlotMs`).
    pub slot_ms: u64,
    /// Whether a merge that could prune by partition read the whole target,
    /// because a row of its commit had no partition value (a delete that
    /// carries only its key).
    pub merged_unpruned: bool,
}

/// One conditional write of a stream head row (the [`StreamHeadStore`] of
/// a log capture stream, ADR 0127 amendment for log capture).
///
/// [`StreamHeadStore`]: dexaflow_engine_core::StreamHeadStore
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeadWrite {
    /// The stream's head table: one row.
    pub table: TableId,
    /// The version the writer read, or `None` when it found no row.
    pub found: Option<u64>,
    /// The version the row gets: one past `found`, or 1.
    pub version: u64,
    /// The epoch of the attempt that writes. The row refuses an epoch older
    /// than the one it holds.
    pub epoch: u64,
    /// The head, as its JSON text.
    pub head: String,
}

/// A stream head row as stored.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredHead {
    /// The head, as its JSON text.
    pub head: String,
    /// Its version, one more on every write.
    pub version: u64,
    /// The epoch of the attempt that wrote it.
    pub epoch: u64,
}

/// What a family that keeps no stream head answers.
fn no_stream_head() -> Error {
    Error::Invalid("this warehouse keeps no stream head; log capture cannot use it".into())
}

/// The operations the BigQuery sink needs.
///
/// A job id names one job for good: a second call with the same id returns
/// what the first job did and never runs it again, and a failed job's id
/// cannot be reused. That is BigQuery's rule, and what makes a load
/// idempotent within one commit task attempt.
pub trait Warehouse: Send + Sync {
    /// The head row of `tables`, or `None` before the first publish.
    ///
    /// # Errors
    ///
    /// [`Error::Invalid`] when the head table holds more than one row;
    /// [`Error::Store`] when the service fails.
    fn head(&self, tables: &Tables)
    -> impl Future<Output = Result<Option<SinkHead>, Error>> + Send;

    /// Whether the log of `tables` records `commit_id`.
    ///
    /// # Errors
    ///
    /// [`Error::Store`] when the service fails.
    fn committed(
        &self,
        tables: &Tables,
        commit_id: &CommitId,
    ) -> impl Future<Output = Result<bool, Error>> + Send;

    /// Loads the Parquet files at `uris` into `stage`, replacing what it
    /// held, under the job id `job_id`, and returns the rows it loaded.
    ///
    /// # Errors
    ///
    /// [`Error::Invalid`] when the files cannot be loaded as they are;
    /// [`Error::Store`] when the service fails or the job id belongs to a
    /// failed job.
    fn load(
        &self,
        job_id: &str,
        uris: &[String],
        stage: &TableId,
    ) -> impl Future<Output = Result<u64, Error>> + Send;

    /// Creates the head and log tables when missing, and the target with
    /// the stage's schema and `layout` when missing. A target that exists
    /// must have `layout`, unless `layout` is empty.
    ///
    /// # Errors
    ///
    /// [`Error::Invalid`] when the target is missing and there is no stage
    /// to take its schema from, or exists with another layout than a
    /// non-empty `layout`; [`Error::Store`] when the service fails.
    fn prepare(
        &self,
        tables: &Tables,
        stage: Option<&TableId>,
        layout: &Layout,
    ) -> impl Future<Output = Result<(), Error>> + Send;

    /// Runs the publish transaction under the job id `job_id`.
    ///
    /// # Errors
    ///
    /// [`Error::Conflict`] when the precondition does not hold;
    /// [`Error::Invalid`] when the stage does not fit the target;
    /// [`Error::Store`] when the service fails, a concurrent transaction on
    /// the same tables won, or the job id belongs to a failed job.
    fn publish(
        &self,
        job_id: &str,
        publish: &Publish,
    ) -> impl Future<Output = Result<PublishOutcome, Error>> + Send;

    /// The column names of `table`, in order, or `None` when it does not
    /// exist.
    ///
    /// # Errors
    ///
    /// [`Error::Store`] when the service fails or the table has no schema.
    fn columns(
        &self,
        table: &TableId,
    ) -> impl Future<Output = Result<Option<Vec<String>>, Error>> + Send;

    /// What the job `job_id` this warehouse ran used, or `None` when it
    /// does not know. The default knows none.
    fn job_cost(&self, job_id: &str) -> Option<JobCost> {
        let _ = job_id;
        None
    }

    /// The stream head row of `table`, or `None` when the table or its row
    /// does not exist yet.
    ///
    /// # Errors
    ///
    /// [`Error::Invalid`] when the table holds more than one row or the
    /// warehouse keeps no stream head; [`Error::Store`] when the service
    /// fails.
    fn stream_head(
        &self,
        table: &TableId,
    ) -> impl Future<Output = Result<Option<StoredHead>, Error>> + Send {
        let _ = table;
        async { Err(no_stream_head()) }
    }

    /// Writes the stream head row under the job id `job_id`, creating the
    /// table when missing, if the row still has the version `write.found`
    /// (no row when `None`) and no newer epoch. A repeated call whose write
    /// is already stored answers `AlreadyApplied`.
    ///
    /// # Errors
    ///
    /// [`Error::Conflict`] when the row has another version or a newer
    /// epoch; [`Error::Invalid`] when the warehouse keeps no stream head;
    /// [`Error::Store`] when the service fails, a concurrent transaction on
    /// the table won, or the job id belongs to a failed job.
    fn replace_stream_head(
        &self,
        job_id: &str,
        write: &HeadWrite,
    ) -> impl Future<Output = Result<PublishOutcome, Error>> + Send {
        let _ = (job_id, write);
        async { Err(no_stream_head()) }
    }

    /// Drops `table` if it exists.
    ///
    /// # Errors
    ///
    /// [`Error::Store`] when the service fails.
    fn drop_table(&self, table: &TableId) -> impl Future<Output = Result<(), Error>> + Send;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_target_has_its_own_head_log_and_stages() {
        let t = Tables::of(TableId::new("p", "d", "orders").unwrap()).unwrap();
        assert_eq!(t.head.key(), "p.d._dexaflow_orders_head");
        assert_eq!(t.log.key(), "p.d._dexaflow_orders_log");
        let id = CommitId::parse(&"a".repeat(64)).unwrap();
        assert_eq!(
            t.stage(&id).unwrap().key(),
            format!("p.d._dexaflow_orders_stage_{}", "a".repeat(64))
        );
    }
}
