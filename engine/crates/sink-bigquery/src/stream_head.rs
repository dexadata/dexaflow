//! The stream head of a log capture stream that loads into BigQuery: one
//! row of a table of its own, beside the stream's targets (the
//! [`StreamHeadStore`] of the core contract).
//!
//! Each table of the stream keeps its [`dexaflow_engine_core::TableHead`]
//! in its target's head row, written by the publish. The stream head is
//! written after them, by a conditional write of its own row: the write
//! applies only if the row still has the version the attempt read and no
//! newer epoch, in one transaction, so two attempts cannot both move it.

use std::fmt::Write as _;

use std::sync::Mutex;

use dexaflow_engine_core::{Error, HeadVersion, StreamHead, StreamHeadStore, StreamIdentity};
use sha2::{Digest, Sha256};

use crate::warehouse::{HeadWrite, JobCost, PublishOutcome, StoredHead, Warehouse};
use crate::{MAX_PUBLISH_RUNS, TableId, names};

/// How many characters of the stream's name the table name keeps; the
/// hash after it tells streams apart.
const NAME_CHARS: usize = 64;

/// The stream head of one log capture stream, kept in BigQuery.
#[derive(Debug)]
pub struct BigQueryStreamHeads<W> {
    warehouse: W,
    table: TableId,
    key: String,
    /// What the last write's job cost, when the warehouse knows.
    cost: Mutex<Option<JobCost>>,
}

impl<W: Warehouse> BigQueryStreamHeads<W> {
    /// The stream head of the stream `identity` names, in a table of the
    /// dataset of `beside` (any target of the stream):
    /// `_dexaflow_stream_<name>_<hash>_head`, where the hash covers the
    /// whole identity (tenant, DAG, stream, mode, capture), so two streams
    /// never share a row, and writes of different streams never contend:
    /// BigQuery aborts a transaction on a conflict per table.
    ///
    /// # Errors
    ///
    /// [`Error::Invalid`] when the derived name is not a table name.
    pub fn new(warehouse: W, beside: &TableId, identity: &StreamIdentity) -> Result<Self, Error> {
        let key = hash(identity)?;
        let name: String = identity
            .stream
            .stream()
            .chars()
            .take(NAME_CHARS)
            .map(|c| if c.is_ascii_alphanumeric() { c } else { '_' })
            .collect();
        let table = beside.sibling(&format!("_dexaflow_stream_{name}_{key}_head"))?;
        Ok(Self {
            warehouse,
            table,
            key,
            cost: Mutex::new(None),
        })
    }

    /// What the last write cost, as metric attributes the caller sets on
    /// its span (the names [`crate::BigQuerySink`] uses for a publish):
    /// every write is a query job billed by the bytes it reads.
    #[must_use]
    pub fn write_attributes(&self) -> Vec<(&'static str, u64)> {
        let cost = *self
            .cost
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        cost.map_or_else(Vec::new, |c| {
            vec![
                ("dexaflow.sink.bytes_billed", c.bytes_billed),
                ("dexaflow.sink.slot_ms", c.slot_ms),
            ]
        })
    }

    /// Drops the table, for a stream removed from its DAG: nothing reads
    /// a head whose stream is gone, and the table would stay otherwise.
    ///
    /// # Errors
    ///
    /// [`Error::Store`] when the service fails.
    pub async fn remove(&self) -> Result<(), Error> {
        self.warehouse.drop_table(&self.table).await
    }

    fn record_cost(&self, job_id: &str) {
        *self
            .cost
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = self.warehouse.job_cost(job_id);
    }

    /// The table that holds the row.
    #[must_use]
    pub fn table(&self) -> &TableId {
        &self.table
    }

    /// The warehouse.
    #[must_use]
    pub fn warehouse(&self) -> &W {
        &self.warehouse
    }

    /// The job id of one run of `w`: a repeated id answers what its job
    /// did, so it names the write itself, its text included, and never
    /// another write of the same version.
    fn job_id(&self, w: &HeadWrite, run: u32) -> String {
        format!(
            "dexaflow_streamhead_{}_{}_{}_{}_{run}",
            self.key,
            w.epoch,
            w.version,
            short_hash([w.head.as_str()])
        )
    }

    async fn stored(&self) -> Result<Option<StoredHead>, Error> {
        self.warehouse.stream_head(&self.table).await
    }
}

/// The first 16 hex characters of a hash of the stream's identity.
fn hash(identity: &StreamIdentity) -> Result<String, Error> {
    let text = serde_json::to_string(identity)
        .map_err(|e| Error::Invalid(format!("stream identity: {e}")))?;
    Ok(short_hash([text.as_str()]))
}

/// The first 16 hex characters of a hash of `parts`, each length prefixed.
fn short_hash<'a>(parts: impl IntoIterator<Item = &'a str>) -> String {
    let mut h = Sha256::new();
    for part in parts {
        h.update(part.len().to_be_bytes());
        h.update(part.as_bytes());
    }
    h.finalize().iter().take(8).fold(String::new(), |mut s, b| {
        let _ = write!(s, "{b:02x}");
        s
    })
}

fn version_of(found: &HeadVersion) -> Result<u64, Error> {
    found
        .0
        .parse()
        .map_err(|_| Error::Invalid(format!("{} is not a BigQuery stream head version", found.0)))
}

fn is_write(stored: Option<&StoredHead>, w: &HeadWrite) -> bool {
    stored.is_some_and(|s| s.version == w.version && s.head == w.head)
}

impl<W: Warehouse> StreamHeadStore for BigQueryStreamHeads<W> {
    async fn read(&self) -> Result<Option<(StreamHead, HeadVersion)>, Error> {
        let Some(stored) = self.warehouse.stream_head(&self.table).await? else {
            return Ok(None);
        };
        let head = StreamHead::decode(&stored.head)?;
        if head.epoch != stored.epoch {
            return Err(Error::Invalid(format!(
                "{} records epoch {} beside a head of epoch {}",
                self.table.key(),
                stored.epoch,
                head.epoch
            )));
        }
        Ok(Some((head, HeadVersion(stored.version.to_string()))))
    }

    /// Writes the row, asking a run whose reply was lost again under the
    /// same job id first, and reading the row back before a new run: a
    /// write that committed and lost its reply is found there, so it is
    /// never taken for a conflict and never repeated. A write that lost to
    /// a concurrent one is a conflict, never a retry.
    ///
    /// The row refuses an older epoch, behind the check of
    /// [`StreamHead::advance`], and lets an equal one write: within one
    /// attempt the version read decides, so a second head from a stale
    /// read conflicts on the version and never overwrites the first.
    async fn replace(
        &self,
        found: Option<&HeadVersion>,
        next: &StreamHead,
    ) -> Result<HeadVersion, Error> {
        let found = found.map(version_of).transpose()?;
        let w = HeadWrite {
            table: self.table.clone(),
            found,
            version: found.map_or(Ok(1), |f| {
                f.checked_add(1)
                    .ok_or_else(|| Error::Invalid("stream head version overflow".into()))
            })?,
            epoch: next.epoch,
            head: next.encode()?,
        };
        let done = HeadVersion(w.version.to_string());
        let mut last = None;
        for run in 0..MAX_PUBLISH_RUNS {
            let id = self.job_id(&w, run);
            names::check_job_id(&id)?;
            let mut result = self.warehouse.replace_stream_head(&id, &w).await;
            if matches!(result, Err(Error::Store(_))) {
                result = self.warehouse.replace_stream_head(&id, &w).await;
            }
            match result {
                Ok(PublishOutcome::Applied | PublishOutcome::AlreadyApplied) => {
                    self.record_cost(&id);
                    return Ok(done);
                }
                // The row moved, or a concurrent write on the table won:
                // this attempt lost the race and replans, never retries
                // into a loop. A run of this very write that committed
                // before a lost reply is the one exception, and the row
                // shows it.
                Err(Error::Conflict) => {
                    return if is_write(self.stored().await?.as_ref(), &w) {
                        Ok(done)
                    } else {
                        Err(Error::Conflict)
                    };
                }
                // The reply was lost or the service failed: the row tells
                // whether the write applied.
                Err(Error::Store(e)) => {
                    let stored = self.stored().await?;
                    if is_write(stored.as_ref(), &w) {
                        return Ok(done);
                    }
                    if stored.map(|s| s.version) != found {
                        return Err(Error::Conflict);
                    }
                    last = Some(e);
                }
                Err(e) => return Err(e),
            }
        }
        Err(Error::Store(
            last.unwrap_or_else(|| "stream head write never ran".into()),
        ))
    }
}
