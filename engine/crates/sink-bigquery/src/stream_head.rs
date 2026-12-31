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

use dexaflow_engine_core::{Error, HeadVersion, StreamHead, StreamHeadStore, StreamRef};
use sha2::{Digest, Sha256};

use crate::warehouse::{HeadWrite, PublishOutcome, StoredHead, Warehouse};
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
}

impl<W: Warehouse> BigQueryStreamHeads<W> {
    /// The stream head of `stream`, in a table of the dataset of `beside`
    /// (any target of the stream): `_dexaflow_stream_<name>_<hash>_head`,
    /// where the hash covers tenant, DAG and stream, so two streams never
    /// share a row and publishes to different streams never contend.
    ///
    /// # Errors
    ///
    /// [`Error::Invalid`] when the derived name is not a table name.
    pub fn new(warehouse: W, beside: &TableId, stream: &StreamRef) -> Result<Self, Error> {
        let key = hash(stream);
        let name: String = stream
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
        })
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

/// The first 16 hex characters of a hash of the stream's parts.
fn hash(stream: &StreamRef) -> String {
    short_hash([stream.tenant(), stream.dag(), stream.stream()])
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
    /// never taken for a conflict and never repeated.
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
                Ok(PublishOutcome::Applied | PublishOutcome::AlreadyApplied) => return Ok(done),
                Err(Error::Conflict) => {
                    // A run of this write that committed before a lost
                    // reply makes a later run see its own row.
                    return if is_write(self.stored().await?.as_ref(), &w) {
                        Ok(done)
                    } else {
                        Err(Error::Conflict)
                    };
                }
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
