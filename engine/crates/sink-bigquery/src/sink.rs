//! The BigQuery sink: the [`Sink`] contract on top of Parquet staging and a
//! [`Warehouse`].

use std::sync::Arc;

use arrow_schema::SchemaRef;
use dexaflow_engine_core::{
    Attempt, CommitId, CommitOutcome, CommitStatus, DoneMarker, Error, FORMAT, Generation,
    LoadMode, Manifest, NoObserver, Sink, SinkClass, SinkHead, Step, StepObserver, StreamRef,
};
use dexaflow_sink_parquet::{ParquetStaging, ParquetWriter};
use serde::Deserialize;

use crate::warehouse::{Publish, PublishOutcome, Tables, Warehouse};
use crate::{TableId, names};

/// How many times one commit task attempt runs the publish transaction when
/// a concurrent transaction on the same tables won. Each run has a job id
/// of its own, since a failed job's id cannot be reused.
pub const MAX_PUBLISH_RUNS: u32 = 4;

/// The BigQuery sink of one stream: data tasks stage Parquet files on
/// object storage, and the commit loads them into a stage table and
/// publishes them into the target in one transaction that records the
/// commit id and the cursor (ADR 0127 items 6 and 7, *transactional*).
pub struct BigQuerySink<W> {
    warehouse: W,
    staging: ParquetStaging,
    tables: Tables,
    attempt: (u32, u64),
    observer: Arc<dyn StepObserver>,
}

impl<W: Warehouse> BigQuerySink<W> {
    /// A sink that loads into `target`, staging under `staging`.
    ///
    /// # Errors
    ///
    /// [`Error::Invalid`] when the target's derived table names are too
    /// long.
    pub fn new(warehouse: W, staging: ParquetStaging, target: TableId) -> Result<Self, Error> {
        Ok(Self {
            warehouse,
            staging,
            tables: Tables::of(target)?,
            attempt: (0, 0),
            observer: Arc::new(NoObserver),
        })
    }

    /// The try number and attempt epoch of the commit task that uses this
    /// sink: every job id it starts is derived from them and the commit id
    /// (ADR 0127 item 7), so a retried call inside the attempt finds its
    /// job, and the next attempt starts new ones.
    #[must_use]
    pub fn with_commit_attempt(mut self, try_number: u32, epoch: u64) -> Self {
        self.attempt = (try_number, epoch);
        self
    }

    /// Reports every step of the protocol to `observer`.
    #[must_use]
    pub fn with_observer(mut self, observer: Arc<dyn StepObserver>) -> Self {
        self.observer = observer;
        self
    }

    /// The tables this sink writes.
    #[must_use]
    pub fn tables(&self) -> &Tables {
        &self.tables
    }

    /// The warehouse.
    #[must_use]
    pub fn warehouse(&self) -> &W {
        &self.warehouse
    }

    fn job_id(&self, kind: &str, commit_id: &CommitId, run: u32) -> String {
        let (t, e) = self.attempt;
        format!("dexaflow_{kind}_{commit_id}_{t}_{e}_{run}")
    }

    /// Runs the publish transaction. A run that failed for a reason that may
    /// pass is asked again under the same job id first: a job whose outcome
    /// was lost in transit is still running or done, and asking for its id
    /// returns that outcome instead of starting a second transaction. Only
    /// a run known to have failed is followed by one under a new id.
    async fn publish(&self, p: &Publish) -> Result<PublishOutcome, Error> {
        let mut last = None;
        for run in 0..MAX_PUBLISH_RUNS {
            let id = self.job_id("publish", &p.commit_id, run);
            names::check_job_id(&id)?;
            let mut result = self.warehouse.publish(&id, p).await;
            if matches!(result, Err(Error::Store(_))) {
                result = self.warehouse.publish(&id, p).await;
            }
            match result {
                Err(Error::Store(e)) => {
                    // The commit log is the truth: a run that failed after
                    // the transaction committed shows up there.
                    if self.warehouse.committed(&self.tables, &p.commit_id).await? {
                        return Ok(PublishOutcome::AlreadyApplied);
                    }
                    last = Some(e);
                }
                other => return other,
            }
        }
        Err(Error::Store(
            last.unwrap_or_else(|| "publish never ran".into()),
        ))
    }

    /// Loads the files into the stage, retried like
    /// [`BigQuerySink::publish`].
    async fn load(
        &self,
        commit_id: &CommitId,
        uris: &[String],
        stage: &TableId,
    ) -> Result<u64, Error> {
        let mut last = None;
        for run in 0..MAX_PUBLISH_RUNS {
            let id = self.job_id("load", commit_id, run);
            names::check_job_id(&id)?;
            let mut result = self.warehouse.load(&id, uris, stage).await;
            if matches!(result, Err(Error::Store(_))) {
                result = self.warehouse.load(&id, uris, stage).await;
            }
            match result {
                Err(Error::Store(e)) => last = Some(e),
                other => return other,
            }
        }
        Err(Error::Store(
            last.unwrap_or_else(|| "load never ran".into()),
        ))
    }
}

impl<W: Warehouse> BigQuerySink<W> {
    async fn load_and_publish(&self, manifest: &Manifest) -> Result<CommitOutcome, Error> {
        self.staging.verify(&manifest.files).await?;
        let (stage, cols) = if manifest.files.is_empty() {
            (None, Vec::new())
        } else {
            let stage = self.tables.stage(&manifest.commit_id)?;
            let uris: Vec<String> = manifest
                .files
                .iter()
                .map(|f| self.staging.uri(&f.path))
                .collect();
            let loaded = self.load(&manifest.commit_id, &uris, &stage).await?;
            if loaded != manifest.rows {
                return Err(Error::Invalid(format!(
                    "the load job read {loaded} rows; the markers list {}",
                    manifest.rows
                )));
            }
            (Some(stage), columns(&manifest.table_schema)?)
        };
        self.warehouse.prepare(&self.tables, stage.as_ref()).await?;
        self.observer.reached(Step::SnapshotWritten);
        let outcome = self
            .publish(&Publish {
                tables: self.tables.clone(),
                stage,
                columns: cols,
                mode: manifest.mode,
                expected: manifest.expected.clone(),
                commit_id: manifest.commit_id.clone(),
                cursor_to: manifest.cursor_to.clone(),
                stream: format!(
                    "{}/{}/{}",
                    manifest.stream.tenant(),
                    manifest.stream.dag(),
                    manifest.stream.stream()
                ),
                generation: manifest.generation.key(),
                rows: manifest.rows,
            })
            .await?;
        Ok(match outcome {
            PublishOutcome::Applied => {
                self.observer.reached(Step::Published);
                CommitOutcome::Applied
            }
            PublishOutcome::AlreadyApplied => CommitOutcome::AlreadyApplied,
        })
    }
}

/// The field names of the sink's table schema, in order.
fn columns(table_schema: &str) -> Result<Vec<String>, Error> {
    #[derive(Deserialize)]
    struct Schema {
        fields: Vec<Field>,
    }
    #[derive(Deserialize)]
    struct Field {
        name: String,
    }
    let s: Schema = serde_json::from_str(table_schema)
        .map_err(|e| Error::Invalid(format!("the staged schema is not readable: {e}")))?;
    let names: Vec<String> = s.fields.into_iter().map(|f| f.name).collect();
    for n in &names {
        names::quote_column(n)?;
    }
    Ok(names)
}

impl<W: Warehouse> Sink for BigQuerySink<W> {
    type Writer = ParquetWriter;

    fn class(&self, _mode: LoadMode) -> SinkClass {
        SinkClass::Transactional
    }

    async fn open(
        &self,
        stream: &StreamRef,
        generation: &Generation,
        attempt: &Attempt,
        schema: SchemaRef,
    ) -> Result<ParquetWriter, Error> {
        self.staging.open(stream, generation, attempt, schema).await
    }

    async fn read_marker(&self, location: &str) -> Result<DoneMarker, Error> {
        self.staging.read_marker(location).await
    }

    async fn read_cursor(&self) -> Result<Option<SinkHead>, Error> {
        self.warehouse.head(&self.tables).await
    }

    async fn commit(&self, manifest: &Manifest) -> Result<CommitOutcome, Error> {
        if manifest.format != FORMAT
            || manifest.commit_id != CommitId::of(&manifest.stream, &manifest.generation)
        {
            return Err(Error::Invalid(
                "manifest commit id does not match its generation".into(),
            ));
        }
        if self
            .warehouse
            .committed(&self.tables, &manifest.commit_id)
            .await?
        {
            return Ok(CommitOutcome::AlreadyApplied);
        }
        // The head is read before anything is loaded, so a commit that can
        // never apply costs no load job.
        let head = self.warehouse.head(&self.tables).await?;
        let attempt = if manifest.expected.holds(head.as_ref()) {
            self.load_and_publish(manifest).await
        } else {
            Err(Error::Conflict)
        };
        match attempt {
            Ok(outcome) => Ok(outcome),
            // A commit attempt that raced this one may have published (the
            // head moved past this one's precondition) and cleaned up the
            // staged files or the stage meanwhile; the log says whether that
            // is what happened.
            Err(e) => {
                if self
                    .warehouse
                    .committed(&self.tables, &manifest.commit_id)
                    .await?
                {
                    Ok(CommitOutcome::AlreadyApplied)
                } else {
                    Err(e)
                }
            }
        }
    }

    async fn status(&self, commit_id: &CommitId) -> Result<CommitStatus, Error> {
        Ok(
            if self.warehouse.committed(&self.tables, commit_id).await? {
                CommitStatus::Applied
            } else {
                CommitStatus::Absent
            },
        )
    }

    async fn abort(&self, generation: &Generation, attempt: &Attempt) -> Result<(), Error> {
        self.staging.abort(generation, attempt).await
    }

    async fn cleanup(&self, generation: &Generation, commit_id: &CommitId) -> Result<u64, Error> {
        if !self.warehouse.committed(&self.tables, commit_id).await? {
            return Err(Error::Invalid(format!(
                "commit {commit_id} is not published"
            )));
        }
        // The target holds a copy of every row: nothing staged is needed.
        let deleted = self.staging.delete_generation(generation).await?;
        self.warehouse
            .drop_table(&self.tables.stage(commit_id)?)
            .await?;
        Ok(deleted)
    }
}
