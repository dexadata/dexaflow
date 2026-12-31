//! The [`Sink`] contract on top of Parquet staging and a [`Warehouse`].

use std::sync::Arc;

use arrow_schema::{Schema, SchemaRef};
use dexaflow_engine_core::{
    Attempt, CommitId, CommitOutcome, CommitStatus, DoneMarker, Error, FORMAT, Generation,
    LoadMode, Manifest, NoObserver, Sink, SinkClass, SinkHead, Step, StepObserver, StreamRef,
};
use dexaflow_sink_parquet::{ParquetStaging, ParquetWriter};
use serde::Deserialize;

use crate::warehouse::{Publish, PublishOutcome, TableName as _, Tables, Warehouse};

/// How many times one commit task attempt runs the publish transaction when
/// a concurrent transaction on the same tables won. Each run has a
/// statement id of its own, since a failed statement's id is not reused.
pub const MAX_PUBLISH_RUNS: u32 = 4;

/// The sink of one stream into a warehouse: data tasks stage Parquet files
/// on object storage, and the commit loads them into a stage table and
/// publishes them into the target in one transaction that records the
/// commit id and the cursor (ADR 0127 items 6 and 7, *transactional*).
pub struct WarehouseSink<W: Warehouse> {
    warehouse: W,
    staging: ParquetStaging,
    tables: Tables<W::Table>,
    attempt: (u32, u64),
    observer: Arc<dyn StepObserver>,
    layout: W::LayoutSpec,
    /// What the last publish statement that ended used, when the
    /// warehouse knows.
    cost: std::sync::Mutex<Vec<(&'static str, u64)>>,
}

impl<W: Warehouse + std::fmt::Debug> std::fmt::Debug for WarehouseSink<W> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WarehouseSink")
            .field("target", &self.tables.target)
            .field("staging", &self.staging)
            .field("warehouse", &self.warehouse)
            .field("attempt", &self.attempt)
            .field("layout", &self.layout)
            .finish_non_exhaustive()
    }
}

impl<W: Warehouse> WarehouseSink<W> {
    /// A sink that loads into `target`, staging under `staging`.
    ///
    /// # Errors
    ///
    /// [`Error::Invalid`] when the target's derived table names are too
    /// long.
    pub fn new(warehouse: W, staging: ParquetStaging, target: W::Table) -> Result<Self, Error> {
        Ok(Self {
            warehouse,
            staging,
            tables: Tables::of(target)?,
            attempt: (0, 0),
            observer: Arc::new(NoObserver),
            layout: W::LayoutSpec::default(),
            cost: std::sync::Mutex::default(),
        })
    }

    /// Creates the target laid out as `layout` asks, resolved against the
    /// staged schema before any load runs.
    #[must_use]
    pub fn with_layout(mut self, layout: W::LayoutSpec) -> Self {
        self.layout = layout;
        self
    }

    /// The layout the stream asks for.
    #[must_use]
    pub const fn layout(&self) -> &W::LayoutSpec {
        &self.layout
    }

    /// The try number and attempt epoch of the commit task that uses this
    /// sink: every statement id it starts is derived from them and the
    /// commit id (ADR 0127 item 7), so a retried call inside the attempt
    /// finds its statement, and the next attempt starts new ones.
    #[must_use]
    pub const fn with_commit_attempt(mut self, try_number: u32, epoch: u64) -> Self {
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
    pub const fn tables(&self) -> &Tables<W::Table> {
        &self.tables
    }

    /// The warehouse.
    #[must_use]
    pub const fn warehouse(&self) -> &W {
        &self.warehouse
    }

    /// Where data tasks stage their files.
    #[must_use]
    pub const fn staging(&self) -> &ParquetStaging {
        &self.staging
    }

    /// The commit task's try number and attempt epoch.
    #[must_use]
    pub const fn commit_attempt(&self) -> (u32, u64) {
        self.attempt
    }

    fn statement_id(&self, kind: &str, commit_id: &CommitId, run: u32) -> Result<String, Error> {
        self.warehouse
            .statement_id(kind, commit_id, self.attempt, run)
    }

    /// Runs the publish transaction. A run that failed for a reason that may
    /// pass is asked again under the same id first: a statement whose
    /// outcome was lost in transit is still running or done, and asking for
    /// its id returns that outcome instead of starting a second
    /// transaction. Only a run known to have failed is followed by one
    /// under a new id.
    async fn publish(&self, p: &Publish<W::Table>) -> Result<PublishOutcome, Error> {
        let mut last = None;
        for run in 0..MAX_PUBLISH_RUNS {
            let id = self.statement_id("publish", &p.commit_id, run)?;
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
                other => {
                    if other.is_ok() {
                        *self
                            .cost
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner) =
                            self.warehouse.statement_cost(&id);
                    }
                    return other;
                }
            }
        }
        Err(Error::Store(
            last.unwrap_or_else(|| "publish never ran".into()),
        ))
    }

    /// Loads the files into the stage, retried like the publish.
    async fn load(
        &self,
        commit_id: &CommitId,
        uris: &[String],
        stage: &W::Table,
        layout: &W::Layout,
    ) -> Result<u64, Error> {
        let mut last = None;
        for run in 0..MAX_PUBLISH_RUNS {
            let id = self.statement_id("load", commit_id, run)?;
            let mut result = self.warehouse.load(&id, uris, stage, layout).await;
            if matches!(result, Err(Error::Store(_))) {
                result = self.warehouse.load(&id, uris, stage, layout).await;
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

    async fn load_and_publish(&self, manifest: &Manifest) -> Result<CommitOutcome, Error> {
        self.staging.verify(&manifest.files).await?;
        let (stage, cols, layout) = if manifest.files.is_empty() {
            (None, Vec::new(), W::Layout::default())
        } else {
            // A layout that cannot be built fails before any load runs.
            let layout = self
                .warehouse
                .resolve_layout(&self.layout, &manifest.table_schema)?;
            let stage = self.tables.stage(&manifest.commit_id)?;
            let uris: Vec<String> = manifest
                .files
                .iter()
                .map(|f| self.staging.uri(&f.path))
                .collect();
            let loaded = self
                .load(&manifest.commit_id, &uris, &stage, &layout)
                .await?;
            if loaded != manifest.rows {
                return Err(Error::Invalid(format!(
                    "the load job read {loaded} rows; the markers list {}",
                    manifest.rows
                )));
            }
            (Some(stage), self.columns(&manifest.table_schema)?, layout)
        };
        self.warehouse
            .prepare(&self.tables, stage.as_ref(), &layout)
            .await?;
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
                identity: manifest.identity(),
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

    /// The field names of the sink's table schema, in order, each checked
    /// by the warehouse.
    fn columns(&self, table_schema: &str) -> Result<Vec<String>, Error> {
        #[derive(Deserialize)]
        struct Field {
            name: String,
        }
        #[derive(Deserialize)]
        struct Schema {
            fields: Vec<Field>,
        }
        let s: Schema = serde_json::from_str(table_schema)
            .map_err(|e| Error::Invalid(format!("the staged schema is not readable: {e}")))?;
        let names: Vec<String> = s.fields.into_iter().map(|f| f.name).collect();
        for n in &names {
            self.warehouse.check_column(n)?;
        }
        Ok(names)
    }
}

impl<W: Warehouse> Sink for WarehouseSink<W> {
    type Writer = ParquetWriter;

    fn class(&self, _mode: LoadMode) -> SinkClass {
        SinkClass::Transactional
    }

    async fn maintain(&self) -> Result<Option<u64>, Error> {
        // Staged Parquet that no publish took (a plan whose run never
        // committed) is swept once past the retention.
        self.staging.sweep_if_due().await
    }

    fn commit_attributes(&self) -> Vec<(&'static str, u64)> {
        self.cost
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    fn name_fold(&self) -> dexaflow_engine_core::NameFold {
        self.warehouse.name_fold()
    }

    fn check_writable(&self, schema: &Schema) -> Result<(), Error> {
        // The load reads every type the staging writes, so the staging's
        // table is the sink's.
        self.staging.check_writable(schema)
    }

    async fn published_columns(&self) -> Result<Option<Vec<String>>, Error> {
        Ok(self
            .warehouse
            .columns(&self.tables.target)
            .await?
            .map(|cols| cols.into_iter().map(|c| c.name).collect()))
    }

    async fn accepts(&self, schema: &Schema) -> Result<(), Error> {
        let Some(table) = self.warehouse.columns(&self.tables.target).await? else {
            return Ok(());
        };
        self.warehouse.check_target(&self.tables).await?;
        let found: Vec<String> = table.iter().map(|c| c.name.clone()).collect();
        // Each stream column by the name the target stores it under.
        let want: Vec<(&str, String)> = schema
            .fields()
            .iter()
            .map(|f| (f.name().as_str(), self.stored_name(f.name())))
            .collect();
        // Two stream columns stored under one name could never both load.
        let mut clashes = Vec::new();
        for (i, (a, stored)) in want.iter().enumerate() {
            if let Some((b, _)) = want[..i].iter().find(|(_, s)| s == stored) {
                clashes.push(format!("{b} and {a} are both stored as {stored}"));
            }
        }
        if !clashes.is_empty() {
            return Err(Error::SchemaMismatch(format!(
                "{} folds column names, so the stream's columns clash ({}); rename one of each pair",
                self.tables.target.key(),
                clashes.join("; ")
            )));
        }
        // The publish names its columns, so their order does not matter.
        let missing: Vec<String> = want
            .iter()
            .filter(|(_, stored)| !found.contains(stored))
            .map(|(name, stored)| {
                // A table someone created with quoted names keeps them as
                // they are; say why a name that looks the same differs.
                match found.iter().find(|f| f.eq_ignore_ascii_case(stored)) {
                    Some(f) if name != stored => {
                        format!("{name} (stored as {stored}, the table has {f})")
                    }
                    Some(f) => format!("{name} (the table has {f})"),
                    None => (*name).to_owned(),
                }
            })
            .collect();
        let extra: Vec<&str> = found
            .iter()
            .map(String::as_str)
            .filter(|f| !want.iter().any(|(_, stored)| stored == f))
            .collect();
        // A column both sides have must load as the type the table holds:
        // the load would refuse it after the data tasks ran. A widening the
        // warehouse would take is refused as well, for now.
        let retyped: Vec<String> = schema
            .fields()
            .iter()
            .filter_map(|f| {
                let stored = self.stored_name(f.name());
                let column = table.iter().find(|c| c.name == stored)?;
                let loads = self.warehouse.load_types(f.data_type());
                (!loads.is_empty() && !loads.contains(&column.kind.as_str())).then(|| {
                    format!(
                        "{} is {} in the stream and {} in the table",
                        f.name(),
                        loads.join(" or "),
                        column.kind
                    )
                })
            })
            .collect();
        if missing.is_empty() && extra.is_empty() && retyped.is_empty() {
            return Ok(());
        }
        let mut parts = retyped;
        if !missing.is_empty() {
            parts.push(format!("the stream adds {}", missing.join(", ")));
        }
        if !extra.is_empty() {
            parts.push(format!("the table also has {}", extra.join(", ")));
        }
        Err(Error::SchemaMismatch(format!(
            "{} has other columns ({}); the sink does not evolve a table schema yet",
            self.tables.target.key(),
            parts.join("; ")
        )))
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
        // never apply costs no load.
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
