//! The BigQuery sink: the [`Sink`] contract on top of Parquet staging and a
//! [`Warehouse`].

use std::sync::Arc;

use arrow_schema::{DataType, SchemaRef, TimeUnit};
use dexaflow_engine_core::{
    Attempt, CommitId, CommitOutcome, CommitStatus, DoneMarker, Error, FORMAT, Generation,
    LoadMode, Manifest, NoObserver, Sink, SinkClass, SinkHead, Step, StepObserver, StreamRef,
};
use dexaflow_sink_parquet::{ParquetStaging, ParquetWriter};
use serde::Deserialize;

use crate::warehouse::{
    Granularity, JobCost, Layout, Partition, Publish, PublishOutcome, Tables, TimeType, Warehouse,
};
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
    partition: Option<PartitionBy>,
    cluster: Vec<String>,
    /// What the last publish job that ended used, when the warehouse knows.
    cost: std::sync::Mutex<Option<JobCost>>,
}

/// The partitioning a stream asks for, as dbt's `partition_by` names it;
/// the column's time type comes from the staged schema.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionBy {
    /// The column.
    pub field: String,
    /// The partition unit.
    pub granularity: Granularity,
}

/// The most clustering columns BigQuery takes.
pub const MAX_CLUSTER_COLUMNS: usize = 4;

impl<W: std::fmt::Debug> std::fmt::Debug for BigQuerySink<W> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BigQuerySink")
            .field("target", &self.tables.target.key())
            .field("staging", &self.staging)
            .field("warehouse", &self.warehouse)
            .field("attempt", &self.attempt)
            .field("partition", &self.partition)
            .field("cluster", &self.cluster)
            .finish_non_exhaustive()
    }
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
            partition: None,
            cluster: Vec::new(),
            cost: std::sync::Mutex::default(),
        })
    }

    /// Creates the target partitioned and clustered so, and refuses a
    /// target that exists laid out otherwise.
    ///
    /// # Errors
    ///
    /// [`Error::Invalid`] for more than [`MAX_CLUSTER_COLUMNS`] clustering
    /// columns, a column named twice, or a name that cannot be quoted.
    pub fn with_layout(
        mut self,
        partition: Option<PartitionBy>,
        cluster: Vec<String>,
    ) -> Result<Self, Error> {
        if cluster.len() > MAX_CLUSTER_COLUMNS {
            return Err(Error::Invalid(format!(
                "cluster_by names {} columns; BigQuery clusters by at most {MAX_CLUSTER_COLUMNS}",
                cluster.len()
            )));
        }
        for (i, c) in cluster.iter().enumerate() {
            names::quote_column(c)?;
            if cluster[..i].contains(c) {
                return Err(Error::Invalid(format!("cluster_by names {c} twice")));
            }
        }
        if let Some(p) = &partition {
            names::quote_column(&p.field)?;
        }
        self.partition = partition;
        self.cluster = cluster;
        Ok(self)
    }

    /// The layout of the target for the staged `table_schema`.
    fn layout(&self, table_schema: &str) -> Result<Layout, Error> {
        if self.partition.is_none() && self.cluster.is_empty() {
            return Ok(Layout::default());
        }
        let fields = fields(table_schema)?;
        let type_of = |name: &str| {
            fields
                .iter()
                .find(|f| f.name == name)
                .map(|f| f.kind.as_str().unwrap_or_default().to_owned())
                .ok_or_else(|| Error::Invalid(format!("the stream has no column {name}")))
        };
        for c in &self.cluster {
            type_of(c).map_err(|e| Error::Invalid(format!("cluster_by: {e}")))?;
        }
        let partition = match &self.partition {
            None => None,
            Some(p) => {
                let kind = match type_of(&p.field)
                    .map_err(|e| Error::Invalid(format!("partition_by: {e}")))?
                    .as_str()
                {
                    "date" => TimeType::Date,
                    "timestamptz" => TimeType::Timestamp,
                    "timestamp" => TimeType::Datetime,
                    other => {
                        return Err(Error::Invalid(format!(
                            "partition_by {}: a {other} column; partition by a date or timestamp column",
                            p.field
                        )));
                    }
                };
                if kind == TimeType::Date && p.granularity == Granularity::Hour {
                    return Err(Error::Invalid(format!(
                        "partition_by {}: a date column has no hour partitions",
                        p.field
                    )));
                }
                Some(Partition {
                    field: p.field.clone(),
                    kind,
                    granularity: p.granularity,
                })
            }
        };
        Ok(Layout {
            partition,
            cluster: self.cluster.clone(),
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
                other => {
                    if other.is_ok() {
                        *self
                            .cost
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner) =
                            self.warehouse.job_cost(&id);
                    }
                    return other;
                }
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
        let (stage, cols, layout) = if manifest.files.is_empty() {
            (None, Vec::new(), Layout::default())
        } else {
            // A layout that cannot be built fails before any load job runs.
            let layout = self.layout(&manifest.table_schema)?;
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
            (Some(stage), columns(&manifest.table_schema)?, layout)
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
}

#[derive(Deserialize)]
struct Field {
    name: String,
    /// The Iceberg type: a name such as `date`, or an object for a nested
    /// type.
    #[serde(rename = "type", default)]
    kind: serde_json::Value,
}

/// The fields of the sink's table schema, in order.
fn fields(table_schema: &str) -> Result<Vec<Field>, Error> {
    #[derive(Deserialize)]
    struct Schema {
        fields: Vec<Field>,
    }
    let s: Schema = serde_json::from_str(table_schema)
        .map_err(|e| Error::Invalid(format!("the staged schema is not readable: {e}")))?;
    Ok(s.fields)
}

/// The BigQuery types the load job gives a staged column of type `arrow`:
/// the Parquet sink's type table, then the load's own mapping, with
/// decimals as NUMERIC when they fit (38, 9) and BIGNUMERIC otherwise.
/// Empty for a type the staging does not write. A zoneless timestamp may
/// load as either, so both are taken until a live run pins it.
fn load_types(arrow: &DataType) -> &'static [&'static str] {
    const fn decimal(precision: u8, scale: i8) -> &'static [&'static str] {
        if scale >= 0 && scale <= 9 && (precision as i16) - (scale as i16) <= 29 {
            &["NUMERIC"]
        } else {
            &["BIGNUMERIC"]
        }
    }
    match arrow {
        DataType::Boolean => &["BOOL"],
        DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32 => &["INT64"],
        DataType::UInt64 => decimal(20, 0),
        DataType::Float32 | DataType::Float64 => &["FLOAT64"],
        DataType::Decimal32(p, s) | DataType::Decimal64(p, s) | DataType::Decimal128(p, s)
            if *p <= 38 && *s >= 0 =>
        {
            decimal(*p, *s)
        }
        DataType::Date32 => &["DATE"],
        DataType::Time64(TimeUnit::Microsecond) => &["TIME"],
        DataType::Timestamp(TimeUnit::Microsecond, Some(_)) => &["TIMESTAMP"],
        DataType::Timestamp(TimeUnit::Microsecond, None) => &["DATETIME", "TIMESTAMP"],
        DataType::Utf8 | DataType::LargeUtf8 => &["STRING"],
        DataType::Binary | DataType::LargeBinary | DataType::FixedSizeBinary(_) => &["BYTES"],
        _ => &[],
    }
}

/// The field names of the sink's table schema, in order.
fn columns(table_schema: &str) -> Result<Vec<String>, Error> {
    let names: Vec<String> = fields(table_schema)?.into_iter().map(|f| f.name).collect();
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

    async fn maintain(&self) -> Result<Option<u64>, Error> {
        // Staged Parquet that no publish took (a plan whose run never
        // committed) is swept once past the retention. Stage tables need
        // nothing: each expires on its own.
        self.staging.sweep_if_due().await
    }

    fn commit_attributes(&self) -> Vec<(&'static str, u64)> {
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

    fn check_writable(&self, schema: &arrow_schema::Schema) -> Result<(), Error> {
        // The load job reads every type the staging writes (decimals load
        // as NUMERIC or BIGNUMERIC), so the staging's table is the sink's.
        self.staging.check_writable(schema)
    }

    /// A publish is a BigQuery transaction, which needs nothing of the
    /// staging bucket's conditional writes: the staged files are written
    /// once each under their attempt's own names.
    fn check_publish(
        &self,
        _generation: &Generation,
    ) -> impl Future<Output = Result<(), Error>> + Send {
        std::future::ready(Ok(()))
    }

    async fn published_columns(&self) -> Result<Option<Vec<String>>, Error> {
        Ok(self
            .warehouse
            .columns(&self.tables.target)
            .await?
            .map(|cols| cols.into_iter().map(|c| c.name).collect()))
    }

    async fn accepts(&self, schema: &arrow_schema::Schema) -> Result<(), Error> {
        let Some(table) = self.warehouse.columns(&self.tables.target).await? else {
            return Ok(());
        };
        let found: Vec<String> = table.iter().map(|c| c.name.clone()).collect();
        let want: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
        // The publish names its columns, so their order does not matter.
        let missing: Vec<&str> = want
            .iter()
            .copied()
            .filter(|w| !found.iter().any(|f| f == w))
            .collect();
        let extra: Vec<&str> = found
            .iter()
            .map(String::as_str)
            .filter(|f| !want.contains(f))
            .collect();
        // A column both sides have must load as the type the table holds:
        // the load job would refuse it after the data tasks ran. A widening
        // BigQuery would take (INT64 into NUMERIC) is refused as well, for
        // now.
        let retyped: Vec<String> = schema
            .fields()
            .iter()
            .filter_map(|f| {
                let column = table.iter().find(|c| &c.name == f.name())?;
                let loads = load_types(f.data_type());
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

#[cfg(test)]
mod tests {
    use arrow_schema::{DataType, TimeUnit};

    use super::load_types;

    #[test]
    fn each_staged_type_loads_as_the_bigquery_type_it_names() {
        let ts =
            |zone: Option<&str>| DataType::Timestamp(TimeUnit::Microsecond, zone.map(Into::into));
        for (arrow, want) in [
            (DataType::Boolean, &["BOOL"][..]),
            (DataType::Int16, &["INT64"]),
            (DataType::UInt32, &["INT64"]),
            (DataType::Int64, &["INT64"]),
            (DataType::Float32, &["FLOAT64"]),
            (DataType::Float64, &["FLOAT64"]),
            // NUMERIC holds 29 digits before the point and 9 after.
            (DataType::UInt64, &["NUMERIC"]),
            (DataType::Decimal128(10, 2), &["NUMERIC"]),
            (DataType::Decimal128(38, 9), &["NUMERIC"]),
            (DataType::Decimal64(18, 9), &["NUMERIC"]),
            (DataType::Decimal128(38, 0), &["BIGNUMERIC"]),
            (DataType::Decimal128(20, 10), &["BIGNUMERIC"]),
            (DataType::Date32, &["DATE"]),
            (DataType::Time64(TimeUnit::Microsecond), &["TIME"]),
            (ts(Some("UTC")), &["TIMESTAMP"]),
            (ts(None), &["DATETIME", "TIMESTAMP"]),
            (DataType::Utf8, &["STRING"]),
            (DataType::LargeUtf8, &["STRING"]),
            (DataType::Binary, &["BYTES"]),
            (DataType::FixedSizeBinary(16), &["BYTES"]),
            (DataType::Decimal256(40, 0), &[]),
            // The staging writes neither: above 38 digits, a negative scale.
            (DataType::Decimal128(39, 0), &[]),
            (DataType::Decimal128(10, -2), &[]),
        ] {
            assert_eq!(load_types(&arrow), want, "{arrow}");
        }
    }
}
