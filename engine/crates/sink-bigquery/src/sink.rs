//! The BigQuery sink: the shared warehouse protocol
//! ([`dexaflow_sink_warehouse::WarehouseSink`]) with BigQuery's names, job
//! ids and target layout.

use std::sync::Arc;

use arrow_schema::{DataType, SchemaRef, TimeUnit};
use dexaflow_engine_core::{
    Attempt, CommitId, CommitOutcome, CommitStatus, DoneMarker, Error, Generation, LoadMode,
    Manifest, Sink, SinkClass, SinkHead, StepObserver, StreamRef,
};
use dexaflow_sink_parquet::{ParquetStaging, ParquetWriter};
use dexaflow_sink_warehouse::WarehouseSink;
use serde::Deserialize;

pub use dexaflow_sink_warehouse::MAX_PUBLISH_RUNS;

use crate::warehouse::{
    Granularity, Layout, Partition, Publish, PublishOutcome, Tables, TimeType, Warehouse,
};
use crate::{TableId, names};

/// The BigQuery sink of one stream: data tasks stage Parquet files on
/// object storage, and the commit loads them into a stage table and
/// publishes them into the target in one transaction that records the
/// commit id and the cursor (ADR 0127 items 6 and 7, *transactional*).
pub struct BigQuerySink<W: Warehouse> {
    inner: WarehouseSink<Bq<W>>,
}

/// What a stream asks of the target's layout, resolved against the staged
/// schema in [`Bq::resolve_layout`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct LayoutSpec {
    partition: Option<PartitionBy>,
    cluster: Vec<String>,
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

impl<W: Warehouse + std::fmt::Debug> std::fmt::Debug for BigQuerySink<W> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let spec = self.inner.layout();
        f.debug_struct("BigQuerySink")
            .field("target", &self.inner.tables().target.key())
            .field("staging", self.inner.staging())
            .field("warehouse", &self.inner.warehouse().0)
            .field("attempt", &self.inner.commit_attempt())
            .field("partition", &spec.partition)
            .field("cluster", &spec.cluster)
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
            inner: WarehouseSink::new(Bq::new(warehouse), staging, target)?,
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
        self,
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
        Ok(Self {
            inner: self.inner.with_layout(LayoutSpec { partition, cluster }),
        })
    }

    /// The try number and attempt epoch of the commit task that uses this
    /// sink: every job id it starts is derived from them and the commit id
    /// (ADR 0127 item 7), so a retried call inside the attempt finds its
    /// job, and the next attempt starts new ones.
    #[must_use]
    pub fn with_commit_attempt(self, try_number: u32, epoch: u64) -> Self {
        Self {
            inner: self.inner.with_commit_attempt(try_number, epoch),
        }
    }

    /// Reports every step of the protocol to `observer`.
    #[must_use]
    pub fn with_observer(self, observer: Arc<dyn StepObserver>) -> Self {
        Self {
            inner: self.inner.with_observer(observer),
        }
    }

    /// The tables this sink writes.
    #[must_use]
    pub fn tables(&self) -> &Tables {
        self.inner.tables()
    }

    /// The warehouse.
    #[must_use]
    pub fn warehouse(&self) -> &W {
        &self.inner.warehouse().0
    }
}

/// A BigQuery [`Warehouse`] seen as the shared protocol's warehouse, with
/// BigQuery's job ids, column rules and layout.
///
/// Its job ids end with a token drawn when the sink is built. The commit,
/// try and epoch alone repeat across installs writing to one project and
/// after a database reset, and BigQuery keeps a job id for months: a load
/// or publish under a reused id would be answered by another sink's job.
/// A lost reply is asked again by the same sink, under the same id.
pub(crate) struct Bq<W>(W, String);

impl<W> Bq<W> {
    fn new(warehouse: W) -> Self {
        Self(warehouse, uuid::Uuid::new_v4().simple().to_string())
    }
}

impl<W: Warehouse> dexaflow_sink_warehouse::Warehouse for Bq<W> {
    type Table = TableId;
    type LayoutSpec = LayoutSpec;
    type Layout = Layout;

    fn statement_id(
        &self,
        kind: &str,
        commit_id: &CommitId,
        (t, e): (u32, u64),
        run: u32,
    ) -> Result<String, Error> {
        let id = format!("dexaflow_{kind}_{commit_id}_{t}_{e}_{run}_{}", self.1);
        names::check_job_id(&id)?;
        Ok(id)
    }

    fn check_column(&self, name: &str) -> Result<(), Error> {
        names::quote_column(name).map(|_| ())
    }

    fn resolve_layout(&self, spec: &LayoutSpec, table_schema: &str) -> Result<Layout, Error> {
        layout(spec, table_schema)
    }

    async fn head(&self, tables: &Tables) -> Result<Option<SinkHead>, Error> {
        self.0.head(tables).await
    }

    async fn committed(&self, tables: &Tables, commit_id: &CommitId) -> Result<bool, Error> {
        self.0.committed(tables, commit_id).await
    }

    async fn load(&self, job_id: &str, uris: &[String], stage: &TableId) -> Result<u64, Error> {
        self.0.load(job_id, uris, stage).await
    }

    async fn prepare(
        &self,
        tables: &Tables,
        stage: Option<&TableId>,
        layout: &Layout,
    ) -> Result<(), Error> {
        self.0.prepare(tables, stage, layout).await
    }

    async fn publish(&self, job_id: &str, publish: &Publish) -> Result<PublishOutcome, Error> {
        self.0.publish(job_id, publish).await
    }

    async fn columns(
        &self,
        table: &TableId,
    ) -> Result<Option<Vec<dexaflow_sink_warehouse::Column>>, Error> {
        self.0.columns(table).await
    }

    fn load_types(&self, arrow: &DataType) -> &'static [&'static str] {
        load_types(arrow)
    }

    fn statement_cost(&self, job_id: &str) -> Vec<(&'static str, u64)> {
        self.0.job_cost(job_id).map_or_else(Vec::new, |c| {
            vec![
                ("dexaflow.sink.bytes_billed", c.bytes_billed),
                ("dexaflow.sink.slot_ms", c.slot_ms),
            ]
        })
    }

    async fn drop_table(&self, table: &TableId) -> Result<(), Error> {
        self.0.drop_table(table).await
    }
}

/// The layout of the target for `spec` and the staged `table_schema`.
fn layout(spec: &LayoutSpec, table_schema: &str) -> Result<Layout, Error> {
    if spec.partition.is_none() && spec.cluster.is_empty() {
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
    for c in &spec.cluster {
        type_of(c).map_err(|e| Error::Invalid(format!("cluster_by: {e}")))?;
    }
    let partition = match &spec.partition {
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
        cluster: spec.cluster.clone(),
    })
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

impl<W: Warehouse> Sink for BigQuerySink<W> {
    type Writer = ParquetWriter;

    fn class(&self, mode: LoadMode) -> SinkClass {
        self.inner.class(mode)
    }

    async fn maintain(&self) -> Result<Option<u64>, Error> {
        // Stage tables need nothing: each expires on its own.
        self.inner.maintain().await
    }

    fn commit_attributes(&self) -> Vec<(&'static str, u64)> {
        self.inner.commit_attributes()
    }

    fn check_writable(&self, schema: &arrow_schema::Schema) -> Result<(), Error> {
        // The load job reads every type the staging writes (decimals load
        // as NUMERIC or BIGNUMERIC).
        self.inner.check_writable(schema)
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
        self.inner.published_columns().await
    }

    async fn accepts(&self, schema: &arrow_schema::Schema) -> Result<(), Error> {
        self.inner.accepts(schema).await
    }

    async fn open(
        &self,
        stream: &StreamRef,
        generation: &Generation,
        attempt: &Attempt,
        schema: SchemaRef,
    ) -> Result<ParquetWriter, Error> {
        self.inner.open(stream, generation, attempt, schema).await
    }

    async fn read_marker(&self, location: &str) -> Result<DoneMarker, Error> {
        self.inner.read_marker(location).await
    }

    async fn read_cursor(&self) -> Result<Option<SinkHead>, Error> {
        self.inner.read_cursor().await
    }

    async fn commit(&self, manifest: &Manifest) -> Result<CommitOutcome, Error> {
        self.inner.commit(manifest).await
    }

    async fn status(&self, commit_id: &CommitId) -> Result<CommitStatus, Error> {
        self.inner.status(commit_id).await
    }

    async fn abort(&self, generation: &Generation, attempt: &Attempt) -> Result<(), Error> {
        self.inner.abort(generation, attempt).await
    }

    async fn cleanup(&self, generation: &Generation, commit_id: &CommitId) -> Result<u64, Error> {
        self.inner.cleanup(generation, commit_id).await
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
            (ts(None), &["TIMESTAMP"]),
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

    /// A BigQuery warehouse that is never called.
    struct Unused;

    #[allow(
        clippy::unused_async_trait_impl,
        reason = "a stub that answers at once"
    )]
    impl super::Warehouse for Unused {
        async fn head(
            &self,
            _: &super::Tables,
        ) -> Result<Option<dexaflow_engine_core::SinkHead>, super::Error> {
            panic!("not called")
        }
        async fn committed(
            &self,
            _: &super::Tables,
            _: &dexaflow_engine_core::CommitId,
        ) -> Result<bool, super::Error> {
            panic!("not called")
        }
        async fn load(
            &self,
            _: &str,
            _: &[String],
            _: &super::TableId,
        ) -> Result<u64, super::Error> {
            panic!("not called")
        }
        async fn prepare(
            &self,
            _: &super::Tables,
            _: Option<&super::TableId>,
            _: &super::Layout,
        ) -> Result<(), super::Error> {
            panic!("not called")
        }
        async fn publish(
            &self,
            _: &str,
            _: &super::Publish,
        ) -> Result<super::PublishOutcome, super::Error> {
            panic!("not called")
        }
        async fn columns(
            &self,
            _: &super::TableId,
        ) -> Result<Option<Vec<dexaflow_sink_warehouse::Column>>, super::Error> {
            panic!("not called")
        }
        fn job_cost(&self, _: &str) -> Option<crate::JobCost> {
            None
        }
        async fn drop_table(&self, _: &super::TableId) -> Result<(), super::Error> {
            panic!("not called")
        }
    }

    #[test]
    fn a_zoneless_timestamp_partitions_as_a_timestamp() {
        // The load gives a zoneless Parquet timestamp the BigQuery type
        // TIMESTAMP (live run of 2026-12-31), so its partitions truncate a
        // TIMESTAMP.
        let schema = r#"{"type":"struct","schema-id":0,"fields":[
            {"id":1,"name":"at","required":false,"type":"timestamp"},
            {"id":2,"name":"tz","required":false,"type":"timestamptz"}]}"#;
        for field in ["at", "tz"] {
            let spec = super::LayoutSpec {
                partition: Some(super::PartitionBy {
                    field: field.into(),
                    granularity: crate::Granularity::Day,
                }),
                cluster: Vec::new(),
            };
            let layout = super::layout(&spec, schema).unwrap();
            assert_eq!(
                layout.partition.unwrap().kind,
                crate::TimeType::Timestamp,
                "{field}"
            );
        }
    }

    #[test]
    fn job_ids_are_unique_to_the_sink() {
        use dexaflow_sink_warehouse::Warehouse as _;
        let stream = dexaflow_engine_core::StreamRef::new("t", "d", "s").unwrap();
        let generation = dexaflow_engine_core::Generation {
            run_id: "scheduled__2026-12-31".into(),
            plan_try: 1,
            plan_epoch: 1,
        };
        let commit = dexaflow_engine_core::CommitId::of(&stream, &generation);
        let (a, b) = (super::Bq::new(Unused), super::Bq::new(Unused));
        let id = a.statement_id("load", &commit, (1, 1), 0).unwrap();
        // The same sink asks the same job again after a lost reply.
        assert_eq!(id, a.statement_id("load", &commit, (1, 1), 0).unwrap());
        // Another sink with the same commit, try and epoch (another install
        // writing to the project, or one whose database was reset) never
        // gets an answer from this sink's job.
        assert_ne!(id, b.statement_id("load", &commit, (1, 1), 0).unwrap());
        assert_ne!(id, a.statement_id("publish", &commit, (1, 1), 0).unwrap());
        assert_ne!(id, a.statement_id("load", &commit, (1, 1), 1).unwrap());
    }

    #[test]
    fn the_protocol_checks_columns_with_bigquery_rules() {
        use dexaflow_sink_warehouse::Warehouse as _;
        let bq = super::Bq::new(Unused);
        bq.check_column("order_id").unwrap();
        assert!(bq.check_column("a`b").is_err());
    }
}
