//! The MongoDB source: discovery, plans, sessions and split readers.
//!
//! A plan opens a snapshot session, whose first read fixes the cluster time
//! every later read of the plan uses (see [`crate::plan`]), and in it reads
//! the smallest and largest `_id` and, for an incremental stream, the
//! highest cursor value. Outside it, one `$sample` gives both the schema
//! (unless the stream declares one) and the `_id` cut points, and
//! `$collStats` the size. A data task opens one client whose pool holds the
//! plan's connection count, and each split is one `find` in a session of
//! its own, at the plan's cluster time.
//!
//! # Incremental reads
//!
//! The cursor is a top level field of kind `date`, `int` or `long`. Each
//! run reads the documents whose cursor is above the stored bound and at
//! or below a new bound (ADR 0128 item 3). A date cursor's new bound is the
//! smaller of its highest value and the server clock minus the safety lag:
//! an application sets the date from its own clock before the write
//! commits, and the lag covers that delay once (ADR 0128 item 3 as amended
//! on 2026-12-30), so the next run starts at the stored bound and rereads
//! nothing.
//! An integer cursor's new bound is its highest value at the cluster time;
//! a document written later with a lower value is skipped, so an integer
//! cursor fits only values a single writer takes in increasing order.
//! MongoDB compares one type at a time, so a document whose cursor holds a
//! value of another type (a date written as a string) is never read by an
//! incremental stream; the bad value counts of a full refresh show them.
//! Updates are seen when they move the cursor, deletes never.
//!
//! # Cost
//!
//! MongoDB reports no CPU per operation to a client, so every connection
//! counts as unmeasured; the statements are counted.

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::{Context, Poll};
use std::time::Duration;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use bson::{Bson, Document, RawDocumentBuf, Timestamp, doc};
use dexaflow_engine_core::{Estimate, NameFold, SourceCost, SourcePlan, ViewKind};
use dexaflow_source_contract::{
    BatchLimits, ConnectionLimits, CursorValue, Mode, OnSchemaChange, SchemaChange, Window,
    check_fold, estimate_seconds, lower_bound, split_count, task_connections, upper_bound,
};
use futures_util::future::BoxFuture;
use futures_util::{Stream, TryStreamExt};
use mongodb::options::{ReadConcern, SelectionCriteria};
use mongodb::{Client, ClientSession, Collection, Database, SessionCursor};
use serde::{Deserialize, Serialize};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::connection::Config;
use crate::decode::{Decoder, OnBadValue};
use crate::error::{Error, Result};
use crate::plan::{IdStats, ReadAt, Split, choose_read, history_limit, plan_splits};
use crate::types::{Kind, Observed, PlannedColumn, RESCUED_COLUMN, arrow_schema, declared, infer};

/// Databases discovery leaves out.
const SYSTEM_DATABASES: [&str; 3] = ["admin", "local", "config"];

/// Documents a plan samples by default.
pub const DEFAULT_SAMPLE: usize = 1000;

/// A collection, by database and name.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct CollectionRef {
    /// The database.
    pub database: String,
    /// The collection.
    pub name: String,
}

impl CollectionRef {
    /// `database.name`.
    #[must_use]
    pub fn new(database: impl Into<String>, name: impl Into<String>) -> Self {
        Self {
            database: database.into(),
            name: name.into(),
        }
    }
}

impl std::fmt::Display for CollectionRef {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}.{}", self.database, self.name)
    }
}

/// A collection discovery found, with the columns a sample infers.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Relation {
    /// The collection.
    pub collection: CollectionRef,
    /// `collection`, `view` or `timeseries`.
    pub kind: String,
    /// The columns of a sample of [`Relation::SAMPLE`] documents.
    pub columns: Vec<PlannedColumn>,
}

impl Relation {
    /// Documents discovery samples per collection.
    pub const SAMPLE: usize = 100;
}

/// What a plan does with a field no kind holds.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UnknownTypes {
    /// The field is read as relaxed Extended JSON text.
    #[default]
    Text,
    /// The plan fails, naming the field and the types seen.
    Fail,
}

/// A field of a declared schema.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeclaredField {
    /// The field.
    pub name: String,
    /// Its kind, by the names of [`crate::types`].
    #[serde(rename = "type")]
    pub kind: String,
}

/// A stream's request to plan a read.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlanRequest {
    /// The collection.
    pub collection: CollectionRef,
    /// The fields to read and their kinds; inferred from a sample when
    /// `None`.
    pub declared: Option<Vec<DeclaredField>>,
    /// Full refresh or incremental.
    pub mode: Mode,
    /// Schema policy against `previous_schema`.
    pub on_schema_change: OnSchemaChange,
    /// The columns the previous plan of this stream recorded.
    pub previous_schema: Option<Vec<PlannedColumn>>,
    /// The schema of the table the sink already published, with its field
    /// metadata. When set it is the previous schema (it wins over
    /// `previous_schema`): the kinds come from the table and the sample only
    /// finds fields the table lacks.
    #[serde(skip)]
    pub published: Option<SchemaRef>,
    /// The column names of the published table, as the sink stores them,
    /// when the sink keeps no Arrow types (a warehouse); `published` wins.
    pub published_columns: Option<Vec<String>>,
    /// How the sink stores column names.
    pub name_fold: NameFold,
    /// What an inferred field no kind holds becomes.
    pub unknown_types: UnknownTypes,
    /// What a value its column does not hold does.
    pub on_bad_value: OnBadValue,
    /// Documents to sample.
    pub sample_size: usize,
}

impl PlanRequest {
    /// A full refresh of `collection` with an inferred schema.
    #[must_use]
    pub fn full(collection: CollectionRef) -> Self {
        Self {
            collection,
            declared: None,
            mode: Mode::FullRefresh,
            on_schema_change: OnSchemaChange::Fail,
            previous_schema: None,
            published: None,
            published_columns: None,
            name_fold: NameFold::Exact,
            unknown_types: UnknownTypes::Text,
            on_bad_value: OnBadValue::Rescue,
            sample_size: DEFAULT_SAMPLE,
        }
    }
}

/// A cluster time, as the plan records it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterTime {
    /// Seconds since the epoch.
    pub time: u32,
    /// Order inside the second.
    pub increment: u32,
}

impl From<Timestamp> for ClusterTime {
    fn from(t: Timestamp) -> Self {
        Self {
            time: t.time,
            increment: t.increment,
        }
    }
}

impl From<ClusterTime> for Timestamp {
    fn from(t: ClusterTime) -> Self {
        Self {
            time: t.time,
            increment: t.increment,
        }
    }
}

impl std::fmt::Display for ClusterTime {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Timestamp({}, {})", self.time, self.increment)
    }
}

/// What a plan fixed for every read of the stream.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Plan {
    /// The collection.
    pub collection: CollectionRef,
    /// The columns, `_id` first.
    pub columns: Vec<PlannedColumn>,
    /// What a bad value does; under rescue the schema ends with
    /// `_rescued_data`.
    pub on_bad_value: OnBadValue,
    /// The view kind.
    pub view: ViewKind,
    /// How the reads see the collection.
    pub read_at: ReadAt,
    /// The cluster time of every read under [`ReadAt::ClusterTime`].
    pub cluster_time: Option<ClusterTime>,
    /// The cursor window of an incremental stream. `None` for a full
    /// refresh, or when the collection has no cursor value yet.
    pub window: Option<Window>,
    /// The splits. Empty when there is nothing to read.
    pub splits: Vec<Split>,
    /// Data tasks the plan allows.
    pub max_data_tasks: usize,
    /// Most connections one data task opens.
    pub connections: usize,
    /// The size estimate the choices came from.
    pub estimate: Estimate,
    /// Why the splits are what they are, for the task log.
    pub split_reason: String,
    /// What planning cost the server.
    pub planning_cost: SourceCost,
}

impl Plan {
    /// The Arrow schema of every batch.
    #[must_use]
    pub fn arrow_schema(&self) -> SchemaRef {
        arrow_schema(&self.columns, self.on_bad_value == OnBadValue::Rescue)
    }

    /// The query filter of one split: its `_id` range and the window.
    #[must_use]
    pub fn filter(&self, split: &Split) -> Document {
        let mut parts = Vec::new();
        let id = split.filter();
        if !id.is_empty() {
            parts.push(id);
        }
        if let Some(w) = &self.window {
            parts.push(window_filter(w));
        }
        match parts.len() {
            0 => Document::new(),
            1 => parts.remove(0),
            _ => doc! { "$and": parts },
        }
    }
}

/// The value of a cursor bound in the query.
fn cursor_bson(v: CursorValue) -> Bson {
    match v {
        CursorValue::Integer(i) => Bson::Int64(i),
        // Dates are milliseconds; the bound is always a whole millisecond.
        CursorValue::Timestamp(us) | CursorValue::TimestampTz(us) => {
            Bson::DateTime(bson::DateTime::from_millis(us.div_euclid(1000)))
        }
    }
}

fn window_filter(w: &Window) -> Document {
    let mut range = doc! { "$lte": cursor_bson(w.upper_inclusive) };
    if let Some(lo) = w.lower_exclusive {
        range.insert("$gt", cursor_bson(lo));
    }
    doc! { w.column.clone(): range }
}

impl SourcePlan for Plan {
    type Split = Split;

    fn view(&self) -> ViewKind {
        self.view
    }

    fn splits(&self) -> &[Split] {
        &self.splits
    }

    fn max_data_tasks(&self) -> usize {
        self.max_data_tasks
    }

    fn connections(&self) -> usize {
        self.connections
    }

    fn estimate(&self) -> Estimate {
        self.estimate
    }

    fn planning_cost(&self) -> SourceCost {
        self.planning_cost
    }

    fn bound(&self) -> Option<dexaflow_engine_core::Cursor> {
        self.window.as_ref().map(|w| w.upper_inclusive.to_cursor())
    }
}

/// The columns of a new plan given the previous plan's (ADR 0128 item 7).
/// A sample is a guess, not the collection's schema, so a field the sample
/// missed is not dropped and a field seen with another kind keeps its old
/// kind (its values that do not fit are bad values). Only a new field is a
/// change: refused, added, or left to the rescue column by the policy. The
/// sink stores names with `fold`, so names are compared folded, and a
/// previous column the sample saw takes the sample's spelling.
///
/// # Errors
///
/// The first new field under [`OnSchemaChange::Fail`]; two fields the sink
/// would store as one name.
pub fn reconcile(
    previous: &[PlannedColumn],
    current: &[PlannedColumn],
    policy: OnSchemaChange,
    fold: NameFold,
) -> std::result::Result<Vec<PlannedColumn>, SchemaChange> {
    let same = |a: &str, b: &str| fold.apply(a) == fold.apply(b);
    let mut out: Vec<PlannedColumn> = previous
        .iter()
        .map(|p| match current.iter().find(|c| same(&c.name, &p.name)) {
            Some(c) => PlannedColumn {
                name: c.name.clone(),
                ..p.clone()
            },
            None => p.clone(),
        })
        .collect();
    for c in current {
        if previous.iter().any(|p| same(&p.name, &c.name)) {
            continue;
        }
        match policy {
            OnSchemaChange::Fail => return Err(SchemaChange::Added(c.name.clone())),
            OnSchemaChange::AddColumns => out.push(c.clone()),
            OnSchemaChange::IgnoreNew => {}
        }
    }
    check_fold(&out, fold)?;
    Ok(out)
}

/// The previous columns of a table whose sink keeps only names (a
/// warehouse): a name the sample saw keeps the sample's kind for this run,
/// one it did not is `json`, which holds any value. The sink's own check
/// refuses a kind its table does not hold.
fn from_names(names: &[String], current: &[PlannedColumn], fold: NameFold) -> Vec<PlannedColumn> {
    names
        .iter()
        .map(|n| {
            current
                .iter()
                .find(|c| fold.apply(&c.name) == n.as_str())
                .cloned()
                .unwrap_or_else(|| PlannedColumn::new(n.as_str(), Kind::Json, "published"))
        })
        .collect()
}

/// Whether a `hello` reply is of a replica set member or a `mongos`: a
/// standalone server keeps no history to read at a cluster time.
fn replicated(hello: &Document) -> bool {
    hello.get_str("setName").is_ok() || hello.get_str("msg").is_ok_and(|m| m == "isdbgrid")
}

/// The window of a `getParameter` reply.
fn window_of(reply: &Document) -> Option<Duration> {
    match reply.get("minSnapshotHistoryWindowInSeconds") {
        Some(Bson::Int32(v)) => u64::try_from(*v).ok().map(Duration::from_secs),
        Some(Bson::Int64(v)) => u64::try_from(*v).ok().map(Duration::from_secs),
        _ => None,
    }
}

/// A size or count of `$collStats`: the server writes an int, a long or,
/// past a long, a double. Sizes past 2^53 bytes lose precision in a double
/// and are an estimate anyway.
fn size_number(v: Option<&Bson>) -> Option<u64> {
    match v {
        Some(Bson::Int32(v)) => u64::try_from(*v).ok(),
        Some(Bson::Int64(v)) => u64::try_from(*v).ok(),
        #[allow(
            clippy::cast_possible_truncation,
            clippy::cast_sign_loss,
            reason = "a non negative size, rounded"
        )]
        Some(Bson::Double(v)) if *v >= 0.0 => Some(v.round() as u64),
        _ => None,
    }
}

/// What the reads at the plan's cluster time found.
struct Bounds {
    cluster_time: Option<ClusterTime>,
    min_max: Option<(Bson, Bson)>,
    window: Option<Window>,
    nothing_new: bool,
    statements: u64,
}

/// The MongoDB source.
#[derive(Debug, Clone)]
pub struct MongoSource {
    config: Config,
    limits: ConnectionLimits,
    batch: BatchLimits,
}

impl MongoSource {
    /// A source reading through `config` within `limits`.
    #[must_use]
    pub fn new(config: Config, limits: ConnectionLimits) -> Self {
        Self {
            config,
            limits,
            batch: BatchLimits::default(),
        }
    }

    /// Sets when a batch is closed.
    #[must_use]
    pub fn with_batch_limits(mut self, batch: BatchLimits) -> Self {
        self.batch = batch;
        self
    }

    /// The memory one data task of `plan` declares: per reader, the
    /// driver's reply buffer (a reply holds at most 16 MiB of documents
    /// plus one document of up to 16 MiB) and two batches of the byte limit
    /// (the one being built and the one handed out), with their builders'
    /// reserve.
    #[must_use]
    pub fn declared_memory_bytes(&self, plan: &Plan) -> u64 {
        let readers = u64::try_from(plan.connections.max(1)).unwrap_or(u64::MAX);
        let per = 4 * u64::try_from(self.batch.bytes).unwrap_or(u64::MAX) + (32 << 20);
        readers.saturating_mul(per)
    }

    async fn client(&self, pool: usize) -> Result<Client> {
        let options = self
            .config
            .client_options(u32::try_from(pool).unwrap_or(u32::MAX))
            .await?;
        Ok(Client::with_options(options)?)
    }

    async fn discover_impl(&self) -> Result<Vec<Relation>> {
        let client = self.client(1).await?;
        let databases = match &self.config.database {
            Some(d) => vec![d.clone()],
            None => client.list_database_names().await?,
        };
        let mut out = Vec::new();
        for name in databases {
            if SYSTEM_DATABASES.contains(&name.as_str()) {
                continue;
            }
            let db = client.database(&name);
            let mut specs: Vec<_> = db.list_collections().await?.try_collect().await?;
            specs.sort_by(|a, b| a.name.cmp(&b.name));
            for spec in specs {
                if spec.name.starts_with("system.") {
                    continue;
                }
                let kind = format!("{:?}", spec.collection_type).to_lowercase();
                let coll = db.collection::<RawDocumentBuf>(&spec.name);
                let mut observed = Observed::default();
                let mut cursor = coll
                    .aggregate(vec![doc! { "$sample": { "size": i64::try_from(Relation::SAMPLE).unwrap_or(100) } }])
                    .with_type::<RawDocumentBuf>()
                    .await?;
                while let Some(d) = cursor.try_next().await? {
                    observed.add(&d).map_err(|e| Error::Bson(e.to_string()))?;
                }
                let columns = infer(&observed, false).unwrap_or_default();
                out.push(Relation {
                    collection: CollectionRef::new(&name, &spec.name),
                    kind,
                    columns,
                });
            }
        }
        Ok(out)
    }

    async fn plan_impl(&self, request: &PlanRequest) -> Result<Plan> {
        let statements = AtomicU64::new(0);
        let count = || statements.fetch_add(1, Ordering::Relaxed);
        let client = self.client(1).await?;
        let db = client.database(&request.collection.database);
        let name = request.collection.to_string();

        let hello = db.run_command(doc! { "hello": 1 }).await?;
        count();
        if !replicated(&hello) {
            return Err(Error::Standalone(self.config.url.clone()));
        }
        let server_clock = hello.get_datetime("localTime").ok().copied();
        let collation = self.collection_collation(&db, &request.collection).await?;
        count();

        let coll = db.collection::<Document>(&request.collection.name);
        let raw = db.collection::<RawDocumentBuf>(&request.collection.name);
        let (observed, ids) = Self::sample(&raw, request.sample_size).await?;
        count();

        let strict = request.unknown_types == UnknownTypes::Fail;
        let columns = Self::columns(request, &observed, strict)?;
        let rescue = request.on_bad_value == OnBadValue::Rescue;
        let rescue_name = request.name_fold.apply(RESCUED_COLUMN);
        if rescue
            && columns
                .iter()
                .any(|c| request.name_fold.apply(&c.name) == rescue_name)
        {
            return Err(Error::Invalid(format!(
                "{name} has a field named {RESCUED_COLUMN}, the rescue column; set on_bad_value: \
                 fail, or rename the field"
            )));
        }

        let Bounds {
            cluster_time,
            min_max,
            window,
            nothing_new,
            statements: snapshot_statements,
        } = Self::bounds(&client, &db, &coll, request, &columns, server_clock, &name).await?;
        statements.fetch_add(snapshot_statements, Ordering::Relaxed);

        let (bytes, rows) = self.collection_size(&coll).await?;
        count();
        let readers = self.limits.max_connections.max(1);
        let seconds = estimate_seconds(bytes, self.limits.read_bytes_per_second, readers);
        let estimate = Estimate {
            bytes,
            rows,
            seconds,
        };
        let limit = history_limit(
            self.history_window(&client).await,
            self.limits.max_snapshot_age,
        );
        count();
        let incremental = matches!(request.mode, Mode::Incremental { .. });
        let (view, read_at) =
            choose_read(incremental, seconds, limit).map_err(|(e, l)| Error::SnapshotBudget {
                collection: name.clone(),
                estimate: Duration::from_secs(e),
                limit: Duration::from_secs(l),
            })?;

        let (splits, split_reason) = if nothing_new || min_max.is_none() {
            (Vec::new(), "nothing to read".to_owned())
        } else {
            let wanted = split_count(bytes, self.limits.target_split_bytes, readers);
            plan_splits(
                wanted,
                &IdStats {
                    min_max,
                    sample: ids,
                    collation,
                },
            )
        };
        let connections = task_connections(view, readers, splits.len());
        Ok(Plan {
            collection: request.collection.clone(),
            columns,
            on_bad_value: request.on_bad_value,
            view,
            read_at,
            cluster_time: if read_at == ReadAt::ClusterTime {
                cluster_time
            } else {
                None
            },
            window,
            max_data_tasks: splits.len().max(1),
            splits,
            connections,
            estimate,
            split_reason,
            planning_cost: SourceCost {
                statements: statements.load(Ordering::Relaxed),
                unmeasured_connections: 1,
                ..SourceCost::default()
            },
        })
    }

    /// One sample for the schema and the cut points.
    async fn sample(
        raw: &Collection<RawDocumentBuf>,
        size: usize,
    ) -> Result<(Observed, Vec<Bson>)> {
        let size = i64::try_from(size.max(1)).unwrap_or(i64::MAX);
        let mut observed = Observed::default();
        let mut ids = Vec::new();
        let mut sampled = raw
            .aggregate(vec![doc! { "$sample": { "size": size } }])
            .with_type::<RawDocumentBuf>()
            .await?;
        while let Some(d) = sampled.try_next().await? {
            observed.add(&d).map_err(|e| Error::Bson(e.to_string()))?;
            if let Ok(Some(id)) = d.get("_id")
                && let Ok(id) = Bson::try_from(id)
            {
                ids.push(id);
            }
        }
        Ok((observed, ids))
    }

    /// The reads at the plan's cluster time: the cluster time itself, the
    /// smallest and largest `_id` and the cursor window.
    async fn bounds(
        client: &Client,
        db: &Database,
        coll: &Collection<Document>,
        request: &PlanRequest,
        columns: &[PlannedColumn],
        server_clock: Option<bson::DateTime>,
        name: &str,
    ) -> Result<Bounds> {
        let mut statements = 0;
        // The cluster time: the first read of a snapshot session fixes it.
        let mut session = client.start_session().snapshot(true).await?;
        let first = coll
            .find_one(doc! {})
            .sort(doc! { "_id": 1 })
            .projection(doc! { "_id": 1 })
            .session(&mut session)
            .await?;
        statements += 1;
        let cluster_time = session.snapshot_time().map(ClusterTime::from);
        let last = coll
            .find_one(doc! {})
            .sort(doc! { "_id": -1 })
            .projection(doc! { "_id": 1 })
            .session(&mut session)
            .await?;
        statements += 1;
        let min_max = match (first, last) {
            (Some(a), Some(b)) => a.get("_id").cloned().zip(b.get("_id").cloned()),
            _ => None,
        };
        if min_max.is_none() && !Self::collection_exists(db, &request.collection).await? {
            return Err(Error::NoCollection(name.to_owned()));
        }

        let window = match &request.mode {
            Mode::FullRefresh => None,
            Mode::Incremental {
                cursor,
                safety_lag,
                previous_bound,
            } => {
                let kind = columns
                    .iter()
                    .find(|c| &c.name == cursor)
                    .map(|c| c.kind)
                    .ok_or_else(|| {
                        Error::Invalid(format!(
                            "cursor field {cursor:?} is not in the schema of {name}"
                        ))
                    })?;
                let max = Self::max_cursor(coll, cursor, kind, &mut session, name).await?;
                statements += 1;
                let clock = match kind {
                    Kind::Date => server_clock.map(|c| {
                        let lag = i64::try_from(safety_lag.as_millis()).unwrap_or(i64::MAX);
                        CursorValue::TimestampTz(c.timestamp_millis().saturating_sub(lag) * 1000)
                    }),
                    _ => None,
                };
                let lower = lower_bound(*previous_bound);
                upper_bound(max, clock).map(|upper| Window {
                    column: cursor.clone(),
                    lower_exclusive: lower,
                    upper_inclusive: upper,
                })
            }
        };
        let nothing_new = match (&request.mode, &window) {
            (Mode::Incremental { previous_bound, .. }, Some(w)) => {
                previous_bound.is_some_and(|p| w.upper_inclusive <= p)
            }
            (Mode::Incremental { .. }, None) => true,
            (Mode::FullRefresh, _) => false,
        };
        drop(session);
        Ok(Bounds {
            cluster_time,
            min_max,
            window: if nothing_new { None } else { window },
            nothing_new,
            statements,
        })
    }

    fn columns(
        request: &PlanRequest,
        observed: &Observed,
        strict: bool,
    ) -> Result<Vec<PlannedColumn>> {
        let name = request.collection.to_string();
        let sampled = |strict: bool| -> Result<Vec<PlannedColumn>> {
            match &request.declared {
                Some(fields) => {
                    let types: BTreeMap<String, String> = fields
                        .iter()
                        .map(|f| (f.name.clone(), f.kind.clone()))
                        .collect();
                    let order: Vec<String> = fields.iter().map(|f| f.name.clone()).collect();
                    let id = observed
                        .types("_id")
                        .and_then(|s| crate::types::kind_of(s).ok());
                    declared(&types, &order, id).map_err(Error::Invalid)
                }
                None => infer(observed, strict).map_err(|unmapped| {
                    let list = unmapped
                        .iter()
                        .map(|u| format!("{:?} ({})", u.field, u.seen.join(", ")))
                        .collect::<Vec<_>>()
                        .join("; ");
                    Error::Unmapped(format!("{name}: no single type holds the fields {list}"))
                }),
            }
        };
        // The first publish takes the sample's kinds; after it the kinds
        // come from the table and a sample only finds new fields, so
        // `unknown_types: fail` judges only those.
        let current = sampled(false)?;
        let fold = request.name_fold;
        let previous = match (
            &request.published,
            &request.published_columns,
            &request.previous_schema,
        ) {
            (Some(schema), _, _) => Some(
                crate::types::published(schema, &current)
                    .map_err(|e| Error::Invalid(format!("{name}: {e}")))?,
            ),
            (None, Some(names), _) => Some(from_names(names, &current, fold)),
            (None, None, Some(previous)) => Some(previous.clone()),
            (None, None, None) => None,
        };
        let Some(previous) = previous else {
            let first = if strict { sampled(true)? } else { current };
            check_fold(&first, fold).map_err(|change| Error::SchemaChanged {
                collection: name.clone(),
                change: change.to_string(),
            })?;
            return Ok(first);
        };
        if strict
            && request.declared.is_none()
            && let Err(unmapped) = infer(observed, true)
        {
            let new: Vec<_> = unmapped
                .iter()
                .filter(|u| {
                    !previous
                        .iter()
                        .any(|p| fold.apply(&p.name) == fold.apply(&u.field))
                })
                .map(|u| format!("{:?} ({})", u.field, u.seen.join(", ")))
                .collect();
            if !new.is_empty() {
                return Err(Error::Unmapped(format!(
                    "{name}: no single type holds the fields {}",
                    new.join("; ")
                )));
            }
        }
        if request.declared.is_some() {
            // A declaration is not a guess: a declared kind the table does
            // not hold is a change of type, which no policy applies.
            if let Some((c, p)) = current.iter().find_map(|c| {
                previous
                    .iter()
                    .find(|p| {
                        fold.apply(&p.name) == fold.apply(&c.name)
                            && p.kind != c.kind
                            && c.origin == "declared"
                    })
                    .map(|p| (c, p))
            }) {
                return Err(Error::SchemaChanged {
                    collection: name,
                    change: format!(
                        "field {:?} is declared {} but the table holds {}",
                        c.name,
                        c.kind.name(),
                        p.kind.name()
                    ),
                });
            }
        }
        reconcile(&previous, &current, request.on_schema_change, fold).map_err(|change| {
            Error::SchemaChanged {
                collection: name,
                change: change.to_string(),
            }
        })
    }

    async fn max_cursor(
        coll: &Collection<Document>,
        cursor: &str,
        kind: Kind,
        session: &mut ClientSession,
        name: &str,
    ) -> Result<Option<CursorValue>> {
        let ty = match kind {
            Kind::Date => "date",
            Kind::Int32 | Kind::Int64 => "number",
            other => {
                return Err(Error::Invalid(format!(
                    "cursor field {cursor:?} of {name} is of kind {}; a cursor is a date, an int \
                     or a long",
                    other.name()
                )));
            }
        };
        let top = coll
            .find_one(doc! { cursor: { "$type": ty } })
            .sort(doc! { cursor: -1 })
            .projection(doc! { cursor: 1, "_id": 0 })
            .session(session)
            .await?;
        Ok(match top.as_ref().and_then(|d| d.get(cursor)) {
            Some(Bson::DateTime(d)) => Some(CursorValue::TimestampTz(
                d.timestamp_millis().saturating_mul(1000),
            )),
            Some(Bson::Int32(v)) => Some(CursorValue::Integer(i64::from(*v))),
            Some(Bson::Int64(v)) => Some(CursorValue::Integer(*v)),
            Some(other) => {
                return Err(Error::Invalid(format!(
                    "cursor field {cursor:?} of {name} holds {other} at its top; an integer cursor \
                     takes only int and long values"
                )));
            }
            None => None,
        })
    }

    async fn collection_collation(
        &self,
        db: &Database,
        collection: &CollectionRef,
    ) -> Result<Option<String>> {
        let specs: Vec<_> = db
            .list_collections()
            .filter(doc! { "name": &collection.name })
            .await?
            .try_collect()
            .await?;
        Ok(specs
            .into_iter()
            .next()
            .and_then(|s| s.options.collation)
            .map(|c| c.locale)
            .filter(|l| l != "simple"))
    }

    async fn collection_exists(db: &Database, collection: &CollectionRef) -> Result<bool> {
        let names = db
            .list_collection_names()
            .filter(doc! { "name": &collection.name })
            .await?;
        Ok(!names.is_empty())
    }

    /// Uncompressed bytes and documents, summed over shards.
    async fn collection_size(&self, coll: &Collection<Document>) -> Result<(u64, u64)> {
        let mut stats = coll
            .aggregate(vec![doc! { "$collStats": { "storageStats": {} } }])
            .await?;
        let (mut bytes, mut rows) = (0_u64, 0_u64);
        while let Some(s) = stats.try_next().await? {
            let storage = s.get_document("storageStats").ok();
            let num = |k: &str| storage.and_then(|d| size_number(d.get(k)));
            bytes = bytes.saturating_add(num("size").unwrap_or(0));
            rows = rows.saturating_add(num("count").unwrap_or(0));
        }
        Ok((bytes, rows))
    }

    /// `minSnapshotHistoryWindowInSeconds`, when the user may read it.
    async fn history_window(&self, client: &Client) -> Option<Duration> {
        let reply = client
            .database("admin")
            .run_command(doc! { "getParameter": 1, "minSnapshotHistoryWindowInSeconds": 1 })
            .await
            .ok()?;
        window_of(&reply)
    }

    async fn open_impl(&self, plan: &Plan) -> Result<MongoSession> {
        let client = self.client(plan.connections.max(1)).await?;
        Ok(MongoSession {
            plan: plan.clone(),
            batch: self.batch,
            client,
            permits: Arc::new(Semaphore::new(plan.connections.max(1))),
            statements: Arc::new(AtomicU64::new(0)),
        })
    }
}

impl dexaflow_engine_core::Source for MongoSource {
    type Request = PlanRequest;
    type Relation = Relation;
    type Plan = Plan;
    type Session = MongoSession;
    type Error = Error;

    fn discover(&self) -> impl Future<Output = Result<Vec<Relation>>> + Send {
        self.discover_impl()
    }

    fn plan(&self, request: &PlanRequest) -> impl Future<Output = Result<Plan>> + Send {
        self.plan_impl(request)
    }

    fn open(&self, plan: &Plan) -> impl Future<Output = Result<MongoSession>> + Send {
        self.open_impl(plan)
    }
}

/// The open read of one plan.
pub struct MongoSession {
    plan: Plan,
    batch: BatchLimits,
    client: Client,
    permits: Arc<Semaphore>,
    statements: Arc<AtomicU64>,
}

impl std::fmt::Debug for MongoSession {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MongoSession")
            .field("collection", &self.plan.collection)
            .field("connections", &self.plan.connections)
            .finish_non_exhaustive()
    }
}

impl MongoSession {
    /// Starts reading one split.
    ///
    /// # Errors
    ///
    /// A split of another plan, or the server failing the query.
    pub async fn read(&self, split: &Split) -> Result<SplitReader> {
        if !self.plan.splits.contains(split) {
            return Err(Error::ForeignSplit(
                serde_json::to_string(split).unwrap_or_default(),
            ));
        }
        let permit = Arc::clone(&self.permits)
            .acquire_owned()
            .await
            .map_err(|e| Error::Driver(e.to_string()))?;
        let mut session = match self.plan.cluster_time {
            Some(t) => {
                self.client
                    .start_session()
                    .snapshot(true)
                    .snapshot_time(Timestamp::from(t))
                    .await?
            }
            None => {
                self.client
                    .start_session()
                    .causal_consistency(false)
                    .await?
            }
        };
        let coll = self
            .client
            .database(&self.plan.collection.database)
            .collection::<RawDocumentBuf>(&self.plan.collection.name);
        let mut find = coll
            .find(self.plan.filter(split))
            .batch_size(u32::try_from(self.batch.rows.clamp(1, 100_000)).unwrap_or(1000));
        if self.plan.cluster_time.is_none() {
            find = find
                .read_concern(ReadConcern::majority())
                .selection_criteria(SelectionCriteria::ReadPreference(
                    mongodb::options::ReadPreference::Primary,
                ));
        }
        let cursor = find.session(&mut session).await?;
        self.statements.fetch_add(1, Ordering::Relaxed);
        let rows = Rows {
            decoder: Decoder::new(&self.plan.columns, self.plan.on_bad_value, self.batch),
            cursor,
            session,
            done: false,
            _permit: permit,
        };
        Ok(SplitReader::new(rows, self.plan.collection.to_string()))
    }

    /// Ends the read.
    ///
    /// # Errors
    ///
    /// None today; the signature matches the contract.
    pub async fn close(self) -> Result<SourceCost> {
        let statements = self.statements.load(Ordering::Relaxed);
        self.client.shutdown().await;
        Ok(SourceCost {
            statements,
            unmeasured_connections: u64::try_from(self.plan.connections.max(1)).unwrap_or(1),
            ..SourceCost::default()
        })
    }
}

impl dexaflow_engine_core::Session for MongoSession {
    type Split = Split;
    type Error = Error;
    type Reader = SplitReader;

    fn read(&self, split: &Split) -> impl Future<Output = Result<SplitReader>> + Send {
        MongoSession::read(self, split)
    }

    fn close(self) -> impl Future<Output = Result<SourceCost>> + Send {
        MongoSession::close(self)
    }
}

/// The read of one split: a stream of batches, pulled one at a time.
pub struct SplitReader {
    schema: SchemaRef,
    collection: String,
    rows: u64,
    rescued: u64,
    state: ReaderState,
}

enum ReaderState {
    Idle(Box<Rows>),
    Busy(BoxFuture<'static, (Box<Rows>, Result<Option<RecordBatch>>)>),
    Done,
}

struct Rows {
    decoder: Decoder,
    cursor: SessionCursor<RawDocumentBuf>,
    session: ClientSession,
    done: bool,
    _permit: OwnedSemaphorePermit,
}

impl Rows {
    async fn next(&mut self) -> Result<Option<RecordBatch>> {
        if self.done {
            return Ok(None);
        }
        loop {
            if !self.cursor.advance(&mut self.session).await? {
                self.done = true;
                return self.decoder.finish();
            }
            if self.decoder.push(self.cursor.current())? {
                return self.decoder.finish();
            }
        }
    }
}

impl std::fmt::Debug for SplitReader {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SplitReader")
            .field("collection", &self.collection)
            .field("rows", &self.rows)
            .finish_non_exhaustive()
    }
}

impl SplitReader {
    fn new(rows: Rows, collection: String) -> Self {
        Self {
            schema: rows.decoder.schema(),
            collection,
            rows: 0,
            rescued: 0,
            state: ReaderState::Idle(Box::new(rows)),
        }
    }

    /// The schema of every batch: the plan's.
    #[must_use]
    pub fn schema(&self) -> SchemaRef {
        SchemaRef::clone(&self.schema)
    }

    /// Documents handed out so far.
    #[must_use]
    pub fn rows(&self) -> u64 {
        self.rows
    }

    /// Values sent to the rescue column so far.
    #[must_use]
    pub fn rescued_values(&self) -> u64 {
        self.rescued
    }
}

impl Stream for SplitReader {
    type Item = Result<RecordBatch>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        loop {
            match std::mem::replace(&mut this.state, ReaderState::Done) {
                ReaderState::Done => return Poll::Ready(None),
                ReaderState::Idle(mut rows) => {
                    this.state = ReaderState::Busy(Box::pin(async move {
                        let r = rows.next().await;
                        (rows, r)
                    }));
                }
                ReaderState::Busy(mut f) => match f.as_mut().poll(cx) {
                    Poll::Pending => {
                        this.state = ReaderState::Busy(f);
                        return Poll::Pending;
                    }
                    Poll::Ready((rows, r)) => {
                        this.rows = rows.decoder.rows();
                        this.rescued = rows.decoder.rescued_values();
                        return Poll::Ready(match r {
                            Ok(Some(batch)) => {
                                this.state = ReaderState::Idle(rows);
                                Some(Ok(batch))
                            }
                            Ok(None) => None,
                            Err(e) => Some(Err(e)),
                        });
                    }
                },
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn col(name: &str, kind: Kind) -> PlannedColumn {
        PlannedColumn::new(name, kind, "t")
    }

    #[test]
    fn a_replica_set_member_or_a_router_reads_at_a_cluster_time() {
        assert!(replicated(
            &doc! { "setName": "rs0", "isWritablePrimary": true }
        ));
        assert!(replicated(&doc! { "msg": "isdbgrid" }));
        assert!(!replicated(&doc! { "msg": "other" }));
        assert!(!replicated(&doc! { "isWritablePrimary": true }));
    }

    #[test]
    fn the_history_window_is_an_int_or_a_long() {
        let key = "minSnapshotHistoryWindowInSeconds";
        assert_eq!(
            window_of(&doc! { key: 300 }),
            Some(Duration::from_secs(300))
        );
        assert_eq!(
            window_of(&doc! { key: 9_i64 }),
            Some(Duration::from_secs(9))
        );
        assert_eq!(window_of(&doc! { key: -1 }), None);
        assert_eq!(window_of(&doc! { key: "300" }), None);
        assert_eq!(window_of(&doc! {}), None);
    }

    #[test]
    fn collection_sizes_take_every_number_the_server_writes() {
        assert_eq!(size_number(Some(&Bson::Int32(7))), Some(7));
        assert_eq!(size_number(Some(&Bson::Int64(1 << 40))), Some(1 << 40));
        assert_eq!(size_number(Some(&Bson::Double(2.6))), Some(3));
        assert_eq!(size_number(Some(&Bson::Double(0.0))), Some(0));
        assert_eq!(size_number(Some(&Bson::Double(-1.0))), None);
        assert_eq!(size_number(Some(&Bson::Int32(-1))), None);
        assert_eq!(size_number(Some(&Bson::String("1".into()))), None);
        assert_eq!(size_number(None), None);
    }

    #[test]
    fn names_compare_through_the_sinks_fold() {
        let up = NameFold::Upper;
        let prev = vec![col("_ID", Kind::Int32), col("A", Kind::Int64)];
        let cur = vec![col("_id", Kind::Int32), col("a", Kind::String)];
        let out = reconcile(&prev, &cur, OnSchemaChange::Fail, up).unwrap();
        assert_eq!(
            out,
            vec![col("_id", Kind::Int32), col("a", Kind::Int64)],
            "the sample's spelling, the table's kind"
        );
        // Two fields the sink would store as one name.
        let cur = vec![
            col("_id", Kind::Int32),
            col("a", Kind::Int64),
            col("B", Kind::Int32),
            col("b", Kind::Int32),
        ];
        let e = reconcile(&prev, &cur, OnSchemaChange::AddColumns, up).unwrap_err();
        assert!(matches!(e, SchemaChange::FoldCollision { .. }), "{e}");
        // A warehouse table keeps only names: the sampled kind, or json.
        let names = vec!["_ID".to_owned(), "A".to_owned(), "GONE".to_owned()];
        let cur = vec![col("_id", Kind::Int32), col("a", Kind::String)];
        let prev = from_names(&names, &cur, up);
        assert_eq!(
            prev.iter()
                .map(|c| (c.name.as_str(), c.kind))
                .collect::<Vec<_>>(),
            vec![
                ("_id", Kind::Int32),
                ("a", Kind::String),
                ("GONE", Kind::Json)
            ]
        );
        assert_eq!(prev[2].origin, "published");
        let exact = from_names(&names, &cur, NameFold::Exact);
        assert_eq!(exact[0].kind, Kind::Json, "no fold, no match");
    }

    #[test]
    fn a_sample_never_drops_or_retypes_a_column_and_new_fields_follow_the_policy() {
        let prev = vec![col("_id", Kind::ObjectId), col("a", Kind::Int32)];
        let cur = vec![
            col("_id", Kind::ObjectId),
            col("a", Kind::Json),
            col("b", Kind::String),
        ];
        assert_eq!(
            reconcile(&prev, &cur, OnSchemaChange::Fail, NameFold::Exact),
            Err(SchemaChange::Added("b".into()))
        );
        assert_eq!(
            reconcile(&prev, &cur, OnSchemaChange::AddColumns, NameFold::Exact).unwrap(),
            vec![
                col("_id", Kind::ObjectId),
                col("a", Kind::Int32),
                col("b", Kind::String)
            ]
        );
        assert_eq!(
            reconcile(&prev, &cur, OnSchemaChange::IgnoreNew, NameFold::Exact).unwrap(),
            prev
        );
        assert_eq!(
            reconcile(
                &prev,
                &[col("_id", Kind::ObjectId)],
                OnSchemaChange::Fail,
                NameFold::Exact
            )
            .unwrap(),
            prev
        );
    }

    #[test]
    fn the_filter_joins_the_split_and_the_window() {
        let plan = |window| Plan {
            collection: CollectionRef::new("d", "c"),
            columns: vec![],
            on_bad_value: OnBadValue::Rescue,
            view: ViewKind::BoundedWindow,
            read_at: ReadAt::ClusterTime,
            cluster_time: None,
            window,
            splits: vec![],
            max_data_tasks: 1,
            connections: 1,
            estimate: Estimate::default(),
            split_reason: String::new(),
            planning_cost: SourceCost::default(),
        };
        assert_eq!(plan(None).filter(&Split::Whole), doc! {});
        let w = Window {
            column: "at".into(),
            lower_exclusive: Some(CursorValue::TimestampTz(1_000_000)),
            upper_inclusive: CursorValue::TimestampTz(2_000_999),
        };
        assert_eq!(
            plan(Some(w)).filter(&Split::Whole),
            doc! { "at": {
                "$lte": bson::DateTime::from_millis(2000),
                "$gt": bson::DateTime::from_millis(1000),
            } }
        );
        let w = Window {
            column: "n".into(),
            lower_exclusive: None,
            upper_inclusive: CursorValue::Integer(9),
        };
        let range = Split::IdRange {
            low: None,
            high: Some(crate::plan::IdBound::Integer(5)),
        };
        assert_eq!(
            plan(Some(w)).filter(&range),
            doc! { "$and": [ { "_id": { "$lt": 5_i64 } }, { "n": { "$lte": 9_i64 } } ] }
        );
        assert_eq!(
            cursor_bson(CursorValue::Timestamp(-1)),
            Bson::DateTime(bson::DateTime::from_millis(-1))
        );
    }

    #[test]
    fn plans_and_cluster_times_round_trip_through_json() {
        let t = ClusterTime {
            time: 1_700_000_000,
            increment: 7,
        };
        assert_eq!(ClusterTime::from(Timestamp::from(t)), t);
        assert_eq!(t.to_string(), "Timestamp(1700000000, 7)");
        let req = PlanRequest::full(CollectionRef::new("d", "c"));
        let back: PlanRequest =
            serde_json::from_str(&serde_json::to_string(&req).unwrap()).unwrap();
        assert_eq!(back, req);
        assert_eq!(CollectionRef::new("d", "c").to_string(), "d.c");
    }
}
