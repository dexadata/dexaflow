//! The MySQL source: discovery, plans and the reads of a plan.
//!
//! # Views (ADR 0128 item 1)
//!
//! - *Session snapshot*: one data task, reading on one connection that
//!   starts a `REPEATABLE READ` transaction `WITH CONSISTENT SNAPSHOT`. It
//!   takes no table lock. MySQL cannot share a snapshot between
//!   connections, so reading on several is opt in
//!   ([`MySqlSource::with_synchronized_snapshot`]): a holder connection
//!   takes `LOCK TABLES ... READ` on the table, which waits for the writers
//!   in flight and holds new ones off while the readers start, then
//!   unlocks. The lock waits at most a few seconds behind a long
//!   transaction; without it in time, or without the `LOCK TABLES`
//!   privilege, the task reads on one connection and says so. A snapshot
//!   holds back `InnoDB`'s purge, so its age is bounded like Postgres's
//!   (ADR 0128 item 2).
//!
//!   Every snapshot reader also holds a metadata lock on the table until
//!   its transaction ends: a DDL statement on the table waits for the read,
//!   and the writers queued behind that DDL wait too. This is inherent to
//!   a consistent read in MySQL; the snapshot age limit bounds it, and the
//!   docs of the connection should say so.
//! - *Bounded window*: an incremental stream whose read does not fit the
//!   snapshot age reads rows at or below the plan's upper bound, each split
//!   in its own statement.
//!
//! An integer cursor has no clock for the safety lag to hold back: a value
//! is taken at insert and seen at commit, so a writer still open when the
//! plan reads the highest value may commit a lower one below the bound.
//! The plan waits, for at most the safety lag, for every transaction that
//! held a write lock on the table when it read the highest value, and
//! fails with [`Error::OpenTransactions`] past it (a zero lag does not
//! wait). It reads the writers from `performance_schema.data_locks`, so an
//! integer cursor needs the Performance Schema on, `SELECT` on that table,
//! and a base table; without them the plan refuses it. Values an application takes
//! before its insert (its own counter) are not covered.
//!
//! A snapshot covers `InnoDB` tables only; the plan refuses a full refresh of
//! a table in another engine.
//!
//! # Sessions
//!
//! Reader connections are kept in a pool and handed to one split at a
//! time; a semaphore of the reader count bounds them. A reader set in a
//! UTC session reads `timestamp` values as instants, with
//! `net_write_timeout` raised so a slow consumer does not make the server
//! drop the connection, and with no statement time limit.

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use dexaflow_engine_core::{Estimate, NameFold, SourceCost, SourcePlan, ViewKind};
use dexaflow_source_contract::{
    BatchLimits, ConnectionLimits, CursorValue, Mode, OnSchemaChange, SchemaChange, Window,
    check_fold, choose_view, estimate_seconds, first_difference, lower_bound, reader_connections,
    reconcile_names, reconcile_schema, split_count, task_connections, upper_bound,
};
use futures_util::Stream;
use futures_util::future::BoxFuture;
use serde::{Deserialize, Serialize};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::cost::{CostMode, Meter};
use crate::decode::RowDecoder;
use crate::error::{ER_LOCK_WAIT_TIMEOUT, ER_TABLE_DEF_CHANGED, Error, Result};
use crate::plan::{KeyStats, Split, plan_splits};
use crate::sql::{
    KeyRange, TableRef, cursor_sql, ident, literal, parse_datetime, parse_epoch_micros,
    split_select,
};
use crate::types::{Decoder, PlannedColumn, SourceColumn, arrow_schema, map_column, parse_cast};
use crate::wire::{Config, Conn};

/// Schemas discovery leaves out.
const SYSTEM_SCHEMAS: &str = "'mysql', 'information_schema', 'performance_schema', 'sys'";

/// Longest the holder waits for `LOCK TABLES`, in seconds.
const LOCK_WAIT_SECONDS: u32 = 3;

/// A table or view the source can read, with its columns.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Relation {
    /// The relation.
    pub table: TableRef,
    /// `table` or `view`.
    pub kind: String,
    /// Columns in order.
    pub columns: Vec<DiscoveredColumn>,
}

/// A column as discovery sees it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiscoveredColumn {
    /// Name.
    pub name: String,
    /// Type as MySQL prints it.
    pub source_type: String,
    /// The decoder of the type table, or why there is none and which cast
    /// would work.
    pub mapping: std::result::Result<Decoder, String>,
}

/// A stream's request to plan a read.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlanRequest {
    /// The relation.
    pub table: TableRef,
    /// Columns to read, in order; all columns when `None`.
    pub columns: Option<Vec<String>>,
    /// Cast targets by column name (see the type table in [`crate::types`]).
    pub casts: BTreeMap<String, String>,
    /// Full refresh or incremental.
    pub mode: Mode,
    /// Schema policy against `previous_schema`, or else against
    /// `previous_columns`.
    pub on_schema_change: OnSchemaChange,
    /// The columns the previous plan of this stream recorded.
    pub previous_schema: Option<Vec<PlannedColumn>>,
    /// The column names of the table the sink has published, in its
    /// spelling, when no previous plan's schema is known (ADR 0128 item 7).
    #[serde(default)]
    pub previous_columns: Option<Vec<String>>,
    /// How the sink stores column names: `previous_columns` are in its
    /// spelling, and two source columns it would store as one name fail
    /// the plan.
    #[serde(default)]
    pub name_fold: NameFold,
    /// A column with a single column unique index to cut key ranges on,
    /// when the primary key is not one integer column. Unset, an
    /// incremental stream's integer cursor cuts its window.
    pub split_key: Option<String>,
    /// The read is spread over separate data tasks (ADR 0126 item 11): an
    /// incremental read plans a bounded window even when one snapshot would
    /// fit, since a snapshot cannot cross pods.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub spread: bool,
}

impl PlanRequest {
    /// A full refresh of every column of `table`.
    #[must_use]
    pub fn full(table: TableRef) -> Self {
        Self {
            table,
            columns: None,
            casts: BTreeMap::new(),
            mode: Mode::FullRefresh,
            on_schema_change: OnSchemaChange::Fail,
            previous_schema: None,
            previous_columns: None,
            name_fold: NameFold::Exact,
            split_key: None,
            spread: false,
        }
    }
}

/// What a plan fixed for every read of the stream.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Plan {
    /// The relation.
    pub table: TableRef,
    /// The columns every read must find, in read order.
    pub columns: Vec<PlannedColumn>,
    /// The view kind.
    pub view: ViewKind,
    /// The cursor window of an incremental stream. `None` for a full
    /// refresh, or when the source has no row yet.
    pub window: Option<Window>,
    /// The splits. Empty when there is nothing to read.
    pub splits: Vec<Split>,
    /// Data tasks the view allows: 1 for a session snapshot.
    pub max_data_tasks: usize,
    /// Most connections one data task opens: the slots it takes in the
    /// connection's pool (ADR 0128 item 4).
    pub connections: usize,
    /// The size estimate the choices came from.
    pub estimate: Estimate,
    /// Why the splits are what they are, for the task log.
    pub split_reason: String,
    /// CPU the server spent on planning.
    pub planning_cost: SourceCost,
}

impl Plan {
    /// The Arrow schema of every batch.
    #[must_use]
    pub fn arrow_schema(&self) -> SchemaRef {
        arrow_schema(&self.columns)
    }
}

/// The MySQL source.
#[derive(Debug, Clone)]
pub struct MySqlSource {
    config: Config,
    limits: ConnectionLimits,
    batch: BatchLimits,
    cost: CostMode,
    synchronized_snapshot: bool,
}

impl MySqlSource {
    /// A source reading through `config` within `limits`.
    #[must_use]
    pub fn new(config: Config, limits: ConnectionLimits) -> Self {
        Self {
            config,
            limits,
            batch: BatchLimits::default(),
            cost: CostMode::Measure,
            synchronized_snapshot: false,
        }
    }

    /// Lets a session snapshot read on several connections. They are lined
    /// up by `LOCK TABLES t READ` on one more connection while each reader
    /// starts its snapshot: writers to the table wait for that moment, and
    /// the lock itself waits behind any long transaction on the table, at
    /// most a few seconds, after which the read falls back to one
    /// connection and says so. Off by default: a snapshot then reads on one
    /// connection, which takes no lock at all.
    #[must_use]
    pub fn with_synchronized_snapshot(mut self, on: bool) -> Self {
        self.synchronized_snapshot = on;
        self
    }

    /// The connections a view may use: one for a snapshot unless the
    /// readers may be synchronized.
    fn max_connections(&self, view: ViewKind) -> usize {
        if view == ViewKind::SessionSnapshot && !self.synchronized_snapshot {
            1
        } else {
            self.limits.max_connections
        }
    }

    /// Sets when a batch is closed.
    #[must_use]
    pub fn with_batch_limits(mut self, batch: BatchLimits) -> Self {
        self.batch = batch;
        self
    }

    /// Sets whether reads measure the server's CPU.
    #[must_use]
    pub fn with_cost_mode(mut self, cost: CostMode) -> Self {
        self.cost = cost;
        self
    }

    /// The memory one data task of `plan` declares: per reader, its read
    /// buffer and four batches of the byte limit (the batch being built,
    /// the one handed out, and their builders' reserve).
    #[must_use]
    pub fn declared_memory_bytes(&self, plan: &Plan) -> u64 {
        let readers = u64::try_from(plan.connections.max(1)).unwrap_or(u64::MAX);
        let per = 4 * u64::try_from(self.batch.bytes).unwrap_or(u64::MAX) + (1 << 20);
        readers.saturating_mul(per)
    }

    async fn control(&self) -> Result<Conn> {
        let mut c = Conn::connect(&self.config).await?;
        c.exec("SET SESSION sql_mode = REPLACE(@@SESSION.sql_mode, 'NO_BACKSLASH_ESCAPES', '')")
            .await?;
        c.exec("SET NAMES utf8mb4").await?;
        Ok(c)
    }

    async fn discover_impl(&self) -> Result<Vec<Relation>> {
        let mut c = self.control().await?;
        let tables = c
            .query(&format!(
                "SELECT TABLE_SCHEMA, TABLE_NAME, TABLE_TYPE FROM information_schema.TABLES \
                 WHERE TABLE_SCHEMA NOT IN ({SYSTEM_SCHEMAS}) ORDER BY TABLE_SCHEMA, TABLE_NAME"
            ))
            .await?;
        let columns = c
            .query(&format!(
                "SELECT TABLE_SCHEMA, TABLE_NAME, {COLUMN_FIELDS} FROM information_schema.COLUMNS \
                 WHERE TABLE_SCHEMA NOT IN ({SYSTEM_SCHEMAS}) \
                 ORDER BY TABLE_SCHEMA, TABLE_NAME, ORDINAL_POSITION"
            ))
            .await?;
        c.quit().await?;
        let mut by_table: BTreeMap<(String, String), Vec<DiscoveredColumn>> = BTreeMap::new();
        for row in columns {
            let key = (text(&row, 0)?, text(&row, 1)?);
            let col = source_column(&row[2..])?;
            by_table.entry(key).or_default().push(DiscoveredColumn {
                name: col.name.clone(),
                source_type: col.column_type.clone(),
                mapping: map_column(&col),
            });
        }
        let mut out = Vec::new();
        for row in tables {
            let (db, name) = (text(&row, 0)?, text(&row, 1)?);
            let kind = if text(&row, 2)? == "VIEW" {
                "view"
            } else {
                "table"
            };
            out.push(Relation {
                columns: by_table
                    .remove(&(db.clone(), name.clone()))
                    .unwrap_or_default(),
                table: TableRef::new(db, name),
                kind: kind.to_owned(),
            });
        }
        Ok(out)
    }

    async fn plan_impl(&self, request: &PlanRequest) -> Result<Plan> {
        let mut c = self.control().await?;
        let mut meter = Meter::start(&mut c, self.cost).await?;
        let table = &request.table;
        let TableInfo {
            is_view,
            engine,
            rows,
            bytes,
        } = table_info(&mut c, table).await?;

        let current = planned_columns(&describe(&mut c, table).await?, request)?;
        // Two columns the sink would store as one name fail every load, the
        // first included, whatever the policy.
        check_fold(&current, request.name_fold).map_err(|change| schema_changed(table, change))?;
        let columns = match (&request.previous_schema, &request.previous_columns) {
            (Some(prev), _) => reconcile_schema(prev, &current, request.on_schema_change)
                .map_err(|change| schema_changed(table, change))?,
            (None, Some(names)) => {
                reconcile_names(names, &current, request.on_schema_change, request.name_fold)
                    .map_err(|change| schema_changed(table, change))?
            }
            (None, None) => current,
        };

        let incremental = matches!(request.mode, Mode::Incremental { .. });
        let readers_wanted = reader_connections(
            ViewKind::SessionSnapshot,
            self.max_connections(ViewKind::SessionSnapshot),
        );
        let estimate_secs =
            estimate_seconds(bytes, self.limits.read_bytes_per_second, readers_wanted);
        let view = if request.spread && incremental {
            ViewKind::BoundedWindow
        } else {
            choose_view(incremental, estimate_secs, self.limits.max_snapshot_age).map_err(
                |(estimate_seconds, max_seconds)| Error::SnapshotTooLong {
                    estimate_seconds,
                    max_seconds,
                },
            )?
        };
        if view == ViewKind::SessionSnapshot && !is_view && !engine.eq_ignore_ascii_case("InnoDB") {
            return Err(Error::InvalidRequest(format!(
                "{table} uses the {engine} engine, which has no consistent snapshot; \
                 read it as an incremental stream, or move it to InnoDB"
            )));
        }

        let window = request_window(&mut c, request, is_view, &columns).await?;
        let nothing = incremental && window.is_none();

        let readers = reader_connections(view, self.max_connections(view));
        let (key, rows_read, bytes_read) = self
            .key_for(
                &mut c,
                request,
                &columns,
                window.as_ref(),
                (is_view, rows, bytes),
                readers,
            )
            .await?;
        let count = split_count(bytes_read, self.limits.target_split_bytes, readers);
        let (splits, split_reason) = if nothing {
            (
                Vec::new(),
                "nothing to read: the cursor column has no values".into(),
            )
        } else if is_view {
            (
                vec![Split::Whole],
                "one read: views have no physical ranges".into(),
            )
        } else {
            plan_splits(count, key.as_ref(), rows_read)
        };
        let planning_cost = meter.finish(&mut c).await?;
        c.quit().await?;
        Ok(Plan {
            table: table.clone(),
            max_data_tasks: match view {
                ViewKind::SessionSnapshot => 1,
                _ => splits.len().max(1),
            },
            connections: task_connections(view, self.max_connections(view), splits.len()),
            columns,
            view,
            window,
            splits,
            estimate: Estimate {
                bytes: bytes_read,
                rows: rows_read,
                seconds: estimate_seconds(bytes_read, self.limits.read_bytes_per_second, readers),
            },
            split_reason,
            planning_cost,
        })
    }

    /// The key to cut ranges on, and the rows and bytes the read covers.
    /// An integer cursor cuts the window itself: ranges of the cursor within
    /// the window's bounds, sized by the rows inside it, so a window over the
    /// newest rows does not spread as if it held the whole table.
    async fn key_for(
        &self,
        conn: &mut Conn,
        request: &PlanRequest,
        columns: &[PlannedColumn],
        window: Option<&Window>,
        (is_view, rows, bytes): (bool, u64, u64),
        readers: usize,
    ) -> Result<(Option<KeyStats>, u64, u64)> {
        if let Some(w) = window
            && request.split_key.is_none()
            && !is_view
            && is_integer_cursor(columns, &w.column)
        {
            let (stats, inside) = window_key_stats(conn, &request.table, w).await?;
            let per_row = bytes / rows.max(1);
            return Ok((Some(stats), inside, inside.saturating_mul(per_row)));
        }
        let count = split_count(bytes, self.limits.target_split_bytes, readers);
        let key = if wants_split_key(count, is_view) {
            split_key(conn, &request.table, request.split_key.as_deref()).await?
        } else {
            None
        };
        Ok((key, rows, bytes))
    }

    async fn reader(&self) -> Result<Conn> {
        let mut c = self.control().await?;
        c.exec("SET SESSION time_zone = '+00:00'").await?;
        c.exec(&format!(
            "SET SESSION net_write_timeout = {}",
            self.limits.max_snapshot_age.as_secs().max(600)
        ))
        .await?;
        c.exec("SET SESSION max_execution_time = 0").await?;
        Ok(c)
    }

    async fn open_impl(&self, plan: &Plan) -> Result<MySqlSession> {
        let wanted =
            reader_connections(plan.view, self.max_connections(plan.view)).min(plan.splits.len());
        let mut note = None;
        let snapshot = plan.view == ViewKind::SessionSnapshot;
        let mut conns = if snapshot && wanted > 1 {
            match self.lock_for_snapshot(plan).await {
                Ok(mut holder) => {
                    let conns = self.start_readers(plan, wanted).await?;
                    holder.exec("UNLOCK TABLES").await?;
                    holder.quit().await?;
                    conns
                }
                Err(e) if e.is_privilege() || e.server_code() == Some(ER_LOCK_WAIT_TIMEOUT) => {
                    note = Some(format!(
                        "reading on one connection: the readers could not be synchronized ({e})"
                    ));
                    self.start_readers(plan, 1).await?
                }
                Err(e) => return Err(e),
            }
        } else {
            self.start_readers(plan, wanted).await?
        };
        if let Some(first) = conns.first_mut() {
            check_schema(&mut first.conn, plan).await?;
        }
        let readers = conns.len();
        Ok(MySqlSession {
            plan: plan.clone(),
            batch: self.batch,
            pool: Arc::new(Mutex::new(conns)),
            permits: Arc::new(Semaphore::new(readers)),
            readers,
            note,
        })
    }

    async fn lock_for_snapshot(&self, plan: &Plan) -> Result<Conn> {
        let mut holder = Conn::connect(&self.config).await?;
        holder
            .exec(&format!(
                "SET SESSION lock_wait_timeout = {LOCK_WAIT_SECONDS}"
            ))
            .await?;
        holder
            .exec(&format!("LOCK TABLES {} READ", plan.table.quoted()))
            .await?;
        Ok(holder)
    }

    async fn start_readers(&self, plan: &Plan, n: usize) -> Result<Vec<ReaderConn>> {
        let mut out = Vec::with_capacity(n);
        for _ in 0..n {
            let mut conn = self.reader().await?;
            let meter = Meter::start(&mut conn, self.cost).await?;
            if plan.view == ViewKind::SessionSnapshot {
                // A consistent snapshot needs REPEATABLE READ, whatever the
                // server's default; the level holds for the next transaction.
                conn.exec("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
                    .await?;
                conn.exec("START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY")
                    .await?;
            }
            out.push(ReaderConn { conn, meter });
        }
        Ok(out)
    }
}

/// What `information_schema.TABLES` says of a relation.
struct TableInfo {
    is_view: bool,
    engine: String,
    rows: u64,
    bytes: u64,
}

async fn table_info(c: &mut Conn, table: &TableRef) -> Result<TableInfo> {
    let info = c
        .query(&format!(
            "SELECT TABLE_TYPE, ENGINE, TABLE_ROWS, DATA_LENGTH FROM information_schema.TABLES \
             WHERE TABLE_SCHEMA = {} AND TABLE_NAME = {}",
            literal(&table.database),
            literal(&table.name)
        ))
        .await?;
    let Some(info) = info.first() else {
        return Err(Error::InvalidRequest(format!("{table} does not exist")));
    };
    Ok(TableInfo {
        is_view: text(info, 0)? == "VIEW",
        engine: info[1].clone().unwrap_or_default(),
        rows: number(info, 2).unwrap_or(0),
        bytes: number(info, 3).unwrap_or(0),
    })
}

/// The `information_schema.COLUMNS` fields the type table reads.
const COLUMN_FIELDS: &str = "COLUMN_NAME, DATA_TYPE, COLUMN_TYPE, NUMERIC_PRECISION, \
                             NUMERIC_SCALE, CHARACTER_SET_NAME, IS_NULLABLE";

fn text(row: &[Option<String>], i: usize) -> Result<String> {
    row.get(i)
        .cloned()
        .flatten()
        .ok_or_else(|| Error::Protocol(format!("missing field {i} in a metadata row")))
}

fn number(row: &[Option<String>], i: usize) -> Option<u64> {
    row.get(i)?.as_deref()?.parse().ok()
}

fn source_column(row: &[Option<String>]) -> Result<SourceColumn> {
    Ok(SourceColumn {
        name: text(row, 0)?,
        data_type: text(row, 1)?.to_ascii_lowercase(),
        column_type: text(row, 2)?.to_ascii_lowercase(),
        precision: number(row, 3).and_then(|v| u32::try_from(v).ok()),
        scale: number(row, 4).and_then(|v| u32::try_from(v).ok()),
        charset: row.get(5).cloned().flatten(),
        nullable: row.get(6).cloned().flatten().as_deref() == Some("YES"),
    })
}

async fn describe(c: &mut Conn, table: &TableRef) -> Result<Vec<SourceColumn>> {
    let rows = c
        .query(&format!(
            "SELECT {COLUMN_FIELDS} FROM information_schema.COLUMNS \
             WHERE TABLE_SCHEMA = {} AND TABLE_NAME = {} ORDER BY ORDINAL_POSITION",
            literal(&table.database),
            literal(&table.name)
        ))
        .await?;
    rows.iter().map(|r| source_column(r)).collect()
}

/// The columns a request reads, mapped through the type table and its
/// casts.
fn planned_columns(source: &[SourceColumn], request: &PlanRequest) -> Result<Vec<PlannedColumn>> {
    for name in request.casts.keys() {
        if !source.iter().any(|c| &c.name == name) {
            return Err(Error::InvalidRequest(format!(
                "cast for unknown column {name:?}"
            )));
        }
    }
    let wanted: Vec<&SourceColumn> = match &request.columns {
        None => source.iter().collect(),
        Some(names) => names
            .iter()
            .map(|n| {
                source
                    .iter()
                    .find(|c| &c.name == n)
                    .ok_or_else(|| Error::InvalidRequest(format!("unknown column {n:?}")))
            })
            .collect::<Result<_>>()?,
    };
    wanted
        .into_iter()
        .map(|c| {
            let (cast, decoder) = match request.casts.get(&c.name) {
                Some(target) => {
                    let (sql, d) = parse_cast(target).map_err(Error::InvalidRequest)?;
                    (Some(sql), d)
                }
                None => (
                    None,
                    map_column(c).map_err(|reason| Error::Refused {
                        column: c.name.clone(),
                        source_type: c.column_type.clone(),
                        reason,
                    })?,
                ),
            };
            Ok(PlannedColumn {
                name: c.name.clone(),
                source_type: c.column_type.clone(),
                cast,
                decoder,
            })
        })
        .collect()
}

fn schema_changed(table: &TableRef, change: SchemaChange) -> Error {
    Error::SchemaChanged {
        table: table.quoted(),
        change,
    }
}

/// The cursor window of an incremental stream (ADR 0128 item 3).
/// The cursor window of an incremental request, `None` for a full refresh
/// or when the cursor column has no values.
async fn request_window(
    c: &mut Conn,
    request: &PlanRequest,
    is_view: bool,
    columns: &[PlannedColumn],
) -> Result<Option<Window>> {
    match &request.mode {
        Mode::FullRefresh => Ok(None),
        Mode::Incremental {
            cursor,
            safety_lag,
            previous_bound,
        } => {
            cursor_window(
                c,
                (&request.table, is_view),
                columns,
                cursor,
                *safety_lag,
                *previous_bound,
            )
            .await
        }
    }
}

async fn cursor_window(
    c: &mut Conn,
    (table, is_view): (&TableRef, bool),
    columns: &[PlannedColumn],
    cursor: &str,
    lag: Duration,
    previous: Option<CursorValue>,
) -> Result<Option<Window>> {
    let col = columns
        .iter()
        .find(|c| c.name == cursor)
        .ok_or_else(|| Error::InvalidRequest(format!("cursor {cursor:?} is not a read column")))?;
    if col.cast.is_some() {
        return Err(Error::InvalidRequest(format!(
            "cursor {cursor:?} may not be cast"
        )));
    }
    let q = ident(cursor);
    let t = table.quoted();
    let lag_us = i64::try_from(lag.as_micros()).unwrap_or(i64::MAX);
    let (max, clock) = match col.decoder {
        Decoder::Int8
        | Decoder::UInt8
        | Decoder::Int16
        | Decoder::UInt16
        | Decoder::Int32
        | Decoder::UInt32
        | Decoder::Int64 => {
            check_writers_visible(c, table, is_view).await?;
            let r = c.query(&format!("SELECT MAX({q}) FROM {t}")).await?;
            let max = first(&r)
                .map(|v| {
                    v.parse::<i64>()
                        .map_err(|_| Error::Protocol(format!("integer {v:?}")))
                })
                .transpose()?
                .map(CursorValue::Integer);
            if max.is_some() {
                wait_for_writers(c, table, lag).await?;
            }
            (max, None)
        }
        Decoder::Timestamp => {
            let r = c
                .query(&format!(
                    "SELECT UNIX_TIMESTAMP(MAX({q})), UNIX_TIMESTAMP(NOW(6)) FROM {t}"
                ))
                .await?;
            let parse = |v: &str| {
                parse_epoch_micros(v).ok_or_else(|| Error::Protocol(format!("epoch {v:?}")))
            };
            let row = r.first();
            let max = row.and_then(|r| r[0].as_deref()).map(parse).transpose()?;
            let now = row.and_then(|r| r[1].as_deref()).map(parse).transpose()?;
            (
                max.map(CursorValue::TimestampTz),
                now.map(|n| CursorValue::TimestampTz(n.saturating_sub(lag_us))),
            )
        }
        Decoder::DateTime => {
            let r = c
                .query(&format!("SELECT MAX({q}), NOW(6) FROM {t}"))
                .await?;
            let parse = |v: &str| {
                parse_datetime(v).ok_or_else(|| Error::Protocol(format!("datetime {v:?}")))
            };
            let row = r.first();
            let max = row.and_then(|r| r[0].as_deref()).map(parse).transpose()?;
            let now = row.and_then(|r| r[1].as_deref()).map(parse).transpose()?;
            (
                max.map(CursorValue::Timestamp),
                now.map(|n| CursorValue::Timestamp(n.saturating_sub(lag_us))),
            )
        }
        other => {
            return Err(Error::InvalidRequest(format!(
                "cursor {cursor:?} must be a signed integer up to bigint, an unsigned one up to int, \
                 a datetime or a timestamp, not {other:?}"
            )));
        }
    };
    let Some(upper) = upper_bound(max, clock) else {
        return Ok(None);
    };
    // The committed cursor never moves back.
    let upper = previous.map_or(upper, |p| upper.max(p));
    Ok(Some(Window {
        column: cursor.to_owned(),
        lower_exclusive: lower_bound(previous),
        upper_inclusive: upper,
    }))
}

/// How often a plan asks whether the table's open writers have ended.
const WRITER_POLL: Duration = Duration::from_millis(50);

/// The transactions other than this session's that hold a write intention
/// lock on the table: every `InnoDB` writer of a row takes one (`IX`) before
/// its first row lock and keeps it until it ends. Read from
/// `performance_schema.data_locks` alone, which is live:
/// `information_schema.innodb_trx` is served from a cache refreshed at most
/// every 100 ms, so a writer newer than the cache would be missed.
fn open_writers_sql(table: &TableRef) -> String {
    format!(
        "SELECT DISTINCT ENGINE_TRANSACTION_ID FROM performance_schema.data_locks \
         WHERE LOCK_TYPE = 'TABLE' AND LOCK_MODE IN ('IX', 'X') \
         AND OBJECT_SCHEMA = {} AND OBJECT_NAME = {} \
         AND THREAD_ID <> PS_CURRENT_THREAD_ID()",
        literal(&table.database),
        literal(&table.name)
    )
}

/// Refuses an integer cursor where the plan cannot see the table's
/// writers: on a view, whose writers lock its base tables, and where the
/// Performance Schema is off or the user may not read
/// `performance_schema.data_locks`.
async fn check_writers_visible(c: &mut Conn, table: &TableRef, is_view: bool) -> Result<()> {
    let refuse = |why: &str| {
        Error::InvalidRequest(format!(
            "{why}, so the plan cannot see the writers of {}; an integer cursor needs them \
             (or use a time cursor)",
            table.quoted()
        ))
    };
    if is_view {
        return Err(refuse("the relation is a view"));
    }
    let on = c.query("SELECT @@performance_schema").await?;
    if first(&on) != Some("1") {
        return Err(refuse("the Performance Schema is off"));
    }
    match c
        .query(&format!("{} LIMIT 0", open_writers_sql(table)))
        .await
    {
        Ok(_) => Ok(()),
        // Access denied to a table (1142) or for lacking a privilege (1227).
        Err(Error::Server {
            code: 1142 | 1227, ..
        }) => Err(refuse(
            "the user may not read performance_schema.data_locks (grant SELECT on it)",
        )),
        Err(e) => Err(e),
    }
}

/// Waits, for at most `lag` (not at all for a zero lag), until every
/// transaction that was writing to the table when the highest cursor value
/// was read has ended.
///
/// An integer cursor has no clock to hold back by the safety lag. A value is
/// taken when a writer inserts and becomes visible when that writer commits,
/// so a writer still open when the plan reads the highest value may hold a
/// lower one that would land below the committed bound and never be read
/// (ADR 0128 item 3); `AUTO_INCREMENT` hands out values that way under every
/// `innodb_autoinc_lock_mode`. Such a writer took its value, and its table
/// lock, before the highest one was read, and keeps the lock until it ends,
/// so it is among the holders read right after. Once every one of them has
/// ended, every value at or below the highest one is committed or never
/// will be. Values taken before the insert (an application's own counter)
/// are not covered; the crate documentation says so.
async fn wait_for_writers(c: &mut Conn, table: &TableRef, lag: Duration) -> Result<()> {
    let sql = open_writers_sql(table);
    let writers: Vec<String> = c
        .query(&sql)
        .await?
        .into_iter()
        .filter_map(|r| r.into_iter().next().flatten())
        .collect();
    if writers.is_empty() {
        return Ok(());
    }
    let ids = writers
        .iter()
        .map(|w| literal(w))
        .collect::<Vec<_>>()
        .join(", ");
    let still_open =
        format!("SELECT COUNT(*) FROM ({sql}) w WHERE w.ENGINE_TRANSACTION_ID IN ({ids})");
    let started = std::time::Instant::now();
    loop {
        let open: u64 = first(&c.query(&still_open).await?)
            .and_then(|v| v.parse().ok())
            .unwrap_or(0);
        if open == 0 {
            return Ok(());
        }
        let waited = started.elapsed();
        if waited >= lag {
            return Err(Error::OpenTransactions {
                count: open,
                waited_seconds: waited.as_secs(),
            });
        }
        tokio::time::sleep(WRITER_POLL.min(lag.saturating_sub(waited))).await;
    }
}

fn first(rows: &[Vec<Option<String>>]) -> Option<&str> {
    rows.first()?.first()?.as_deref()
}

/// Whether `cursor` is one of the integer columns a window can be cut on.
fn is_integer_cursor(columns: &[PlannedColumn], cursor: &str) -> bool {
    columns.iter().any(|c| {
        c.name == cursor
            && matches!(
                c.decoder,
                Decoder::Int8
                    | Decoder::UInt8
                    | Decoder::Int16
                    | Decoder::UInt16
                    | Decoder::Int32
                    | Decoder::UInt32
                    | Decoder::Int64
            )
    })
}

/// The cursor's range and row count inside an integer window. The cursor
/// needs no unique index to cut on: the ranges partition its values, and a
/// writer only moves a row's cursor upward, past the window's top, so an
/// update between two split reads leaves the row for the next run and
/// never puts it in two splits.
async fn window_key_stats(
    conn: &mut Conn,
    table: &TableRef,
    window: &Window,
) -> Result<(KeyStats, u64)> {
    let q = ident(&window.column);
    let mut predicate = format!("{q} <= {}", cursor_sql(window.upper_inclusive));
    if let Some(low) = window.lower_exclusive {
        predicate = format!("{q} > {} AND {predicate}", cursor_sql(low));
    }
    let rows = conn
        .query(&format!(
            "SELECT CAST(MIN({q}) AS SIGNED), CAST(MAX({q}) AS SIGNED), COUNT(*) FROM {} WHERE {predicate}",
            table.quoted()
        ))
        .await?;
    let row = rows.first();
    let get = |i: usize| {
        row.and_then(|r| r[i].as_deref())
            .and_then(|v| v.parse::<i64>().ok())
    };
    let inside = row
        .and_then(|r| r[2].as_deref())
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(0);
    Ok((
        KeyStats {
            column: window.column.clone(),
            min_max: get(0).zip(get(1)),
        },
        inside,
    ))
}

/// The unique, not null integer key to cut ranges on: the named split key,
/// or a primary key of one integer column.
async fn split_key(
    c: &mut Conn,
    table: &TableRef,
    named: Option<&str>,
) -> Result<Option<KeyStats>> {
    // Indexes of one column that are unique, with the column's type and
    // nullability.
    let rows = c
        .query(&format!(
            "SELECT s.INDEX_NAME, s.COLUMN_NAME, c.DATA_TYPE, c.IS_NULLABLE \
             FROM information_schema.STATISTICS s \
             JOIN information_schema.COLUMNS c ON c.TABLE_SCHEMA = s.TABLE_SCHEMA \
               AND c.TABLE_NAME = s.TABLE_NAME AND c.COLUMN_NAME = s.COLUMN_NAME \
             WHERE s.TABLE_SCHEMA = {db} AND s.TABLE_NAME = {name} AND s.NON_UNIQUE = 0 \
               AND s.EXPRESSION IS NULL \
               AND (SELECT COUNT(*) FROM information_schema.STATISTICS x \
                    WHERE x.TABLE_SCHEMA = s.TABLE_SCHEMA AND x.TABLE_NAME = s.TABLE_NAME \
                      AND x.INDEX_NAME = s.INDEX_NAME) = 1",
            db = literal(&table.database),
            name = literal(&table.name)
        ))
        .await?;
    let integer = |t: &str| matches!(t, "tinyint" | "smallint" | "mediumint" | "int" | "bigint");
    let candidate = rows.iter().find(|r| {
        let (index, column) = (r[0].as_deref(), r[1].as_deref());
        let ok = r[2].as_deref().is_some_and(integer) && r[3].as_deref() == Some("NO");
        ok && match named {
            Some(n) => column == Some(n),
            None => index == Some("PRIMARY"),
        }
    });
    let Some(column) = candidate.and_then(|r| r[1].clone()) else {
        return Ok(None);
    };
    let q = ident(&column);
    // Unsigned bigint keys above i64 cannot be cut; MIN and MAX come from
    // the index in O(log n).
    let r = c
        .query(&format!(
            "SELECT CAST(MIN({q}) AS SIGNED), CAST(MAX({q}) AS SIGNED), MAX({q}) <= 9223372036854775807 FROM {}",
            table.quoted()
        ))
        .await?;
    let row = r.first();
    let get = |i: usize| {
        row.and_then(|r| r[i].as_deref())
            .and_then(|v| v.parse::<i64>().ok())
    };
    if row.and_then(|r| r[2].as_deref()) == Some("0") {
        return Ok(None);
    }
    Ok(Some(KeyStats {
        column,
        min_max: get(0).zip(get(1)),
    }))
}

/// Whether the plan looks up a key to cut ranges on. Looking one up for
/// a single split or for a view gives the same plan at the cost of one
/// query, so `.cargo/mutants.toml` leaves this function out of mutation.
fn wants_split_key(count: usize, is_view: bool) -> bool {
    count > 1 && !is_view
}

/// Compares the table now with the plan before reading (ADR 0128 item 7):
/// every planned column must still be there with its source type, and a
/// column read without a cast must still map to its planned decoder.
/// Columns added since are not read, so they do not matter.
async fn check_schema(c: &mut Conn, plan: &Plan) -> Result<()> {
    let source = describe(c, &plan.table).await?;
    let mut current = Vec::with_capacity(plan.columns.len());
    for p in &plan.columns {
        let Some(s) = source.iter().find(|s| s.name == p.name) else {
            return Err(schema_changed(
                &plan.table,
                SchemaChange::Dropped(p.name.clone()),
            ));
        };
        let decoder = match &p.cast {
            Some(_) => Ok(p.decoder),
            None => map_column(s),
        };
        let Ok(decoder) = decoder else {
            return Err(schema_changed(
                &plan.table,
                SchemaChange::Retyped {
                    column: p.name.clone(),
                    from: p.source_type.clone(),
                    to: s.column_type.clone(),
                },
            ));
        };
        current.push(PlannedColumn {
            name: s.name.clone(),
            source_type: s.column_type.clone(),
            cast: p.cast.clone(),
            decoder,
        });
    }
    match first_difference(&plan.columns, &current) {
        None => Ok(()),
        Some(change) => Err(schema_changed(&plan.table, change)),
    }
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

impl dexaflow_engine_core::Source for MySqlSource {
    type Request = PlanRequest;
    type Relation = Relation;
    type Plan = Plan;
    type Session = MySqlSession;
    type Error = Error;

    fn discover(&self) -> impl Future<Output = Result<Vec<Relation>>> + Send {
        self.discover_impl()
    }

    fn plan(&self, request: &PlanRequest) -> impl Future<Output = Result<Plan>> + Send {
        self.plan_impl(request)
    }

    fn open(&self, plan: &Plan) -> impl Future<Output = Result<MySqlSession>> + Send {
        self.open_impl(plan)
    }
}

struct ReaderConn {
    conn: Conn,
    meter: Meter,
}

/// The open read of one plan.
pub struct MySqlSession {
    plan: Plan,
    batch: BatchLimits,
    pool: Arc<Mutex<Vec<ReaderConn>>>,
    permits: Arc<Semaphore>,
    readers: usize,
    note: Option<String>,
}

impl std::fmt::Debug for MySqlSession {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MySqlSession")
            .field("table", &self.plan.table)
            .field("readers", &self.readers)
            .finish_non_exhaustive()
    }
}

impl MySqlSession {
    /// Reader connections the session holds.
    #[must_use]
    pub fn readers(&self) -> usize {
        self.readers
    }

    /// Why the session reads on fewer connections than the plan allows, if
    /// it does.
    #[must_use]
    pub fn note(&self) -> Option<&str> {
        self.note.as_deref()
    }

    /// Starts reading one split of the plan.
    ///
    /// # Errors
    ///
    /// [`Error::InvalidRequest`] for a split of another plan; the server's
    /// errors; [`Error::SchemaChanged`] when the result's types are not the
    /// plan's.
    pub async fn read(&self, split: &Split) -> Result<SplitReader> {
        if !self.plan.splits.contains(split) {
            return Err(Error::InvalidRequest(
                "the split is not one of the plan's".into(),
            ));
        }
        if self.readers == 0 {
            return Err(Error::InvalidRequest(
                "the session holds no connection".into(),
            ));
        }
        let permit = Arc::clone(&self.permits)
            .acquire_owned()
            .await
            .map_err(|_| Error::InvalidRequest("the session is closed".into()))?;
        let Some(mut rc) = self.pool.lock().ok().and_then(|mut p| p.pop()) else {
            return Err(Error::InvalidRequest(
                "every connection of the session was lost to an unfinished read".into(),
            ));
        };
        let range = match split {
            Split::Whole => None,
            Split::KeyRange { column, low, high } => Some(KeyRange {
                column,
                low: *low,
                high: *high,
            }),
        };
        let sql = split_select(
            &self.plan.table,
            &self.plan.columns,
            range.as_ref(),
            self.plan.window.as_ref(),
        );
        let started = async {
            let (id, _) = rc.conn.prepare(&sql).await?;
            let cols = rc.conn.execute(id).await?;
            Ok::<_, Error>((id, cols))
        }
        .await;
        let (id, cols) = match started {
            Ok(v) => v,
            Err(e) => {
                let e = self.map_read_error(e);
                if !matches!(e, Error::Io(_) | Error::Protocol(_)) {
                    self.give_back(rc);
                }
                return Err(e);
            }
        };
        if cols.len() != self.plan.columns.len() {
            return Err(self.map_read_error(Error::Protocol(format!(
                "the server returned {} columns for {} planned",
                cols.len(),
                self.plan.columns.len()
            ))));
        }
        for (p, c) in self.plan.columns.iter().zip(&cols) {
            if !p.decoder.accepts(c) {
                return Err(schema_changed(
                    &self.plan.table,
                    SchemaChange::Retyped {
                        column: p.name.clone(),
                        from: p.source_type.clone(),
                        to: format!("{:?}", c.column_type),
                    },
                ));
            }
        }
        Ok(SplitReader::new(Rows {
            decoder: RowDecoder::new(&self.plan.columns, self.batch),
            conn: Some(rc),
            stmt: id,
            pool: Arc::clone(&self.pool),
            table: self.plan.table.quoted(),
            done: false,
            _permit: permit,
        }))
    }

    fn give_back(&self, rc: ReaderConn) {
        if let Ok(mut p) = self.pool.lock() {
            p.push(rc);
        }
    }

    fn map_read_error(&self, e: Error) -> Error {
        map_read_error(&self.plan.table.quoted(), e)
    }

    /// Ends the session: commits the snapshots, closes the connections, and
    /// returns what the server spent.
    ///
    /// # Errors
    ///
    /// The server's errors while ending the transactions.
    pub async fn close(self) -> Result<SourceCost> {
        let conns: Vec<ReaderConn> = self
            .pool
            .lock()
            .map_or_else(|_| Vec::new(), |mut p| std::mem::take(&mut *p));
        // A connection lost to a read that failed or was dropped mid stream
        // cannot be measured.
        let lost = self.readers.saturating_sub(conns.len());
        let mut total = SourceCost {
            unmeasured_connections: u64::try_from(lost).unwrap_or(u64::MAX),
            ..SourceCost::default()
        };
        for mut rc in conns {
            // Ends the snapshot; a no-op on a connection outside one.
            rc.conn.exec("COMMIT").await?;
            total.add(&rc.meter.finish(&mut rc.conn).await?);
            rc.conn.quit().await?;
        }
        Ok(total)
    }
}

impl dexaflow_engine_core::Session for MySqlSession {
    type Split = Split;
    type Error = Error;
    type Reader = SplitReader;

    fn read(&self, split: &Split) -> impl Future<Output = Result<SplitReader>> + Send {
        MySqlSession::read(self, split)
    }

    fn close(self) -> impl Future<Output = Result<SourceCost>> + Send {
        MySqlSession::close(self)
    }
}

fn map_read_error(table: &str, e: Error) -> Error {
    if e.server_code() == Some(ER_TABLE_DEF_CHANGED) {
        Error::DefinitionChanged {
            table: table.to_owned(),
        }
    } else {
        e
    }
}

/// The read of one split: a stream of batches, pulled one at a time, so
/// the caller sets the pace and the reader never holds more than its
/// declared memory.
pub struct SplitReader {
    schema: SchemaRef,
    table: String,
    rows: u64,
    state: ReaderState,
}

enum ReaderState {
    /// Waiting for the next pull.
    Idle(Box<Rows>),
    /// Reading the next batch.
    Busy(BoxFuture<'static, (Box<Rows>, Result<Option<RecordBatch>>)>),
    /// The split ended or failed.
    Done,
}

/// What the reading of a split holds between batches.
struct Rows {
    decoder: RowDecoder,
    conn: Option<ReaderConn>,
    stmt: u32,
    pool: Arc<Mutex<Vec<ReaderConn>>>,
    table: String,
    done: bool,
    _permit: OwnedSemaphorePermit,
}

impl std::fmt::Debug for SplitReader {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SplitReader")
            .field("table", &self.table)
            .field("rows", &self.rows)
            .finish_non_exhaustive()
    }
}

impl SplitReader {
    fn new(rows: Rows) -> Self {
        Self {
            schema: rows.decoder.schema(),
            table: rows.table.clone(),
            rows: 0,
            state: ReaderState::Idle(Box::new(rows)),
        }
    }

    /// The schema of every batch: the plan's.
    #[must_use]
    pub fn schema(&self) -> SchemaRef {
        SchemaRef::clone(&self.schema)
    }

    /// Rows handed out so far.
    #[must_use]
    pub fn rows(&self) -> u64 {
        self.rows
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

impl Rows {
    async fn next(&mut self) -> Result<Option<RecordBatch>> {
        if self.done {
            return Ok(None);
        }
        let Some(rc) = self.conn.as_mut() else {
            return Ok(None);
        };
        loop {
            match rc.conn.next_row().await {
                Ok(Some(row)) => match self.decoder.push(row) {
                    Ok(true) => return self.decoder.finish(),
                    Ok(false) => {}
                    Err(e) => {
                        // The rest of the result is still on the wire: the
                        // connection cannot be used again.
                        self.done = true;
                        self.conn = None;
                        return Err(e);
                    }
                },
                Ok(None) => {
                    self.done = true;
                    let batch = self.decoder.finish()?;
                    if let Some(mut rc) = self.conn.take() {
                        rc.conn.close_stmt(self.stmt).await?;
                        if let Ok(mut p) = self.pool.lock() {
                            p.push(rc);
                        }
                    }
                    return Ok(batch);
                }
                Err(e) => {
                    self.done = true;
                    self.conn = None;
                    return Err(map_read_error(&self.table, e));
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_signed_or_narrow_integer_cursor_cuts_a_window() {
        let col = |name: &str, decoder| PlannedColumn {
            name: name.into(),
            source_type: String::new(),
            cast: None,
            decoder,
        };
        let columns = [
            col("id", Decoder::Int64),
            col("small", Decoder::UInt16),
            col("big", Decoder::UInt64),
            col("at", Decoder::DateTime),
        ];
        assert!(is_integer_cursor(&columns, "id"));
        assert!(is_integer_cursor(&columns, "small"));
        // An unsigned 64 bit value does not fit the signed bounds of a cut.
        assert!(!is_integer_cursor(&columns, "big"));
        assert!(!is_integer_cursor(&columns, "at"));
        assert!(!is_integer_cursor(&columns, "missing"));
        // The name and the type must both be the cursor's.
        assert!(!is_integer_cursor(&[col("id", Decoder::Text)], "id"));
        assert!(!is_integer_cursor(&[col("other", Decoder::Int64)], "id"));
    }

    fn src(name: &str, data_type: &str) -> SourceColumn {
        SourceColumn {
            name: name.into(),
            data_type: data_type.into(),
            column_type: data_type.into(),
            precision: None,
            scale: None,
            charset: None,
            nullable: true,
        }
    }

    #[test]
    fn requests_pick_columns_and_casts() {
        let source = [src("a", "int"), src("g", "geometry"), src("b", "bigint")];
        let t = TableRef::new("d", "t");
        let e = planned_columns(&source, &PlanRequest::full(t.clone())).unwrap_err();
        assert!(
            matches!(e, Error::Refused { ref column, .. } if column == "g"),
            "{e}"
        );
        let mut r = PlanRequest::full(t.clone());
        r.casts.insert("g".into(), "binary".into());
        let cols = planned_columns(&source, &r).unwrap();
        assert_eq!(cols.len(), 3);
        assert_eq!(cols[1].cast.as_deref(), Some("BINARY"));
        assert_eq!(cols[1].decoder, Decoder::Binary);
        r.columns = Some(vec!["b".into(), "a".into()]);
        r.casts.clear();
        let cols = planned_columns(&source, &r).unwrap();
        assert_eq!(
            cols.iter().map(|c| c.name.as_str()).collect::<Vec<_>>(),
            ["b", "a"]
        );
        r.columns = Some(vec!["zz".into()]);
        assert!(matches!(
            planned_columns(&source, &r),
            Err(Error::InvalidRequest(_))
        ));
        r.columns = None;
        r.casts.insert("zz".into(), "char".into());
        assert!(matches!(
            planned_columns(&source, &r),
            Err(Error::InvalidRequest(_))
        ));
        r.casts.clear();
        r.casts.insert("g".into(), "text".into());
        assert!(matches!(
            planned_columns(&source, &r),
            Err(Error::InvalidRequest(_))
        ));
    }

    #[test]
    fn metadata_fields_parse() {
        let row = vec![
            Some("c".to_owned()),
            Some("DECIMAL".to_owned()),
            Some("decimal(10,2) unsigned".to_owned()),
            Some("10".to_owned()),
            Some("2".to_owned()),
            None,
            Some("NO".to_owned()),
        ];
        let c = source_column(&row).unwrap();
        assert_eq!(c.data_type, "decimal");
        assert_eq!(
            (c.precision, c.scale, c.nullable),
            (Some(10), Some(2), false)
        );
        assert!(source_column(&row[..1]).is_err());
        assert_eq!(number(&row, 3), Some(10));
        assert_eq!(number(&row, 5), None);
        assert_eq!(number(&row, 9), None);
        assert_eq!(first(&[vec![Some("x".into())]]), Some("x"));
        assert_eq!(first(&[]), None);
    }

    #[test]
    fn a_changed_definition_is_named() {
        let e = map_read_error(
            "`d`.`t`",
            Error::Server {
                code: ER_TABLE_DEF_CHANGED,
                state: "HY000".into(),
                message: String::new(),
            },
        );
        assert!(matches!(e, Error::DefinitionChanged { ref table } if table == "`d`.`t`"));
        let other = map_read_error("t", Error::Protocol("x".into()));
        assert!(matches!(other, Error::Protocol(_)));
    }
}
