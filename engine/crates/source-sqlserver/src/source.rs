//! The SQL Server source: discovery, plans and the reads of a plan.
//!
//! # Views (ADR 0128 item 1)
//!
//! - *Session snapshot*, for a full refresh: one data task, reading on one
//!   connection inside one `SNAPSHOT` isolation transaction, which sees the
//!   database as it was at its first read and takes no lock. SQL Server
//!   cannot share a snapshot between connections, so the read uses one.
//!   The database must allow snapshot isolation
//!   (`ALLOW_SNAPSHOT_ISOLATION ON`); without it the plan fails with the
//!   statement that turns it on, and never falls back to a weaker level. A
//!   snapshot keeps row versions in `tempdb` while it is open, so its age is
//!   bounded like Postgres's (ADR 0128 item 2). A definition change of the
//!   table while the snapshot is open fails the read (error 3961).
//! - *Bounded window*, for an incremental stream: rows above the bound the
//!   sink stored and at or below a new bound, on as many connections as the
//!   connection allows, each split in its own statement. A split reads under
//!   `SNAPSHOT` where the database allows it, so it never waits behind a
//!   writer; otherwise under `READ COMMITTED`, which waits for row locks
//!   unless the database has `READ_COMMITTED_SNAPSHOT` on.
//!
//! # Incremental reads
//!
//! An incremental stream names a cursor column:
//!
//! - A `rowversion` column (preferred). Its new bound is the smaller of its
//!   highest value and `MIN_ACTIVE_ROWVERSION() - 1`, the last value below
//!   every transaction still open in the database, so a row whose
//!   transaction commits late is never skipped and the plan never waits.
//!   The safety lag does not apply.
//! - An integer column. Its new bound is its highest committed value,
//!   after a locking scan of the window (`READCOMMITTEDLOCK`) that waits
//!   for every transaction then writing a row inside it, up to the safety
//!   lag, and fails with [`Error::OpenTransactions`] past it. The rule holds
//!   only when the insert takes the value in increasing order (an
//!   `IDENTITY` column); a value taken earlier (`NEXT VALUE FOR` before the
//!   insert, a sequence `CACHE`, an ORM's pooled allocation) can commit below
//!   a stored bound and is skipped. Such tables need a `rowversion` cursor.
//! - A `datetime2`, `datetime`, `smalldatetime` or `datetimeoffset` column.
//!   Its new bound is the smaller of its highest value and the server clock
//!   minus the safety lag, and the next run rereads one lag below the stored
//!   bound. Bounds are 100 ns ticks, every digit of the column, compared in
//!   the column's full precision: a bound is never rounded, so no row falls
//!   between the highest value and the bound the run stores.
//!
//! Updates are seen only when they move the cursor, and deletes are never
//! seen: a log reader sees both.
//!
//! # Sessions
//!
//! Reader connections are kept in a pool and handed to one split at a
//! time; a semaphore of the reader count bounds them. Each split is read
//! by a task of its own, which decodes the rows into batches and hands them
//! over a channel of one batch, so the caller sets the pace.

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use dexaflow_engine_core::{Estimate, SourceCost, SourcePlan, ViewKind};
use dexaflow_source_contract::{
    BatchLimits, ConnectionLimits, CursorValue, Mode, OnSchemaChange, SchemaChange, Window,
    check_previous, choose_view, estimate_seconds, first_difference, lower_bound,
    reader_connections, reconcile_schema, split_count, task_connections, upper_bound,
};
use futures_util::{Stream, StreamExt};
use serde::{Deserialize, Serialize};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc};

use crate::conn::{Config, SqlClient, connect, exec, query_dirty, query_text};
use crate::decode::RowDecoder;
use crate::error::{Error, Result, SNAPSHOT_DDL_CHANGED, SNAPSHOT_NOT_ALLOWED};
use crate::plan::{KeyStats, Split, plan_splits};
use crate::sql::{CursorKind, KeyRange, TableRef, ident, split_select};
use crate::types::{
    Decoder, PlannedColumn, ReadAs, SourceColumn, UnknownTypes, arrow_schema, map_column,
    parse_cast, suggested_casts,
};

/// Error 1222: the lock request time out period was exceeded.
const LOCK_TIMEOUT_EXCEEDED: u32 = 1222;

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
    /// Type as SQL Server prints it.
    pub source_type: String,
    /// The decoder of the type table.
    pub decoder: Decoder,
    /// Whether the column is read as text.
    pub as_text: bool,
    /// Whether the read truncates digits.
    pub truncated: bool,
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
    /// Schema policy against `previous_schema`.
    pub on_schema_change: OnSchemaChange,
    /// The columns the previous plan of this stream recorded.
    pub previous_schema: Option<Vec<PlannedColumn>>,
    /// A column with a single column unique index to cut key ranges on,
    /// when the clustered primary key is not one integer column. Unset, an
    /// incremental stream's integer cursor cuts its window.
    pub split_key: Option<String>,
    /// What the plan does with a column the type table reads as text or
    /// truncates.
    #[serde(default)]
    pub unknown_types: UnknownTypes,
    /// The read is spread over separate data tasks (ADR 0126 item 11). A
    /// bounded window already allows it; a full refresh reads one snapshot
    /// in one data task whatever this says.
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
            split_key: None,
            unknown_types: UnknownTypes::Text,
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
    /// The SQL type the window compares in.
    pub cursor_kind: Option<CursorKind>,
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

    /// The columns read with digits truncated, for the plan's warning and
    /// span attribute; empty when none is.
    #[must_use]
    pub fn truncated_columns(&self) -> Vec<&str> {
        self.columns
            .iter()
            .filter(|c| c.truncated)
            .map(|c| c.name.as_str())
            .collect()
    }

    /// The columns read as the server's text, for the task log.
    #[must_use]
    pub fn text_columns(&self) -> Vec<&str> {
        self.columns
            .iter()
            .filter(|c| matches!(c.read, ReadAs::Text { .. }))
            .map(|c| c.name.as_str())
            .collect()
    }
}

/// The SQL Server source.
#[derive(Debug, Clone)]
pub struct SqlServerSource {
    config: Config,
    limits: ConnectionLimits,
    batch: BatchLimits,
}

impl SqlServerSource {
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

    /// The memory one data task of `plan` declares: per reader, its read
    /// buffer and four batches of the byte limit (the batch being built,
    /// the one in the channel, the one handed out, and their builders'
    /// reserve).
    #[must_use]
    pub fn declared_memory_bytes(&self, plan: &Plan) -> u64 {
        let readers = u64::try_from(plan.connections.max(1)).unwrap_or(u64::MAX);
        let per = 4 * u64::try_from(self.batch.bytes).unwrap_or(u64::MAX) + (1 << 20);
        readers.saturating_mul(per)
    }

    async fn discover_impl(&self) -> Result<Vec<Relation>> {
        let mut c = connect(&self.config).await?;
        let objects = query_text(
            &mut c,
            "SELECT s.name, o.name, CASE o.type WHEN 'V' THEN 'view' ELSE 'table' END \
             FROM sys.objects o JOIN sys.schemas s ON s.schema_id = o.schema_id \
             WHERE o.type IN ('U', 'V') AND o.is_ms_shipped = 0 ORDER BY s.name, o.name",
        )
        .await?;
        let mut out = Vec::with_capacity(objects.len());
        for row in objects {
            let table = TableRef::new(text(&row, 0)?, text(&row, 1)?);
            let columns = describe(&mut c, &table)
                .await?
                .into_iter()
                .map(|s| {
                    let m = map_column(&s);
                    DiscoveredColumn {
                        name: s.name.clone(),
                        source_type: s.display_type(),
                        decoder: m.decoder,
                        as_text: matches!(m.read, ReadAs::Text { .. }),
                        truncated: m.truncated,
                    }
                })
                .collect();
            out.push(Relation {
                table,
                kind: text(&row, 2)?,
                columns,
            });
        }
        c.close().await?;
        Ok(out)
    }

    async fn plan_impl(&self, request: &PlanRequest) -> Result<Plan> {
        let mut c = connect(&self.config).await?;
        let session = session_id(&mut c).await?;
        let waited = self.config.plan_timeout;
        let plan = match tokio::time::timeout(waited, self.plan_on(&mut c, request)).await {
            Ok(plan) => plan?,
            // The plan's request still runs on the server while `c` lives,
            // so another connection can see what blocks it.
            Err(_) => {
                return Err(Error::PlanTimeout {
                    waited,
                    session,
                    blocked_by: blocker(&self.config, session).await,
                });
            }
        };
        c.close().await?;
        Ok(plan)
    }

    async fn plan_on(&self, c: &mut SqlClient, request: &PlanRequest) -> Result<Plan> {
        let meter = Meter::start(c).await;
        let table = &request.table;
        let info = table_info(c, table).await?;
        let current = planned_columns(&describe(c, table).await?, request)?;
        let columns = match &request.previous_schema {
            Some(prev) => reconcile_schema(prev, &current, request.on_schema_change)
                .map_err(|change| schema_changed(table, change))?,
            None => current,
        };

        let incremental = matches!(request.mode, Mode::Incremental { .. });
        let view = if incremental {
            ViewKind::BoundedWindow
        } else {
            let secs = estimate_seconds(info.bytes, self.limits.read_bytes_per_second, 1);
            let view = choose_view(false, secs, self.limits.max_snapshot_age).map_err(
                |(estimate_seconds, max_seconds)| Error::SnapshotTooLong {
                    estimate_seconds,
                    max_seconds,
                },
            )?;
            check_snapshot_allowed(c).await?;
            view
        };

        let (window, cursor_kind, inside) =
            match request_window(c, request, &columns, self.config.lock_timeout).await? {
                Some((w, kind, inside)) => (Some(w), Some(kind), inside),
                None => (None, None, None),
            };
        let nothing = incremental && window.is_none();

        let max_connections = self.max_connections(view);
        let readers = reader_connections(view, max_connections);
        let per_row = info.bytes / info.rows.max(1);
        let (rows_read, bytes_read) = match &inside {
            Some(k) => (k.rows, k.rows.saturating_mul(per_row)),
            None => (info.rows, info.bytes),
        };
        let count = split_count(bytes_read, self.limits.target_split_bytes, readers);
        let (splits, split_reason) = if nothing {
            (
                Vec::new(),
                "nothing to read: the cursor column has no committed values".into(),
            )
        } else if info.is_view {
            (
                vec![Split::Whole],
                "one read: views have no physical ranges".into(),
            )
        } else if count <= 1 {
            plan_splits(count, None, rows_read)
        } else if let (Some(k), None) = (&inside, &request.split_key) {
            plan_splits(count, Some(&k.stats), rows_read)
        } else {
            let key = split_key(c, table, request.split_key.as_deref()).await?;
            plan_splits(count, key.as_ref(), rows_read)
        };
        let planning_cost = meter.finish(c).await;
        Ok(Plan {
            table: table.clone(),
            // A snapshot plans one split, on its one connection.
            max_data_tasks: splits.len().max(1),
            connections: task_connections(view, max_connections, splits.len()),
            columns,
            view,
            window,
            cursor_kind,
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

    /// A snapshot reads on its one connection; a window on as many as the
    /// connection allows.
    fn max_connections(&self, view: ViewKind) -> usize {
        match view {
            ViewKind::SessionSnapshot => 1,
            _ => self.limits.max_connections.max(1),
        }
    }

    async fn open_impl(&self, plan: &Plan) -> Result<SqlServerSession> {
        let wanted = reader_connections(plan.view, self.max_connections(plan.view))
            .min(plan.splits.len().max(1));
        let snapshot = plan.view == ViewKind::SessionSnapshot;
        let mut conns = Vec::with_capacity(wanted);
        let mut window_isolation = None;
        for _ in 0..wanted {
            let mut client = connect(&self.config).await?;
            let meter = Meter::start(&mut client).await;
            if snapshot {
                exec(
                    &mut client,
                    "SET TRANSACTION ISOLATION LEVEL SNAPSHOT; BEGIN TRANSACTION",
                )
                .await?;
            } else {
                if window_isolation.is_none() {
                    window_isolation = Some(window_isolation_level(&mut client).await?);
                }
                let level = window_isolation.unwrap_or("READ COMMITTED");
                exec(
                    &mut client,
                    &format!("SET TRANSACTION ISOLATION LEVEL {level}"),
                )
                .await?;
            }
            conns.push(ReaderConn {
                client,
                meter,
                in_transaction: snapshot,
            });
        }
        if let Some(first) = conns.first_mut() {
            check_schema(&mut first.client, plan)
                .await
                .map_err(|e| map_read_error(&plan.table, e))?;
            if snapshot {
                // A snapshot transaction takes its snapshot at its first
                // read of data, so the session reads the table as it is
                // now, not as it is when the first split starts.
                query_text(
                    &mut first.client,
                    &format!(
                        "SELECT COUNT_BIG(*) FROM (SELECT TOP (1) 1 AS x FROM {}) s",
                        plan.table.quoted()
                    ),
                )
                .await
                .map_err(|e| map_read_error(&plan.table, e))?;
            }
        }
        let readers = conns.len();
        Ok(SqlServerSession {
            plan: plan.clone(),
            batch: self.batch,
            pool: Arc::new(Mutex::new(conns)),
            permits: Arc::new(Semaphore::new(readers)),
            readers,
        })
    }
}

/// What the catalog says of a relation.
struct TableInfo {
    is_view: bool,
    rows: u64,
    bytes: u64,
}

async fn table_info(c: &mut SqlClient, table: &TableRef) -> Result<TableInfo> {
    // sys.partitions and sys.allocation_units need no permission beyond
    // seeing the table, unlike sys.dm_db_partition_stats.
    let rows = query_text(
        c,
        &format!(
            "SELECT o.type, \
               (SELECT CONVERT(bigint, SUM(p.rows)) FROM sys.partitions p \
                 WHERE p.object_id = o.object_id AND p.index_id IN (0, 1)), \
               (SELECT CONVERT(bigint, SUM(a.used_pages)) * 8192 FROM sys.partitions p \
                 JOIN sys.allocation_units a ON a.container_id = p.partition_id \
                 WHERE p.object_id = o.object_id AND p.index_id IN (0, 1)) \
             FROM sys.objects o WHERE o.object_id = OBJECT_ID({})",
            table.literal()
        ),
    )
    .await?;
    let Some(row) = rows.first() else {
        return Err(Error::InvalidRequest(format!(
            "{table} is not a table or view the login can see"
        )));
    };
    let kind = text(row, 0)?;
    let is_view = kind.trim() == "V";
    if !is_view && kind.trim() != "U" {
        return Err(Error::InvalidRequest(format!(
            "{table} is a {kind:?} object, not a table or view"
        )));
    }
    Ok(TableInfo {
        is_view,
        rows: number(row, 1).unwrap_or(0),
        bytes: number(row, 2).unwrap_or(0),
    })
}

/// Snapshot isolation must be allowed in the connection's database.
async fn check_snapshot_allowed(c: &mut SqlClient) -> Result<()> {
    let rows = query_text(
        c,
        "SELECT DB_NAME(), snapshot_isolation_state FROM sys.databases WHERE database_id = DB_ID()",
    )
    .await?;
    let row = rows
        .first()
        .ok_or_else(|| Error::Protocol("sys.databases has no row for DB_ID()".into()))?;
    if text(row, 1)? == "1" {
        Ok(())
    } else {
        Err(Error::SnapshotNotAllowed {
            database: text(row, 0)?,
        })
    }
}

/// The isolation level of a bounded window's reads: `SNAPSHOT` where the
/// database allows it, so a split reads the committed versions and never
/// waits behind a writer, `READ COMMITTED` otherwise (which reads versions
/// too under `READ_COMMITTED_SNAPSHOT`, and waits for row locks without
/// it). Each statement outside a transaction has a snapshot of its own;
/// the window's bounds, not one snapshot, decide which rows a run reads.
async fn window_isolation_level(c: &mut SqlClient) -> Result<&'static str> {
    let rows = query_text(
        c,
        "SELECT snapshot_isolation_state FROM sys.databases WHERE database_id = DB_ID()",
    )
    .await?;
    Ok(
        match rows
            .first()
            .and_then(|r| r.first().cloned().flatten())
            .as_deref()
        {
            Some("1") => "SNAPSHOT",
            _ => "READ COMMITTED",
        },
    )
}

fn text(row: &[Option<String>], i: usize) -> Result<String> {
    row.get(i)
        .cloned()
        .flatten()
        .ok_or_else(|| Error::Protocol(format!("catalog value {i} is missing")))
}

fn number(row: &[Option<String>], i: usize) -> Option<u64> {
    row.get(i)?.as_deref()?.parse().ok()
}

/// The columns of a relation, in order.
async fn describe(c: &mut SqlClient, table: &TableRef) -> Result<Vec<SourceColumn>> {
    let rows = query_text(
        c,
        &format!(
            "SELECT c.name, t.name, \
               CASE WHEN t.is_user_defined = 1 AND t.is_assembly_type = 0 \
                    THEN TYPE_NAME(c.system_type_id) ELSE t.name END, \
               c.max_length, c.precision, c.scale, c.is_nullable \
             FROM sys.columns c JOIN sys.types t ON t.user_type_id = c.user_type_id \
             WHERE c.object_id = OBJECT_ID({}) ORDER BY c.column_id",
            table.literal()
        ),
    )
    .await?;
    if rows.is_empty() {
        return Err(Error::InvalidRequest(format!(
            "{table} has no columns the login can see, or does not exist"
        )));
    }
    rows.iter()
        .map(|r| {
            Ok(SourceColumn {
                name: text(r, 0)?,
                type_name: text(r, 1)?,
                base_type: text(r, 2)?,
                max_length: number_at(r, 3)?,
                precision: number_at(r, 4)?,
                scale: number_at(r, 5)?,
                nullable: text(r, 6)? == "1",
            })
        })
        .collect()
}

/// A catalog number, which the catalog never leaves empty.
fn number_at<T: std::str::FromStr>(r: &[Option<String>], i: usize) -> Result<T> {
    let t = text(r, i)?;
    t.parse()
        .map_err(|_| Error::Protocol(format!("the catalog sent {t:?} for a number")))
}

/// The columns a request reads, by the type table and its casts.
fn planned_columns(source: &[SourceColumn], request: &PlanRequest) -> Result<Vec<PlannedColumn>> {
    let names: Vec<&str> = match &request.columns {
        Some(cols) => cols.iter().map(String::as_str).collect(),
        None => source.iter().map(|c| c.name.as_str()).collect(),
    };
    if let Some(unknown) = request.casts.keys().find(|k| !names.contains(&k.as_str())) {
        return Err(Error::InvalidRequest(format!(
            "a cast names {unknown:?}, which is not a read column"
        )));
    }
    let mut out = Vec::with_capacity(names.len());
    for name in names {
        let s = source.iter().find(|c| c.name == name).ok_or_else(|| {
            Error::InvalidRequest(format!("{} has no column {name:?}", request.table))
        })?;
        let source_type = s.display_type();
        let planned = if let Some(target) = request.casts.get(name) {
            let decoder = parse_cast(target).map_err(|reason| Error::Refused {
                column: name.to_owned(),
                source_type: source_type.clone(),
                reason,
            })?;
            PlannedColumn {
                name: name.to_owned(),
                source_type,
                nullable: s.nullable,
                read: ReadAs::Convert {
                    target: target.trim().to_ascii_lowercase(),
                },
                cast: Some(target.clone()),
                decoder,
                truncated: false,
            }
        } else {
            let m = map_column(s);
            if request.unknown_types == UnknownTypes::Fail && m.strict_refuses() {
                let what = if m.truncated {
                    "its values have digits below a microsecond, which the read truncates"
                } else {
                    "the type table has no Arrow type for it"
                };
                return Err(Error::Refused {
                    column: name.to_owned(),
                    source_type,
                    reason: format!(
                        "{what}, and the stream says unknown_types: fail; cast it to {}",
                        suggested_casts(s)
                    ),
                });
            }
            PlannedColumn {
                name: name.to_owned(),
                source_type,
                nullable: s.nullable,
                read: m.read,
                cast: None,
                decoder: m.decoder,
                truncated: m.truncated,
            }
        };
        out.push(planned);
    }
    Ok(out)
}

fn schema_changed(table: &TableRef, change: SchemaChange) -> Error {
    Error::SchemaChanged {
        table: table.quoted(),
        change,
    }
}

/// What the plan read of an integer window: the cursor's range inside it
/// and its row count.
struct Inside {
    stats: KeyStats,
    rows: u64,
}

/// The cursor window of an incremental request, its comparison type, and
/// for an integer cursor what lies inside it. `None` for a full refresh or
/// when the cursor column has no committed values.
async fn request_window(
    c: &mut SqlClient,
    request: &PlanRequest,
    columns: &[PlannedColumn],
    lock_timeout: Duration,
) -> Result<Option<(Window, CursorKind, Option<Inside>)>> {
    let Mode::Incremental {
        cursor,
        safety_lag,
        previous_bound,
    } = &request.mode
    else {
        return Ok(None);
    };
    let col = columns
        .iter()
        .find(|c| &c.name == cursor)
        .ok_or_else(|| Error::InvalidRequest(format!("cursor {cursor:?} is not a read column")))?;
    if col.cast.is_some() {
        return Err(Error::InvalidRequest(format!(
            "cursor {cursor:?} may not be cast"
        )));
    }
    let kind = cursor_kind(col)?;
    let q = ident(cursor);
    let t = request.table.quoted();
    let (max, clock) = match kind {
        // The highest values are read dirty, so the plan never waits behind
        // a writer; each bound is capped by a value only commits move.
        // rowversion: the cap is MIN_ACTIVE_ROWVERSION() - 1, below every
        // row an open transaction holds, so a dirty MAX above it is unused.
        CursorKind::Rowversion => {
            let r = query_dirty(
                c,
                &format!(
                    "SELECT CONVERT(bigint, MAX({q})), CONVERT(bigint, MIN_ACTIVE_ROWVERSION()) - 1 \
                     FROM {t}"
                ),
            )
            .await?;
            let get = |i| {
                r.first()
                    .and_then(|row| int(row, i))
                    .map(CursorValue::Integer)
            };
            (get(0), get(1))
        }
        // integer: the dirty MAX may be a row still open; the cap is the
        // locking scan of the window that follows (`integer_barrier`),
        // which waits for every writer inside it to commit or roll back,
        // and fails the plan past the safety lag.
        CursorKind::Integer => {
            let r = query_dirty(c, &format!("SELECT CONVERT(bigint, MAX({q})) FROM {t}")).await?;
            (
                r.first()
                    .and_then(|row| int(row, 0))
                    .map(CursorValue::Integer),
                None,
            )
        }
        CursorKind::DateTime | CursorKind::DateTimeOffset => {
            time_bounds(c, kind, &q, &t, *safety_lag).await?
        }
    };
    let Some(upper) = upper_bound(max, clock) else {
        return Ok(None);
    };
    check_previous(*previous_bound, upper).map_err(Error::InvalidRequest)?;
    // The committed cursor never moves back.
    let upper = previous_bound.map_or(upper, |p| upper.max(p));
    // An integer or rowversion bound has no clock, so nothing is reread.
    let lower = lower_bound(*previous_bound, *safety_lag);
    let window = Window {
        column: cursor.clone(),
        lower_exclusive: lower,
        upper_inclusive: upper,
    };
    let inside = if kind == CursorKind::Integer {
        Some(integer_barrier(c, &request.table, &window, *safety_lag, lock_timeout).await?)
    } else {
        None
    };
    Ok(Some((window, kind, inside)))
}

/// The highest value of a time cursor and the clock minus the lag, as
/// cursor values in 100 ns ticks: every digit of the column, so the bound
/// is never rounded either way.
async fn time_bounds(
    c: &mut SqlClient,
    kind: CursorKind,
    q: &str,
    t: &str,
    lag: Duration,
) -> Result<(Option<CursorValue>, Option<CursorValue>)> {
    let (full, epoch, now, wrap): (&str, &str, &str, fn(i64) -> CursorValue) =
        if kind == CursorKind::DateTime {
            (
                "datetime2(7)",
                "CONVERT(datetime2(7), '1970-01-01', 121)",
                "SYSDATETIME()",
                CursorValue::TimestampTicks,
            )
        } else {
            (
                "datetimeoffset(7)",
                "CONVERT(datetimeoffset(7), '1970-01-01 00:00:00 +00:00', 121)",
                "SYSDATETIMEOFFSET()",
                CursorValue::TimestampTzTicks,
            )
        };
    // Ticks of a value in datetime2(7) or datetimeoffset(7), which hold
    // every digit of each time type (datetime counts 1/300 s). DATEDIFF_BIG
    // counts the microsecond boundaries crossed, which is the value floored
    // to a microsecond, also before 1970; the 100 ns digit comes from the
    // nanoseconds of the second, which are never negative.
    let ticks = |v: &str| {
        format!(
            "DATEDIFF_BIG(microsecond, {epoch}, {v}) * 10 + DATEPART(nanosecond, {v}) % 1000 / 100"
        )
    };
    // The cap of a time cursor is the clock minus the safety lag. The
    // highest value is read dirty: a row still open may set it, and the
    // window may then miss that row, as it may miss any write that commits
    // late; the next window starts one lag lower, so it reads it then.
    let r = query_dirty(
        c,
        &format!(
            "SELECT {}, {} FROM (SELECT CONVERT({full}, MAX({q})) AS m, \
             CONVERT({full}, {now}) AS n FROM {t}) x",
            ticks("m"),
            ticks("n")
        ),
    )
    .await?;
    let lag_ticks = i64::try_from(lag.as_nanos() / 100).unwrap_or(i64::MAX);
    let get = |i| r.first().and_then(|row| int(row, i));
    Ok((
        get(0).map(wrap),
        get(1).map(|n| wrap(n.saturating_sub(lag_ticks))),
    ))
}

/// The id of the connection's session on the server.
async fn session_id(c: &mut SqlClient) -> Result<i16> {
    let r = query_text(c, "SELECT @@SPID").await?;
    r.first()
        .and_then(|row| row.first()?.as_deref()?.parse().ok())
        .ok_or_else(|| Error::Protocol("@@SPID returned no session id".into()))
}

/// The session that blocks `session`, as the error names it, when this
/// login may see it (`VIEW SERVER STATE`); `None` otherwise or on any
/// failure, since the plan fails either way.
async fn blocker(config: &Config, session: i16) -> Option<String> {
    let look = async {
        let mut c = connect(config).await.ok()?;
        let r = query_text(
            &mut c,
            &format!(
                "SELECT CONCAT('session ', r.blocking_session_id, ' (login ', s.login_name, \
                 ', host ', s.host_name, ', program ', s.program_name, ', waiting on ', \
                 r.wait_type, ')') \
                 FROM sys.dm_exec_requests r \
                 LEFT JOIN sys.dm_exec_sessions s ON s.session_id = r.blocking_session_id \
                 WHERE r.session_id = {session} AND r.blocking_session_id <> 0"
            ),
        )
        .await
        .ok()?;
        let _ = c.close().await;
        r.into_iter().next()?.into_iter().next()?
    };
    tokio::time::timeout(config.connect_timeout.saturating_mul(2), look)
        .await
        .ok()
        .flatten()
}

fn int(row: &[Option<String>], i: usize) -> Option<i64> {
    row.get(i)?.as_deref()?.parse().ok()
}

/// The comparison type of a cursor column.
fn cursor_kind(col: &PlannedColumn) -> Result<CursorKind> {
    let base = col
        .source_type
        .rsplit(" as ")
        .next()
        .unwrap_or(&col.source_type);
    match (col.decoder, base) {
        (Decoder::Binary, "timestamp" | "rowversion") => Ok(CursorKind::Rowversion),
        (Decoder::UInt8 | Decoder::Int16 | Decoder::Int32 | Decoder::Int64, _) => {
            Ok(CursorKind::Integer)
        }
        (Decoder::DateTime, _) => Ok(CursorKind::DateTime),
        (Decoder::DateTimeOffset, _) => Ok(CursorKind::DateTimeOffset),
        _ => Err(Error::InvalidRequest(format!(
            "cursor {:?} must be a rowversion, an integer, a datetime2, datetime, smalldatetime \
             or datetimeoffset column, not {}",
            col.name, col.source_type
        ))),
    }
}

/// Waits, up to the safety lag, for every transaction writing a row inside
/// an integer window, by a locking scan of it, and returns the cursor's
/// range and row count inside. A row whose insert committed after the
/// plan read the highest value but is below it is inside the scan, so the
/// scan waits for it; past the lag the plan fails rather than move the
/// bound over a value it may not see.
async fn integer_barrier(
    c: &mut SqlClient,
    table: &TableRef,
    window: &Window,
    lag: Duration,
    lock_timeout: Duration,
) -> Result<Inside> {
    let q = ident(&window.column);
    let predicate = crate::sql::window_predicate(window, CursorKind::Integer);
    let wait_ms = lag.as_millis();
    let r = query_text(
        c,
        &format!(
            "SET LOCK_TIMEOUT {wait_ms}; \
             SELECT CONVERT(bigint, MIN({q})), CONVERT(bigint, MAX({q})), COUNT_BIG(*) \
             FROM {} WITH (READCOMMITTEDLOCK) WHERE {predicate}",
            table.quoted()
        ),
    )
    .await;
    // The connection's own lock wait again, for the statements after.
    exec(c, &format!("SET LOCK_TIMEOUT {}", lock_timeout.as_millis())).await?;
    let r = r.map_err(|e| match e.server_code() {
        Some(LOCK_TIMEOUT_EXCEEDED) => Error::OpenTransactions {
            table: table.quoted(),
            waited: lag,
        },
        _ => e,
    })?;
    let row = r.first();
    let get = |i| row.and_then(|row| int(row, i));
    Ok(Inside {
        stats: KeyStats {
            column: window.column.clone(),
            min_max: get(0).zip(get(1)),
        },
        rows: row.and_then(|row| number(row, 2)).unwrap_or(0),
    })
}

/// The unique, not null integer key to cut ranges on: the named split key,
/// or a clustered primary key of one integer column.
async fn split_key(
    c: &mut SqlClient,
    table: &TableRef,
    named: Option<&str>,
) -> Result<Option<KeyStats>> {
    let rows = query_text(
        c,
        &format!(
            "SELECT col.name, i.is_primary_key, i.type, TYPE_NAME(col.system_type_id), col.is_nullable \
             FROM sys.indexes i \
             JOIN sys.index_columns ic ON ic.object_id = i.object_id AND ic.index_id = i.index_id \
             JOIN sys.columns col ON col.object_id = ic.object_id AND col.column_id = ic.column_id \
             WHERE i.object_id = OBJECT_ID({}) AND i.is_unique = 1 AND ic.key_ordinal = 1 \
               AND i.has_filter = 0 \
               AND (SELECT COUNT(*) FROM sys.index_columns x WHERE x.object_id = i.object_id \
                    AND x.index_id = i.index_id AND x.key_ordinal > 0) = 1",
            table.literal()
        ),
    )
    .await?;
    let integer = |t: &str| matches!(t, "tinyint" | "smallint" | "int" | "bigint");
    let candidate = rows.iter().find(|r| {
        let column = r[0].as_deref();
        let ok = r[3].as_deref().is_some_and(integer) && r[4].as_deref() == Some("0");
        ok && match named {
            Some(n) => column == Some(n),
            None => r[1].as_deref() == Some("1") && r[2].as_deref() == Some("1"),
        }
    });
    let Some(column) = candidate.and_then(|r| r[0].clone()) else {
        if let Some(n) = named {
            return Err(Error::InvalidRequest(format!(
                "split_key {n:?} has no single column unique index on a not null integer"
            )));
        }
        return Ok(None);
    };
    let q = ident(&column);
    let r = query_dirty(
        c,
        &format!(
            "SELECT CONVERT(bigint, MIN({q})), CONVERT(bigint, MAX({q})) FROM {}",
            table.quoted()
        ),
    )
    .await?;
    let get = |i| r.first().and_then(|row| int(row, i));
    Ok(Some(KeyStats {
        column,
        min_max: get(0).zip(get(1)),
    }))
}

/// Compares the table now with the plan before reading (ADR 0128 item 7):
/// every planned column must still be there with its source type, and a
/// column read without a cast must still map to its planned decoder.
/// Columns added since are not read, so they do not matter.
async fn check_schema(c: &mut SqlClient, plan: &Plan) -> Result<()> {
    let source = describe(c, &plan.table).await?;
    let mut current = Vec::with_capacity(plan.columns.len());
    for p in &plan.columns {
        let Some(s) = source.iter().find(|s| s.name == p.name) else {
            return Err(schema_changed(
                &plan.table,
                SchemaChange::Dropped(p.name.clone()),
            ));
        };
        let (read, decoder, truncated) = if p.cast.is_some() {
            (p.read.clone(), p.decoder, false)
        } else {
            let m = map_column(s);
            (m.read, m.decoder, m.truncated)
        };
        current.push(PlannedColumn {
            name: s.name.clone(),
            source_type: s.display_type(),
            nullable: p.nullable,
            read,
            cast: p.cast.clone(),
            decoder,
            truncated,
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

impl dexaflow_engine_core::Source for SqlServerSource {
    type Request = PlanRequest;
    type Relation = Relation;
    type Plan = Plan;
    type Session = SqlServerSession;
    type Error = Error;

    fn discover(&self) -> impl Future<Output = Result<Vec<Relation>>> + Send {
        self.discover_impl()
    }

    fn plan(&self, request: &PlanRequest) -> impl Future<Output = Result<Plan>> + Send {
        self.plan_impl(request)
    }

    fn open(&self, plan: &Plan) -> impl Future<Output = Result<SqlServerSession>> + Send {
        self.open_impl(plan)
    }
}

/// The CPU a connection's session spent, from `sys.dm_exec_sessions`. A
/// login sees its own session there without any permission, so the read
/// is measured everywhere the view exists; where it does not, the
/// connection counts as unmeasured.
struct Meter {
    start_ms: Option<i64>,
}

impl Meter {
    async fn start(c: &mut SqlClient) -> Self {
        Self {
            start_ms: session_cpu_ms(c).await,
        }
    }

    async fn finish(self, c: &mut SqlClient) -> SourceCost {
        match (self.start_ms, session_cpu_ms(c).await) {
            (Some(a), Some(b)) => SourceCost {
                user_seconds: f64::from(u32::try_from(b.saturating_sub(a)).unwrap_or(u32::MAX))
                    / 1000.0,
                system_seconds: 0.0,
                statements: 1,
                unmeasured_connections: 0,
            },
            _ => SourceCost {
                unmeasured_connections: 1,
                ..SourceCost::default()
            },
        }
    }
}

async fn session_cpu_ms(c: &mut SqlClient) -> Option<i64> {
    let r = query_text(
        c,
        "SELECT CONVERT(bigint, cpu_time) FROM sys.dm_exec_sessions WHERE session_id = @@SPID",
    )
    .await
    .ok()?;
    r.first().and_then(|row| int(row, 0))
}

struct ReaderConn {
    client: SqlClient,
    meter: Meter,
    in_transaction: bool,
}

type Pool = Arc<Mutex<Vec<ReaderConn>>>;

/// The open read of one plan.
pub struct SqlServerSession {
    plan: Plan,
    batch: BatchLimits,
    pool: Pool,
    permits: Arc<Semaphore>,
    readers: usize,
}

impl std::fmt::Debug for SqlServerSession {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SqlServerSession")
            .field("table", &self.plan.table)
            .field("readers", &self.readers)
            .finish_non_exhaustive()
    }
}

impl SqlServerSession {
    /// Reader connections the session holds.
    #[must_use]
    pub fn readers(&self) -> usize {
        self.readers
    }

    /// Starts reading one split of the plan, on a task of its own.
    ///
    /// # Errors
    ///
    /// [`Error::InvalidRequest`] for a split of another plan, or when no
    /// connection of the session is left.
    pub async fn read(&self, split: &Split) -> Result<SplitReader> {
        if !self.plan.splits.contains(split) {
            return Err(Error::InvalidRequest(
                "the split is not one of the plan's".into(),
            ));
        }
        let permit = Arc::clone(&self.permits)
            .acquire_owned()
            .await
            .map_err(|_| Error::InvalidRequest("the session is closed".into()))?;
        let Some(rc) = self.pool.lock().ok().and_then(|mut p| p.pop()) else {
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
        let window = self.plan.window.as_ref().zip(self.plan.cursor_kind);
        let sql = split_select(&self.plan.table, &self.plan.columns, range.as_ref(), window);
        let decoder = RowDecoder::new(&self.plan.columns, self.batch);
        let schema = decoder.schema();
        let rows = Arc::new(AtomicU64::new(0));
        let (tx, rx) = mpsc::channel(1);
        tokio::spawn(read_split(
            rc,
            sql,
            decoder,
            tx,
            Arc::clone(&self.pool),
            self.plan.table.clone(),
            Arc::clone(&rows),
            permit,
        ));
        Ok(SplitReader {
            schema,
            table: self.plan.table.quoted(),
            rows,
            rx,
        })
    }

    /// Ends the session: ends the snapshot, closes the connections, and
    /// returns what the server spent.
    ///
    /// # Errors
    ///
    /// The server's errors while ending the transaction.
    pub async fn close(self) -> Result<SourceCost> {
        // Reads still running hold their permit; waiting for every permit
        // waits for them to give their connection back.
        let n = u32::try_from(self.readers).unwrap_or(u32::MAX);
        let _all = self.permits.acquire_many(n).await;
        let conns: Vec<ReaderConn> = self
            .pool
            .lock()
            .map_or_else(|_| Vec::new(), |mut p| std::mem::take(&mut *p));
        let lost = self.readers.saturating_sub(conns.len());
        let mut total = SourceCost {
            unmeasured_connections: u64::try_from(lost).unwrap_or(u64::MAX),
            ..SourceCost::default()
        };
        for mut rc in conns {
            if rc.in_transaction {
                exec(&mut rc.client, "COMMIT TRANSACTION").await?;
            }
            total.add(&rc.meter.finish(&mut rc.client).await);
            rc.client.close().await?;
        }
        Ok(total)
    }
}

impl dexaflow_engine_core::Session for SqlServerSession {
    type Split = Split;
    type Error = Error;
    type Reader = SplitReader;

    fn read(&self, split: &Split) -> impl Future<Output = Result<SplitReader>> + Send {
        SqlServerSession::read(self, split)
    }

    fn close(self) -> impl Future<Output = Result<SourceCost>> + Send {
        SqlServerSession::close(self)
    }
}

fn map_read_error(table: &TableRef, e: Error) -> Error {
    match e.server_code() {
        Some(SNAPSHOT_DDL_CHANGED) => Error::DefinitionChanged {
            table: table.quoted(),
        },
        Some(SNAPSHOT_NOT_ALLOWED) => Error::SnapshotNotAllowed {
            database: String::new(),
        },
        _ => e,
    }
}

/// Reads one split on its own task: runs the select, decodes the rows,
/// and hands each batch over the channel, which holds one, so the reader
/// waits while the caller has not taken the last one. The connection goes
/// back to the pool when the result ended; after an error, or when the
/// caller dropped the reader, the rest of the result may still be on the
/// wire and the connection is dropped.
#[allow(clippy::too_many_arguments, reason = "the parts of one spawned read")]
async fn read_split(
    mut rc: ReaderConn,
    sql: String,
    mut decoder: RowDecoder,
    tx: mpsc::Sender<Result<RecordBatch>>,
    pool: Pool,
    table: TableRef,
    rows: Arc<AtomicU64>,
    _permit: OwnedSemaphorePermit,
) {
    let outcome = async {
        let mut stream = rc.client.simple_query(sql).await?.into_row_stream();
        while let Some(row) = stream.next().await {
            if decoder.push(row?)? {
                rows.store(decoder.rows(), Ordering::Relaxed);
                if let Some(batch) = decoder.finish()?
                    && tx.send(Ok(batch)).await.is_err()
                {
                    return Ok(false);
                }
            }
        }
        drop(stream);
        rows.store(decoder.rows(), Ordering::Relaxed);
        if let Some(batch) = decoder.finish()?
            && tx.send(Ok(batch)).await.is_err()
        {
            return Ok(false);
        }
        Ok::<_, Error>(true)
    }
    .await;
    match outcome {
        Ok(true) => {
            if let Ok(mut p) = pool.lock() {
                p.push(rc);
            }
        }
        Ok(false) => {}
        Err(e) => {
            let _ = tx.send(Err(map_read_error(&table, e))).await;
        }
    }
}

/// The read of one split: a stream of batches, pulled one at a time, so
/// the caller sets the pace and the reader never holds more than its
/// declared memory.
pub struct SplitReader {
    schema: SchemaRef,
    table: String,
    rows: Arc<AtomicU64>,
    rx: mpsc::Receiver<Result<RecordBatch>>,
}

impl std::fmt::Debug for SplitReader {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SplitReader")
            .field("table", &self.table)
            .field("rows", &self.rows())
            .finish_non_exhaustive()
    }
}

impl SplitReader {
    /// The schema of every batch: the plan's.
    #[must_use]
    pub fn schema(&self) -> SchemaRef {
        SchemaRef::clone(&self.schema)
    }

    /// Rows decoded so far.
    #[must_use]
    pub fn rows(&self) -> u64 {
        self.rows.load(Ordering::Relaxed)
    }
}

impl Stream for SplitReader {
    type Item = Result<RecordBatch>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.get_mut().rx.poll_recv(cx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn src(name: &str, base: &str, scale: u8) -> SourceColumn {
        SourceColumn {
            name: name.into(),
            type_name: base.into(),
            base_type: base.into(),
            max_length: 8,
            precision: 18,
            scale,
            nullable: true,
        }
    }

    fn request() -> PlanRequest {
        PlanRequest::full(TableRef::new("dbo", "t"))
    }

    #[test]
    fn requests_pick_columns_and_casts() {
        let source = [
            src("id", "int", 0),
            src("at", "datetime2", 7),
            src("g", "geography", 0),
        ];
        let all = planned_columns(&source, &request()).unwrap();
        assert_eq!(all.len(), 3);
        assert!(all[1].truncated);
        assert!(matches!(all[2].read, ReadAs::Text { .. }));

        let mut r = request();
        r.columns = Some(vec!["at".into()]);
        r.casts.insert("at".into(), "datetime2(6)".into());
        let one = planned_columns(&source, &r).unwrap();
        assert_eq!(one.len(), 1);
        assert_eq!(
            one[0].read,
            ReadAs::Convert {
                target: "datetime2(6)".into()
            }
        );
        assert!(!one[0].truncated, "the cast says the rounding out loud");

        r.casts.insert("nope".into(), "bigint".into());
        assert!(planned_columns(&source, &r).is_err());
        let mut r = request();
        r.columns = Some(vec!["missing".into()]);
        assert!(planned_columns(&source, &r).is_err());
        let mut r = request();
        r.casts.insert("id".into(), "sql_variant".into());
        assert!(matches!(
            planned_columns(&source, &r),
            Err(Error::Refused { .. })
        ));
    }

    #[test]
    fn strict_mode_refuses_text_and_truncation_naming_a_cast() {
        let mut r = request();
        r.unknown_types = UnknownTypes::Fail;
        let e = planned_columns(&[src("at", "datetime2", 7)], &r)
            .unwrap_err()
            .to_string();
        assert!(e.contains("truncates") && e.contains("datetime2(6)"), "{e}");
        let e = planned_columns(&[src("g", "geography", 0)], &r)
            .unwrap_err()
            .to_string();
        assert!(
            e.contains("no Arrow type") && e.contains("varbinary(max)"),
            "{e}"
        );
        assert!(planned_columns(&[src("at", "datetime2", 6)], &r).is_ok());
        r.casts.insert("at".into(), "nvarchar".into());
        assert!(planned_columns(&[src("at", "datetime2", 7)], &r).is_ok());
    }

    #[test]
    fn cursors_name_their_comparison_type() {
        let p = |base: &str, scale| {
            planned_columns(&[src("c", base, scale)], &request())
                .unwrap()
                .remove(0)
        };
        assert_eq!(
            cursor_kind(&p("timestamp", 0)).unwrap(),
            CursorKind::Rowversion
        );
        assert_eq!(cursor_kind(&p("bigint", 0)).unwrap(), CursorKind::Integer);
        assert_eq!(
            cursor_kind(&p("datetime2", 7)).unwrap(),
            CursorKind::DateTime
        );
        assert_eq!(
            cursor_kind(&p("datetime", 3)).unwrap(),
            CursorKind::DateTime
        );
        assert_eq!(
            cursor_kind(&p("datetimeoffset", 7)).unwrap(),
            CursorKind::DateTimeOffset
        );
        let e = cursor_kind(&p("varbinary", 0)).unwrap_err().to_string();
        assert!(e.contains("must be a rowversion"), "{e}");
        assert!(cursor_kind(&p("nvarchar", 0)).is_err());
    }

    #[test]
    fn plans_record_their_truncated_and_text_columns() {
        let columns = planned_columns(
            &[
                src("id", "int", 0),
                src("at", "datetime2", 7),
                src("h", "hierarchyid", 0),
            ],
            &request(),
        )
        .unwrap();
        let plan = Plan {
            table: TableRef::new("dbo", "t"),
            columns,
            view: ViewKind::SessionSnapshot,
            window: None,
            cursor_kind: None,
            splits: vec![Split::Whole],
            max_data_tasks: 1,
            connections: 1,
            estimate: Estimate::default(),
            split_reason: String::new(),
            planning_cost: SourceCost::default(),
        };
        assert_eq!(plan.truncated_columns(), vec!["at"]);
        assert_eq!(plan.text_columns(), vec!["h"]);
        let json = serde_json::to_string(&plan).unwrap();
        assert_eq!(serde_json::from_str::<Plan>(&json).unwrap(), plan);
        assert_eq!(SourcePlan::bound(&plan), None);
    }
}
