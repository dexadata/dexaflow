//! The MySQL implementation of the capture contract: [`MySqlLogSource`]
//! opens the binlog after a GTID set, [`MySqlLogReader`] turns its events
//! into whole committed transactions of the captured tables.
//!
//! The binlog holds only transactions that committed (the server writes
//! a transaction at its commit), so the rows of a transaction are handed
//! out as their batches fill and its [`LogEvent::Commit`] follows its
//! commit event (`XID_EVENT`, or the `COMMIT` query of a non transactional
//! engine). A transaction of any size costs one batch of memory; the
//! driver keeps the rows since the last commit apart and drops them when a
//! read fails before the commit, so a reader stopped anywhere resumes at a
//! commit edge (rule R1). The
//! position after a commit is the set of every transaction read so far;
//! transactions of tables nobody captures move it too, and the reader
//! says so with [`LogEvent::Idle`] at most once a second and on every
//! heartbeat, so a stream over a busy server with a quiet table still
//! moves its head.
//!
//! Refused instead of guessed, each with what to change:
//!
//! - an XA transaction that changes a captured table (hazard H-MY-01): the
//!   rows of a prepared transaction commit or roll back in a later
//!   transaction; the reader does not hold them across positions yet, so
//!   it stops. XA transactions of other tables only move the position.
//! - a statement logged as SQL inside a row transaction (a session that
//!   set `binlog_format=STATEMENT`): its rows are not in the log.
//! - a partial JSON update: the log holds a diff, not the value.
//! - a server error 1236 on the dump (purged binlogs, a set the server
//!   cannot serve) is [`CoreError::LogGap`]; the one for a transaction
//!   without a GTID (the source left `gtid_mode=ON`) is refused as invalid.
//!
//! Statements that change a captured table's rows with no row events are
//! named to the driver instead of stopping the stream, and the statement
//! is only read for the names it touches; a new shape always comes from
//! the next table map (rule R3):
//!
//! - `TRUNCATE` is [`LogEvent::Truncated`] inside its own transaction.
//! - `DROP TABLE`, `DROP DATABASE` of its schema, a rename away, a rename
//!   into its name, and an `ALTER TABLE` that drops, truncates, exchanges,
//!   discards or imports its data are [`LogEvent::Held`] for that table.
//!   A table under that name again is announced anew and its rows follow:
//!   the driver drops them while the hold stands.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};

use dexaflow_engine_core::{
    Error as CoreError, LogChunk, LogEvent, LogReader, LogSource, LogTable, Op, PositionOrder,
};
use mysql_common::binlog::consts::EventType;
use mysql_common::binlog::events::{Event, GtidEvent, QueryEvent, RowsEventData, TableMapEvent};

use crate::BatchLimits;
use crate::error::Error;
use crate::log::binlog::{BinlogStream, DumpRequest};
use crate::log::ddl::Effect;
use crate::log::gtid::{Gtid, GtidSet, MySqlPositions, Sid};
use crate::log::preflight;
use crate::log::table::{Changes, Collations, TableShape};
use crate::wire::{Config, Conn};

/// MySQL error 1236: the source cannot send the binlog the replica asks
/// for.
const ER_SOURCE_FATAL_READING_BINLOG: u16 = 1236;

/// The memory a reader may hold for one binlog event by default.
const DEFAULT_MEMORY_BUDGET: usize = 256 << 20;

/// How often the reader may say it is idle.
const IDLE_EVERY: Duration = Duration::from_secs(1);

/// The crate's errors as the capture driver reads them.
fn core(e: Error) -> CoreError {
    match e {
        // A GTID dump never sends a transaction without a GTID: the server
        // ends it instead. The log is there, but no position can pass it.
        Error::Server {
            code: ER_SOURCE_FATAL_READING_BINLOG,
            message,
            ..
        } if message.contains("anonymous transaction") => CoreError::Invalid(format!(
            "the source logged a transaction without a GTID, which a reader by GTID cannot \
             pass: keep gtid_mode=ON on the source, and take a new snapshot ({message})"
        )),
        Error::Server {
            code: ER_SOURCE_FATAL_READING_BINLOG,
            message,
            ..
        } => CoreError::LogGap(message),
        e @ (Error::Server { .. } | Error::Io(_) | Error::Protocol(_)) => CoreError::store(e),
        e => CoreError::Invalid(e.to_string()),
    }
}

/// A MySQL server whose binlog a stream captures.
#[derive(Debug, Clone)]
pub struct MySqlLogSource {
    config: Config,
    server_id: u32,
    report_host: String,
    heartbeat: Duration,
    limits: BatchLimits,
    memory_budget: usize,
}

impl MySqlLogSource {
    /// The source of the stream named `stream`. Its replica id comes from
    /// the name ([`preflight::server_id_for`]), so every attempt of the
    /// stream uses the same one.
    #[must_use]
    pub fn new(config: Config, stream: &str) -> Self {
        Self {
            config,
            server_id: preflight::server_id_for(stream),
            report_host: format!("dexaflow-{}", stream.chars().take(50).collect::<String>()),
            heartbeat: Duration::from_secs(5),
            limits: BatchLimits::default(),
            memory_budget: DEFAULT_MEMORY_BUDGET,
        }
    }

    /// Sets how often the server sends a heartbeat when it has nothing to
    /// send.
    #[must_use]
    pub fn with_heartbeat(mut self, heartbeat: Duration) -> Self {
        self.heartbeat = heartbeat;
        self
    }

    /// Sets the most rows and bytes of one [`LogEvent::Rows`] batch.
    #[must_use]
    pub fn with_limits(mut self, limits: BatchLimits) -> Self {
        self.limits = limits;
        self
    }

    /// Sets the most memory the reader may hold for one binlog event: only
    /// a compressed transaction comes near it, since the server sends it
    /// whole. Rows of a plain transaction leave in batches of
    /// [`Self::with_limits`], whatever its size.
    #[must_use]
    pub fn with_memory_budget(mut self, bytes: usize) -> Self {
        self.memory_budget = bytes;
        self
    }

    /// The replica id the dump runs under.
    #[must_use]
    pub fn server_id(&self) -> u32 {
        self.server_id
    }

    async fn control(&self) -> Result<(Conn, preflight::ServerLog), CoreError> {
        let mut conn = Conn::connect(&self.config).await.map_err(core)?;
        let log = preflight::check(&mut conn, self.server_id)
            .await
            .map_err(core)?;
        Ok((conn, log))
    }
}

impl PositionOrder for MySqlLogSource {
    fn compare(&self, a: &str, b: &str) -> Result<std::cmp::Ordering, CoreError> {
        MySqlPositions.compare(a, b)
    }
}

impl LogSource for MySqlLogSource {
    type Reader = MySqlLogReader;

    async fn start_position(&self) -> Result<String, CoreError> {
        let (conn, log) = self.control().await?;
        let _ = conn.quit().await;
        Ok(GtidSet::parse(&log.executed)?.to_string())
    }

    fn table(
        &self,
        table: &str,
    ) -> impl std::future::Future<Output = Result<LogTable, CoreError>> + Send {
        std::future::ready(Err(CoreError::Invalid(format!(
            "{table}: the MySQL reader takes a table's shape from the binlog only; an initial \
             load of a MySQL table is not there yet"
        ))))
    }

    fn chunk(
        &self,
        table: &LogTable,
        _after: Option<&str>,
        _rows: u64,
    ) -> impl std::future::Future<Output = Result<LogChunk, CoreError>> + Send {
        std::future::ready(Err(CoreError::Invalid(format!(
            "{}: an initial load of a MySQL table is not there yet",
            table.table
        ))))
    }

    async fn open(&self, from: &str, tables: &[String]) -> Result<MySqlLogReader, CoreError> {
        let from = GtidSet::parse(from)?;
        let (mut conn, log) = self.control().await?;
        let purged = GtidSet::parse(&log.purged)?;
        if !purged.is_subset(&from) {
            return Err(CoreError::LogGap(format!(
                "the server purged binlogs with transactions after {from} (gtid_purged {purged})"
            )));
        }
        let executed = GtidSet::parse(&log.executed)?;
        if !from.is_subset(&executed) {
            return Err(CoreError::LogGap(format!(
                "the stored position {from} holds transactions this server never ran (its \
                 gtid_executed is {executed}): another server, or errant transactions after a \
                 failover"
            )));
        }
        let rows = conn
            .query("SELECT ID, CHARACTER_SET_NAME FROM information_schema.COLLATIONS")
            .await
            .map_err(core)?;
        let _ = conn.quit().await;
        let collations: Collations = rows
            .into_iter()
            .filter_map(|r| {
                let id = r.first()?.as_ref()?.parse().ok()?;
                Some((id, r.get(1)?.clone()?))
            })
            .collect();
        let stream = BinlogStream::open(
            &self.config,
            &DumpRequest {
                server_id: self.server_id,
                from: from.clone(),
                heartbeat: self.heartbeat,
                report_host: self.report_host.clone(),
                max_event_bytes: self.memory_budget,
            },
        )
        .await
        .map_err(core)?;
        Ok(MySqlLogReader {
            stream,
            position: from,
            tables: tables.iter().cloned().collect(),
            collations,
            limits: self.limits,
            shapes: HashMap::new(),
            announced: HashMap::new(),
            queue: VecDeque::new(),
            tx: None,
            idle_at: None,
            idle_sent: Instant::now(),
        })
    }
}

/// The transaction being read.
struct Tx {
    gtid: Gtid,
    commit_micros: Option<i64>,
    /// It began with `BEGIN`: rows follow, a statement is not expected.
    began: bool,
    /// It changed a captured table.
    touched: bool,
    /// It began with `XA START`.
    xa: bool,
    current: Option<(Arc<TableShape>, Changes)>,
}

/// An open read of the binlog.
pub struct MySqlLogReader {
    stream: BinlogStream,
    position: GtidSet,
    tables: HashSet<String>,
    collations: Collations,
    limits: BatchLimits,
    /// The shape of each captured table id of the current binlog.
    shapes: HashMap<u64, Arc<TableShape>>,
    /// The shape each table was last announced with.
    announced: HashMap<String, Arc<TableShape>>,
    queue: VecDeque<LogEvent>,
    tx: Option<Tx>,
    /// The position of the last idle report, to send each once.
    idle_at: Option<String>,
    idle_sent: Instant,
}

impl std::fmt::Debug for MySqlLogReader {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MySqlLogReader")
            .field("position", &self.position.to_string())
            .field("tables", &self.tables)
            .finish_non_exhaustive()
    }
}

fn invalid(what: impl Into<String>) -> CoreError {
    CoreError::Invalid(what.into())
}

impl MySqlLogReader {
    fn idle(&mut self, force: bool) {
        if self.tx.is_some() {
            return;
        }
        let position = self.position.to_string();
        if self.idle_at.as_deref() == Some(position.as_str()) {
            return;
        }
        // Not forced: at most one report per `IDLE_EVERY`.
        if !force && self.idle_sent.elapsed().checked_sub(IDLE_EVERY).is_none() {
            return;
        }
        self.idle_sent = Instant::now();
        self.idle_at = Some(position.clone());
        self.queue.push_back(LogEvent::Idle { position });
    }

    fn handle(&mut self, event: &Event) -> Result<(), CoreError> {
        let raw = event.header().event_type_raw();
        let Ok(kind) = event.header().event_type() else {
            if BinlogStream::is_heartbeat(event) {
                self.idle(true);
            }
            return Ok(());
        };
        let parse = |e: std::io::Error| CoreError::store(Error::Protocol(format!("{kind:?}: {e}")));
        match kind {
            EventType::GTID_EVENT | EventType::GTID_TAGGED_LOG_EVENT => {
                if let Some(tx) = &self.tx {
                    return Err(CoreError::store(Error::Protocol(format!(
                        "transaction {} has no commit before the next GTID",
                        tx.gtid
                    ))));
                }
                let g = event.read_event::<GtidEvent>().map_err(parse)?;
                // The source's own commit time; a server before 8.0.1
                // writes none (0), and then this server's.
                let micros = [
                    g.original_commit_timestamp(),
                    g.immediate_commit_timestamp(),
                ]
                .into_iter()
                .find(|t| *t != 0);
                self.tx = Some(Tx {
                    gtid: Gtid {
                        sid: Sid {
                            uuid: g.sid(),
                            tag: g.tag().map(|t| t.as_str().to_ascii_lowercase()),
                        },
                        gno: g.gno(),
                    },
                    commit_micros: micros.and_then(|m| i64::try_from(m).ok()),
                    began: false,
                    touched: false,
                    xa: false,
                    current: None,
                });
            }
            EventType::QUERY_EVENT => {
                let q = event.read_event::<QueryEvent<'_>>().map_err(parse)?;
                self.query(&q.schema(), &q.query())?;
            }
            EventType::TABLE_MAP_EVENT => {
                let tme = event.read_event::<TableMapEvent<'_>>().map_err(parse)?;
                let name = format!("{}.{}", tme.database_name(), tme.table_name());
                if self.tables.contains(&name) {
                    let shape = TableShape::from_table_map(&tme, &self.collations).map_err(core)?;
                    self.shapes.insert(tme.table_id(), Arc::new(shape));
                } else {
                    self.shapes.remove(&tme.table_id());
                }
            }
            EventType::WRITE_ROWS_EVENT
            | EventType::UPDATE_ROWS_EVENT
            | EventType::DELETE_ROWS_EVENT
            | EventType::WRITE_ROWS_EVENT_V1
            | EventType::UPDATE_ROWS_EVENT_V1
            | EventType::DELETE_ROWS_EVENT_V1 => self.rows(event)?,
            EventType::PARTIAL_UPDATE_ROWS_EVENT => {
                return Err(invalid(
                    "a partial JSON update: the server must run with binlog_row_value_options empty",
                ));
            }
            // The prepared part of an XA transaction ends at its prepare;
            // it changed no captured table, or its rows would have stopped
            // the reader.
            EventType::XID_EVENT | EventType::XA_PREPARE_LOG_EVENT => self.commit()?,
            EventType::HEARTBEAT_EVENT => self.idle(true),
            _ => {
                let _ = raw;
            }
        }
        Ok(())
    }

    /// A statement of the binlog: transaction edges, DDL, or what the
    /// reader refuses.
    fn query(&mut self, schema: &str, text: &str) -> Result<(), CoreError> {
        let word = text
            .split_whitespace()
            .next()
            .unwrap_or("")
            .to_ascii_uppercase();
        let head = || text.chars().take(60).collect::<String>();
        match word.as_str() {
            "BEGIN" => {
                if let Some(tx) = &mut self.tx {
                    tx.began = true;
                }
            }
            "COMMIT" => self.commit()?,
            "XA" => {
                let verb = text
                    .split_whitespace()
                    .nth(1)
                    .unwrap_or("")
                    .to_ascii_uppercase();
                match verb.as_str() {
                    "START" | "BEGIN" => {
                        if let Some(tx) = &mut self.tx {
                            tx.began = true;
                            tx.xa = true;
                        }
                    }
                    // A one phase commit ends its own transaction; a
                    // second phase is a transaction of its own.
                    "COMMIT" | "ROLLBACK" => self.commit()?,
                    _ => {}
                }
            }
            "SAVEPOINT" | "ROLLBACK" | "RELEASE" => {}
            _ if self.tx.as_ref().is_some_and(|t| t.began) => {
                return Err(invalid(format!(
                    "a statement logged as SQL inside a transaction ({}): its rows are not in \
                     the binlog; no session may set binlog_format=STATEMENT",
                    head()
                )));
            }
            // DDL is a transaction of its own; the next row event brings
            // the new shape in its table map.
            _ => {
                let effects = crate::log::ddl::effects(schema, text, &self.tables);
                self.ddl(effects)?;
            }
        }
        Ok(())
    }

    /// Ends a DDL transaction with what it did to the captured tables: a
    /// truncate inside the transaction, a hold before its end.
    fn ddl(&mut self, effects: Vec<(String, Effect)>) -> Result<(), CoreError> {
        for (table, effect) in effects {
            match effect {
                Effect::Truncated => {
                    let tx = self.tx.as_mut().ok_or_else(|| {
                        invalid(format!("a TRUNCATE of {table} outside a transaction"))
                    })?;
                    if let Some(begin) = begin(&self.position, tx) {
                        self.queue.push_back(begin);
                    }
                    self.queue.push_back(LogEvent::Truncated { table });
                }
                Effect::Held(reason) => {
                    // The name stays captured: a table under it again
                    // (replaced, or created again) is announced with its
                    // shape at its next table map, and its rows follow, so
                    // a load that lifts the hold finds every change after
                    // its chunks. Every rows event follows its own table
                    // map, so forgetting what was announced is enough.
                    self.announced.remove(&table);
                    self.queue.push_back(LogEvent::Held { table, reason });
                }
            }
        }
        self.commit()
    }

    /// Before the first rows of `shape` in the transaction: its shape when
    /// new or changed (before the transaction's `Begin` when it is its
    /// first table, so the driver publishes the rows of the old shape at
    /// the last commit), and the `Begin`.
    fn open_rows(&mut self, shape: &Arc<TableShape>) -> Result<(), CoreError> {
        let tx = self.tx.as_mut().ok_or_else(|| {
            CoreError::store(Error::Protocol("rows outside a transaction".into()))
        })?;
        if tx.xa {
            return Err(invalid(format!(
                "an XA transaction changes the captured table {}: the reader does not hold \
                 prepared rows yet (hazard H-MY-01); capture stops instead of guessing",
                shape.name
            )));
        }
        if self
            .announced
            .get(&shape.name)
            .is_none_or(|k| **k != **shape)
        {
            flush(tx, &mut self.queue)?;
            self.announced.insert(shape.name.clone(), Arc::clone(shape));
            self.queue.push_back(LogEvent::Table(shape.table.clone()));
        }
        if let Some(begin) = begin(&self.position, tx) {
            self.queue.push_back(begin);
        }
        Ok(())
    }

    fn rows(&mut self, event: &Event) -> Result<(), CoreError> {
        let parse =
            |e: std::io::Error| CoreError::store(Error::Protocol(format!("rows event: {e}")));
        let data = event.read_data().map_err(parse)?;
        let Some(mysql_common::binlog::events::EventData::RowsEvent(rows)) = data else {
            return Err(CoreError::store(Error::Protocol(
                "a rows event that does not parse".into(),
            )));
        };
        let Some(shape) = self.shapes.get(&rows.table_id()).cloned() else {
            return Ok(());
        };
        self.open_rows(&shape)?;
        let tme = self.stream.table_map(rows.table_id()).ok_or_else(|| {
            CoreError::store(Error::Protocol(format!(
                "rows of table id {} before its table map",
                rows.table_id()
            )))
        })?;
        let tx = self.tx.as_mut().ok_or_else(|| {
            CoreError::store(Error::Protocol("rows outside a transaction".into()))
        })?;
        // Every statement brings its own table map; a batch goes on across
        // the statements of one shape.
        if tx.current.as_ref().is_some_and(|(s, _)| **s != *shape) {
            flush(tx, &mut self.queue)?;
        }
        if tx.current.is_none() {
            tx.current = Some((Arc::clone(&shape), shape.changes(self.limits)));
        }
        let limits_hit = {
            let (s, changes) = tx
                .current
                .as_mut()
                .ok_or_else(|| invalid("no change builder"))?;
            // Whether the batch reached its limits: a push past them says
            // so again, so the last push answers for the event.
            let mut full = false;
            let row_kind = match &rows {
                RowsEventData::WriteRowsEvent(_) | RowsEventData::WriteRowsEventV1(_) => 0,
                RowsEventData::UpdateRowsEvent(_) | RowsEventData::UpdateRowsEventV1(_) => 1,
                RowsEventData::DeleteRowsEvent(_) | RowsEventData::DeleteRowsEventV1(_) => 2,
                RowsEventData::PartialUpdateRowsEvent(_) => {
                    return Err(invalid("a partial JSON update"));
                }
            };
            // Each row takes at least one byte of the event; a corrupt event
            // whose rows take none would never end.
            let most = event.data().len();
            for (n, r) in rows.rows(tme).enumerate() {
                if n == most {
                    return Err(CoreError::store(Error::Protocol(format!(
                        "a rows event of {most} bytes with more rows than bytes"
                    ))));
                }
                let (before, after) = r.map_err(parse)?;
                let missing = || CoreError::store(Error::Protocol("a row image is missing".into()));
                match row_kind {
                    0 => {
                        full = changes
                            .push(s, Op::Insert, &after.ok_or_else(missing)?)
                            .map_err(core)?;
                    }
                    2 => {
                        full = changes
                            .push(s, Op::Delete, &before.ok_or_else(missing)?)
                            .map_err(core)?;
                    }
                    _ => {
                        let before = before.ok_or_else(missing)?;
                        let after = after.ok_or_else(missing)?;
                        if s.same_key(&before, &after) {
                            full = changes.push(s, Op::Update, &after).map_err(core)?;
                        } else {
                            changes.push(s, Op::Delete, &before).map_err(core)?;
                            full = changes.push(s, Op::Insert, &after).map_err(core)?;
                        }
                    }
                }
            }
            full
        };
        if limits_hit {
            flush(tx, &mut self.queue)?;
        }
        Ok(())
    }

    fn commit(&mut self) -> Result<(), CoreError> {
        let Some(mut tx) = self.tx.take() else {
            return Ok(());
        };
        flush(&mut tx, &mut self.queue)?;
        self.position.add(&tx.gtid);
        if !tx.touched {
            self.idle(false);
            return Ok(());
        }
        self.queue.push_back(LogEvent::Commit {
            position: self.position.to_string(),
        });
        Ok(())
    }
}

/// The [`LogEvent::Begin`] of `tx` the first time it touches a captured
/// table, from `position` before it.
fn begin(position: &GtidSet, tx: &mut Tx) -> Option<LogEvent> {
    if tx.touched {
        return None;
    }
    tx.touched = true;
    let mut position = position.clone();
    position.add(&tx.gtid);
    Some(LogEvent::Begin {
        position: position.to_string(),
        commit_micros: tx.commit_micros,
        xid: Some(tx.gtid.to_string()),
    })
}

/// Hands out the rows built so far as one [`LogEvent::Rows`].
fn flush(tx: &mut Tx, queue: &mut VecDeque<LogEvent>) -> Result<(), CoreError> {
    if let Some((shape, mut changes)) = tx.current.take()
        && let Some(batch) = changes.finish().map_err(core)?
    {
        queue.push_back(LogEvent::Rows {
            table: shape.name.clone(),
            batch,
        });
    }
    Ok(())
}

impl LogReader for MySqlLogReader {
    async fn next(&mut self) -> Result<LogEvent, CoreError> {
        loop {
            if let Some(e) = self.queue.pop_front() {
                return Ok(e);
            }
            let event = self.stream.next().await.map_err(core)?;
            self.handle(&event)?;
        }
    }

    fn consumed(
        &mut self,
        _position: &str,
    ) -> impl std::future::Future<Output = Result<(), CoreError>> + Send {
        // MySQL keeps its binlog by time, not by reader.
        std::future::ready(Ok(()))
    }
}

#[cfg(test)]
mod tests {
    //! The parser reads bytes from the network: truncated and corrupt
    //! events must come back as errors, never as a panic. The events are
    //! a real dump of MySQL 8.4 (`examples/binlog_probe.rs` with
    //! `BINLOG_PROBE_HEX=1`): every column type of the log capture tests,
    //! then an update and a delete.

    use std::panic::{AssertUnwindSafe, catch_unwind};

    use mysql_common::binlog::EventStreamReader;
    use mysql_common::binlog::consts::BinlogVersion;
    use mysql_common::binlog::events::EventData;

    use super::*;
    use crate::log::binlog::read_event;

    fn fixture() -> Vec<Vec<u8>> {
        include_str!("../../tests/fixtures/binlog-events.hex")
            .lines()
            .map(|l| {
                (0..l.len())
                    .step_by(2)
                    .map(|i| u8::from_str_radix(&l[i..i + 2], 16).unwrap_or_default())
                    .collect()
            })
            .collect()
    }

    fn collations() -> Collations {
        [
            (255, "utf8mb4"),
            (63, "binary"),
            (8, "latin1"),
            (33, "utf8mb3"),
            (11, "ascii"),
        ]
        .into_iter()
        .map(|(id, cs)| (id, cs.to_string()))
        .collect()
    }

    /// Reads every event as the reader does and decodes the rows of every
    /// table into Arrow; the count of rows decoded.
    fn decode(events: &[Vec<u8>]) -> Result<usize, String> {
        let collations = collations();
        let mut reader = EventStreamReader::new(BinlogVersion::Version4);
        let mut shapes: HashMap<u64, TableShape> = HashMap::new();
        let mut rows = 0;
        for bytes in events {
            let event = read_event(&mut reader, bytes).map_err(|e| e.to_string())?;
            // Only what the reader parses: the other events pass unread.
            match event.header().event_type() {
                Ok(EventType::GTID_EVENT) => {
                    event.read_event::<GtidEvent>().map_err(|e| e.to_string())?;
                    continue;
                }
                Ok(EventType::QUERY_EVENT) => {
                    let q = event
                        .read_event::<QueryEvent<'_>>()
                        .map_err(|e| e.to_string())?;
                    let _ = (q.schema(), q.query());
                    continue;
                }
                Ok(
                    EventType::TABLE_MAP_EVENT
                    | EventType::WRITE_ROWS_EVENT
                    | EventType::UPDATE_ROWS_EVENT
                    | EventType::DELETE_ROWS_EVENT,
                ) => {}
                _ => continue,
            }
            match event.read_data().map_err(|e| e.to_string())? {
                Some(EventData::TableMapEvent(tme)) => {
                    let shape =
                        TableShape::from_table_map(&tme, &collations).map_err(|e| e.to_string())?;
                    shapes.insert(tme.table_id(), shape);
                }
                Some(EventData::RowsEvent(data)) => {
                    let id = data.table_id();
                    let (Some(shape), Some(tme)) = (shapes.get(&id), reader.get_tme(id)) else {
                        return Err("rows before their table map".into());
                    };
                    let mut changes = shape.changes(crate::BatchLimits::default());
                    // As the reader: rows that take no bytes never end.
                    let most = event.data().len();
                    for (n, r) in data.rows(tme).enumerate() {
                        if n == most {
                            return Err("more rows than bytes".into());
                        }
                        let (before, after) = r.map_err(|e| e.to_string())?;
                        for image in [before, after].into_iter().flatten() {
                            changes
                                .push(shape, Op::Insert, &image)
                                .map_err(|e| e.to_string())?;
                            rows += 1;
                        }
                    }
                    changes.finish().map_err(|e| e.to_string())?;
                }
                _ => {}
            }
        }
        Ok(rows)
    }

    /// CRC-32 (IEEE), the binlog checksum.
    fn crc32(bytes: &[u8]) -> u32 {
        let mut crc = !0_u32;
        for &b in bytes {
            crc ^= u32::from(b);
            for _ in 0..8 {
                crc = if crc & 1 == 1 {
                    (crc >> 1) ^ 0xEDB8_8320
                } else {
                    crc >> 1
                };
            }
        }
        !crc
    }

    /// Runs `decode` on a mutated copy; the panic message if it panicked.
    fn try_decode(events: &[Vec<u8>]) -> Result<Result<usize, String>, String> {
        catch_unwind(AssertUnwindSafe(|| decode(events))).map_err(|p| {
            p.downcast_ref::<String>()
                .cloned()
                .or_else(|| p.downcast_ref::<&str>().map(|s| (*s).to_string()))
                .unwrap_or_default()
        })
    }

    /// Event `i` after what it needs: the events up to the format
    /// description, and the last table map before it.
    fn context(events: &[Vec<u8>], i: usize) -> Vec<Vec<u8>> {
        let fde = events
            .iter()
            .position(|e| e.get(4) == Some(&15))
            .unwrap_or_default();
        let mut out: Vec<Vec<u8>> = events[..=fde.min(i)].to_vec();
        if i > fde {
            if let Some(tm) = (fde + 1..i).rev().find(|&j| events[j].get(4) == Some(&19)) {
                out.push(events[tm].clone());
            }
            out.push(events[i].clone());
        }
        out
    }

    #[test]
    fn server_errors_map_to_the_drivers_errors() {
        let server = |code: u16, message: &str| Error::Server {
            code,
            state: "HY000".into(),
            message: message.into(),
        };
        let purged = core(server(
            1236,
            "Cannot replicate because the source purged required binary logs",
        ));
        assert!(matches!(purged, CoreError::LogGap(_)), "{purged}");
        let anonymous = core(server(
            1236,
            "Cannot replicate anonymous transaction when AUTO_POSITION = 1",
        ));
        assert!(matches!(anonymous, CoreError::Invalid(_)), "{anonymous}");
        assert!(
            anonymous.to_string().contains("gtid_mode=ON"),
            "{anonymous}"
        );
        assert!(core(server(1045, "denied")).is_retryable());
        assert!(matches!(
            core(Error::InvalidRequest("x".into())),
            CoreError::Invalid(_)
        ));
    }

    #[test]
    fn the_fixture_decodes() {
        let events = fixture();
        assert!(events.len() > 25);
        assert_eq!(
            decode(&events).unwrap(),
            6,
            "3 inserts, an update (2 images), a delete"
        );
    }

    #[test]
    fn truncated_events_are_errors() {
        let events = fixture();
        let mut panics = Vec::new();
        for i in 0..events.len() {
            for len in 0..events[i].len() {
                let mut mutated = events.clone();
                mutated[i].truncate(len);
                match try_decode(&context(&mutated, i)) {
                    Err(p) => panics.push(format!("event {i} cut at {len}: {p}")),
                    Ok(Ok(_)) => panics.push(format!("event {i} cut at {len} was read")),
                    Ok(Err(_)) => {}
                }
            }
        }
        assert!(panics.is_empty(), "{}", panics.join("\n"));
    }

    #[test]
    fn corrupt_events_fail_their_checksum() {
        let events = fixture();
        // From the format description on, every event carries a CRC32.
        let fde = events
            .iter()
            .position(|e| e.get(4) == Some(&15))
            .unwrap_or_default();
        let mut wrong = Vec::new();
        for i in fde + 1..events.len() {
            for at in 0..events[i].len() {
                let mut mutated = events.clone();
                mutated[i][at] ^= 0x5A;
                match try_decode(&context(&mutated, i)) {
                    Err(p) => wrong.push(format!("event {i} byte {at}: panic {p}")),
                    Ok(Ok(_)) => wrong.push(format!("event {i} byte {at} was read")),
                    Ok(Err(_)) => {}
                }
            }
        }
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    }

    #[test]
    fn corrupt_events_with_a_good_checksum_never_panic() {
        let events = fixture();
        let mut panics = Vec::new();
        for i in 0..events.len() {
            let n = events[i].len();
            for at in 0..n.saturating_sub(4) {
                for flip in [0x01_u8, 0xFF] {
                    let mut mutated = events.clone();
                    let e = &mut mutated[i];
                    e[at] ^= flip;
                    if n >= 4 {
                        let crc = crc32(&e[..n - 4]).to_le_bytes();
                        e[n - 4..].copy_from_slice(&crc);
                    }
                    if let Err(p) = try_decode(&context(&mutated, i)) {
                        panics.push(format!("event {i} byte {at} ^ {flip:#x}: {p}"));
                    }
                }
            }
        }
        assert!(panics.is_empty(), "{}", panics.join("\n"));
    }
}
