//! The MySQL implementation of the capture contract: [`MySqlLogSource`]
//! opens the binlog after a GTID set, [`MySqlLogReader`] turns its events
//! into whole committed transactions of the captured tables.
//!
//! A transaction is held until its commit event (`XID_EVENT`, or the
//! `COMMIT` query of a non transactional engine) and handed out whole, so
//! a reader stopped anywhere resumes at a commit edge (rule R1). The
//! position after a commit is the set of every transaction read so far;
//! transactions of tables nobody captures move it too, and the reader
//! says so with [`LogEvent::Idle`] at most once a second and on every
//! heartbeat, so a stream over a busy server with a quiet table still
//! moves its head.
//!
//! Refused instead of guessed, each with what to change:
//!
//! - `XA PREPARE` (hazard H-MY-01): the rows of a prepared transaction
//!   commit or roll back in a later transaction; the reader does not hold
//!   them across positions yet, so it stops.
//! - a statement logged as SQL inside a row transaction (a session that
//!   set `binlog_format=STATEMENT`): its rows are not in the log.
//! - a partial JSON update: the log holds a diff, not the value.
//! - a server error 1236 on the dump (purged binlogs, a set the server
//!   cannot serve) is [`CoreError::LogGap`].
//!
//! Not done yet: a transaction is held in memory while it is read, with
//! no spill to disk under the memory budget.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};

use dexaflow_engine_core::{Error as CoreError, LogEvent, LogReader, LogSource, Op, PositionOrder};
use mysql_common::binlog::consts::EventType;
use mysql_common::binlog::events::{Event, GtidEvent, QueryEvent, RowsEventData, TableMapEvent};

use crate::BatchLimits;
use crate::error::Error;
use crate::log::binlog::{BinlogStream, DumpRequest};
use crate::log::gtid::{Gtid, GtidSet, MySqlPositions, Sid};
use crate::log::preflight;
use crate::log::table::{Changes, Collations, TableShape};
use crate::wire::{Config, Conn};

/// MySQL error 1236: the source cannot send the binlog the replica asks
/// for.
const ER_SOURCE_FATAL_READING_BINLOG: u16 = 1236;

/// How often the reader may say it is idle.
const IDLE_EVERY: Duration = Duration::from_secs(1);

/// The crate's errors as the capture driver reads them.
fn core(e: Error) -> CoreError {
    match e {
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
    events: Vec<LogEvent>,
    /// Shapes this transaction announces, applied at its commit.
    shapes: HashMap<String, Arc<TableShape>>,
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
    /// The position after the last whole transaction read.
    #[must_use]
    pub fn position(&self) -> String {
        self.position.to_string()
    }

    fn idle(&mut self, force: bool) {
        if self.tx.is_some() {
            return;
        }
        let position = self.position.to_string();
        if self.idle_at.as_deref() == Some(position.as_str()) {
            return;
        }
        if !force && self.idle_sent.elapsed() < IDLE_EVERY {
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
                let micros = match g.original_commit_timestamp() {
                    0 => g.immediate_commit_timestamp(),
                    t => t,
                };
                self.tx = Some(Tx {
                    gtid: Gtid {
                        sid: Sid {
                            uuid: g.sid(),
                            tag: g.tag().map(|t| t.as_str().to_ascii_lowercase()),
                        },
                        gno: g.gno(),
                    },
                    commit_micros: i64::try_from(micros).ok().filter(|m| *m > 0),
                    began: false,
                    events: Vec::new(),
                    shapes: HashMap::new(),
                    current: None,
                });
            }
            EventType::ANONYMOUS_GTID_EVENT => {
                return Err(invalid(
                    "a transaction without a GTID: the server must run with gtid_mode=ON",
                ));
            }
            EventType::QUERY_EVENT => {
                let q = event.read_event::<QueryEvent<'_>>().map_err(parse)?;
                self.query(&q.query())?;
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
            EventType::XID_EVENT => self.commit()?,
            EventType::XA_PREPARE_LOG_EVENT => {
                return Err(invalid(
                    "an XA PREPARE: the reader does not hold prepared rows yet (hazard H-MY-01)",
                ));
            }
            EventType::HEARTBEAT_EVENT => self.idle(true),
            _ => {
                let _ = raw;
            }
        }
        Ok(())
    }

    /// A statement of the binlog: transaction edges, DDL, or what the
    /// reader refuses.
    fn query(&mut self, text: &str) -> Result<(), CoreError> {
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
                return Err(invalid(format!(
                    "an XA transaction ({}): the reader does not hold prepared rows yet \
                     (hazard H-MY-01); capture stops instead of guessing",
                    head()
                )));
            }
            "SAVEPOINT" | "ROLLBACK" | "RELEASE" => {}
            _ => {
                if self.tx.as_ref().is_some_and(|t| t.began) {
                    return Err(invalid(format!(
                        "a statement logged as SQL inside a transaction ({}): its rows are not \
                         in the binlog; no session may set binlog_format=STATEMENT",
                        head()
                    )));
                }
                // DDL is a transaction of its own; the next row event
                // brings the new shape in its table map.
                self.commit()?;
            }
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
        let tme = self.stream.table_map(rows.table_id()).ok_or_else(|| {
            CoreError::store(Error::Protocol(format!(
                "rows of table id {} before its table map",
                rows.table_id()
            )))
        })?;
        let tx = self.tx.as_mut().ok_or_else(|| {
            CoreError::store(Error::Protocol("rows outside a transaction".into()))
        })?;
        // Announce the shape when it is new or changed.
        let known = tx
            .shapes
            .get(&shape.name)
            .or_else(|| self.announced.get(&shape.name));
        if known.is_none_or(|k| **k != *shape) {
            flush(tx)?;
            tx.shapes.insert(shape.name.clone(), Arc::clone(&shape));
            tx.events.push(LogEvent::Table(shape.table.clone()));
        }
        if tx
            .current
            .as_ref()
            .is_some_and(|(s, _)| !Arc::ptr_eq(s, &shape))
        {
            flush(tx)?;
        }
        if tx.current.is_none() {
            tx.current = Some((Arc::clone(&shape), shape.changes(self.limits)));
        }
        let limits_hit = {
            let (s, changes) = tx
                .current
                .as_mut()
                .ok_or_else(|| invalid("no change builder"))?;
            let mut full = false;
            let row_kind = match &rows {
                RowsEventData::WriteRowsEvent(_) | RowsEventData::WriteRowsEventV1(_) => 0,
                RowsEventData::UpdateRowsEvent(_) | RowsEventData::UpdateRowsEventV1(_) => 1,
                RowsEventData::DeleteRowsEvent(_) | RowsEventData::DeleteRowsEventV1(_) => 2,
                RowsEventData::PartialUpdateRowsEvent(_) => {
                    return Err(invalid("a partial JSON update"));
                }
            };
            for r in rows.rows(tme) {
                let (before, after) = r.map_err(parse)?;
                let missing = || CoreError::store(Error::Protocol("a row image is missing".into()));
                match row_kind {
                    0 => {
                        full |= changes
                            .push(s, Op::Insert, &after.ok_or_else(missing)?)
                            .map_err(core)?;
                    }
                    2 => {
                        full |= changes
                            .push(s, Op::Delete, &before.ok_or_else(missing)?)
                            .map_err(core)?;
                    }
                    _ => {
                        let before = before.ok_or_else(missing)?;
                        let after = after.ok_or_else(missing)?;
                        if s.same_key(&before, &after) {
                            full |= changes.push(s, Op::Update, &after).map_err(core)?;
                        } else {
                            full |= changes.push(s, Op::Delete, &before).map_err(core)?;
                            full |= changes.push(s, Op::Insert, &after).map_err(core)?;
                        }
                    }
                }
            }
            full
        };
        if limits_hit {
            flush(tx)?;
        }
        Ok(())
    }

    fn commit(&mut self) -> Result<(), CoreError> {
        let Some(mut tx) = self.tx.take() else {
            return Ok(());
        };
        flush(&mut tx)?;
        self.position.add(&tx.gtid);
        if tx.events.is_empty() {
            self.idle(false);
            return Ok(());
        }
        self.announced.extend(tx.shapes);
        self.queue.extend(tx.events);
        self.queue.push_back(LogEvent::Commit {
            position: self.position.to_string(),
            commit_micros: tx.commit_micros,
            xid: Some(tx.gtid.to_string()),
        });
        Ok(())
    }
}

/// Hands out the rows built so far as one [`LogEvent::Rows`].
fn flush(tx: &mut Tx) -> Result<(), CoreError> {
    if let Some((shape, mut changes)) = tx.current.take()
        && let Some(batch) = changes.finish().map_err(core)?
    {
        tx.events.push(LogEvent::Rows {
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
