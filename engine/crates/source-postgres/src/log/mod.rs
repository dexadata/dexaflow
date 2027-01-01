//! Log capture from Postgres: a logical replication slot read with the
//! `pgoutput` plugin, as the engine's [`LogSource`].
//!
//! # What the source needs
//!
//! A publication of the captured tables and a logical replication slot of
//! the `pgoutput` plugin in the same database, both made before the stream
//! starts (the reader creates nothing on the source):
//!
//! ```sql
//! CREATE PUBLICATION orders FOR TABLE public.orders, public.items
//!   WITH (publish = 'insert, update, delete');
//! SELECT pg_create_logical_replication_slot('orders', 'pgoutput');
//! ```
//!
//! The role needs `REPLICATION`, and `SELECT` on nothing: the rows come
//! from the log. Postgres 14 or newer, since the values are read in the
//! binary form of their types.
//!
//! # Positions
//!
//! A position is a log sequence number as the server prints it
//! (`16/B374D848`), and it means "everything that committed before this
//! point". A transaction's position is one past its commit record, so a
//! reader started from it gets the next transaction and nothing earlier.
//! While no captured table changes, the position follows the server's
//! keepalives, so the slot lets go of its log with no write on the source.
//!
//! # What ends a stream for good
//!
//! [`Error::LogGap`], when the slot is gone, lost the log it needed, or
//! stands past the stream's position: changes were dropped and only a new
//! snapshot repairs it. The reader never restarts from "the oldest log
//! there is".
//!
//! # Rows
//!
//! A row has the types the scheduled read of the same table gives. An
//! update that changes the key is a delete of the old key and an insert.
//! A stored value the update did not touch is not in the log: the column
//! is null and named in the unchanged list, unless the table logs whole
//! old rows (`REPLICA IDENTITY FULL`), which also makes a delete carry
//! every column. A type the engine has no mapping for stops the capture
//! of its table with the column named.
//!
//! # Tables that change
//!
//! A `TRUNCATE` of a captured table is an event of its transaction
//! ([`LogEvent::Truncated`]); what the stream does with it is the
//! driver's setting. A table renamed, dropped or replaced by another
//! relation of the same name is held ([`LogEvent::Held`]) and the other
//! tables go on. The log says nothing of a dropped table, and of a
//! renamed one only at its next change, so the reader also asks the
//! catalog for the captured names each time the log is idle. A reader
//! knows a relation from its first change after it opened: a table
//! replaced while no reader was open is read as a new shape.
//!
//! # Large transactions
//!
//! The server sends a transaction when it commits, whole, after it kept
//! its changes in memory and spilled the rest to its disk
//! (`logical_decoding_work_mem`): this reader asks for protocol version
//! 1, which does not stream open transactions. A long transaction of a
//! captured table therefore arrives all at once and late.
//!
//! While the server decodes a large transaction of tables outside the
//! publication it sends nothing at all, not even an answer to a status.
//! A silent server is therefore not a lost connection by itself: past
//! [`LogOptions::silence`] the reader asks the server whether the process
//! that sends the stream still runs, and waits on while it does.
//!
//! # Taking over
//!
//! A slot serves one reader. When the slot is still held (a pod that froze
//! or lost its network keeps its connection for a long time), `open` ends
//! that connection and takes the slot. The driver stores the new attempt
//! in the stream head before it opens the reader, so the old attempt can
//! no longer publish what it still holds.

mod load;
mod pgoutput;
mod rows;
mod wire;

use std::cmp::Ordering;
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};

use dexaflow_engine_core::{
    Error, LogChunk, LogEvent, LogReader, LogSource, LogTable, Op, PositionOrder,
};
use tokio_postgres::types::Type;
use tokio_postgres::{Client, Config};

use self::pgoutput::{Cell, Message, Old, Relation};
use self::rows::{Buffer, Shape};
use self::wire::{Frame, PG_EPOCH_MICROS, Stream, format_lsn};
use crate::connection::{CostMode, Session, Tls};
use crate::decode::{BatchLimits, DecodeColumn};
use crate::types::decoder_for;

/// Gives the connection of the source. It is called for every connection
/// the capture opens, so a credential that changed while the stream ran is
/// picked up by the next one.
pub type Connect = Arc<dyn Fn() -> Result<(Config, Tls), Error> + Send + Sync>;

/// How a slot is read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogOptions {
    /// The replication slot.
    pub slot: String,
    /// The publication.
    pub publication: String,
    /// Limits of one batch of rows.
    pub limits: BatchLimits,
    /// The shortest time between two idle positions.
    pub idle_every: Duration,
    /// How often the server is told how far the stream is and asked for a
    /// sign of life.
    pub status_every: Duration,
    /// How long the server may send nothing before the reader asks, over
    /// its other connection, whether the process that sends the stream
    /// still runs. The connection counts as lost when it does not.
    pub silence: Duration,
}

impl LogOptions {
    /// Options for `slot` and `publication` with the default limits.
    #[must_use]
    pub fn new(slot: impl Into<String>, publication: impl Into<String>) -> Self {
        Self {
            slot: slot.into(),
            publication: publication.into(),
            limits: BatchLimits::default(),
            idle_every: Duration::from_secs(10),
            status_every: Duration::from_secs(10),
            silence: Duration::from_mins(5),
        }
    }
}

/// How long `open` waits for a connection it ended to let go of the slot.
const TAKEOVER_WAIT: Duration = Duration::from_secs(10);

/// Messages held between the socket and the reader.
const QUEUE: usize = 1024;

/// The key columns of a relation in key order: of its replica identity
/// index when `$2`, else of its primary key.
const KEY_SQL: &str = "SELECT a.attname::text \
     FROM pg_index i \
     CROSS JOIN LATERAL unnest(i.indkey::int2[]) WITH ORDINALITY AS k(attnum, ord) \
     JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.attnum \
     WHERE i.indrelid = $1 AND k.ord <= i.indnkeyatts \
       AND CASE WHEN $2 THEN i.indisreplident ELSE i.indisprimary END \
     ORDER BY k.ord";

/// The names of `$1` that are no table of the database now, each with a
/// log position read after the catalog was.
const GONE_SQL: &str = "SELECT t, pg_current_wal_insert_lsn()::text FROM unnest($1::text[]) AS t \
     WHERE NOT EXISTS (SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace \
         WHERE n.nspname::text || '.' || c.relname::text = t AND c.relkind = 'r') \
     ORDER BY t";

const SLOT_SQL: &str = "SELECT confirmed_flush_lsn::text, wal_status, active_pid, plugin::text, \
            database::text = current_database() \
     FROM pg_replication_slots WHERE slot_name = $1";

fn parse_lsn(text: &str) -> Result<u64, Error> {
    let part = |s: &str| {
        (!s.is_empty() && s.len() <= 8)
            .then(|| u64::from_str_radix(s, 16).ok())
            .flatten()
    };
    text.split_once('/')
        .and_then(|(high, low)| Some((part(high)? << 32) + part(low)?))
        .ok_or_else(|| Error::Invalid(format!("{text:?} is not a Postgres log position")))
}

fn failed(e: tokio_postgres::Error) -> Error {
    Error::Store(Box::new(crate::Error::from(e)))
}

fn from_source(e: crate::Error) -> Error {
    match e {
        crate::Error::Postgres(_) => Error::Store(Box::new(e)),
        other => Error::Invalid(other.to_string()),
    }
}

/// A slot as the catalog shows it.
struct Slot {
    confirmed: Option<String>,
    wal_status: Option<String>,
    active_pid: Option<i32>,
    plugin: Option<String>,
    same_database: Option<bool>,
}

async fn slot_state(client: &Client, slot: &str) -> Result<Option<Slot>, Error> {
    let row = client.query_opt(SLOT_SQL, &[&slot]).await.map_err(failed)?;
    let Some(row) = row else {
        return Ok(None);
    };
    Ok(Some(Slot {
        confirmed: row.try_get(0).map_err(failed)?,
        wal_status: row.try_get(1).map_err(failed)?,
        active_pid: row.try_get(2).map_err(failed)?,
        plugin: row.try_get(3).map_err(failed)?,
        same_database: row.try_get(4).map_err(failed)?,
    }))
}

/// The Postgres log as a source of changes.
pub struct PostgresLogSource {
    connect: Connect,
    options: LogOptions,
}

impl std::fmt::Debug for PostgresLogSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PostgresLogSource")
            .field("options", &self.options)
            .finish_non_exhaustive()
    }
}

impl PostgresLogSource {
    /// A source that reads `options.slot` over the connections `connect`
    /// gives.
    #[must_use]
    pub fn new(connect: Connect, options: LogOptions) -> Self {
        Self { connect, options }
    }

    async fn session(&self) -> Result<(Config, Tls, Session), Error> {
        let (config, tls) = (self.connect)()?;
        // No registry: the session asks the catalog short questions, and a
        // stop ends the reader and the session with it.
        let session = Session::connect(&config, &tls, CostMode::Off, None)
            .await
            .map_err(from_source)?;
        Ok((config, tls, session))
    }

    /// The slot's confirmed position, once it is known to be one this
    /// source can read. `None` when the slot does not exist.
    async fn usable_slot(&self, client: &Client) -> Result<Option<(u64, Slot)>, Error> {
        let name = &self.options.slot;
        let Some(slot) = slot_state(client, name).await? else {
            return Ok(None);
        };
        if slot.plugin.as_deref() != Some("pgoutput") {
            return Err(Error::Invalid(format!(
                "replication slot {name} is not a logical slot of the pgoutput plugin"
            )));
        }
        if slot.same_database != Some(true) {
            return Err(Error::Invalid(format!(
                "replication slot {name} belongs to another database than the connection's"
            )));
        }
        if slot.wal_status.as_deref() == Some("lost") {
            return Err(Error::LogGap(format!(
                "replication slot {name} lost the log it needed"
            )));
        }
        let confirmed = slot.confirmed.as_deref().ok_or_else(|| {
            Error::Invalid(format!("replication slot {name} has no confirmed position"))
        })?;
        Ok(Some((parse_lsn(confirmed)?, slot)))
    }
}

impl PositionOrder for PostgresLogSource {
    fn compare(&self, a: &str, b: &str) -> Result<Ordering, Error> {
        Ok(parse_lsn(a)?.cmp(&parse_lsn(b)?))
    }
}

impl LogSource for PostgresLogSource {
    type Reader = PostgresLogReader;

    async fn start_position(&self) -> Result<String, Error> {
        let (_, _, session) = self.session().await?;
        let LogOptions {
            slot, publication, ..
        } = &self.options;
        let known = session
            .client
            .query_opt(
                "SELECT 1 FROM pg_publication WHERE pubname = $1",
                &[publication],
            )
            .await
            .map_err(failed)?;
        if known.is_none() {
            return Err(Error::Invalid(format!(
                "publication {publication} does not exist; create it for the stream's tables \
                 before the replication slot"
            )));
        }
        let Some((confirmed, _)) = self.usable_slot(&session.client).await? else {
            return Err(Error::Invalid(format!(
                "replication slot {slot} does not exist; create it with \
                 SELECT pg_create_logical_replication_slot('{slot}', 'pgoutput')"
            )));
        };
        Ok(format_lsn(confirmed))
    }

    async fn table(&self, table: &str) -> Result<LogTable, Error> {
        let (_, _, session) = self.session().await?;
        Ok(load::shape(&session.client, table).await?.table)
    }

    async fn chunk(
        &self,
        table: &LogTable,
        after: Option<&str>,
        rows: u64,
    ) -> Result<LogChunk, Error> {
        let (_, _, session) = self.session().await?;
        load::chunk(&session.client, table, after, rows, self.options.limits).await
    }

    async fn open(&self, from: &str, tables: &[String]) -> Result<Self::Reader, Error> {
        let start = parse_lsn(from)?;
        let (config, tls, session) = self.session().await?;
        let LogOptions {
            slot, publication, ..
        } = &self.options;
        let Some((confirmed, state)) = self.usable_slot(&session.client).await? else {
            return Err(Error::LogGap(format!(
                "replication slot {slot} no longer exists"
            )));
        };
        if confirmed > start {
            return Err(Error::LogGap(format!(
                "replication slot {slot} stands at {}, past the stream's position {}: the \
                 changes between the two are gone",
                format_lsn(confirmed),
                format_lsn(start)
            )));
        }
        let published: HashSet<String> = session
            .client
            .query(
                "SELECT schemaname::text || '.' || tablename::text \
                 FROM pg_publication_tables WHERE pubname = $1",
                &[publication],
            )
            .await
            .map_err(failed)?
            .iter()
            .map(|row| row.try_get(0).map_err(failed))
            .collect::<Result<_, _>>()?;
        let mut missing: Vec<&String> = tables.iter().filter(|t| !published.contains(*t)).collect();
        missing.sort();
        // A table that is gone left its publication with it. Its changes
        // from before are still in the log, so it is held only once the
        // log is read to its end. One that exists is to be published.
        let gone: HashSet<String> = session
            .client
            .query(GONE_SQL, &[&missing])
            .await
            .map_err(failed)?
            .iter()
            .map(|row| row.try_get(0).map_err(failed))
            .collect::<Result<_, _>>()?;
        if let Some(missing) = missing.iter().find(|t| !gone.contains(**t)) {
            return Err(Error::Invalid(format!(
                "table {missing} is not in publication {publication}"
            )));
        }
        if let Some(pid) = state.active_pid {
            take_over(&session.client, slot, pid).await?;
        }
        let stream = Stream::start(
            &config,
            &tls,
            wire::Options {
                slot: slot.clone(),
                publication: publication.clone(),
                start,
                status_every: self.options.status_every,
                silence: self.options.silence,
                queue: QUEUE,
            },
        )
        .await?;
        Ok(PostgresLogReader {
            stream,
            session,
            tables: tables.iter().cloned().collect(),
            limits: self.options.limits,
            idle_every: self.options.idle_every,
            silence: self.options.silence,
            relations: HashMap::new(),
            types: HashMap::new(),
            queue: VecDeque::new(),
            stash: None,
            resolved: None,
            open: None,
            touched: Vec::new(),
            last: start,
            idle_at: Instant::now(),
            gone: HashSet::new(),
            missing: None,
        })
    }
}

/// Ends the connection that holds `slot` and waits for the slot.
async fn take_over(client: &Client, slot: &str, pid: i32) -> Result<(), Error> {
    client
        .execute("SELECT pg_terminate_backend($1)", &[&pid])
        .await
        .map_err(failed)?;
    let released = async {
        while slot_state(client, slot)
            .await?
            .and_then(|s| s.active_pid)
            .is_some()
        {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        Ok(())
    };
    tokio::time::timeout(TAKEOVER_WAIT, released)
        .await
        .unwrap_or_else(|_| {
            Err(Error::Store(
                format!("replication slot {slot} is still held by another reader").into(),
            ))
        })
}

/// Whether a keepalive at `wal_end` is a new position for a reader that
/// last reported `last`: only between transactions, only forward, so a
/// source nothing is written to reports each position once, and only when
/// the time since the last one reached the idle interval.
fn idle_moves(
    in_transaction: bool,
    last: u64,
    wal_end: u64,
    (waited, every): (Duration, Duration),
) -> bool {
    !in_transaction && waited >= every && wal_end > last
}

/// The key of `relation` in key order, given the columns of its key index
/// as the catalog has them now.
fn key_order(relation: &Relation, indexed: Vec<String>) -> Vec<String> {
    let flagged: Vec<String> = relation
        .columns
        .iter()
        .filter(|c| c.key)
        .map(|c| c.name.clone())
        .collect();
    match relation.identity {
        // The log flags the key columns but not their order. The catalog is
        // read now and the row was logged earlier: an index that changed
        // since is not the key the log's rows carry, and the flags are.
        b'd' | b'i' => {
            let same =
                indexed.len() == flagged.len() && flagged.iter().all(|f| indexed.contains(f));
            if same { indexed } else { flagged }
        }
        // Under FULL every column is flagged and under NOTHING none is; the
        // key is the primary key when the table has one and the log's rows
        // carry all of it.
        _ if indexed
            .iter()
            .all(|k| relation.columns.iter().any(|c| &c.name == k)) =>
        {
            indexed
        }
        _ => Vec::new(),
    }
}

/// A captured table and its rows not yet handed to the driver.
struct Captured {
    shape: Shape,
    wire: Relation,
    buffer: Buffer,
}

/// One message of the stream, kept until it is applied whole.
enum Step {
    Message(Message),
    KeepAlive(u64),
    /// The server was silent for the silence limit.
    Quiet,
}

/// An open read of a slot.
pub struct PostgresLogReader {
    stream: Stream,
    /// For the catalog lookups a new table shape needs.
    session: Session,
    tables: HashSet<String>,
    limits: BatchLimits,
    idle_every: Duration,
    silence: Duration,
    /// By relation OID; `None` for a published table the stream does not
    /// capture.
    relations: HashMap<u32, Option<Captured>>,
    types: HashMap<u32, Type>,
    queue: VecDeque<LogEvent>,
    /// The message being applied. It stays here while its catalog lookups
    /// run, so a `next` dropped unfinished loses nothing.
    stash: Option<Step>,
    /// The shape looked up for the relation message in `stash`.
    resolved: Option<Shape>,
    /// The position of the open transaction.
    open: Option<String>,
    /// Relations with rows waiting, in the order they were first changed.
    touched: Vec<u32>,
    /// The last position given to the driver.
    last: u64,
    idle_at: Instant,
    /// Captured tables the driver was told are gone.
    gone: HashSet<String>,
    /// Captured names the catalog no longer had, and a position read
    /// after it was asked. The log before that position may still hold
    /// their changes: the driver is told once the log is read up to it.
    missing: Option<(Vec<String>, u64)>,
}

impl std::fmt::Debug for PostgresLogReader {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PostgresLogReader")
            .field("tables", &self.tables)
            .field("position", &format_lsn(self.last))
            .finish_non_exhaustive()
    }
}

fn broken(text: &str) -> Error {
    Error::Invalid(format!("postgres log: {text}"))
}

impl LogReader for PostgresLogReader {
    async fn next(&mut self) -> Result<LogEvent, Error> {
        loop {
            if let Some(event) = self.queue.pop_front() {
                return Ok(event);
            }
            if self.stash.is_none() {
                self.stash = Some(match self.stream.recv().await? {
                    Frame::Data(data) => {
                        Step::Message(pgoutput::parse(data).map_err(|e| broken(&e))?)
                    }
                    Frame::KeepAlive { wal_end } => Step::KeepAlive(wal_end),
                    Frame::Quiet => Step::Quiet,
                });
            }
            if matches!(self.stash, Some(Step::Quiet)) {
                self.sender_alive().await?;
            }
            if let Some(Step::KeepAlive(wal_end)) = self.stash
                && self.open.is_none()
                && (self.missing.is_some() || self.idle_moves(wal_end))
            {
                // A dropped table sends nothing: it is looked for when
                // the log has nothing else to say.
                self.tables_gone(wal_end).await?;
            }
            if let Some(Step::Message(Message::Relation(relation))) = &self.stash
                && self.resolved.is_none()
                && self.is_new_shape(relation)
            {
                let relation = relation.clone();
                self.resolved = Some(self.shape(&relation).await?);
            }
            if let Some(step) = self.stash.take() {
                self.apply(step)?;
            }
        }
    }

    fn consumed(&mut self, position: &str) -> impl Future<Output = Result<(), Error>> + Send {
        std::future::ready(parse_lsn(position).and_then(|lsn| self.stream.flushed(lsn)))
    }
}

/// The type of `oid`, from the built in types, `known`, or the catalog.
async fn type_of(client: &Client, known: &mut HashMap<u32, Type>, oid: u32) -> Result<Type, Error> {
    if let Some(ty) = Type::from_oid(oid) {
        return Ok(ty);
    }
    if let Some(ty) = known.get(&oid) {
        return Ok(ty.clone());
    }
    let name: String = client
        .query_one("SELECT $1::oid::regtype::text", &[&oid])
        .await
        .and_then(|row| row.try_get(0))
        .map_err(failed)?;
    if name.parse::<u32>().is_ok() {
        return Err(Error::Invalid(format!(
            "type {oid} of a logged row no longer exists"
        )));
    }
    let statement = client
        .prepare(&format!("SELECT NULL::{name}"))
        .await
        .map_err(failed)?;
    let ty = statement
        .columns()
        .first()
        .map(|c| c.type_().clone())
        .ok_or_else(|| broken("a type lookup answered no column"))?;
    known.insert(oid, ty.clone());
    Ok(ty)
}

/// The columns of the key index of relation `oid` as the catalog has them
/// now: the replica identity index, or the primary key.
async fn key_index(
    client: &Client,
    oid: u32,
    by_identity_index: bool,
) -> Result<Vec<String>, Error> {
    client
        .query(KEY_SQL, &[&oid, &by_identity_index])
        .await
        .map_err(failed)?
        .iter()
        .map(|row| row.try_get(0).map_err(failed))
        .collect()
}

/// How the rows of `relation` decode and what the driver is told of it.
async fn shape_of(
    client: &Client,
    known: &mut HashMap<u32, Type>,
    relation: &Relation,
) -> Result<Shape, Error> {
    let table = table_name(relation);
    let mut columns = Vec::with_capacity(relation.columns.len());
    for column in &relation.columns {
        let ty = type_of(client, known, column.type_oid).await?;
        let decoder = decoder_for(&ty, column.typmod).map_err(|reason| {
            Error::Invalid(format!(
                "column {} of {table}: {reason}. Log capture reads no cast, so this table \
                 cannot be captured",
                column.name
            ))
        })?;
        columns.push(DecodeColumn {
            name: column.name.clone(),
            decoder,
        });
    }
    let indexed = key_index(client, relation.oid, relation.identity == b'i').await?;
    Shape::new(&table, columns, &key_order(relation, indexed))
}

fn table_name(relation: &Relation) -> String {
    format!("{}.{}", relation.namespace, relation.name)
}

/// The most bytes a page header puts between the end of one log record
/// and the position the next one is written at.
const PAGE_HEADER: u64 = 40;

/// Whether a server that sent up to `wal_end` has sent every record
/// before `position`, a position the next record is written at. No record
/// of a row fits in the bytes of a page header.
fn read_up_to(wal_end: u64, position: u64) -> bool {
    wal_end.saturating_add(PAGE_HEADER) >= position
}

/// Takes `table` off the tables the catalog no longer had: a change of
/// it was read since, and only the others are still looked for.
fn back(missing: &mut Vec<String>, table: &str) {
    missing.retain(|t| t != table);
}

/// Whether the value of a key column differs between the old and the new
/// row. A value the log left out of the new row did not change.
fn differs(old: &Cell, new: &Cell) -> bool {
    !matches!(new, Cell::Unchanged) && old != new
}

impl PostgresLogReader {
    /// Asks the server, over the other connection, whether the process
    /// that sends the stream still runs. It sends nothing, and answers no
    /// status, while it decodes a transaction that changed many rows of
    /// tables outside the publication, for as long as that takes.
    ///
    /// # Errors
    ///
    /// [`Error::Store`] when the process is gone or cannot be asked for:
    /// the connection is lost.
    async fn sender_alive(&self) -> Result<(), Error> {
        let lost = || {
            Error::store(format!(
                "postgres log connection: the server sent nothing for {} s and its sender is gone",
                self.silence.as_secs()
            ))
        };
        let pid = self.stream.sender().ok_or_else(lost)?;
        let running = self
            .session
            .client
            .query_opt("SELECT 1 FROM pg_stat_replication WHERE pid = $1", &[&pid])
            .await
            .map_err(failed)?;
        running.map(|_| ()).ok_or_else(lost)
    }

    /// Whether a keepalive at `wal_end` is an idle position for the driver.
    fn idle_moves(&self, wal_end: u64) -> bool {
        let since = (self.idle_at.elapsed(), self.idle_every);
        idle_moves(self.open.is_some(), self.last, wal_end, since)
    }

    /// Tells the driver, once, of each captured table that is no table of
    /// the database: dropped, or renamed with no change after. The
    /// catalog is read as it is now, which is later than the log read so
    /// far, so a table is held only when the log is read up to a position
    /// taken after the catalog said it is gone.
    async fn tables_gone(&mut self, wal_end: u64) -> Result<(), Error> {
        if self.missing.is_none() {
            let mut names: Vec<&String> = self.tables.difference(&self.gone).collect();
            if names.is_empty() {
                return Ok(());
            }
            names.sort();
            let rows = self
                .session
                .client
                .query(GONE_SQL, &[&names])
                .await
                .map_err(failed)?;
            let mut tables = Vec::with_capacity(rows.len());
            let mut after = 0;
            for row in rows {
                tables.push(row.try_get(0).map_err(failed)?);
                let at: String = row.try_get(1).map_err(failed)?;
                after = parse_lsn(&at)?;
            }
            if tables.is_empty() {
                return Ok(());
            }
            self.missing = Some((tables, after));
        }
        if self
            .missing
            .as_ref()
            .is_some_and(|(_, after)| read_up_to(wal_end, *after))
            && let Some((tables, _)) = self.missing.take()
        {
            for table in tables {
                // A change read meanwhile may have said it first.
                if self.gone.contains(&table) {
                    continue;
                }
                self.forget(&table)?;
                self.queue.push_back(LogEvent::Held {
                    table: table.clone(),
                    reason: "gone".to_owned(),
                });
                self.gone.insert(table);
            }
        }
        Ok(())
    }

    /// Hands over the rows of `table` read so far and forgets how its
    /// relations decode.
    fn forget(&mut self, table: &str) -> Result<(), Error> {
        let held: Vec<u32> = self
            .relations
            .iter()
            .filter(|(_, c)| c.as_ref().is_some_and(|c| c.shape.table.table == table))
            .map(|(oid, _)| *oid)
            .collect();
        for oid in held {
            self.flush(oid)?;
            self.relations.insert(oid, None);
        }
        Ok(())
    }

    /// Whether `relation` is a captured table in a shape not seen yet.
    fn is_new_shape(&self, relation: &Relation) -> bool {
        if !self.tables.contains(&table_name(relation)) {
            return false;
        }
        !matches!(self.relations.get(&relation.oid), Some(Some(c)) if &c.wire == relation)
    }

    async fn shape(&mut self, relation: &Relation) -> Result<Shape, Error> {
        shape_of(&self.session.client, &mut self.types, relation).await
    }

    /// Hands the driver the rows waiting for relation `oid`.
    fn flush(&mut self, oid: u32) -> Result<(), Error> {
        if let Some(Some(c)) = self.relations.get_mut(&oid)
            && let Some(batch) = c.buffer.finish(&c.shape, self.limits)?
        {
            self.queue.push_back(LogEvent::Rows {
                table: c.shape.table.table.clone(),
                batch,
            });
        }
        Ok(())
    }

    fn flush_all(&mut self) -> Result<(), Error> {
        for oid in std::mem::take(&mut self.touched) {
            self.flush(oid)?;
        }
        Ok(())
    }

    fn relation(&mut self, relation: Relation) -> Result<(), Error> {
        let table = table_name(&relation);
        let before = match self.relations.get(&relation.oid) {
            Some(Some(c)) if c.shape.table.table != table => Some(c.shape.table.table.clone()),
            _ => None,
        };
        if let Some(before) = before {
            // The same relation under another name: the table the stream
            // captures by name is there no more.
            self.forget(&before)?;
            self.queue.push_back(LogEvent::Held {
                table: before.clone(),
                reason: format!("gone: renamed to {table}"),
            });
            self.gone.insert(before);
        }
        if !self.tables.contains(&table) {
            self.relations.insert(relation.oid, None);
            return Ok(());
        }
        if !self.is_new_shape(&relation) {
            return Ok(());
        }
        let shape = self
            .resolved
            .take()
            .ok_or_else(|| broken("a table shape was not looked up"))?;
        // Rows of the shape before go first.
        let replaced = self.relations.iter().any(|(oid, c)| {
            *oid != relation.oid && c.as_ref().is_some_and(|c| c.shape.table.table == table)
        });
        if replaced {
            // Another relation took the name: the rows it brought, or the
            // rows that left with the old one, are in no log record.
            self.forget(&table)?;
            self.queue.push_back(LogEvent::Held {
                table: table.clone(),
                reason: "replaced".to_owned(),
            });
        } else {
            self.flush(relation.oid)?;
        }
        self.gone.remove(&table);
        if let Some((missing, _)) = &mut self.missing {
            // A change of the table read after the catalog was asked:
            // the name is a table again.
            back(missing, &table);
        }
        self.queue.push_back(LogEvent::Table(shape.table.clone()));
        self.relations.insert(
            relation.oid,
            Some(Captured {
                shape,
                wire: relation,
                buffer: Buffer::default(),
            }),
        );
        Ok(())
    }

    /// Adds one row of relation `oid`, unless the stream does not capture
    /// it, and hands the driver a batch when it is full.
    fn row(&mut self, oid: u32, op: Op, cells: &[Cell]) -> Result<(), Error> {
        if self.open.is_none() {
            return Err(broken("a row outside a transaction"));
        }
        let captured = self
            .relations
            .get_mut(&oid)
            .ok_or_else(|| broken("a row before its table"))?;
        let Some(c) = captured else {
            return Ok(());
        };
        if c.buffer.rows() == 0 {
            self.touched.push(oid);
        }
        c.buffer.push(&c.shape, op, cells)?;
        if c.buffer.is_full(self.limits) {
            self.flush(oid)?;
        }
        Ok(())
    }

    fn update(&mut self, oid: u32, old: Option<Old>, mut new: Vec<Cell>) -> Result<(), Error> {
        let Some(old) = old else {
            return self.row(oid, Op::Update, &new);
        };
        let key = match self.relations.get(&oid) {
            Some(Some(c)) => c.shape.key.clone(),
            _ => return self.row(oid, Op::Update, &new),
        };
        if old.cells.len() != new.len() {
            return Err(broken("an update whose old and new rows differ in width"));
        }
        if !old.key_only {
            // The whole old row is logged: a value the update did not
            // touch is the old one.
            for (new, old) in new.iter_mut().zip(&old.cells) {
                if matches!(new, Cell::Unchanged) {
                    *new = old.clone();
                }
            }
        }
        let moved = old.key_only
            || key.iter().any(
                |i| matches!((old.cells.get(*i), new.get(*i)), (Some(o), Some(n)) if differs(o, n)),
            );
        if moved {
            self.row(oid, Op::Delete, &old.cells)?;
            self.row(oid, Op::Insert, &new)
        } else {
            self.row(oid, Op::Update, &new)
        }
    }

    fn apply(&mut self, step: Step) -> Result<(), Error> {
        let message = match step {
            Step::KeepAlive(wal_end) => {
                if self.idle_moves(wal_end) {
                    self.last = wal_end;
                    self.idle_at = Instant::now();
                    self.queue.push_back(LogEvent::Idle {
                        position: format_lsn(wal_end),
                    });
                }
                return Ok(());
            }
            Step::Quiet => return Ok(()),
            Step::Message(message) => message,
        };
        match message {
            Message::Begin {
                final_lsn,
                commit_micros,
                xid,
            } => {
                if self.open.is_some() {
                    return Err(broken("a transaction inside another"));
                }
                let after = final_lsn
                    .checked_add(1)
                    .ok_or_else(|| broken("a commit at the end of the log's range"))?;
                self.last = self.last.max(after);
                let position = format_lsn(after);
                self.open = Some(position.clone());
                self.queue.push_back(LogEvent::Begin {
                    position,
                    commit_micros: Some(commit_micros.saturating_add(PG_EPOCH_MICROS)),
                    xid: Some(xid.to_string()),
                });
            }
            Message::Commit { commit_lsn } => {
                let position = self
                    .open
                    .take()
                    .filter(|p| commit_lsn.checked_add(1).map(format_lsn).as_ref() == Some(p))
                    .ok_or_else(|| broken("a commit that is not of the open transaction"))?;
                self.flush_all()?;
                self.queue.push_back(LogEvent::Commit { position });
            }
            Message::Relation(relation) => self.relation(relation)?,
            Message::Insert { relation, new } => self.row(relation, Op::Insert, &new)?,
            Message::Update { relation, old, new } => self.update(relation, old, new)?,
            Message::Delete { relation, old } => self.row(relation, Op::Delete, &old.cells)?,
            Message::Truncate { relations } => {
                if self.open.is_none() {
                    return Err(broken("a truncate outside a transaction"));
                }
                for oid in relations {
                    let Some(Some(c)) = self.relations.get(&oid) else {
                        continue;
                    };
                    let table = c.shape.table.table.clone();
                    // The rows before it in the transaction go first.
                    self.flush(oid)?;
                    self.queue.push_back(LogEvent::Truncated { table });
                }
            }
            Message::Other => {}
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::cmp::Ordering;
    use std::sync::Arc;
    use std::time::Duration;

    use dexaflow_engine_core::{Error, PositionOrder};

    use super::{
        Cell, LogOptions, PostgresLogSource, back, differs, idle_moves, key_order, parse_lsn,
        read_up_to,
    };
    use crate::log::pgoutput::tests::binary;
    use crate::log::pgoutput::{Column, Relation};

    fn relation(identity: u8, columns: &[(&str, bool)]) -> Relation {
        Relation {
            oid: 1,
            namespace: "public".into(),
            name: "t".into(),
            identity,
            columns: columns
                .iter()
                .map(|(name, key)| Column {
                    key: *key,
                    name: (*name).into(),
                    type_oid: 23,
                    typmod: -1,
                })
                .collect(),
        }
    }

    fn names(names: &[&str]) -> Vec<String> {
        names.iter().map(|n| (*n).to_owned()).collect()
    }

    #[test]
    fn the_key_takes_its_order_from_the_index_and_its_columns_from_the_log() {
        for identity in *b"di" {
            let table = relation(identity, &[("a", true), ("b", true), ("c", false)]);
            // The index orders the columns the log flags.
            assert_eq!(key_order(&table, names(&["b", "a"])), names(&["b", "a"]));
            // An index that changed since the row was logged: more columns,
            // fewer, or others. The flags are what the rows carry.
            for now in [&["a", "b", "c"][..], &["a"], &["a", "c"], &[]] {
                assert_eq!(key_order(&table, names(now)), names(&["a", "b"]));
            }
        }
    }

    #[test]
    fn a_table_that_logs_whole_rows_or_no_key_takes_the_primary_key_it_still_has() {
        let whole = relation(b'f', &[("a", true), ("b", true), ("c", true)]);
        assert_eq!(key_order(&whole, names(&["c", "a"])), names(&["c", "a"]));
        assert_eq!(key_order(&whole, Vec::new()), Vec::<String>::new());
        // A primary key over a column added after the row was logged.
        assert_eq!(key_order(&whole, names(&["a", "d"])), Vec::<String>::new());
        let none = relation(b'n', &[("a", false), ("b", false)]);
        assert_eq!(key_order(&none, names(&["b"])), names(&["b"]));
    }

    #[test]
    fn a_keepalive_is_a_position_only_forward_between_transactions_and_in_its_turn() {
        let s = Duration::from_secs;
        let due = (s(10), s(10));
        assert!(idle_moves(false, 10, 11, due));
        assert!(idle_moves(false, 10, 11, (s(11), s(10))));
        assert!(!idle_moves(false, 10, 10, due));
        assert!(!idle_moves(false, 10, 9, due));
        assert!(!idle_moves(true, 10, 11, due));
        assert!(!idle_moves(false, 10, 11, (s(9), s(10))));
    }

    #[test]
    fn the_log_is_read_up_to_a_position_within_a_page_header_of_what_was_sent() {
        assert!(read_up_to(1000, 1000));
        assert!(read_up_to(1001, 1000));
        assert!(read_up_to(960, 1000));
        assert!(!read_up_to(959, 1000));
        assert!(read_up_to(u64::MAX, u64::MAX));
    }

    #[test]
    fn positions_parse_as_the_server_prints_them() {
        assert_eq!(parse_lsn("0/0").unwrap(), 0);
        assert_eq!(parse_lsn("16/B374D848").unwrap(), 0x16_B374_D848);
        assert_eq!(parse_lsn("ffffffff/FFFFFFFF").unwrap(), u64::MAX);
        for bad in [
            "",
            "16",
            "/1",
            "1/",
            "1/2/3",
            "g/1",
            "1/100000000",
            "100000000/1",
            "-1/2",
        ] {
            let err = parse_lsn(bad).unwrap_err();
            assert!(matches!(err, Error::Invalid(m) if m.contains("not a Postgres log position")));
        }
    }

    #[test]
    fn positions_order_by_their_number_not_their_text() {
        let source = PostgresLogSource::new(
            Arc::new(|| Err(Error::Invalid("no connection".into()))),
            LogOptions::new("s", "p"),
        );
        assert_eq!(source.compare("9/0", "10/0").unwrap(), Ordering::Less);
        assert_eq!(source.compare("1/A", "1/a").unwrap(), Ordering::Equal);
        assert_eq!(
            source.compare("2/0", "1/FFFFFFFF").unwrap(),
            Ordering::Greater
        );
        assert!(source.compare("x", "1/0").is_err());
        assert!(source.compare("1/0", "x").is_err());
        assert!(format!("{source:?}").contains("slot: \"s\""));
    }

    #[test]
    fn a_table_read_again_is_the_only_one_no_longer_looked_for() {
        let mut missing = vec!["s.a".to_owned(), "s.b".to_owned()];
        back(&mut missing, "s.b");
        assert_eq!(missing, ["s.a"]);
        back(&mut missing, "s.c");
        assert_eq!(missing, ["s.a"]);
    }

    #[test]
    fn a_key_value_the_log_left_out_did_not_change() {
        assert!(differs(&binary(&[1]), &binary(&[2])));
        assert!(!differs(&binary(&[1]), &binary(&[1])));
        assert!(!differs(&binary(&[1]), &Cell::Unchanged));
        assert!(differs(&binary(&[1]), &Cell::Null));
    }
}
