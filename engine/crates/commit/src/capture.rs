//! The driver of a log capture task: it reads a source's transaction log
//! and keeps one changelog table per captured table current.
//!
//! Written against [`LogSource`], [`Sink`] and [`StreamHeadStore`] only,
//! so every source and every sink family runs the same loop:
//!
//! 1. Read the stream head and open the log after its position.
//! 2. Stage the rows of each transaction into the table's sink, skipping
//!    what the table already holds.
//! 3. At a transaction edge, publish every table (rows and table head in
//!    one atomic step each), then store the stream head, then tell the
//!    source.
//!
//! A table with a key and no initial load yet is first read in chunks
//! ([`LogSource::chunk`]), between transactions and while the log goes on.
//! A chunk is asked for at a transaction edge and staged before any change
//! read after that edge, with the operation `read`, so every row of a
//! chunk is at least as new as the changes before it in `_seq` and every
//! later change of the log comes after it. The chunk's progress is in the
//! table head and moves with the publish of its rows. Until the stream
//! head reaches [`TableHead::whole_at`], a change published after a chunk
//! may be older than the chunk's row of the same key.
//!
//! A table can be loaded again, or its load stopped, on request
//! ([`LoadRequests`]): the driver reads the requests at each transaction
//! edge, so nothing is written on the source to ask. A new load starts
//! from the first key and its rows are reads like any other. The head
//! records the request and the `_seq` the load starts at
//! ([`TableHead::loaded_from_seq`]): a load cannot show a row that is no
//! longer in the source, so a sink that keeps one row a key removes, once
//! the stream head is past [`TableHead::whole_at`], the rows whose last
//! change is older than that `_seq`.
//!
//! A table that changes its columns is fitted to the table its sink
//! holds ([`fit`]): the sink keeps a column the source dropped, with
//! nulls from then on, and a narrower type is cast to the one it has, so
//! neither changes the sink. A new column, a wider type or another key
//! does: the rows of the shape before are published, and the sink is
//! asked whether it takes the new one. The table head records the
//! source columns of the sink's table, so an attempt that never saw the
//! shape before fits the same way.
//!
//! A table the stream cannot go on with is held alone ([`Hold`]): a
//! reader says so ([`LogEvent::Held`]), or a `TRUNCATE` does under
//! [`OnTruncate::Hold`], or a change of its columns that loses values or
//! that its sink refuses. Its rows of whole transactions are published,
//! no later row of it is staged, and the stream head, which lists the
//! held tables, moves on with the others. The source is told positions
//! past a held table, so its changes from the hold on are gone from the
//! log: only a request ([`LoadRequests`]) brings the table back, with a
//! new load where the stream loads tables. A strict stream
//! ([`OnTableError::FailStream`]) fails instead.
//!
//! What the next attempt finds after a stop between those steps:
//!
//! - Between two table publishes, or after the last and before the stream
//!   head: some tables are ahead of the stream head. The log is read again
//!   from the stream head and those tables skip what they hold
//!   ([`TableHead::covers`]). A table ahead of the stream head is never
//!   written twice: its publish expects the table head the attempt read
//!   ([`Expected::Cursor`]), so an attempt with an older view is refused.
//! - After the stream head and before the source is told: nothing is read
//!   again, and the next attempt tells the source when it starts.
//! - Before any publish: the staging is orphaned and swept, and the log
//!   is read again.
//!
//! An attempt stores its epoch in the stream head before it reads, so an
//! older attempt that is still running fails at its next stream head.
//!
//! A failed read ends the run with its error; it is never the end of the
//! data. The caller starts again, and the run begins from the heads.

use std::collections::BTreeMap;
use std::future::Future;
use std::pin::pin;
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow_array::{
    ArrayRef, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray, new_null_array,
};
use arrow_cast::cast;
use arrow_schema::{Schema, SchemaRef};
use dexaflow_engine_core::{
    Attempt, COMMIT_TS, Capture, CommitPlan, Cursor, Error, Expected, Generation, HeadVersion,
    Hold, LoadMode, LogChunk, LogEvent, LogReader, LogSource, LogTable, POSITION, SEQ, Sink,
    Snapshot, StagedWriter, Step, StepObserver, StreamHead, StreamHeadStore, StreamIdentity,
    StreamRef, TableHead, XID, changelog_schema, columns_schema, fit, head_columns,
};
use futures::future::{Either, select};

use crate::{Liveness, run_commit_task};

/// Gives the sink of each captured table.
pub trait TableSinks: Send + Sync {
    /// The sink type.
    type S: Sink;

    /// The sink of `table` and the stream reference its publishes carry.
    ///
    /// # Errors
    ///
    /// [`Error::Invalid`] when the table cannot have a sink here;
    /// [`Error::Store`] when the backend fails.
    fn open(
        &self,
        table: &LogTable,
    ) -> impl Future<Output = Result<(Self::S, StreamRef), Error>> + Send;

    /// The sink that writes rows of `schema` into the table of `sink`,
    /// for a sink that must know the columns of its table before it
    /// writes, as one that gives each column of a table its own id does.
    /// Asked when a table opens and each time its columns change.
    ///
    /// None means the table keeps the sink it has: that sink writes
    /// every schema it accepts, and a change it does not accept holds
    /// the table.
    ///
    /// # Errors
    ///
    /// [`Error::SchemaMismatch`] when the table cannot take the
    /// columns; [`Error::Store`] when the backend fails.
    fn shaped(
        &self,
        _sink: &Self::S,
        _schema: &Schema,
    ) -> impl Future<Output = Result<Option<Self::S>, Error>> + Send {
        async { Ok(None) }
    }

    /// The least time between two publishes that carry rows. A sink
    /// family whose publish costs per round, as a warehouse merge does,
    /// answers its floor; the row limit and the task's interval do not
    /// publish more often. A stop, an idle source and a change of shape
    /// still publish.
    fn min_publish_interval(&self) -> Duration {
        Duration::ZERO
    }
}

/// What an operator asked for one table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LoadRequest {
    /// The number of the request, higher than every earlier one of the
    /// table. A table takes a request once.
    pub number: u32,
    /// Stop the load that runs, when true; load the table again from its
    /// first key, when false.
    pub stop: bool,
}

/// The requests to load a captured table again or to stop its load, as
/// the control plane holds them. The driver asks at each transaction edge,
/// so an answer must be cheap: a value in memory or a small file.
pub trait LoadRequests: std::fmt::Debug + Send + Sync {
    /// The last request for `table`, if there was one.
    fn request(&self, table: &str) -> Option<LoadRequest>;
}

/// What a stream does when the source empties a captured table at once
/// (`TRUNCATE`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum OnTruncate {
    /// The sink keeps the rows it has. The table head says from where the
    /// table is no longer the source table ([`TableHead::truncated_at`]).
    #[default]
    Keep,
    /// The table is empty from that transaction on: the head takes
    /// [`TableHead::loaded_from_seq`] and [`TableHead::whole_at`], so a
    /// sink that keeps one row a key removes every row it had.
    Apply,
    /// The table is held.
    Hold,
}

/// What a stream does when a captured table changes its columns.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum OnSchemaChange {
    /// The sink's table takes new columns and wider types, and keeps a
    /// column the source dropped. Only a change that loses values, or one
    /// the sink cannot make, holds the table.
    #[default]
    AppendNewColumns,
    /// Any change holds the table.
    Fail,
}

/// What a stream does with a table it cannot go on with.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum OnTableError {
    /// The table is held and the other tables go on.
    #[default]
    HoldTable,
    /// The stream fails, with its position kept.
    FailStream,
}

/// Who a capture task attempt is and when it publishes.
#[derive(Debug, Clone)]
pub struct CaptureTask {
    /// The run this attempt belongs to. Any text.
    pub run_id: String,
    /// This attempt; its epoch fences older attempts out of the stream.
    pub attempt: Attempt,
    /// The captured tables, by the source's qualified names.
    pub tables: Vec<String>,
    /// Publish at the first transaction edge after this many staged rows.
    pub flush_rows: u64,
    /// Publish at the first transaction edge after this long.
    pub flush_every: Duration,
    /// The rows of one chunk of a table's initial load; zero for a stream
    /// that follows the log only.
    pub snapshot_rows: u64,
    /// Where requests to load a table again or to stop its load come
    /// from. Read only by a stream that loads tables.
    pub loads: Option<Arc<dyn LoadRequests>>,
    /// What a `TRUNCATE` at the source does.
    pub on_truncate: OnTruncate,
    /// What a change of a table's columns does.
    pub on_schema_change: OnSchemaChange,
    /// What happens to a table the stream cannot go on with.
    pub on_table_error: OnTableError,
}

/// What a capture task attempt did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CaptureReport {
    /// Times the stream head moved.
    pub publishes: u64,
    /// Change rows published.
    pub rows: u64,
    /// The stream head's position at the end.
    pub position: String,
    /// The tables held at the end, with the reason of each.
    pub held: BTreeMap<String, String>,
    /// The tables the source emptied and this attempt published past,
    /// with the position of the transaction that did it. The rows are
    /// kept or counted as gone by `on_truncate`; either way it is told
    /// here, once. A table held for it is in `held`.
    ///
    /// The task that runs the capture writes one warning line for each:
    /// the table, the position, and whether its rows were kept or count
    /// as removed, which the task's `on_truncate` says. This crate has
    /// no log of its own.
    pub truncated: BTreeMap<String, String>,
}

/// The transaction being read.
struct Open {
    position: String,
    commit_micros: Option<i64>,
    xid: Option<String>,
}

/// One captured table.
struct Table<S: Sink> {
    sink: S,
    stream: StreamRef,
    /// The changelog schema the sink's table has.
    schema: SchemaRef,
    /// The source columns of that schema: those the source had at any
    /// time, which are not always those it has now.
    target: SchemaRef,
    /// The table as the source has it now.
    shape: LogTable,
    /// Whether the shape is to be fitted again.
    refit: bool,
    schema_version: u32,
    head: TableHead,
    /// The cursor the sink holds now: the precondition of the next publish.
    stored: Option<Cursor>,
    writer: Option<S::Writer>,
    pending: u64,
    /// Whether the open transaction staged rows of this table.
    touched: bool,
    /// The initial load with the staged chunks counted in; the head's own
    /// is what the sink holds.
    snapshot: Snapshot,
    whole_at: Option<String>,
    load_request: u32,
    loaded_from_seq: Option<i64>,
    truncated_at: Option<String>,
    /// Whether the head changed in a way that is published even with no
    /// rows.
    dirty: bool,
    /// The position of a truncate read and not published yet.
    truncate: Option<String>,
}

/// What the driver waits for between two steps.
enum Wake {
    Stop,
    Event(LogEvent),
    /// A chunk of the named table, and the event that arrived while it
    /// was read.
    Chunk(String, LogChunk, Option<LogEvent>),
}

/// The state of one run.
struct Run<'a, Src: LogSource, T: TableSinks, H, L> {
    source: &'a Src,
    sinks: &'a T,
    heads: &'a H,
    task: &'a CaptureTask,
    liveness: &'a L,
    observer: &'a dyn StepObserver,
    stream: StreamHead,
    version: HeadVersion,
    tables: BTreeMap<String, Table<T::S>>,
    open: Option<Open>,
    /// The last whole transaction read, and its commit time.
    last: String,
    last_micros: Option<i64>,
    pending: u64,
    since: Instant,
    report: CaptureReport,
    /// The held tables: those of the stream head, and those held since.
    held: BTreeMap<String, Hold>,
    /// Whether a hold changed since the stream head was stored.
    dirty: bool,
}

/// Runs one capture task attempt until `stop` completes (SIGTERM or the
/// end of a segment). At a stop between transactions it publishes what it
/// staged; inside a transaction it abandons the staging, which the next
/// attempt reads again.
///
/// Each call is one attempt: a caller that starts again after an error
/// gives the next call a new attempt epoch, as the control plane does.
///
/// # Errors
///
/// [`Error::NotLive`] when a newer attempt owns the stream;
/// [`Error::LogGap`] when the source dropped log the stream needs;
/// [`Error::Conflict`] when another attempt moved a head first;
/// [`Error::Store`] when the source, a sink or the head store fails. After
/// any error the staging of the attempt is abandoned and nothing more is
/// published.
pub async fn run_capture<Src, T, H, L, F>(
    source: &Src,
    sinks: &T,
    heads: &H,
    task: &CaptureTask,
    liveness: &L,
    stop: F,
    observer: &dyn StepObserver,
) -> Result<CaptureReport, Error>
where
    Src: LogSource,
    T: TableSinks,
    H: StreamHeadStore,
    L: Liveness,
    F: Future<Output = ()> + Send,
{
    let epoch = task.attempt.epoch();
    let (stream, version) = if let Some((head, version)) = heads.read().await? {
        // The attempt takes the stream before it reads anything: from
        // here an older attempt can no longer move the stream head.
        let taken = head.advance(epoch, &head.position, source)?;
        if taken.epoch == head.epoch {
            (head, version)
        } else {
            let version = heads.replace(Some(&version), &taken).await?;
            (taken, version)
        }
    } else {
        let head = StreamHead::first(epoch, &source.start_position().await?);
        let version = heads.replace(None, &head).await?;
        (head, version)
    };
    let mut reader = source.open(&stream.position, &task.tables).await?;
    // An attempt that stopped between the stream head and the source left
    // the source untold; telling it again changes nothing.
    reader.consumed(&stream.position).await?;
    let mut run = Run {
        source,
        sinks,
        heads,
        task,
        liveness,
        observer,
        last: stream.position.clone(),
        last_micros: None,
        report: CaptureReport {
            publishes: 0,
            rows: 0,
            position: stream.position.clone(),
            held: BTreeMap::new(),
            truncated: BTreeMap::new(),
        },
        held: stream
            .held
            .iter()
            .filter(|(name, _)| task.tables.contains(name))
            .map(|(name, hold)| (name.clone(), hold.clone()))
            .collect(),
        dirty: false,
        stream,
        version,
        tables: BTreeMap::new(),
        open: None,
        pending: 0,
        since: Instant::now(),
    };
    let result = match run.shapes(&mut reader).await {
        Ok(()) => run.read(&mut reader, stop).await,
        Err(e) => Err(e),
    };
    if result.is_err() {
        run.abandon().await;
    }
    run.report.held = run
        .stream
        .held
        .iter()
        .map(|(name, hold)| (name.clone(), hold.reason.clone()))
        .collect();
    result.map(|()| run.report)
}

impl<Src, T, H, L> Run<'_, Src, T, H, L>
where
    Src: LogSource,
    T: TableSinks,
    H: StreamHeadStore,
    L: Liveness,
{
    async fn read<F>(&mut self, reader: &mut Src::Reader, stop: F) -> Result<(), Error>
    where
        F: Future<Output = ()> + Send,
    {
        let mut stop = pin!(stop);
        loop {
            self.requests();
            self.refit(reader).await?;
            let wake = {
                let source = self.source;
                let wanted = self.wanted();
                let next = pin!(reader.next());
                match wanted {
                    None => match select(stop.as_mut(), next).await {
                        Either::Left(((), _)) => Wake::Stop,
                        Either::Right((event, _)) => Wake::Event(event?),
                    },
                    Some((shape, after)) => {
                        let rows = self.task.snapshot_rows;
                        let chunk = pin!(source.chunk(&shape, after.as_deref(), rows));
                        match select(stop.as_mut(), select(next, chunk)).await {
                            Either::Left(((), _)) => Wake::Stop,
                            // The chunk was asked for before this event:
                            // its rows go first.
                            Either::Right((Either::Left((event, chunk)), _)) => {
                                let event = event?;
                                Wake::Chunk(shape.table.clone(), chunk.await?, Some(event))
                            }
                            Either::Right((Either::Right((chunk, _)), _)) => {
                                Wake::Chunk(shape.table.clone(), chunk?, None)
                            }
                        }
                    }
                }
            };
            let event = match wake {
                Wake::Stop => {
                    // Inside a transaction there is no edge to publish at.
                    if self.open.is_some() {
                        self.abandon().await;
                        return Ok(());
                    }
                    let to = self.last.clone();
                    return self.publish(reader, &to).await;
                }
                Wake::Event(event) => event,
                Wake::Chunk(table, chunk, event) => {
                    self.chunk(&table, chunk).await?;
                    if let Some(event) = event {
                        event
                    } else {
                        self.publish_if_due(reader).await?;
                        continue;
                    }
                }
            };
            match event {
                LogEvent::Table(shape) => self.table(reader, shape).await?,
                LogEvent::Begin {
                    position,
                    commit_micros,
                    xid,
                } => {
                    if self.open.is_some() {
                        return Err(Error::Invalid(
                            "the reader began a transaction inside another".to_owned(),
                        ));
                    }
                    self.open = Some(Open {
                        position,
                        commit_micros,
                        xid,
                    });
                }
                LogEvent::Rows { table, batch } => self.rows(&table, &batch).await?,
                LogEvent::Truncated { table } => self.truncated(&table).await?,
                LogEvent::Held { table, reason } => self.hold(&table, &reason).await?,
                LogEvent::Commit { position } => {
                    let open = self.open.take().filter(|o| o.position == position);
                    let Some(open) = open else {
                        return Err(Error::Invalid(format!(
                            "the reader committed {position}, which it did not begin"
                        )));
                    };
                    for table in self.tables.values_mut() {
                        table.touched = false;
                    }
                    self.last = open.position;
                    self.last_micros = open.commit_micros.or(self.last_micros);
                    self.publish_if_due(reader).await?;
                }
                LogEvent::Idle { position } => {
                    if self.open.is_some() {
                        return Err(Error::Invalid(
                            "the reader was idle inside a transaction".to_owned(),
                        ));
                    }
                    // An idle answer behind the last transaction adds
                    // nothing.
                    if self.source.compare(&position, &self.last)?.is_ge() {
                        self.last.clone_from(&position);
                        self.publish(reader, &position).await?;
                    }
                }
            }
        }
    }

    /// Publishes at this transaction edge when enough rows are staged or
    /// enough time passed.
    async fn publish_if_due(&mut self, reader: &mut Src::Reader) -> Result<(), Error> {
        let waited = self.since.elapsed();
        if waited >= self.sinks.min_publish_interval()
            && (self.pending >= self.task.flush_rows || waited >= self.task.flush_every)
        {
            let to = self.last.clone();
            self.publish(reader, &to).await?;
        }
        Ok(())
    }

    /// Asks the source for the shape of every table when the stream loads
    /// tables: the log names a table only at its first change.
    async fn shapes(&mut self, reader: &mut Src::Reader) -> Result<(), Error> {
        if self.task.snapshot_rows == 0 {
            return Ok(());
        }
        for name in &self.task.tables {
            match self.source.table(name).await {
                Ok(shape) => self.table(reader, shape).await?,
                // A table the source cannot describe, as one that is
                // gone, is held: the others are captured.
                Err(Error::Invalid(reason)) => self.hold(name, &reason).await?,
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }

    /// Takes the requests that are new, at a transaction edge: a table
    /// asked to load again starts from its first key, and a load asked to
    /// stop reads no more chunks. The request is stored with the table's
    /// next rows, and taken again by an attempt that starts before that.
    fn requests(&mut self) {
        let Some(loads) = &self.task.loads else {
            return;
        };
        if self.open.is_some() {
            return;
        }
        let loads_tables = self.task.snapshot_rows != 0;
        for (name, table) in &mut self.tables {
            let Some(request) = loads.request(name) else {
                continue;
            };
            if request.number <= table.load_request {
                continue;
            }
            let loadable = loads_tables && !table.shape.key.is_empty();
            let held = self
                .held
                .get(name)
                .is_some_and(|h| h.request >= table.load_request);
            if held && request.stop {
                continue;
            }
            if held {
                // The table comes back: from here its changes are staged
                // again. What it missed only a load can bring, so a table
                // that cannot be loaded says it is not whole.
                self.dirty = true;
                table.load_request = request.number;
                table.truncated_at = None;
                table.refit = true;
                if !loadable {
                    table.snapshot = Snapshot::Stopped;
                    table.dirty = table.stored.is_some();
                    continue;
                }
            } else if !loadable {
                continue;
            }
            table.load_request = request.number;
            if request.stop {
                if table.snapshot != Snapshot::Done {
                    table.snapshot = Snapshot::Stopped;
                }
            } else {
                table.snapshot = Snapshot::Pending;
                table.whole_at = None;
                table.truncated_at = None;
                table.loaded_from_seq = i64::try_from(table.pending)
                    .ok()
                    .and_then(|p| table.head.next_seq.checked_add(p));
            }
        }
    }

    /// The next chunk to read: the first table with a key whose initial
    /// load is not over, and the key to read after. None inside a
    /// transaction: a chunk is asked for at an edge only.
    fn wanted(&self) -> Option<(LogTable, Option<String>)> {
        if self.task.snapshot_rows == 0 || self.open.is_some() {
            return None;
        }
        self.tables.iter().find_map(|(name, table)| {
            if self.is_held(name) {
                return None;
            }
            let after = match &table.snapshot {
                Snapshot::Pending => None,
                Snapshot::Running { next_key, .. } => next_key.clone(),
                Snapshot::Done | Snapshot::Stopped => return None,
            };
            (!table.shape.key.is_empty()).then(|| (table.shape.clone(), after))
        })
    }

    /// Stages a chunk of a table's initial load at the last transaction
    /// edge, before any change read after it.
    async fn chunk(&mut self, name: &str, chunk: LogChunk) -> Result<(), Error> {
        let at = Open {
            position: self.last.clone(),
            commit_micros: None,
            xid: None,
        };
        let Some(table) = self.tables.get_mut(name) else {
            return Ok(());
        };
        let done = match &table.snapshot {
            Snapshot::Running { chunks_done, .. } => *chunks_done,
            Snapshot::Pending | Snapshot::Done | Snapshot::Stopped => 0,
        };
        table.snapshot = if let Some(key) = chunk.next {
            Snapshot::Running {
                chunks_done: done.saturating_add(1),
                next_key: Some(key),
            }
        } else {
            table.whole_at = Some(chunk.as_of);
            Snapshot::Done
        };
        if chunk.batch.num_rows() == 0 {
            // Nothing to publish the progress with: it is stored with the
            // table's next rows, and an attempt before that reads the
            // chunk again.
            return Ok(());
        }
        self.stage(name, &chunk.batch, &at).await
    }

    /// Takes the shape of a table: the first one of this attempt opens
    /// the table's sink, and a changed one is fitted to the table the
    /// sink holds ([`fit`]). A change the sink's table does not see (a
    /// dropped column, a narrower type) changes nothing there. One it
    /// does (a new column, a wider type, another key) is asked of the
    /// sink, after the rows of the shape before are published. A table
    /// that no longer fits, or that the sink cannot change, is held.
    async fn table(&mut self, reader: &mut Src::Reader, shape: LogTable) -> Result<(), Error> {
        let name = shape.table.clone();
        if !self.tables.contains_key(&name) {
            self.open_table(&shape).await?;
        }
        let Some(table) = self.tables.get_mut(&name) else {
            return Ok(());
        };
        if table.shape == shape && !table.refit {
            return Ok(());
        }
        table.refit = false;
        table.shape = shape;
        let strict = self.task.on_schema_change == OnSchemaChange::Fail;
        let key: Vec<&str> = table.shape.key.iter().map(String::as_str).collect();
        let fitted = fit(&table.target, &table.shape.schema, strict).and_then(|target| {
            changelog_schema(&target, &key)
                .map(|schema| (target, Arc::new(schema)))
                .map_err(|e| e.to_string())
        });
        let (target, schema) = match fitted {
            Ok(fitted) => fitted,
            Err(reason) => return self.hold(&name, &reason).await,
        };
        if schema == table.schema {
            return Ok(());
        }
        if self.open.is_some() && table.touched {
            // The rows the transaction staged are in the shape before,
            // and a transaction is published whole.
            let reason = "its shape changed inside a transaction that already changed its rows";
            return self.hold(&name, reason).await;
        }
        if self.is_held(&name) {
            return Ok(());
        }
        // Rows of the shape before are published before the new one. A
        // source may learn a shape only inside a transaction: the staged
        // rows are then of earlier transactions, the table publishes
        // alone and is ahead of the stream head.
        let to = self.last.clone();
        if self.open.is_some() {
            self.publish_table(&name, &to).await?;
        } else {
            self.publish(reader, &to).await?;
        }
        let Some(table) = self.tables.get_mut(&name) else {
            return Ok(());
        };
        if table.stored.is_some() {
            match table.sink.accepts(&schema).await {
                Ok(()) => {}
                Err(Error::SchemaMismatch(reason)) => return self.hold(&name, &reason).await,
                Err(e) => return Err(e),
            }
            table.schema_version = table.schema_version.saturating_add(1);
        }
        if let Some(shaped) = self.sinks.shaped(&table.sink, &schema).await? {
            table.sink = shaped;
        }
        table.target = Arc::new(target);
        table.schema = schema;
        Ok(())
    }

    /// Opens the sink of a table and reads its head: the table the sink
    /// holds is the one its head records, or, with no head, the table as
    /// the source has it.
    async fn open_table(&mut self, shape: &LogTable) -> Result<(), Error> {
        let (sink, stream) = self.sinks.open(shape).await?;
        let identity = StreamIdentity {
            stream: stream.clone(),
            mode: LoadMode::Append,
            cursor_column: None,
            capture: Capture::Log,
            unique_key: Vec::new(),
        };
        let (head, stored) = match sink.read_cursor().await? {
            Some(found) => {
                found.check_identity(&identity)?;
                let cursor = found.cursor.ok_or_else(|| {
                    Error::Invalid(format!("the sink of {} holds no log head", shape.table))
                })?;
                (TableHead::decode(&cursor)?, Some(cursor))
            }
            None => (TableHead::first(&self.stream.position), None),
        };
        let target = if head.columns.is_empty() {
            shape.schema.clone()
        } else {
            Arc::new(columns_schema(&head.columns)?)
        };
        // The key columns the sink's table has: a key over a new column
        // is a change, fitted with the shape.
        let key: Vec<&str> = shape
            .key
            .iter()
            .map(String::as_str)
            .filter(|k| target.field_with_name(k).is_ok())
            .collect();
        let schema = Arc::new(changelog_schema(&target, &key)?);
        let sink = match self.sinks.shaped(&sink, &schema).await? {
            Some(shaped) => shaped,
            None => sink,
        };
        self.tables.insert(
            shape.table.clone(),
            Table {
                sink,
                stream,
                schema,
                target,
                shape: shape.clone(),
                refit: !head.columns.is_empty(),
                stored,
                writer: None,
                pending: 0,
                touched: false,
                snapshot: head.snapshot.clone(),
                whole_at: head.whole_at.clone(),
                load_request: head.load_request,
                loaded_from_seq: head.loaded_from_seq,
                truncated_at: head.truncated_at.clone(),
                schema_version: head.schema_version,
                dirty: false,
                truncate: None,
                head,
            },
        );
        Ok(())
    }
    /// Stages rows of the open transaction, unless the table holds them.
    async fn rows(&mut self, name: &str, batch: &RecordBatch) -> Result<(), Error> {
        let Some(open) = &self.open else {
            return Err(Error::Invalid(format!(
                "the reader sent rows of {name} outside a transaction"
            )));
        };
        if self.is_held(name) {
            return Ok(());
        }
        let Some(table) = self.tables.get(name) else {
            return Err(Error::Invalid(format!(
                "the reader sent rows of {name} before its shape"
            )));
        };
        if table
            .head
            .covers(&open.position, &self.stream, self.source)?
        {
            return Ok(());
        }
        let open = Open {
            position: open.position.clone(),
            commit_micros: open.commit_micros,
            xid: open.xid.clone(),
        };
        self.stage(name, batch, &open).await?;
        if let Some(table) = self.tables.get_mut(name) {
            table.touched = true;
        }
        Ok(())
    }

    /// Fits again the tables a request brought back: a table held for its
    /// shape is held again unless the sink can take it now.
    async fn refit(&mut self, reader: &mut Src::Reader) -> Result<(), Error> {
        let again: Vec<LogTable> = self
            .tables
            .values()
            .filter(|t| t.refit)
            .map(|t| t.shape.clone())
            .collect();
        for shape in again {
            self.table(reader, shape).await?;
        }
        Ok(())
    }

    /// Whether the table is held: it has a hold that no later request of
    /// the table lifted.
    fn is_held(&self, name: &str) -> bool {
        self.held.get(name).is_some_and(|hold| {
            self.tables
                .get(name)
                .is_none_or(|t| t.load_request <= hold.request)
        })
    }

    /// Holds a table: what it staged and did not publish is dropped, and
    /// no row of it is staged until a request brings it back. The other
    /// tables go on, and the stream head moves past this one.
    async fn hold(&mut self, name: &str, reason: &str) -> Result<(), Error> {
        if !self.task.tables.iter().any(|t| t == name) || self.is_held(name) {
            return Ok(());
        }
        if self.task.on_table_error == OnTableError::FailStream {
            return Err(Error::Invalid(format!(
                "table {name} cannot go on: {reason}"
            )));
        }
        // Rows of whole transactions are published first. Rows of the
        // open transaction cannot be told from them once staged, so a
        // table the transaction already changed drops what it staged.
        let whole = self.tables.get(name).is_none_or(|t| !t.touched);
        if whole {
            let to = self.last.clone();
            self.publish_table(name, &to).await?;
        }
        // The table holds every change up to the last whole transaction,
        // or, when it dropped what it staged, up to what was published.
        let mut at = if whole {
            self.last.clone()
        } else {
            self.stream.position.clone()
        };
        let mut request = 0;
        if let Some(table) = self.tables.get_mut(name) {
            if let Some(writer) = table.writer.take() {
                writer.abort().await;
            }
            self.pending = self.pending.saturating_sub(table.pending);
            table.pending = 0;
            table.touched = false;
            table.snapshot = table.head.snapshot.clone();
            table.whole_at.clone_from(&table.head.whole_at);
            table.loaded_from_seq = table.head.loaded_from_seq;
            table.truncated_at.clone_from(&table.head.truncated_at);
            table.truncate = None;
            table.dirty = false;
            if self.source.compare(&table.head.position, &at)?.is_gt() {
                at.clone_from(&table.head.position);
            }
            request = table.load_request;
        }
        self.held.insert(
            name.to_owned(),
            Hold {
                at,
                reason: reason.to_owned(),
                request,
            },
        );
        self.dirty = true;
        Ok(())
    }

    /// The source emptied a table inside the open transaction.
    async fn truncated(&mut self, name: &str) -> Result<(), Error> {
        let Some(open) = &self.open else {
            return Err(Error::Invalid(format!(
                "the reader truncated {name} outside a transaction"
            )));
        };
        let position = open.position.clone();
        if self.is_held(name) {
            return Ok(());
        }
        let Some(table) = self.tables.get_mut(name) else {
            return Ok(());
        };
        if table.head.covers(&position, &self.stream, self.source)? {
            return Ok(());
        }
        if table.stored.is_none() && table.writer.is_none() {
            // The sink holds no row of the table: nothing to keep or to
            // remove.
            return Ok(());
        }
        match self.task.on_truncate {
            OnTruncate::Keep => {
                table.truncated_at = Some(position.clone());
                table.truncate = Some(position);
                table.dirty = true;
            }
            OnTruncate::Apply => {
                // The table is empty here and the log gives everything
                // after: no chunk is left to read.
                table.loaded_from_seq = i64::try_from(table.pending)
                    .ok()
                    .and_then(|p| table.head.next_seq.checked_add(p));
                table.whole_at = Some(position.clone());
                table.truncated_at = None;
                table.snapshot = Snapshot::Done;
                table.truncate = Some(position);
                table.dirty = true;
            }
            OnTruncate::Hold => self.hold(name, "truncated at the source").await?,
        }
        Ok(())
    }

    /// Stages `batch` into the table's sink with the change columns of
    /// `open`, at the table's next sequence numbers.
    async fn stage(&mut self, name: &str, batch: &RecordBatch, open: &Open) -> Result<(), Error> {
        let Some(table) = self.tables.get_mut(name) else {
            return Ok(());
        };
        let first = i64::try_from(table.pending)
            .ok()
            .and_then(|p| table.head.next_seq.checked_add(p))
            .ok_or_else(|| Error::Invalid("the change sequence overflows".to_owned()))?;
        let out = with_change_columns(batch, &table.schema, first, open)?;
        if table.writer.is_none() {
            let generation = generation(self.task, &table.head);
            let writer = table
                .sink
                .open(
                    &table.stream,
                    &generation,
                    &self.task.attempt,
                    table.schema.clone(),
                )
                .await?;
            table.writer = Some(writer);
        }
        if let Some(writer) = table.writer.as_mut() {
            writer.write(&out).await?;
        }
        let rows = out.num_rows() as u64;
        table.pending += rows;
        self.pending += rows;
        Ok(())
    }

    /// Publishes every table with staged rows, stores the stream head at
    /// `to`, then tells the source.
    async fn publish(&mut self, reader: &mut Src::Reader, to: &str) -> Result<(), Error> {
        let dirty = self.dirty || self.tables.values().any(|t| t.dirty);
        if self.pending == 0 && !dirty && self.source.compare(to, &self.stream.position)?.is_le() {
            return Ok(());
        }
        let names: Vec<String> = self.tables.keys().cloned().collect();
        for name in &names {
            self.publish_table(name, to).await?;
        }
        let attempt: &Attempt = &self.task.attempt;
        let mut next = self.stream.advance(attempt.epoch(), to, self.source)?;
        next.complete_to_micros = self.last_micros.or(next.complete_to_micros);
        next.tables.extend(self.tables.keys().cloned());
        self.held.retain(|name, hold| {
            self.tables
                .get(name)
                .is_none_or(|t| t.head.load_request <= hold.request)
        });
        next.held.clone_from(&self.held);
        if !self.liveness.confirm().await? {
            return Err(Error::NotLive);
        }
        self.version = self.heads.replace(Some(&self.version), &next).await?;
        self.observer.reached(Step::StreamHeadStored);
        self.stream = next;
        self.dirty = false;
        // Only now: the source may drop its log up to here.
        reader.consumed(to).await?;
        self.observer.reached(Step::SourceAcknowledged);
        self.pending = 0;
        self.since = Instant::now();
        self.report.publishes += 1;
        to.clone_into(&mut self.report.position);
        Ok(())
    }

    /// Publishes the staged rows of one table with its head at `to`, in
    /// one atomic step. Without staged rows it does nothing.
    async fn publish_table(&mut self, name: &str, to: &str) -> Result<(), Error> {
        let Some(table) = self.tables.get_mut(name) else {
            return Ok(());
        };
        let markers = match table.writer.take() {
            Some(writer) => vec![writer.prepare().await?],
            None if table.dirty => Vec::new(),
            None => return Ok(()),
        };
        let mut next = table.head.advance(to, table.pending, self.source)?;
        next.snapshot = table.snapshot.clone();
        next.whole_at.clone_from(&table.whole_at);
        next.load_request = table.load_request;
        next.loaded_from_seq = table.loaded_from_seq;
        next.truncated_at.clone_from(&table.truncated_at);
        next.schema_version = table.schema_version;
        next.columns = head_columns(&table.target);
        let cursor = next.encode()?;
        let plan = CommitPlan {
            stream: table.stream.clone(),
            generation: generation(self.task, &table.head),
            mode: LoadMode::Append,
            expected: Expected::Cursor(table.stored.clone()),
            cursor_to: Some(cursor.clone()),
            cursor_column: None,
            capture: Capture::Log,
            unique_key: Vec::new(),
        };
        run_commit_task(&table.sink, plan, &markers, self.liveness, self.observer).await?;
        table.dirty = false;
        if let Some(at) = table.truncate.take() {
            self.report.truncated.insert(name.to_owned(), at);
        }
        self.report.rows += table.pending;
        self.pending = self.pending.saturating_sub(table.pending);
        table.head = next;
        table.stored = Some(cursor);
        table.pending = 0;
        Ok(())
    }

    /// Drops everything staged and not published.
    async fn abandon(&mut self) {
        for table in self.tables.values_mut() {
            if let Some(writer) = table.writer.take() {
                writer.abort().await;
            }
            table.pending = 0;
            table.touched = false;
            table.snapshot = table.head.snapshot.clone();
            table.whole_at.clone_from(&table.head.whole_at);
            table.load_request = table.head.load_request;
            table.loaded_from_seq = table.head.loaded_from_seq;
            table.truncated_at.clone_from(&table.head.truncated_at);
            table.truncate = None;
            table.dirty = false;
        }
        self.held.clone_from(&self.stream.held);
        self.dirty = false;
        self.pending = 0;
    }
}

/// The generation of a table's next publish. Every publish with rows moves
/// the table's sequence, so no two publishes of a table share one, even
/// when a table publishes twice before the stream head moves.
fn generation(task: &CaptureTask, head: &TableHead) -> Generation {
    Generation {
        run_id: format!("{}@{}#{}", task.run_id, head.position, head.next_seq),
        plan_try: task.attempt.try_number(),
        plan_epoch: task.attempt.epoch(),
    }
}

/// The changelog batch of `batch`: its source columns, operation and
/// unchanged list, plus the sequence from `first` and the transaction's
/// position, id and commit time.
fn with_change_columns(
    batch: &RecordBatch,
    schema: &SchemaRef,
    first: i64,
    open: &Open,
) -> Result<RecordBatch, Error> {
    let rows = batch.num_rows();
    let last = i64::try_from(rows)
        .ok()
        .and_then(|r| first.checked_add(r))
        .ok_or_else(|| Error::Invalid("the change sequence overflows".to_owned()))?;
    let mut columns: Vec<ArrayRef> = Vec::with_capacity(schema.fields().len());
    for field in schema.fields() {
        let column: ArrayRef = match field.name().as_str() {
            SEQ => Arc::new(Int64Array::from_iter_values(first..last)),
            POSITION => Arc::new(StringArray::from(vec![open.position.as_str(); rows])),
            XID => Arc::new(StringArray::from(vec![open.xid.as_deref(); rows])),
            COMMIT_TS => Arc::new(
                TimestampMicrosecondArray::from(vec![open.commit_micros; rows])
                    .with_timezone("UTC"),
            ),
            // A column the source no longer has is null from then on,
            // and a narrower type is cast to the one the table has. A
            // cast to the same type gives the column back.
            _ => match batch.column_by_name(field.name()) {
                None if field.is_nullable() => new_null_array(field.data_type(), rows),
                None => {
                    return Err(Error::SchemaMismatch(format!(
                        "the reader's rows lack column {}",
                        field.name()
                    )));
                }
                Some(column) => cast(column, field.data_type())
                    .map_err(|e| Error::SchemaMismatch(e.to_string()))?,
            },
        };
        columns.push(column);
    }
    RecordBatch::try_new(schema.clone(), columns).map_err(|e| Error::SchemaMismatch(e.to_string()))
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    reason = "a test fails on the first unexpected result"
)]
mod tests {
    use arrow_schema::{DataType, Field, Schema};

    use super::*;

    #[test]
    fn rows_that_lack_a_required_column_are_refused_by_its_name() {
        let rows = Schema::new(vec![Field::new("other", DataType::Int64, true)]);
        let batch = RecordBatch::try_new(
            Arc::new(rows),
            vec![Arc::new(Int64Array::from(vec![1_i64]))],
        )
        .unwrap();
        let table: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("other", DataType::Int64, true),
        ]));
        let open = Open {
            position: "10".to_owned(),
            commit_micros: None,
            xid: None,
        };
        let got = with_change_columns(&batch, &table, 0, &open);
        assert!(
            matches!(&got, Err(Error::SchemaMismatch(m)) if m == "the reader's rows lack column id"),
            "{got:?}"
        );
    }
}
