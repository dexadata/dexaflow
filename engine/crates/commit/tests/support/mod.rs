//! A scripted log source and a lake of Parquet sinks, shared by the
//! capture tests.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::unused_async_trait_impl,
    clippy::type_complexity,
    clippy::similar_names,
    clippy::missing_panics_doc,
    clippy::missing_errors_doc,
    dead_code,
    unreachable_pub,
    missing_docs,
    reason = "test support"
)]

use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow_array::{Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use dexaflow_engine_commit::{
    AssumeLive, CaptureTask, OnSchemaChange, OnTableError, OnTruncate, TableSinks, run_capture,
};
use dexaflow_engine_core::{
    Attempt, Error, LogChunk, LogEvent, LogReader, LogSource, LogTable, NoObserver, OP,
    PositionOrder, Sink, StepObserver, StreamHeadStore, StreamRef, TableHead, UNCHANGED,
};
use dexaflow_sink_parquet::{ObjectStreamHead, ParquetSink, WriterOptions};
use futures::channel::oneshot;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

/// A scripted source: transactions at decimal positions.
#[derive(Clone)]
pub struct Script {
    /// (position, [(table, ids)]).
    pub transactions: Vec<(u64, Vec<(&'static str, Vec<i64>)>)>,
    /// Fail the read after this many events of an open, once.
    pub fail_after: Arc<Mutex<Option<usize>>>,
    pub acknowledged: Arc<Mutex<Vec<String>>>,
    pub done: Arc<Mutex<Option<oneshot::Sender<()>>>>,
    /// When set, the events of every open, as they are.
    pub raw: Option<Vec<LogEvent>>,
    /// The ids each table holds, for its initial load.
    pub stored: Arc<Mutex<BTreeMap<String, Vec<i64>>>>,
    /// Tables without a key.
    pub keyless: Vec<&'static str>,
    /// Every chunk asked for: (table, after).
    pub chunks: Arc<Mutex<Vec<(String, Option<String>)>>>,
    /// The position every chunk says it was read before.
    pub as_of: u64,
}

pub fn n(s: &str) -> Result<u64, Error> {
    s.parse()
        .map_err(|_| Error::Invalid(format!("position {s}")))
}

impl PositionOrder for Script {
    fn compare(&self, a: &str, b: &str) -> Result<Ordering, Error> {
        Ok(n(a)?.cmp(&n(b)?))
    }
}

pub fn source_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("v", DataType::Utf8, true),
    ]))
}

pub fn rows(ids: &[i64]) -> RecordBatch {
    rows_of(ids, "insert")
}

pub fn rows_of(ids: &[i64], op: &str) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("v", DataType::Utf8, true),
        Field::new(OP, DataType::Utf8, false),
        Field::new(UNCHANGED, DataType::Utf8, true),
    ]));
    let len = ids.len();
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(ids.to_vec())),
            Arc::new(StringArray::from(vec![Some("x"); len])),
            Arc::new(StringArray::from(vec![op; len])),
            Arc::new(StringArray::from(vec![None::<&str>; len])),
        ],
    )
    .unwrap()
}

pub struct Reader {
    events: std::vec::IntoIter<LogEvent>,
    sent: usize,
    script: Script,
    end: String,
}

impl LogReader for Reader {
    async fn next(&mut self) -> Result<LogEvent, Error> {
        let fail = *self.script.fail_after.lock().unwrap();
        if fail == Some(self.sent) {
            *self.script.fail_after.lock().unwrap() = None;
            return Err(Error::store("connection reset"));
        }
        self.sent += 1;
        if let Some(e) = self.events.next() {
            return Ok(e);
        }
        // The log is read: the test stops the run after one idle answer.
        let done = self.script.done.lock().unwrap().take();
        if let Some(done) = done {
            let _ = done.send(());
            if self.script.raw.is_some() {
                // A raw script may end inside a transaction.
                return std::future::pending().await;
            }
            return Ok(LogEvent::Idle {
                position: self.end.clone(),
            });
        }
        std::future::pending().await
    }

    async fn consumed(&mut self, position: &str) -> Result<(), Error> {
        self.script
            .acknowledged
            .lock()
            .unwrap()
            .push(position.to_owned());
        Ok(())
    }
}

impl Script {
    fn shape(&self, table: &str) -> LogTable {
        LogTable {
            table: table.to_owned(),
            schema: source_schema(),
            key: if self.keyless.contains(&table) {
                Vec::new()
            } else {
                vec!["id".to_owned()]
            },
        }
    }
}

impl LogSource for Script {
    type Reader = Reader;

    async fn table(&self, table: &str) -> Result<LogTable, Error> {
        Ok(self.shape(table))
    }

    async fn chunk(
        &self,
        table: &LogTable,
        after: Option<&str>,
        rows: u64,
    ) -> Result<LogChunk, Error> {
        self.chunks
            .lock()
            .unwrap()
            .push((table.table.clone(), after.map(str::to_owned)));
        let after = after.map(|a| a.parse::<i64>().unwrap());
        let stored = self.stored.lock().unwrap();
        let mut left = stored
            .get(&table.table)
            .into_iter()
            .flatten()
            .copied()
            .filter(|id| after.is_none_or(|a| *id > a));
        let ids: Vec<i64> = left.by_ref().take(usize::try_from(rows).unwrap()).collect();
        let more = left.next().is_some();
        Ok(LogChunk {
            batch: rows_of(&ids, "read"),
            next: ids.last().filter(|_| more).map(ToString::to_string),
            as_of: self.as_of.to_string(),
        })
    }

    async fn start_position(&self) -> Result<String, Error> {
        Ok("0".to_owned())
    }

    async fn open(&self, from: &str, tables: &[String]) -> Result<Reader, Error> {
        let from = n(from)?;
        if let Some(raw) = &self.raw {
            return Ok(Reader {
                events: after(raw, from).into_iter(),
                sent: 0,
                script: self.clone(),
                end: from.to_string(),
            });
        }
        let mut events = Vec::new();
        for t in tables {
            events.push(LogEvent::Table(self.shape(t)));
        }
        let mut end = from;
        for (position, changes) in &self.transactions {
            if *position <= from {
                continue;
            }
            end = *position;
            events.push(LogEvent::Begin {
                position: position.to_string(),
                commit_micros: i64::try_from(*position).ok().map(|p| p * 1_000_000),
                xid: Some(format!("x{position}")),
            });
            for (table, ids) in changes {
                events.push(LogEvent::Rows {
                    table: (*table).to_owned(),
                    batch: rows(ids),
                });
            }
            events.push(LogEvent::Commit {
                position: position.to_string(),
            });
        }
        Ok(Reader {
            events: events.into_iter(),
            sent: 0,
            script: self.clone(),
            end: end.to_string(),
        })
    }
}

/// The events of a raw script a reader opened at `from` sends: every
/// shape, the transactions that committed after it, and what came between
/// transactions from the last one at or before it.
fn after(raw: &[LogEvent], from: u64) -> Vec<LogEvent> {
    let mut out = Vec::new();
    let mut last = 0;
    // Inside a transaction: whether it is one the reader sends.
    let mut inside: Option<bool> = None;
    for event in raw {
        match event {
            LogEvent::Table(_) => out.push(event.clone()),
            LogEvent::Begin { position, .. } => {
                let sent = n(position).unwrap() > from;
                inside = Some(sent);
                if sent {
                    out.push(event.clone());
                }
            }
            LogEvent::Commit { position } => {
                last = n(position).unwrap();
                if inside == Some(true) {
                    out.push(event.clone());
                }
                inside = None;
            }
            _ => {
                if inside.unwrap_or(last >= from) {
                    out.push(event.clone());
                }
            }
        }
    }
    out
}

/// One Parquet sink per table under one root.
pub struct Lake(
    pub Arc<dyn ObjectStore>,
    pub Arc<dyn StepObserver>,
    /// The least time between two publishes with rows.
    pub Duration,
);

impl Lake {
    pub fn sink(&self, table: &str) -> ParquetSink {
        ParquetSink::new(
            Arc::clone(&self.0),
            Path::from(format!("lake/{table}")),
            &format!("mem://lake/{table}"),
            WriterOptions::default(),
        )
        .with_observer(Arc::clone(&self.1))
    }

    pub fn head(&self) -> ObjectStreamHead {
        ObjectStreamHead::new(Arc::clone(&self.0), &Path::from("lake"))
    }

    pub async fn rows(&self, table: &str) -> u64 {
        let files = self.sink(table).visible_files().await.unwrap();
        files.iter().map(|f| f.rows).sum()
    }

    /// The change rows a reader of the table sees, in `_seq` order:
    /// (`_seq`, id, `_op`, `_position`, `_xid`).
    pub async fn changes(&self, table: &str) -> Vec<(i64, i64, String, String, Option<String>)> {
        let sink = self.sink(table);
        let mut out = Vec::new();
        for f in sink.visible_files().await.unwrap() {
            let location = sink.location(&f.path).unwrap();
            let bytes = self.0.get(&location).await.unwrap().bytes().await.unwrap();
            let reader = ParquetRecordBatchReaderBuilder::try_new(bytes).unwrap();
            for b in reader.build().unwrap() {
                let b = b.unwrap();
                let long = |name: &str| {
                    let col = b.column_by_name(name).unwrap();
                    col.as_any().downcast_ref::<Int64Array>().unwrap().clone()
                };
                let text = |name: &str| {
                    let col = b.column_by_name(name).unwrap();
                    col.as_any().downcast_ref::<StringArray>().unwrap().clone()
                };
                let (seq, id) = (long("_seq"), long("id"));
                let (op, position, xid) = (text("_op"), text("_position"), text("_xid"));
                for i in 0..b.num_rows() {
                    out.push((
                        seq.value(i),
                        id.value(i),
                        op.value(i).to_owned(),
                        position.value(i).to_owned(),
                        xid.iter().nth(i).unwrap().map(str::to_owned),
                    ));
                }
            }
        }
        out.sort();
        out
    }

    /// The values of a text column of the table's change rows, in `_seq`
    /// order; a file without the column gives nulls.
    pub async fn texts(&self, table: &str, column: &str) -> Vec<Option<String>> {
        let sink = self.sink(table);
        let mut out = Vec::new();
        for f in sink.visible_files().await.unwrap() {
            let location = sink.location(&f.path).unwrap();
            let bytes = self.0.get(&location).await.unwrap().bytes().await.unwrap();
            let reader = ParquetRecordBatchReaderBuilder::try_new(bytes).unwrap();
            for b in reader.build().unwrap() {
                let b = b.unwrap();
                let seq = b.column_by_name("_seq").unwrap();
                let seq = seq.as_any().downcast_ref::<Int64Array>().unwrap();
                let text = b
                    .column_by_name(column)
                    .map(|c| c.as_any().downcast_ref::<StringArray>().unwrap().clone());
                for i in 0..b.num_rows() {
                    let value = text
                        .as_ref()
                        .and_then(|t| t.iter().nth(i).unwrap().map(str::to_owned));
                    out.push((seq.value(i), value));
                }
            }
        }
        out.sort();
        out.into_iter().map(|(_, v)| v).collect()
    }

    /// The commit time of the table's change rows, in `_seq` order.
    pub async fn commit_times(&self, table: &str) -> Vec<Option<i64>> {
        let sink = self.sink(table);
        let mut out = Vec::new();
        for f in sink.visible_files().await.unwrap() {
            let location = sink.location(&f.path).unwrap();
            let bytes = self.0.get(&location).await.unwrap().bytes().await.unwrap();
            let reader = ParquetRecordBatchReaderBuilder::try_new(bytes).unwrap();
            for b in reader.build().unwrap() {
                let b = b.unwrap();
                let seq = b.column_by_name("_seq").unwrap();
                let seq = seq.as_any().downcast_ref::<Int64Array>().unwrap();
                let at = b.column_by_name("_commit_ts").unwrap();
                let at = at
                    .as_any()
                    .downcast_ref::<TimestampMicrosecondArray>()
                    .unwrap();
                for i in 0..b.num_rows() {
                    out.push((seq.value(i), at.iter().nth(i).unwrap()));
                }
            }
        }
        out.sort();
        out.into_iter().map(|(_, v)| v).collect()
    }

    pub async fn table_head(&self, table: &str) -> TableHead {
        let head = self.sink(table).read_cursor().await.unwrap().unwrap();
        TableHead::decode(&head.cursor.unwrap()).unwrap()
    }
}

impl TableSinks for Lake {
    type S = ParquetSink;

    fn min_publish_interval(&self) -> Duration {
        self.2
    }

    async fn shaped(
        &self,
        sink: &ParquetSink,
        schema: &Schema,
    ) -> Result<Option<ParquetSink>, Error> {
        let table = sink.table_schema(schema).await?;
        Ok(Some(sink.clone().with_table_schema(Some(&table))?))
    }

    async fn open(&self, table: &LogTable) -> Result<(ParquetSink, StreamRef), Error> {
        Ok((
            self.sink(&table.table),
            StreamRef::new("t", "dag", &table.table)?,
        ))
    }
}

pub fn script(transactions: Vec<(u64, Vec<(&'static str, Vec<i64>)>)>) -> Script {
    Script {
        transactions,
        fail_after: Arc::new(Mutex::new(None)),
        acknowledged: Arc::new(Mutex::new(Vec::new())),
        done: Arc::new(Mutex::new(None)),
        raw: None,
        stored: Arc::new(Mutex::new(BTreeMap::new())),
        keyless: Vec::new(),
        chunks: Arc::new(Mutex::new(Vec::new())),
        as_of: 0,
    }
}

pub fn task(epoch: u64, flush_rows: u64) -> CaptureTask {
    CaptureTask {
        run_id: "run".to_owned(),
        attempt: Attempt::new("capture", 1, epoch).unwrap(),
        tables: vec!["a".to_owned(), "b".to_owned()],
        flush_rows,
        flush_every: Duration::from_secs(3600),
        snapshot_rows: 0,
        loads: None,
        on_truncate: OnTruncate::Keep,
        on_schema_change: OnSchemaChange::AppendNewColumns,
        on_table_error: OnTableError::HoldTable,
    }
}

/// Runs until the script is read and the driver drained.
pub async fn run<H: StreamHeadStore>(
    script: &Script,
    lake: &Lake,
    heads: &H,
    task: &CaptureTask,
) -> Result<String, Error> {
    let (tx, rx) = oneshot::channel();
    *script.done.lock().unwrap() = Some(tx);
    let stop = async move {
        let _ = rx.await;
    };
    run_capture(
        script,
        lake,
        heads,
        task,
        &AssumeLive,
        stop,
        lake.1.as_ref(),
    )
    .await
    .map(|r| r.position)
}

pub fn three() -> Script {
    script(vec![
        (10, vec![("a", vec![1, 2]), ("b", vec![1])]),
        (20, vec![("a", vec![3])]),
        (30, vec![("b", vec![2, 3, 4])]),
    ])
}

pub fn lake() -> Lake {
    Lake(
        Arc::new(InMemory::new()),
        Arc::new(NoObserver),
        Duration::ZERO,
    )
}
