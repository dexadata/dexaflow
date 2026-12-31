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
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow_array::{Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use dexaflow_engine_commit::{AssumeLive, CaptureTask, TableSinks, run_capture};
use dexaflow_engine_core::{
    Attempt, Error, LogEvent, LogReader, LogSource, LogTable, NoObserver, OP, PositionOrder, Sink,
    StepObserver, StreamHeadStore, StreamRef, TableHead, UNCHANGED,
};
use dexaflow_sink_parquet::{ObjectStreamHead, ParquetSink, WriterOptions};
use futures::channel::oneshot;
use object_store::ObjectStore;
use object_store::memory::InMemory;
use object_store::path::Path;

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
            Arc::new(StringArray::from(vec!["insert"; len])),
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

impl LogSource for Script {
    type Reader = Reader;

    async fn start_position(&self) -> Result<String, Error> {
        Ok("0".to_owned())
    }

    async fn open(&self, from: &str, tables: &[String]) -> Result<Reader, Error> {
        let from = n(from)?;
        if let Some(raw) = &self.raw {
            return Ok(Reader {
                events: raw.clone().into_iter(),
                sent: 0,
                script: self.clone(),
                end: from.to_string(),
            });
        }
        let mut events = Vec::new();
        for t in tables {
            events.push(LogEvent::Table(LogTable {
                table: t.clone(),
                schema: source_schema(),
                key: vec!["id".to_owned()],
            }));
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
    }
}

pub fn task(epoch: u64, flush_rows: u64) -> CaptureTask {
    CaptureTask {
        run_id: "run".to_owned(),
        attempt: Attempt::new("capture", 1, epoch).unwrap(),
        tables: vec!["a".to_owned(), "b".to_owned()],
        flush_rows,
        flush_every: Duration::from_secs(3600),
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
