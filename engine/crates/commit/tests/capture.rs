//! The capture driver against a scripted log, the Parquet sink and the
//! object storage stream head: every change is published once, whatever
//! step a run stops at.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::unused_async_trait_impl,
    clippy::type_complexity,
    clippy::similar_names,
    reason = "a test fails on the first unexpected result"
)]

use std::cmp::Ordering;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow_array::{Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use dexaflow_engine_commit::{AssumeLive, CaptureTask, TableSinks, run_capture};
use dexaflow_engine_core::{
    Attempt, Error, HeadVersion, LogEvent, LogReader, LogSource, LogTable, NoObserver, OP,
    PositionOrder, Sink, StreamHead, StreamHeadStore, StreamRef, TableHead, UNCHANGED,
};
use dexaflow_sink_parquet::{ObjectStreamHead, ParquetSink, WriterOptions};
use futures::channel::oneshot;
use object_store::ObjectStore;
use object_store::memory::InMemory;
use object_store::path::Path;

/// A scripted source: transactions at decimal positions.
#[derive(Clone)]
struct Script {
    /// (position, [(table, ids)]).
    transactions: Vec<(u64, Vec<(&'static str, Vec<i64>)>)>,
    /// Fail the read after this many events of an open, once.
    fail_after: Arc<Mutex<Option<usize>>>,
    acknowledged: Arc<Mutex<Vec<String>>>,
    done: Arc<Mutex<Option<oneshot::Sender<()>>>>,
}

fn n(s: &str) -> Result<u64, Error> {
    s.parse()
        .map_err(|_| Error::Invalid(format!("position {s}")))
}

impl PositionOrder for Script {
    fn compare(&self, a: &str, b: &str) -> Result<Ordering, Error> {
        Ok(n(a)?.cmp(&n(b)?))
    }
}

fn source_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("v", DataType::Utf8, true),
    ]))
}

fn rows(ids: &[i64]) -> RecordBatch {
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

struct Reader {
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
        if let Some(done) = self.script.done.lock().unwrap().take() {
            let _ = done.send(());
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
struct Lake(Arc<dyn ObjectStore>);

impl Lake {
    fn sink(&self, table: &str) -> ParquetSink {
        ParquetSink::new(
            Arc::clone(&self.0),
            Path::from(format!("lake/{table}")),
            &format!("mem://lake/{table}"),
            WriterOptions::default(),
        )
    }

    fn head(&self) -> ObjectStreamHead {
        ObjectStreamHead::new(Arc::clone(&self.0), &Path::from("lake"))
    }

    async fn rows(&self, table: &str) -> u64 {
        let files = self.sink(table).visible_files().await.unwrap();
        files.iter().map(|f| f.rows).sum()
    }

    async fn table_head(&self, table: &str) -> TableHead {
        let head = self.sink(table).read_cursor().await.unwrap().unwrap();
        TableHead::decode(&head.cursor.unwrap()).unwrap()
    }
}

impl TableSinks for Lake {
    type S = ParquetSink;

    async fn open(&self, table: &LogTable) -> Result<(ParquetSink, StreamRef), Error> {
        Ok((
            self.sink(&table.table),
            StreamRef::new("t", "dag", &table.table)?,
        ))
    }
}

/// A stream head store that fails its next write once, as a run that
/// stops between the table publishes and the stream head.
struct FailOnce {
    inner: ObjectStreamHead,
    armed: Mutex<bool>,
}

impl StreamHeadStore for FailOnce {
    async fn read(&self) -> Result<Option<(StreamHead, HeadVersion)>, Error> {
        self.inner.read().await
    }

    async fn replace(
        &self,
        found: Option<&HeadVersion>,
        next: &StreamHead,
    ) -> Result<HeadVersion, Error> {
        if found.is_some() && std::mem::take(&mut *self.armed.lock().unwrap()) {
            return Err(Error::store("stopped before the stream head"));
        }
        self.inner.replace(found, next).await
    }
}

fn script(transactions: Vec<(u64, Vec<(&'static str, Vec<i64>)>)>) -> Script {
    Script {
        transactions,
        fail_after: Arc::new(Mutex::new(None)),
        acknowledged: Arc::new(Mutex::new(Vec::new())),
        done: Arc::new(Mutex::new(None)),
    }
}

fn task(epoch: u64, flush_rows: u64) -> CaptureTask {
    CaptureTask {
        run_id: "run".to_owned(),
        attempt: Attempt::new("capture", 1, epoch).unwrap(),
        tables: vec!["a".to_owned(), "b".to_owned()],
        flush_rows,
        flush_every: Duration::from_secs(3600),
    }
}

/// Runs until the script is read and the driver drained.
async fn run<H: StreamHeadStore>(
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
    run_capture(script, lake, heads, task, &AssumeLive, stop, &NoObserver)
        .await
        .map(|r| r.position)
}

fn three() -> Script {
    script(vec![
        (10, vec![("a", vec![1, 2]), ("b", vec![1])]),
        (20, vec![("a", vec![3])]),
        (30, vec![("b", vec![2, 3, 4])]),
    ])
}

fn lake() -> Lake {
    Lake(Arc::new(InMemory::new()))
}

#[tokio::test]
async fn every_change_is_published_once_and_the_heads_agree() {
    let (s, lake) = (three(), lake());
    let position = run(&s, &lake, &lake.head(), &task(1, 1)).await.unwrap();
    assert_eq!(position, "30");
    assert_eq!((lake.rows("a").await, lake.rows("b").await), (3, 4));
    let (stream, _) = lake.head().read().await.unwrap().unwrap();
    assert_eq!((stream.position.as_str(), stream.epoch), ("30", 1));
    assert_eq!(stream.complete_to_micros, Some(30_000_000));
    assert_eq!(
        stream.tables.iter().map(String::as_str).collect::<Vec<_>>(),
        ["a", "b"]
    );
    // The sequence of a table counts its rows, with no gap.
    assert_eq!(lake.table_head("a").await.next_seq, 3);
    assert_eq!(lake.table_head("b").await.next_seq, 4);
    // The source hears of a position only after the stream head holds it.
    assert_eq!(s.acknowledged.lock().unwrap().last().unwrap(), "30");
}

#[tokio::test]
async fn a_second_run_adds_only_what_is_new() {
    let (mut s, lake) = (three(), lake());
    run(&s, &lake, &lake.head(), &task(1, 1000)).await.unwrap();
    s.transactions.push((40, vec![("a", vec![9])]));
    run(&s, &lake, &lake.head(), &task(2, 1000)).await.unwrap();
    assert_eq!((lake.rows("a").await, lake.rows("b").await), (4, 4));
    let (stream, _) = lake.head().read().await.unwrap().unwrap();
    assert_eq!((stream.position.as_str(), stream.epoch), ("40", 2));
}

/// The run stops after the tables published and before the stream head:
/// the next run reads the same transactions again and the tables skip them.
#[tokio::test]
async fn a_stop_between_the_tables_and_the_stream_head_repeats_nothing() {
    let (s, lake) = (three(), lake());
    let failing = FailOnce {
        inner: lake.head(),
        armed: Mutex::new(true),
    };
    let first = run(&s, &lake, &failing, &task(1, 1000)).await;
    assert!(matches!(first, Err(Error::Store(_))), "{first:?}");
    // The tables are ahead of the stream head, and nothing was acknowledged.
    assert_eq!((lake.rows("a").await, lake.rows("b").await), (3, 4));
    assert_eq!(lake.head().read().await.unwrap().unwrap().0.position, "0");
    assert!(s.acknowledged.lock().unwrap().is_empty());

    run(&s, &lake, &lake.head(), &task(2, 1000)).await.unwrap();
    assert_eq!((lake.rows("a").await, lake.rows("b").await), (3, 4));
    assert_eq!(lake.head().read().await.unwrap().unwrap().0.position, "30");
    assert_eq!(lake.table_head("a").await.next_seq, 3);
}

/// A read that fails in the middle of a transaction publishes nothing of
/// it; the next run starts from the heads.
#[tokio::test]
async fn a_failed_read_is_never_the_end_of_the_data() {
    let (s, lake) = (three(), lake());
    // Events: 2 tables, begin, rows a, rows b, commit, begin, rows a: fail.
    *s.fail_after.lock().unwrap() = Some(7);
    let first = run(&s, &lake, &lake.head(), &task(1, 1)).await;
    assert!(matches!(first, Err(Error::Store(_))), "{first:?}");
    assert_eq!((lake.rows("a").await, lake.rows("b").await), (2, 1));
    run(&s, &lake, &lake.head(), &task(2, 1)).await.unwrap();
    assert_eq!((lake.rows("a").await, lake.rows("b").await), (3, 4));
}

#[tokio::test]
async fn an_attempt_older_than_the_stream_head_does_nothing() {
    let (s, lake) = (three(), lake());
    run(&s, &lake, &lake.head(), &task(5, 1000)).await.unwrap();
    let late = run(&s, &lake, &lake.head(), &task(4, 1000)).await;
    assert!(matches!(late, Err(Error::NotLive)), "{late:?}");
    assert_eq!((lake.rows("a").await, lake.rows("b").await), (3, 4));
}

/// With nothing to publish the stream head still follows the source, and
/// the source is told, which is how an idle database lets go of its log.
#[tokio::test]
async fn an_idle_source_moves_the_stream_head_with_no_rows() {
    let (s, lake) = (script(vec![]), lake());
    run(&s, &lake, &lake.head(), &task(1, 1000)).await.unwrap();
    let mut later = script(vec![(50, vec![("c", vec![1])])]);
    later.acknowledged = Arc::clone(&s.acknowledged);
    // Table c is not captured, so the reader has nothing but its position.
    later.transactions[0].1.clear();
    run(&later, &lake, &lake.head(), &task(2, 1000))
        .await
        .unwrap();
    assert_eq!(lake.head().read().await.unwrap().unwrap().0.position, "50");
    assert_eq!(lake.rows("a").await, 0);
    assert_eq!(s.acknowledged.lock().unwrap().last().unwrap(), "50");
}
