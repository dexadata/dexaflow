//! A real Postgres captured through the capture driver into Parquet
//! changelogs: attempts are stopped and cut off while a writer changes the
//! table, and the changelog replayed in order is the table, with every
//! change in it once.
//!
//! Needs `DEXAFLOW_ENGINE_TEST_PG` on a server with `wal_level = logical`,
//! as `tests/log.rs` does.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::print_stderr,
    clippy::unused_async_trait_impl,
    clippy::type_complexity,
    clippy::format_push_string,
    clippy::too_many_lines
)]

mod common;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{Array, RecordBatch};
use common::Db;
use dexaflow_engine_commit::{
    AssumeLive, CaptureTask, OnSchemaChange, OnTableError, OnTruncate, TableSinks, run_capture,
};
use dexaflow_engine_core::{
    Attempt, Error, LogTable, NoObserver, OP, SEQ, Sink, Snapshot, StreamHead, StreamHeadStore,
    StreamRef, TableHead,
};
use dexaflow_sink_parquet::{ObjectStreamHead, ParquetSink, WriterOptions};
use dexaflow_source_postgres::{LogOptions, PostgresLogSource, Tls};
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

/// One Parquet changelog per table under one root.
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

    async fn table_head(&self, table: &str) -> TableHead {
        let found = self.sink(table).read_cursor().await.unwrap();
        found.and_then(|f| f.cursor).map_or_else(
            || TableHead::first("0/0"),
            |c| TableHead::decode(&c).unwrap(),
        )
    }

    fn head(&self) -> ObjectStreamHead {
        ObjectStreamHead::new(Arc::clone(&self.0), &Path::from("lake"))
    }

    /// Every published change row of `table`.
    async fn changes(&self, table: &str) -> Vec<RecordBatch> {
        let sink = self.sink(table);
        let mut out = Vec::new();
        for f in sink.visible_files().await.unwrap() {
            let bytes = self
                .0
                .get(&sink.location(&f.path).unwrap())
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap();
            for b in ParquetRecordBatchReaderBuilder::try_new(bytes)
                .unwrap()
                .build()
                .unwrap()
            {
                out.push(b.unwrap());
            }
        }
        out
    }
}

impl TableSinks for Lake {
    type S = ParquetSink;

    async fn open(&self, table: &LogTable) -> Result<(ParquetSink, StreamRef), Error> {
        Ok((
            self.sink(&table.table),
            StreamRef::new("t", "dag", &table.table.replace('.', "_"))?,
        ))
    }
}

/// The table a changelog describes: its changes applied in `_seq` order.
/// Fails when a sequence number is missing or there twice.
fn replay(changes: &[RecordBatch], loaded: bool) -> BTreeMap<i64, (String, Option<i64>)> {
    let mut rows: Vec<(i64, String, i64, Option<String>, Option<i64>)> = Vec::new();
    for b in changes {
        let column = |name: &str| b.column_by_name(name).unwrap().clone();
        let (seq, op, id, name, qty) = (
            column(SEQ),
            column(OP),
            column("id"),
            column("name"),
            column("qty"),
        );
        let seq = seq.as_primitive::<Int64Type>();
        let op = op.as_string::<i32>();
        let id = id.as_primitive::<Int64Type>();
        let name = name.as_string::<i32>();
        let qty = qty.as_primitive::<Int64Type>();
        for r in 0..b.num_rows() {
            rows.push((
                seq.value(r),
                op.value(r).to_owned(),
                id.value(r),
                (!name.is_null(r)).then(|| name.value(r).to_owned()),
                (!qty.is_null(r)).then(|| qty.value(r)),
            ));
        }
    }
    rows.sort_by_key(|r| r.0);
    let mut state = BTreeMap::new();
    for (i, (seq, op, id, name, qty)) in rows.into_iter().enumerate() {
        assert_eq!(
            seq,
            i64::try_from(i).unwrap(),
            "a change is missing or there twice"
        );
        match op.as_str() {
            // A table loaded while it changes: a loaded row may be newer
            // than the changes that follow it, so each change sets or
            // removes its row whatever was there.
            "delete" => {
                assert!(
                    state.remove(&id).is_some() || loaded,
                    "delete of a row not there"
                );
            }
            "insert" => {
                assert!(
                    state.insert(id, (name.unwrap(), qty)).is_none() || loaded,
                    "insert over a row"
                );
            }
            "update" => {
                assert!(
                    state.insert(id, (name.unwrap(), qty)).is_some() || loaded,
                    "update of a row not there"
                );
            }
            "read" => {
                assert!(loaded, "a read row in a stream that loads nothing");
                state.insert(id, (name.unwrap(), qty));
            }
            other => panic!("{other}"),
        }
    }
    state
}

/// The statements of transaction `i` over the ids in `live`: inserts,
/// updates, deletes, key changes and several of them at once, from a fixed
/// sequence so a failure repeats.
fn transaction(i: i64, live: &mut Vec<i64>, next_id: &mut i64) -> String {
    let pick = |live: &Vec<i64>, salt: i64| {
        let at = usize::try_from((i * 7919 + salt * 104_729).rem_euclid(1 << 30)).unwrap();
        live[at % live.len()]
    };
    let mut insert = |live: &mut Vec<i64>| {
        let id = *next_id;
        *next_id += 1;
        live.push(id);
        format!("INSERT INTO orders VALUES ({id}, 'n{i}', {i});")
    };
    if live.len() < 5 {
        return insert(live);
    }
    match i % 7 {
        0 | 1 => insert(live),
        2 => format!("UPDATE orders SET qty = {i} WHERE id = {};", pick(live, 1)),
        3 => {
            let id = pick(live, 2);
            live.retain(|v| *v != id);
            format!("DELETE FROM orders WHERE id = {id};")
        }
        4 => {
            let old = pick(live, 3);
            let new = *next_id;
            *next_id += 1;
            live.retain(|v| *v != old);
            live.push(new);
            format!("UPDATE orders SET id = {new} WHERE id = {old};")
        }
        5 => format!(
            "UPDATE orders SET qty = NULL, name = 'm{i}' WHERE id = {};",
            pick(live, 4)
        ),
        _ => {
            let mut all = String::new();
            for _ in 0..20 {
                all.push_str(&insert(live));
            }
            all.push_str(&format!(
                "UPDATE orders SET qty = -1 WHERE id % 3 = {};",
                i % 3
            ));
            all
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_table_changed_while_attempts_stop_and_die_is_captured_exactly_once() {
    captured(0).await;
}

/// The table holds rows before the stream starts and is loaded in chunks
/// while the writer changes and deletes those very rows and the attempts
/// stop and die: the changelog replayed in order is still the table.
#[tokio::test(flavor = "multi_thread")]
async fn a_table_loaded_while_it_changes_and_attempts_die_ends_equal_to_the_source() {
    captured(700).await;
}

fn lsn(text: &str) -> u64 {
    let (high, low) = text.split_once('/').unwrap();
    (u64::from_str_radix(high, 16).unwrap() << 32) | u64::from_str_radix(low, 16).unwrap()
}

/// Whether the load of `table` is over and the stream head is past the
/// position the table is whole from.
async fn whole(lake: &Lake, table: &str) -> bool {
    let head = lake.table_head(table).await;
    let Some((stream, _)) = lake.head().read().await.unwrap() else {
        return false;
    };
    head.snapshot == Snapshot::Done
        && head
            .whole_at
            .is_some_and(|at| lsn(&at) <= lsn(&stream.position))
}

/// Captures `orders` while a writer changes it and attempts stop and die.
/// With `stored` rows in the table before the stream starts, the stream
/// loads them in chunks.
async fn captured(stored: i64) {
    let Some(db) = Db::new().await else { return };
    let level: String = db
        .client
        .query_one("SHOW wal_level", &[])
        .await
        .unwrap()
        .get(0);
    if level != "logical" {
        assert!(
            std::env::var_os("CI").is_none(),
            "the test server runs with wal_level = {level}: log capture needs logical"
        );
        eprintln!("wal_level is {level}: skipping");
        db.drop().await;
        return;
    }
    let name = db.schema.clone();
    db.exec("CREATE TABLE orders (id bigint PRIMARY KEY, name text NOT NULL, qty bigint)")
        .await;
    db.exec(&format!(
        "INSERT INTO orders SELECT g, 'held' || g, g FROM generate_series(1, {stored}) g"
    ))
    .await;
    db.exec(&format!(
        "CREATE PUBLICATION {name} FOR TABLE {name}.orders WITH (publish = 'insert, update, delete')"
    ))
    .await;
    db.exec(&format!(
        "SELECT pg_create_logical_replication_slot('{name}', 'pgoutput')"
    ))
    .await;
    let config = db.config.clone();
    let mut options = LogOptions::new(name.clone(), name.clone());
    options.idle_every = Duration::from_millis(10);
    options.status_every = Duration::from_millis(20);
    let source = PostgresLogSource::new(
        Arc::new(move || Ok((config.clone(), Tls::disabled()))),
        options,
    );
    let table = format!("{name}.orders");
    let lake = Lake(Arc::new(InMemory::new()));
    let heads = lake.head();

    let writer = db.other().await;
    let writing = tokio::spawn(async move {
        // The writer changes the rows the table already holds too.
        let mut live: Vec<i64> = (1..=stored).collect();
        let mut next_id = stored + 1;
        for i in 0..400 {
            let statements = transaction(i, &mut live, &mut next_id);
            writer
                .batch_execute(&format!("BEGIN; {statements} COMMIT"))
                .await
                .unwrap();
            if i % 16 == 0 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }
        // The last change: the capture is whole once it holds this row.
        writer
            .batch_execute("INSERT INTO orders VALUES (0, 'last', 0)")
            .await
            .unwrap();
    });

    let mut stopped = 0;
    let mut cut = 0;
    // An attempt must open the slot and publish within its life to move
    // the stream head. On a machine too slow for the lives below no
    // attempt would: a life doubles while the head stands still, and
    // halves when it moves.
    let mut slower = 1u64;
    let mut reached = String::new();
    for epoch in 1..=2000u64 {
        let task = CaptureTask {
            run_id: "run".to_owned(),
            attempt: Attempt::new("capture", 1, epoch).unwrap(),
            tables: vec![table.clone()],
            flush_rows: 40,
            flush_every: Duration::from_millis(15),
            snapshot_rows: if stored > 0 { 25 } else { 0 },
            loads: None,
            on_truncate: OnTruncate::Keep,
            on_schema_change: OnSchemaChange::AppendNewColumns,
            on_table_error: OnTableError::HoldTable,
        };
        let life = Duration::from_millis((20 + (epoch * 37) % 90) * slower);
        if epoch % 2 == 0 {
            // A stop: the attempt publishes what it holds and ends.
            let stop = tokio::time::sleep(life);
            run_capture(
                &source,
                &lake,
                &heads,
                &task,
                &AssumeLive,
                stop,
                &NoObserver,
            )
            .await
            .unwrap();
            stopped += 1;
        } else {
            // A death: the attempt is cut wherever it is, as a lost pod.
            let forever = std::future::pending::<()>();
            let attempt = run_capture(
                &source,
                &lake,
                &heads,
                &task,
                &AssumeLive,
                forever,
                &NoObserver,
            );
            assert!(tokio::time::timeout(life, attempt).await.is_err());
            cut += 1;
        }
        let now = heads
            .read()
            .await
            .unwrap()
            .map_or_else(String::new, |(head, _)| head.position);
        slower = if now == reached {
            (slower * 2).min(64)
        } else {
            (slower / 2).max(1)
        };
        reached = now;
        if writing.is_finished()
            && replay(&lake.changes(&table).await, stored > 0).contains_key(&0)
            && (stored == 0 || whole(&lake, &table).await)
        {
            break;
        }
    }
    writing.await.unwrap();
    assert!(stopped > 3 && cut > 3, "{stopped} stops, {cut} deaths");

    let captured = replay(&lake.changes(&table).await, stored > 0);
    let rows = db
        .client
        .query("SELECT id, name, qty FROM orders ORDER BY id", &[])
        .await
        .unwrap();
    let truth: BTreeMap<i64, (String, Option<i64>)> = rows
        .iter()
        .map(|r| (r.get(0), (r.get(1), r.get(2))))
        .collect();
    assert!(truth.len() > 50);
    assert_eq!(captured, truth);

    // The table head counts every change, and the stream head is where
    // the slot was told it may let go.
    let changes: usize = lake
        .changes(&table)
        .await
        .iter()
        .map(RecordBatch::num_rows)
        .sum();
    let head = lake.table_head(&table).await;
    assert_eq!(head.next_seq, i64::try_from(changes).unwrap());
    let (stream, _) = heads.read().await.unwrap().unwrap();
    let stream: StreamHead = stream;
    let confirmed: String = db
        .client
        .query_one(
            "SELECT confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name = $1",
            &[&name],
        )
        .await
        .unwrap()
        .get(0);
    assert!(
        lsn(&confirmed) <= lsn(&stream.position),
        "{confirmed} {stream:?}"
    );
    if stored > 0 {
        // Every row the table stored was loaded, and the stream is past the
        // point the load says the table is whole from.
        let read: usize = lake
            .changes(&table)
            .await
            .iter()
            .map(|b| {
                let op = b.column_by_name(OP).unwrap().as_string::<i32>();
                op.iter().filter(|op| *op == Some("read")).count()
            })
            .sum();
        assert!(read >= 300, "{read} rows loaded");
        let whole_at = head.whole_at.expect("a finished load says where it ends");
        assert!(lsn(&whole_at) <= lsn(&stream.position));
    } else {
        assert_eq!((head.snapshot, head.whole_at), (Snapshot::Pending, None));
    }

    db.exec(&format!(
        "SELECT pg_terminate_backend(active_pid) FROM pg_replication_slots \
         WHERE slot_name = '{name}' AND active"
    ))
    .await;
    for _ in 0..100 {
        let dropped = db
            .client
            .batch_execute(&format!("SELECT pg_drop_replication_slot('{name}')"))
            .await;
        if dropped.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    db.exec(&format!("DROP PUBLICATION {name}")).await;
    db.drop().await;
}

/// The ids of the change rows of `table`, in `_seq` order.
async fn ids(lake: &Lake, table: &str) -> Vec<i64> {
    let mut rows: Vec<(i64, i64)> = Vec::new();
    for b in lake.changes(table).await {
        let seq = b
            .column_by_name(SEQ)
            .unwrap()
            .as_primitive::<Int64Type>()
            .clone();
        let id = b
            .column_by_name("id")
            .unwrap()
            .as_primitive::<Int64Type>()
            .clone();
        rows.extend(
            seq.values()
                .iter()
                .copied()
                .zip(id.values().iter().copied()),
        );
    }
    rows.sort_unstable();
    rows.into_iter().map(|(_, id)| id).collect()
}

/// A truncate and a dropped table used to end the stream for good. The
/// truncate is recorded and the dropped table is held, and the table that
/// is left goes on over several attempts.
#[tokio::test(flavor = "multi_thread")]
async fn a_truncate_and_a_dropped_table_leave_the_other_tables_captured() {
    let Some(db) = Db::new().await else { return };
    let level: String = db
        .client
        .query_one("SHOW wal_level", &[])
        .await
        .unwrap()
        .get(0);
    if level != "logical" {
        db.drop().await;
        return;
    }
    let name = db.schema.clone();
    db.exec(
        "CREATE TABLE orders (id bigint PRIMARY KEY, name text NOT NULL, qty bigint); \
         CREATE TABLE items (id bigint PRIMARY KEY, sku text)",
    )
    .await;
    db.exec(&format!(
        "CREATE PUBLICATION {name} FOR TABLE {name}.orders, {name}.items"
    ))
    .await;
    db.exec(&format!(
        "SELECT pg_create_logical_replication_slot('{name}', 'pgoutput')"
    ))
    .await;
    let config = db.config.clone();
    let mut options = LogOptions::new(name.clone(), name.clone());
    options.idle_every = Duration::from_millis(10);
    options.status_every = Duration::from_millis(20);
    let source = PostgresLogSource::new(
        Arc::new(move || Ok((config.clone(), Tls::disabled()))),
        options,
    );
    let (orders, items) = (format!("{name}.orders"), format!("{name}.items"));
    let lake = Lake(Arc::new(InMemory::new()));
    let heads = lake.head();
    let mut epoch = 0;
    // Runs attempts until `done` holds.
    let began = std::time::Instant::now();
    macro_rules! capture_until {
        ($done:expr) => {
            loop {
                epoch += 1;
                assert!(
                    began.elapsed() < Duration::from_secs(30),
                    "the capture did not get there"
                );
                let task = CaptureTask {
                    run_id: "run".to_owned(),
                    attempt: Attempt::new("capture", 1, epoch).unwrap(),
                    tables: vec![orders.clone(), items.clone()],
                    flush_rows: 1000,
                    flush_every: Duration::from_millis(15),
                    snapshot_rows: 0,
                    loads: None,
                    on_truncate: OnTruncate::Keep,
                    on_schema_change: OnSchemaChange::AppendNewColumns,
                    on_table_error: OnTableError::HoldTable,
                };
                let stop = tokio::time::sleep(Duration::from_millis(150));
                let report = run_capture(
                    &source,
                    &lake,
                    &heads,
                    &task,
                    &AssumeLive,
                    stop,
                    &NoObserver,
                )
                .await
                .unwrap();
                if $done(&report) {
                    break;
                }
            }
        };
    }

    db.exec("INSERT INTO orders VALUES (1, 'a', 1), (2, 'b', 2)")
        .await;
    db.exec("INSERT INTO items VALUES (1, 'x')").await;
    db.exec("BEGIN; TRUNCATE orders; INSERT INTO orders VALUES (3, 'c', 3); COMMIT")
        .await;
    db.exec("DROP TABLE items").await;
    db.exec("INSERT INTO orders VALUES (4, 'd', 4)").await;
    capture_until!(|r: &dexaflow_engine_commit::CaptureReport| r.held.contains_key(&items));
    db.exec("INSERT INTO orders VALUES (5, 'e', 5)").await;
    capture_until!(|r: &dexaflow_engine_commit::CaptureReport| r.rows > 0);

    // A dropped column changes nothing in the sink: the capture goes on
    // and the column takes nulls.
    db.exec("ALTER TABLE orders DROP COLUMN qty").await;
    db.exec("INSERT INTO orders VALUES (6, 'f')").await;
    capture_until!(|r: &dexaflow_engine_commit::CaptureReport| r.rows > 0);
    assert_eq!(ids(&lake, &orders).await, [1, 2, 3, 4, 5, 6]);
    let columns = lake.table_head(&orders).await.columns;
    let names: Vec<&str> = columns.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(names, ["id", "name", "qty"]);

    // The sink kept what the source truncated, and the head says so.
    let head = lake.table_head(&orders).await;
    let truncated_at = head.truncated_at.expect("the truncate is recorded");
    assert_eq!(ids(&lake, &items).await, [1]);
    // The stream moved past both, and names the table it holds.
    let (stream, _) = heads.read().await.unwrap().unwrap();
    assert!(lsn(&truncated_at) <= lsn(&stream.position));
    assert_eq!(stream.held.len(), 1);
    assert_eq!(stream.held[&items].reason, "gone");

    db.exec(&format!(
        "SELECT pg_terminate_backend(active_pid) FROM pg_replication_slots \
         WHERE slot_name = '{name}' AND active"
    ))
    .await;
    for _ in 0..100 {
        let dropped = db
            .client
            .batch_execute(&format!("SELECT pg_drop_replication_slot('{name}')"))
            .await;
        if dropped.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    db.exec(&format!("DROP PUBLICATION {name}")).await;
    db.drop().await;
}
