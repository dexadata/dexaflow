//! A real MySQL captured through the capture driver into Parquet
//! changelogs: attempts are stopped and cut off while a writer changes the
//! table, and the changelog replayed in order is the table, with every
//! change in it once.
//!
//! Needs `DEXAFLOW_ENGINE_TEST_MYSQL` on a server with GTIDs and full row
//! metadata, as `tests/log_capture.rs` does.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::unused_async_trait_impl,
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
    Attempt, Error, LogTable, NoObserver, OP, SEQ, Sink, StreamHeadStore, StreamRef, TableHead,
};
use dexaflow_sink_parquet::{ObjectStreamHead, ParquetSink, WriterOptions};
use dexaflow_source_mysql::log::MySqlLogSource;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

/// The log capture tests change server settings; this file's test runs
/// in its own process, so the file lock keeps them apart.
async fn server_lock() -> std::fs::File {
    let path = std::env::temp_dir().join("dexaflow-mysql-log-capture.lock");
    tokio::task::spawn_blocking(move || {
        let f = std::fs::File::create(path).unwrap();
        f.lock().unwrap();
        f
    })
    .await
    .unwrap()
}

/// How long a capture may take to hold the last change. The test takes a
/// few seconds here and a CI runner can be ten times slower; a change that
/// silences the reader still fails the test inside the mutation limit.
const DRIVE_FOR: Duration = Duration::from_secs(45);

/// The task of attempt `epoch` over `tables`.
fn task(epoch: u64, tables: &[String], flush_rows: u64) -> CaptureTask {
    CaptureTask {
        run_id: "run".to_owned(),
        attempt: Attempt::new("capture", 1, epoch).unwrap(),
        tables: tables.to_vec(),
        flush_rows,
        flush_every: Duration::from_millis(15),
        snapshot_rows: 0,
        loads: None,
        on_truncate: OnTruncate::Keep,
        on_schema_change: OnSchemaChange::AppendNewColumns,
        on_table_error: OnTableError::HoldTable,
    }
}

/// Attempt 1 stops at once: it only fixes where the stream starts, so the
/// writer that starts after it is captured from its first change.
async fn begin(source: &MySqlLogSource, lake: &Lake, heads: &ObjectStreamHead, tables: &[String]) {
    run_capture(
        source,
        lake,
        heads,
        &task(1, tables, 1),
        &AssumeLive,
        std::future::ready(()),
        &NoObserver,
    )
    .await
    .unwrap();
    assert!(heads.read().await.unwrap().is_some());
}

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

/// `_seq`, `_op`, then the row: id, name, qty.
type Change = (i64, String, i64, Option<String>, Option<i64>);

/// The table a changelog describes: its changes applied in `_seq` order.
/// Fails when a sequence number is missing or there twice.
fn replay(changes: &[RecordBatch]) -> BTreeMap<i64, (String, Option<i64>)> {
    let mut rows: Vec<Change> = Vec::new();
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
            "delete" => {
                assert!(state.remove(&id).is_some(), "delete of a row not there");
            }
            "insert" => {
                assert!(
                    state.insert(id, (name.unwrap(), qty)).is_none(),
                    "insert over a row"
                );
            }
            "update" => {
                assert!(
                    state.insert(id, (name.unwrap(), qty)).is_some(),
                    "update of a row not there"
                );
            }
            other => panic!("{other}"),
        }
    }
    state
}

/// The statements of transaction `i` over the ids in `live`: inserts,
/// updates, deletes, key changes and several of them at once, from a fixed
/// sequence so a failure repeats.
fn transaction(i: i64, live: &mut Vec<i64>, next_id: &mut i64) -> Vec<String> {
    let pick = |live: &Vec<i64>, salt: i64| {
        let at = usize::try_from((i * 7919 + salt * 104_729).rem_euclid(1 << 30)).unwrap();
        live[at % live.len()]
    };
    let mut insert = |live: &mut Vec<i64>| {
        let id = *next_id;
        *next_id += 1;
        live.push(id);
        format!("INSERT INTO orders VALUES ({id}, 'n{i}', {i})")
    };
    if live.len() < 5 {
        return vec![insert(live)];
    }
    match i % 7 {
        0 | 1 => vec![insert(live)],
        2 => vec![format!(
            "UPDATE orders SET qty = {i} WHERE id = {}",
            pick(live, 1)
        )],
        3 => {
            let id = pick(live, 2);
            live.retain(|v| *v != id);
            vec![format!("DELETE FROM orders WHERE id = {id}")]
        }
        4 => {
            let old = pick(live, 3);
            let new = *next_id;
            *next_id += 1;
            live.retain(|v| *v != old);
            live.push(new);
            vec![format!("UPDATE orders SET id = {new} WHERE id = {old}")]
        }
        5 => vec![format!(
            "UPDATE orders SET qty = NULL, name = 'm{i}' WHERE id = {}",
            pick(live, 4)
        )],
        _ => {
            let mut all: Vec<String> = (0..20).map(|_| insert(live)).collect();
            all.push(format!(
                "UPDATE orders SET qty = -1 WHERE id % 3 = {}",
                i % 3
            ));
            all
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_table_changed_while_attempts_stop_and_die_is_captured_exactly_once() {
    let _g = server_lock().await;
    let Some(mut db) = Db::new().await else {
        return;
    };
    db.exec("CREATE TABLE orders (id bigint PRIMARY KEY, name varchar(40) NOT NULL, qty bigint)")
        .await;
    let source = MySqlLogSource::new(db.config.clone(), &format!("{}_drive", db.name))
        .with_heartbeat(Duration::from_millis(50));
    let table = format!("{}.orders", db.name);
    let lake = Lake(Arc::new(InMemory::new()));
    let heads = lake.head();
    begin(&source, &lake, &heads, std::slice::from_ref(&table)).await;

    let mut writer = db.other().await;
    let writing = tokio::spawn(async move {
        let mut live = Vec::new();
        let mut next_id = 1;
        for i in 0..400 {
            writer.exec("START TRANSACTION").await.unwrap();
            for s in transaction(i, &mut live, &mut next_id) {
                writer.exec(&s).await.unwrap();
            }
            writer.exec("COMMIT").await.unwrap();
            if i % 16 == 0 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }
        // The last change: the capture is whole once it holds this row.
        writer
            .exec("INSERT INTO orders VALUES (0, 'last', 0)")
            .await
            .unwrap();
    });

    let (mut stopped, mut cut) = (0, 0);
    let deadline = std::time::Instant::now() + DRIVE_FOR;
    for epoch in 2..=2000u64 {
        assert!(
            std::time::Instant::now() < deadline,
            "the capture is not whole after {DRIVE_FOR:?}"
        );
        let task = task(epoch, std::slice::from_ref(&table), 40);
        let life = Duration::from_millis(30 + (epoch * 37) % 120);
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
        if writing.is_finished() && replay(&lake.changes(&table).await).contains_key(&0) {
            break;
        }
    }
    writing.await.unwrap();
    assert!(stopped > 3 && cut > 3, "{stopped} stops, {cut} deaths");

    let captured = replay(&lake.changes(&table).await);
    let truth: BTreeMap<i64, (String, Option<i64>)> = db
        .query("SELECT id, name, qty FROM orders ORDER BY id")
        .await
        .into_iter()
        .map(|r| {
            (
                r[0].as_deref().unwrap().parse().unwrap(),
                (
                    r[1].clone().unwrap(),
                    r[2].as_deref().map(|q| q.parse().unwrap()),
                ),
            )
        })
        .collect();
    assert!(truth.len() > 50);
    assert_eq!(captured, truth);

    // The table head counts every change.
    let changes: usize = lake
        .changes(&table)
        .await
        .iter()
        .map(RecordBatch::num_rows)
        .sum();
    let cursor = lake
        .sink(&table)
        .read_cursor()
        .await
        .unwrap()
        .unwrap()
        .cursor
        .unwrap();
    let head = TableHead::decode(&cursor).unwrap();
    assert_eq!(head.next_seq, i64::try_from(changes).unwrap());
    assert!(heads.read().await.unwrap().is_some());
    db.drop().await;
}

/// A captured table renamed away is held alone: its changes up to the
/// rename are published, the stream head names it held, and the other
/// table goes on to the end.
#[tokio::test(flavor = "multi_thread")]
async fn a_renamed_table_is_held_and_the_others_go_on() {
    let _g = server_lock().await;
    let Some(mut db) = Db::new().await else {
        return;
    };
    for t in ["orders", "items"] {
        db.exec(&format!(
            "CREATE TABLE {t} (id bigint PRIMARY KEY, name varchar(40) NOT NULL, qty bigint)"
        ))
        .await;
    }
    let source = MySqlLogSource::new(db.config.clone(), &format!("{}_held", db.name))
        .with_heartbeat(Duration::from_millis(50));
    let orders = format!("{}.orders", db.name);
    let items = format!("{}.items", db.name);
    let lake = Lake(Arc::new(InMemory::new()));
    let heads = lake.head();
    let mut statements = Vec::new();
    for i in 1..=20 {
        statements.push(format!("INSERT INTO orders VALUES ({i}, 'o{i}', {i})"));
        statements.push(format!("INSERT INTO items VALUES ({i}, 'i{i}', {i})"));
        if i == 10 {
            statements.push("UPDATE items SET qty = NULL WHERE id = 3".into());
            statements.push("RENAME TABLE items TO items_old".into());
            statements.push("CREATE TABLE items LIKE items_old".into());
        }
    }
    statements.push("INSERT INTO orders VALUES (0, 'last', 0)".into());
    let tables = [orders.clone(), items.clone()];
    begin(&source, &lake, &heads, &tables).await;
    let mut writer = db.other().await;
    let writing = tokio::spawn(async move {
        for w in statements {
            writer.exec(&w).await.unwrap();
            tokio::time::sleep(Duration::from_millis(3)).await;
        }
    });
    let deadline = std::time::Instant::now() + DRIVE_FOR;
    for epoch in 2..=200u64 {
        assert!(
            std::time::Instant::now() < deadline,
            "the capture is not whole after {DRIVE_FOR:?}"
        );
        let task = task(epoch, &tables, 7);
        let stop = tokio::time::sleep(Duration::from_millis(60));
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
        if writing.is_finished() && replay(&lake.changes(&orders).await).contains_key(&0) {
            break;
        }
    }
    writing.await.unwrap();
    let read = |rows: Vec<Vec<Option<String>>>| -> BTreeMap<i64, (String, Option<i64>)> {
        rows.into_iter()
            .map(|r| {
                (
                    r[0].as_deref().unwrap().parse().unwrap(),
                    (
                        r[1].clone().unwrap(),
                        r[2].as_deref().map(|q| q.parse().unwrap()),
                    ),
                )
            })
            .collect()
    };
    let all_orders = read(db.query("SELECT id, name, qty FROM orders").await);
    let old_items = read(db.query("SELECT id, name, qty FROM items_old").await);
    assert_eq!(replay(&lake.changes(&orders).await), all_orders);
    assert_eq!(replay(&lake.changes(&items).await), old_items);
    let (stream, _) = heads.read().await.unwrap().unwrap();
    let hold = stream.held.get(&items).expect("items is held");
    assert_eq!(
        hold.reason,
        format!("gone: renamed to {}.items_old", db.name)
    );
    assert!(!stream.held.contains_key(&orders));
    db.drop().await;
}
