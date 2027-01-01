//! Log capture against a real Postgres server: a publication and a slot
//! per test, read through the engine's `LogSource` contract.
//!
//! The server of `DEXAFLOW_ENGINE_TEST_PG` must run with
//! `wal_level = logical`. Without the variable or the setting the tests
//! skip, except under CI, where they fail instead of hiding.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::print_stderr,
    clippy::assert_is_empty,
    clippy::similar_names
)]

mod common;

use std::cmp::Ordering;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{Array, RecordBatch};
use common::{Db, full, read_all};
use dexaflow_engine_core::{
    Error, LogEvent, LogReader, LogSource, LogTable, OP, PositionOrder, UNCHANGED,
};
use dexaflow_source_postgres::contract::ConnectionLimits;
use dexaflow_source_postgres::decode::BatchLimits;
use dexaflow_source_postgres::{LogOptions, PostgresLogReader, PostgresLogSource, Tls};

/// A test schema with a publication and a slot of its own.
struct Capture {
    db: Db,
    source: PostgresLogSource,
    /// Ends the test process when the test still runs after a minute.
    _watch: std::sync::mpsc::Sender<()>,
}

/// Ends the test process when the test that holds the answer still runs
/// after a minute: longer than any wait of these tests. A reader that
/// spins without waiting cannot be stopped from inside its test, and would
/// hang the suite instead of failing it.
fn watch() -> std::sync::mpsc::Sender<()> {
    let (tx, rx) = std::sync::mpsc::channel::<()>();
    std::thread::spawn(move || {
        let waited = rx.recv_timeout(Duration::from_secs(60));
        if waited == Err(std::sync::mpsc::RecvTimeoutError::Timeout) {
            eprintln!("a test of the log ran for over 60 s");
            std::process::abort();
        }
    });
    tx
}

impl Capture {
    /// Runs `setup` in a new schema, then publishes `tables` and makes the
    /// slot. `None` to skip.
    async fn new(setup: &str, tables: &[&str]) -> Option<Self> {
        Self::with(setup, tables, |_| {}).await
    }

    async fn with(setup: &str, tables: &[&str], tune: impl Fn(&mut LogOptions)) -> Option<Self> {
        let db = Db::new().await?;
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
            return None;
        }
        drop_stale_slots(&db).await;
        db.exec(setup).await;
        let name = db.schema.clone();
        let list: Vec<String> = tables.iter().map(|t| format!("{name}.{t}")).collect();
        db.exec(&format!(
            "CREATE PUBLICATION {name} FOR TABLE {}",
            list.join(", ")
        ))
        .await;
        // On its own: a slot cannot be made in a transaction that wrote.
        db.exec(&format!(
            "SELECT pg_create_logical_replication_slot('{name}', 'pgoutput')"
        ))
        .await;
        let source = source(&db, &name, &name, tune);
        Some(Self {
            db,
            source,
            _watch: watch(),
        })
    }

    /// Runs each of `statements` as a transaction of its own.
    async fn run(&self, statements: &[&str]) {
        for statement in statements {
            self.db.exec(statement).await;
        }
    }

    fn table(&self, name: &str) -> String {
        format!("{}.{name}", self.db.schema)
    }

    /// A reader of `tables` from the slot's start.
    async fn open(&self, tables: &[&str]) -> (String, PostgresLogReader) {
        let from = self.source.start_position().await.unwrap();
        let reader = self.open_from(&from, tables).await.unwrap();
        (from, reader)
    }

    async fn open_from(&self, from: &str, tables: &[&str]) -> Result<PostgresLogReader, Error> {
        let names: Vec<String> = tables.iter().map(|t| self.table(t)).collect();
        self.source.open(from, &names).await
    }

    async fn confirmed(&self) -> String {
        self.db
            .client
            .query_one(
                "SELECT confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name = $1",
                &[&self.db.schema],
            )
            .await
            .unwrap()
            .get(0)
    }

    /// Drops the slot, the publication and the schema.
    async fn drop(self) {
        let name = &self.db.schema;
        self.db
            .exec(&format!(
                "SELECT pg_terminate_backend(active_pid) FROM pg_replication_slots \
                 WHERE slot_name = '{name}' AND active"
            ))
            .await;
        for _ in 0..100 {
            let dropped = self
                .db
                .client
                .batch_execute(&format!(
                    "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots \
                     WHERE slot_name = '{name}'"
                ))
                .await;
            if dropped.is_ok() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        self.db
            .exec(&format!("DROP PUBLICATION IF EXISTS {name}"))
            .await;
        self.db.drop().await;
    }
}

/// Drops the slots of test processes that ended without their cleanup (a
/// failed or killed run), so they do not use up the server's slots. A slot
/// is named after its schema, which holds the process id.
async fn drop_stale_slots(db: &Db) {
    let slots = db
        .client
        .query(
            "SELECT slot_name::text FROM pg_replication_slots \
             WHERE NOT active AND slot_name LIKE 'conf\\_%'",
            &[],
        )
        .await
        .unwrap();
    for row in slots {
        let slot: String = row.get(0);
        let owner = slot.split('_').nth(1).unwrap_or_default();
        if !owner.is_empty() && !std::path::Path::new(&format!("/proc/{owner}")).exists() {
            // Another test may have dropped it first.
            let _ = db
                .client
                .execute("SELECT pg_drop_replication_slot($1)", &[&slot])
                .await;
        }
    }
}

fn source(
    db: &Db,
    slot: &str,
    publication: &str,
    tune: impl Fn(&mut LogOptions),
) -> PostgresLogSource {
    let config = db.config.clone();
    let mut options = LogOptions::new(slot, publication);
    options.idle_every = Duration::from_millis(20);
    options.status_every = Duration::from_millis(50);
    tune(&mut options);
    PostgresLogSource::new(
        Arc::new(move || Ok((config.clone(), Tls::disabled()))),
        options,
    )
}

/// The next event, waited for 20 s: every reader of the server is silent
/// while the server decodes the large transaction one of these tests
/// writes. A reader silent for longer ends the whole test process, so a
/// reader that never sends fails the suite once, and not once for each
/// test one after the other.
async fn next(reader: &mut PostgresLogReader) -> Result<LogEvent, Error> {
    let Ok(event) = tokio::time::timeout(Duration::from_secs(20), reader.next()).await else {
        eprintln!("the log sent nothing for 20 s");
        std::process::abort();
    };
    event
}

/// One transaction as the reader sent it.
#[derive(Debug)]
struct Tx {
    position: String,
    commit_micros: i64,
    xid: String,
    /// Shapes sent since the transaction before, in order.
    tables: Vec<LogTable>,
    /// Row batches, in order.
    rows: Vec<(String, RecordBatch)>,
    /// Truncates and holds, in order.
    marks: Vec<String>,
}

impl Tx {
    fn only(&self) -> &RecordBatch {
        assert_eq!(self.rows.len(), 1, "{:?}", self.rows);
        &self.rows[0].1
    }
}

/// Reads up to the end of the next transaction, idle positions skipped.
async fn tx(reader: &mut PostgresLogReader) -> Tx {
    let mut tables = Vec::new();
    let mut rows = Vec::new();
    let mut marks = Vec::new();
    let mut begun: Option<(String, i64, String)> = None;
    loop {
        match next(reader).await.unwrap() {
            LogEvent::Idle { .. } => assert!(begun.is_none(), "idle inside a transaction"),
            LogEvent::Table(t) => tables.push(t),
            LogEvent::Begin {
                position,
                commit_micros,
                xid,
            } => {
                assert!(begun.is_none());
                begun = Some((position, commit_micros.unwrap(), xid.unwrap()));
            }
            LogEvent::Rows { table, batch } => {
                assert!(begun.is_some(), "rows outside a transaction");
                rows.push((table, batch));
            }
            LogEvent::Truncated { table } => {
                assert!(begun.is_some(), "a truncate outside a transaction");
                marks.push(format!("truncated {table} after {} batches", rows.len()));
            }
            LogEvent::Held { table, reason } => marks.push(format!("held {table}: {reason}")),
            LogEvent::Commit { position } => {
                let (began, commit_micros, xid) = begun.expect("commit without begin");
                assert_eq!(position, began);
                return Tx {
                    position,
                    commit_micros,
                    xid,
                    tables,
                    rows,
                    marks,
                };
            }
        }
    }
}

fn longs(batch: &RecordBatch, name: &str) -> Vec<Option<i64>> {
    let a = batch
        .column_by_name(name)
        .unwrap()
        .as_primitive::<Int64Type>();
    (0..a.len())
        .map(|i| (!a.is_null(i)).then(|| a.value(i)))
        .collect()
}

fn texts(batch: &RecordBatch, name: &str) -> Vec<Option<String>> {
    let a = batch.column_by_name(name).unwrap().as_string::<i32>();
    (0..a.len())
        .map(|i| (!a.is_null(i)).then(|| a.value(i).to_owned()))
        .collect()
}

fn some(values: &[&str]) -> Vec<Option<String>> {
    values.iter().map(|v| Some((*v).to_owned())).collect()
}

const ORDERS: &str = "CREATE TABLE orders (id bigint PRIMARY KEY, name text NOT NULL, qty bigint); \
                      CREATE TABLE items (order_id bigint, line bigint, sku text, \
                                          PRIMARY KEY (line, order_id))";

#[tokio::test(flavor = "multi_thread")]
async fn every_transaction_after_the_start_arrives_once_in_commit_order() {
    let Some(c) = Capture::new(ORDERS, &["orders", "items"]).await else {
        return;
    };
    let (from, mut reader) = c.open(&["orders", "items"]).await;
    assert_eq!(from, c.confirmed().await);
    assert!(format!("{reader:?}").contains(&format!("position: {from:?}")));
    let before = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    c.run(&[
        "INSERT INTO orders VALUES (1, 'ana', 2), (2, 'bia', NULL); \
         INSERT INTO items VALUES (1, 10, 'x')",
        "UPDATE orders SET qty = 5 WHERE id = 2",
        "DELETE FROM orders WHERE id = 1; INSERT INTO orders VALUES (3, 'caio', 1)",
    ])
    .await;

    let first = tx(&mut reader).await;
    assert_eq!(first.tables.len(), 2);
    assert_eq!(first.tables[0].table, c.table("orders"));
    assert_eq!(first.tables[0].key, vec!["id"]);
    // The key of items is in the order of its index, not of its columns.
    assert_eq!(first.tables[1].key, vec!["line", "order_id"]);
    let nullable: Vec<bool> = first.tables[0]
        .schema
        .fields()
        .iter()
        .map(|f| f.is_nullable())
        .collect();
    assert_eq!(nullable, vec![false, true, true]);
    assert_eq!(first.rows.len(), 2);
    let (table, orders) = &first.rows[0];
    assert_eq!(table, &c.table("orders"));
    assert_eq!(longs(orders, "id"), vec![Some(1), Some(2)]);
    assert_eq!(texts(orders, "name"), some(&["ana", "bia"]));
    assert_eq!(longs(orders, "qty"), vec![Some(2), None]);
    assert_eq!(texts(orders, OP), some(&["insert", "insert"]));
    assert_eq!(texts(orders, UNCHANGED), vec![None, None]);
    let (table, items) = &first.rows[1];
    assert_eq!(table, &c.table("items"));
    assert_eq!(longs(items, "line"), vec![Some(10)]);
    // The commit time is the server's, in microseconds since 1970.
    let now = i64::try_from(before.as_micros()).unwrap();
    assert!((first.commit_micros - now).abs() < 600_000_000, "{first:?}");
    assert!(first.xid.parse::<u32>().is_ok());

    let second = tx(&mut reader).await;
    assert!(second.tables.is_empty(), "a shape is sent once");
    assert_eq!(longs(second.only(), "id"), vec![Some(2)]);
    assert_eq!(longs(second.only(), "qty"), vec![Some(5)]);
    assert_eq!(texts(second.only(), OP), some(&["update"]));

    let third = tx(&mut reader).await;
    assert_eq!(texts(third.only(), OP), some(&["delete", "insert"]));
    assert_eq!(longs(third.only(), "id"), vec![Some(1), Some(3)]);
    // A delete carries the key; the rest of the row is not in the log.
    assert_eq!(
        texts(third.only(), "name"),
        vec![None, Some("caio".to_owned())]
    );

    let order = |a: &Tx, b: &Tx| c.source.compare(&a.position, &b.position).unwrap();
    assert_eq!(order(&first, &second), Ordering::Less);
    assert_eq!(order(&second, &third), Ordering::Less);
    assert_eq!(
        c.source.compare(&from, &first.position).unwrap(),
        Ordering::Less
    );
    assert_ne!(first.xid, second.xid);
    drop(reader);
    c.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_reader_opened_from_a_position_sends_only_what_committed_after_it() {
    let Some(c) = Capture::new(ORDERS, &["orders"]).await else {
        return;
    };
    let (from, mut reader) = c.open(&["orders"]).await;
    for id in 1..=3 {
        c.db.exec(&format!("INSERT INTO orders VALUES ({id}, 'n', {id})"))
            .await;
    }
    let first = tx(&mut reader).await;
    let second = tx(&mut reader).await;
    drop(reader);

    // Nothing was acknowledged: the slot still holds everything, and the
    // position alone decides what a new reader gets.
    assert_eq!(c.confirmed().await, from);
    let mut again = c.open_from(&from, &["orders"]).await.unwrap();
    assert_eq!(longs(tx(&mut again).await.only(), "id"), vec![Some(1)]);
    drop(again);

    let mut again = c.open_from(&first.position, &["orders"]).await.unwrap();
    let after = tx(&mut again).await;
    assert_eq!(longs(after.only(), "id"), vec![Some(2)]);
    assert_eq!(after.tables.len(), 1, "a new reader learns the shape again");
    assert_eq!(after.position, second.position);
    assert_eq!(longs(tx(&mut again).await.only(), "id"), vec![Some(3)]);
    drop(again);

    // Opening from a position says the head holds it: the slot may let go
    // of the log before it, and a reader from there gets what follows.
    let mut again = c.open_from(&second.position, &["orders"]).await.unwrap();
    assert_eq!(longs(tx(&mut again).await.only(), "id"), vec![Some(3)]);
    drop(again);
    c.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_log_gives_the_types_and_values_the_scheduled_read_gives() {
    let setup = "CREATE TYPE mood AS ENUM ('sad', 'ok', 'happy'); \
         CREATE DOMAIN label AS varchar(8); \
         CREATE TABLE kinds ( \
           id bigint PRIMARY KEY, b boolean, i2 smallint, i4 integer, f4 real, f8 double precision, \
           n numeric(20, 4), wide numeric(50, 10), t text, v varchar(10), c char(3), j json, \
           jb jsonb, raw bytea, u uuid, d date, ts timestamp, tz timestamptz, tm time, \
           iv interval, m mood, p label, ints integer[], names text[], o oid)";
    let Some(c) = Capture::new(setup, &["kinds"]).await else {
        return;
    };
    let (_, mut reader) = c.open(&["kinds"]).await;
    c.db.exec(
        "INSERT INTO kinds VALUES \
         (1, true, -2, 3, 1.5, -2.25, 1234.5678, 12345678901234567890.0123456789, 'text', 'var', \
          'ab', '{\"a\": 1}', '{\"b\": [1, 2]}', '\\x00ff10', \
          'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', '2026-12-31', '2026-12-31 12:34:56.789', \
          '2026-12-31 12:34:56.789+03', '23:59:59.999999', '1 year 2 days 3 hours', 'happy', \
          'tag', '{1,NULL,3}', '{a,b}', 42), \
         (2, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, \
          NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)",
    )
    .await;
    let logged = tx(&mut reader).await;
    let logged = logged.only();

    let scheduled = c.db.source(ConnectionLimits::default());
    let mut request = full(c.db.table("kinds"));
    request.split_key = Some("id".into());
    let plan = dexaflow_source_postgres::Source::plan(&scheduled, &request)
        .await
        .unwrap();
    let read = read_all(&scheduled, &plan).await;
    assert_eq!(read.len(), 1);
    let read = &read[0];
    assert_eq!(read.num_rows(), 2);
    assert_eq!(logged.num_columns(), read.num_columns() + 2);
    for (i, field) in read.schema().fields().iter().enumerate() {
        let got = logged.schema().field(i).clone();
        assert_eq!(got.name(), field.name());
        assert_eq!(got.data_type(), field.data_type(), "{}", field.name());
        assert_eq!(got.metadata(), field.metadata(), "{}", field.name());
        assert_eq!(
            logged.column(i).to_data(),
            read.column(i).to_data(),
            "{}",
            field.name()
        );
    }
    drop(reader);
    c.drop().await;
}

/// A table whose `body` is stored out of line, so an update that does not
/// touch it leaves it out of the log.
const DOCS: &str = "CREATE TABLE docs (id bigint PRIMARY KEY, body text, qty bigint); \
                    ALTER TABLE docs ALTER COLUMN body SET STORAGE EXTERNAL";

#[tokio::test(flavor = "multi_thread")]
async fn a_key_change_is_a_delete_and_an_insert_and_an_untouched_stored_value_is_named() {
    let Some(c) = Capture::new(DOCS, &["docs"]).await else {
        return;
    };
    let (_, mut reader) = c.open(&["docs"]).await;
    c.run(&[
        "INSERT INTO docs VALUES (1, repeat('x', 5000), 1)",
        "UPDATE docs SET qty = 2 WHERE id = 1",
        "UPDATE docs SET id = 9 WHERE id = 1",
        "UPDATE docs SET body = 'short' WHERE id = 9",
    ])
    .await;
    let insert = tx(&mut reader).await;
    assert_eq!(texts(insert.only(), "body"), vec![Some("x".repeat(5000))]);

    let update = tx(&mut reader).await;
    let b = update.only();
    assert_eq!(texts(b, OP), some(&["update"]));
    assert_eq!(longs(b, "qty"), vec![Some(2)]);
    assert_eq!(texts(b, "body"), vec![None]);
    assert_eq!(texts(b, UNCHANGED), some(&[r#"["body"]"#]));

    let moved = tx(&mut reader).await;
    let b = moved.only();
    assert_eq!(texts(b, OP), some(&["delete", "insert"]));
    assert_eq!(longs(b, "id"), vec![Some(1), Some(9)]);
    assert_eq!(longs(b, "qty"), vec![None, Some(2)]);
    assert_eq!(
        texts(b, UNCHANGED),
        vec![None, Some(r#"["body"]"#.to_owned())]
    );

    let rewritten = tx(&mut reader).await;
    let b = rewritten.only();
    assert_eq!(texts(b, "body"), some(&["short"]));
    assert_eq!(texts(b, UNCHANGED), vec![None]);
    drop(reader);
    c.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn whole_old_rows_fill_untouched_values_and_make_deletes_carry_every_column() {
    let setup = format!("{DOCS}; ALTER TABLE docs REPLICA IDENTITY FULL");
    let Some(c) = Capture::new(&setup, &["docs"]).await else {
        return;
    };
    let (_, mut reader) = c.open(&["docs"]).await;
    c.run(&[
        "INSERT INTO docs VALUES (1, repeat('y', 5000), 1)",
        "UPDATE docs SET qty = 2 WHERE id = 1",
        "UPDATE docs SET id = 9 WHERE id = 1",
        "DELETE FROM docs WHERE id = 9",
    ])
    .await;
    let body = Some("y".repeat(5000));
    let insert = tx(&mut reader).await;
    // Every column is in the replica identity; the key is the primary key.
    assert_eq!(insert.tables[0].key, vec!["id"]);

    let update = tx(&mut reader).await;
    let b = update.only();
    assert_eq!(texts(b, OP), some(&["update"]));
    assert_eq!(texts(b, "body"), vec![body.clone()]);
    assert_eq!(texts(b, UNCHANGED), vec![None]);

    let moved = tx(&mut reader).await;
    let b = moved.only();
    assert_eq!(texts(b, OP), some(&["delete", "insert"]));
    assert_eq!(longs(b, "id"), vec![Some(1), Some(9)]);
    assert_eq!(texts(b, "body"), vec![body.clone(), body.clone()]);
    assert_eq!(longs(b, "qty"), vec![Some(2), Some(2)]);

    let delete = tx(&mut reader).await;
    let b = delete.only();
    assert_eq!(texts(b, OP), some(&["delete"]));
    assert_eq!(texts(b, "body"), vec![body]);
    assert_eq!(longs(b, "qty"), vec![Some(2)]);
    drop(reader);
    c.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_table_without_a_primary_key_has_no_key_and_never_splits_an_update() {
    let setup = "CREATE TABLE notes (a bigint, b text); ALTER TABLE notes REPLICA IDENTITY FULL";
    let Some(c) = Capture::new(setup, &["notes"]).await else {
        return;
    };
    let (_, mut reader) = c.open(&["notes"]).await;
    c.run(&[
        "INSERT INTO notes VALUES (1, 'a')",
        "UPDATE notes SET a = 2",
    ])
    .await;
    let insert = tx(&mut reader).await;
    assert!(insert.tables[0].key.is_empty());
    let update = tx(&mut reader).await;
    assert_eq!(texts(update.only(), OP), some(&["update"]));
    assert_eq!(longs(update.only(), "a"), vec![Some(2)]);
    drop(reader);
    c.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_replica_identity_index_is_the_key() {
    let setup = "CREATE TABLE codes (id bigint PRIMARY KEY, code text NOT NULL, note text); \
                 CREATE UNIQUE INDEX codes_code ON codes (code) INCLUDE (note); \
                 ALTER TABLE codes REPLICA IDENTITY USING INDEX codes_code";
    let Some(c) = Capture::new(setup, &["codes"]).await else {
        return;
    };
    let (_, mut reader) = c.open(&["codes"]).await;
    c.run(&[
        "INSERT INTO codes VALUES (1, 'a', 'n')",
        "UPDATE codes SET id = 2",
        "UPDATE codes SET code = 'b'",
    ])
    .await;
    let insert = tx(&mut reader).await;
    assert_eq!(insert.tables[0].key, vec!["code"]);
    // The primary key is not the identity: changing it is an update.
    assert_eq!(texts(tx(&mut reader).await.only(), OP), some(&["update"]));
    let moved = tx(&mut reader).await;
    assert_eq!(texts(moved.only(), OP), some(&["delete", "insert"]));
    assert_eq!(texts(moved.only(), "code"), some(&["a", "b"]));
    drop(reader);
    c.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_changed_table_is_a_new_shape_after_the_rows_of_the_old_one() {
    let Some(c) = Capture::new(ORDERS, &["orders"]).await else {
        return;
    };
    let (_, mut reader) = c.open(&["orders"]).await;
    c.run(&[
        "INSERT INTO orders VALUES (1, 'a', 1)",
        "INSERT INTO orders VALUES (2, 'b', 2); \
         ALTER TABLE orders ADD COLUMN note text; \
         INSERT INTO orders VALUES (3, 'c', 3, 'new')",
        "INSERT INTO orders VALUES (4, 'd', 4, 'same')",
    ])
    .await;
    assert_eq!(tx(&mut reader).await.only().num_columns(), 5);

    // One transaction with rows of both shapes, as the events arrive.
    let mut events = Vec::new();
    loop {
        match next(&mut reader).await.unwrap() {
            LogEvent::Idle { .. } | LogEvent::Truncated { .. } | LogEvent::Held { .. } => {}
            LogEvent::Commit { .. } => break,
            LogEvent::Begin { .. } => events.push("begin".to_owned()),
            LogEvent::Table(t) => events.push(format!("table {}", t.schema.fields().len())),
            LogEvent::Rows { batch, .. } => events.push(format!(
                "rows {:?} of {} columns",
                longs(&batch, "id"),
                batch.num_columns() - 2
            )),
        }
    }
    assert_eq!(
        events,
        [
            "begin",
            "rows [Some(2)] of 3 columns",
            "table 4",
            "rows [Some(3)] of 4 columns"
        ]
    );
    let after = tx(&mut reader).await;
    assert!(after.tables.is_empty());
    assert_eq!(texts(after.only(), "note"), some(&["same"]));
    drop(reader);
    c.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_published_table_the_stream_does_not_capture_sends_no_rows() {
    let Some(c) = Capture::new(ORDERS, &["orders", "items"]).await else {
        return;
    };
    let (from, mut reader) = c.open(&["orders"]).await;
    c.run(&[
        "INSERT INTO items VALUES (1, 1, 'x')",
        "INSERT INTO items VALUES (1, 2, 'y'); INSERT INTO orders VALUES (1, 'a', 1)",
    ])
    .await;
    let other = tx(&mut reader).await;
    assert!(other.rows.is_empty() && other.tables.is_empty());
    let mixed = tx(&mut reader).await;
    assert_eq!(mixed.rows.len(), 1);
    assert_eq!(mixed.rows[0].0, c.table("orders"));
    drop(reader);

    // A table that exists and is not published is said to be.
    c.db.exec("CREATE TABLE loose (id bigint PRIMARY KEY)")
        .await;
    let unpublished = c.open_from(&from, &["orders", "loose"]).await;
    assert!(
        matches!(&unpublished, Err(Error::Invalid(m)) if m.contains("loose") && m.contains("publication")),
        "{:?}",
        unpublished.err()
    );
    // A name that is no table is held once the log is read, and the
    // tables that exist are read.
    let mut reader = c.open_from(&from, &["orders", "nowhere"]).await.unwrap();
    let (table, reason, rows) = held(&mut reader).await;
    assert_eq!((table, reason.as_str()), (c.table("nowhere"), "gone"));
    assert_eq!(rows, 1);
    drop(reader);
    c.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_large_transaction_arrives_whole_in_batches() {
    let Some(c) = Capture::with(ORDERS, &["orders"], |o| {
        o.limits = BatchLimits {
            rows: 1000,
            ..BatchLimits::default()
        };
    })
    .await
    else {
        return;
    };
    let (_, mut reader) = c.open(&["orders"]).await;
    c.db.exec("INSERT INTO orders SELECT g, 'n', g FROM generate_series(1, 2500) g")
        .await;
    let big = tx(&mut reader).await;
    let sizes: Vec<usize> = big.rows.iter().map(|(_, b)| b.num_rows()).collect();
    assert_eq!(sizes, vec![1000, 1000, 500]);
    let ids: Vec<Option<i64>> = big.rows.iter().flat_map(|(_, b)| longs(b, "id")).collect();
    assert_eq!(ids, (1..=2500).map(Some).collect::<Vec<_>>());
    drop(reader);
    c.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_idle_source_moves_the_position_and_the_slot_follows_what_the_head_holds() {
    let Some(c) = Capture::new(ORDERS, &["orders"]).await else {
        return;
    };
    let (from, mut reader) = c.open(&["orders"]).await;
    // Log the captured tables do not see.
    c.db.exec("CREATE TABLE elsewhere AS SELECT g FROM generate_series(1, 100) g")
        .await;
    let idle = loop {
        match next(&mut reader).await.unwrap() {
            LogEvent::Idle { position }
                if c.source.compare(&position, &from).unwrap() == Ordering::Greater =>
            {
                break position;
            }
            // The uncaptured table's transaction, when the server sends it.
            LogEvent::Idle { .. } | LogEvent::Begin { .. } | LogEvent::Commit { .. } => {}
            other => panic!("{other:?}"),
        }
    };
    // The slot moves only when the driver says the head holds the position.
    assert_eq!(c.confirmed().await, from);
    reader.consumed(&idle).await.unwrap();
    let mut confirmed = c.confirmed().await;
    for _ in 0..200 {
        if confirmed == idle {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
        confirmed = c.confirmed().await;
    }
    assert_eq!(confirmed, idle);
    assert!(reader.consumed("not a position").await.is_err());

    // A change after the idle position is still read from it.
    drop(reader);
    c.db.exec("INSERT INTO orders VALUES (1, 'a', 1)").await;
    let mut again = c.open_from(&idle, &["orders"]).await.unwrap();
    assert_eq!(longs(tx(&mut again).await.only(), "id"), vec![Some(1)]);
    drop(again);
    c.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_slot_that_cannot_give_the_log_after_the_position_ends_the_stream_for_good() {
    let Some(c) = Capture::new(ORDERS, &["orders"]).await else {
        return;
    };
    let from = c.source.start_position().await.unwrap();
    // Flushed, whatever the server's commit setting, so the slot can move
    // past it.
    c.db.exec("SET synchronous_commit = on; INSERT INTO orders VALUES (1, 'a', 1)")
        .await;
    // Someone moves the slot past changes the stream never stored.
    c.db.exec(&format!(
        "SELECT pg_replication_slot_advance('{}', pg_current_wal_lsn())",
        c.db.schema
    ))
    .await;
    let moved = c.open_from(&from, &["orders"]).await;
    assert!(
        matches!(&moved, Err(Error::LogGap(m)) if m.contains("past the stream's position")),
        "{:?}",
        moved.err()
    );
    // The slot is dropped.
    c.db.exec(&format!(
        "SELECT pg_drop_replication_slot('{}')",
        c.db.schema
    ))
    .await;
    let gone = c.open_from(&from, &["orders"]).await;
    assert!(
        matches!(&gone, Err(Error::LogGap(m)) if m.contains("no longer exists")),
        "{:?}",
        gone.err()
    );
    // A stream that never started is told how to make the slot.
    let start = c.source.start_position().await;
    assert!(
        matches!(&start, Err(Error::Invalid(m)) if m.contains("pg_create_logical_replication_slot")),
        "{start:?}"
    );
    assert!(matches!(
        c.open_from("not a position", &["orders"]).await,
        Err(Error::Invalid(_))
    ));
    c.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_slot_or_a_publication_the_reader_cannot_use_says_what_to_change() {
    let Some(c) = Capture::new(ORDERS, &["orders"]).await else {
        return;
    };
    let name = c.db.schema.clone();
    let none = source(&c.db, &name, "no_such_publication", |_| {});
    let err = none.start_position().await.unwrap_err();
    assert!(
        matches!(&err, Error::Invalid(m) if m.contains("no_such_publication")),
        "{err}"
    );

    let other = format!("{name}_other");
    c.db.exec(&format!(
        "SELECT pg_create_logical_replication_slot('{other}', 'test_decoding')"
    ))
    .await;
    let wrong = source(&c.db, &other, &name, |_| {});
    let err = wrong.start_position().await.unwrap_err();
    assert!(
        matches!(&err, Error::Invalid(m) if m.contains("pgoutput")),
        "{err}"
    );
    let err = wrong.open("0/0", &[]).await.unwrap_err();
    assert!(
        matches!(&err, Error::Invalid(m) if m.contains("pgoutput")),
        "{err}"
    );
    c.db.exec(&format!("SELECT pg_drop_replication_slot('{other}')"))
        .await;
    c.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_new_reader_takes_the_slot_from_one_that_still_holds_it() {
    let Some(c) = Capture::new(ORDERS, &["orders"]).await else {
        return;
    };
    let (from, mut old) = c.open(&["orders"]).await;
    let mut new = c.open_from(&from, &["orders"]).await.unwrap();
    // The old reader's connection was ended: it fails, and stays failed.
    let ended = loop {
        match next(&mut old).await {
            Ok(LogEvent::Idle { .. }) => {}
            other => break other,
        }
    };
    assert!(matches!(ended, Err(Error::Store(_))), "{ended:?}");
    assert!(matches!(next(&mut old).await, Err(Error::Store(_))));
    c.db.exec("INSERT INTO orders VALUES (1, 'a', 1)").await;
    assert_eq!(longs(tx(&mut new).await.only(), "id"), vec![Some(1)]);
    drop((old, new));
    c.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_truncate_of_a_captured_table_is_an_event_of_its_transaction() {
    let Some(c) = Capture::new(ORDERS, &["orders", "items"]).await else {
        return;
    };
    let (_, mut reader) = c.open(&["orders"]).await;
    c.run(&[
        "INSERT INTO items VALUES (1, 1, 'x')",
        "TRUNCATE items",
        "INSERT INTO orders VALUES (1, 'a', 1)",
    ])
    .await;
    // A truncate of a table the stream does not capture changes nothing.
    assert!(tx(&mut reader).await.rows.is_empty());
    let none = tx(&mut reader).await;
    assert!(none.rows.is_empty() && none.marks.is_empty());
    assert_eq!(tx(&mut reader).await.rows.len(), 1);

    // The rows before the truncate in its transaction go first, the rows
    // after it follow, and the stream goes on.
    c.db.exec(
        "BEGIN; INSERT INTO orders VALUES (2, 'b', 1); TRUNCATE orders, items; \
         INSERT INTO orders VALUES (3, 'c', 1); COMMIT",
    )
    .await;
    let t = tx(&mut reader).await;
    let ids: Vec<Vec<Option<i64>>> = t.rows.iter().map(|(_, b)| longs(b, "id")).collect();
    assert_eq!(ids, [vec![Some(2)], vec![Some(3)]]);
    assert_eq!(
        t.marks,
        [format!("truncated {} after 1 batches", c.table("orders"))]
    );
    c.run(&["INSERT INTO orders VALUES (4, 'd', 1)"]).await;
    assert_eq!(longs(tx(&mut reader).await.only(), "id"), [Some(4)]);
    drop(reader);
    c.drop().await;
}

/// The next event that holds a table, with the rows seen before it.
async fn held(reader: &mut PostgresLogReader) -> (String, String, usize) {
    let mut rows = 0;
    loop {
        match next(reader).await.unwrap() {
            LogEvent::Held { table, reason } => return (table, reason, rows),
            LogEvent::Rows { batch, .. } => rows += batch.num_rows(),
            _ => {}
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_renamed_table_is_held_at_its_next_change_or_when_the_log_is_idle() {
    let Some(c) = Capture::new(ORDERS, &["orders", "items"]).await else {
        return;
    };
    let (_, mut reader) = c.open(&["orders", "items"]).await;
    c.run(&[
        "INSERT INTO orders VALUES (1, 'a', 1)",
        "INSERT INTO items VALUES (1, 1, 'x')",
    ])
    .await;
    assert_eq!(tx(&mut reader).await.rows.len(), 1);
    assert_eq!(tx(&mut reader).await.rows.len(), 1);

    // The relation the stream read as orders comes back under a new name.
    c.run(&[
        "ALTER TABLE orders RENAME TO orders_old",
        "INSERT INTO orders_old VALUES (2, 'b', 1)",
    ])
    .await;
    let (table, reason, rows) = held(&mut reader).await;
    assert_eq!(table, c.table("orders"));
    assert_eq!(
        reason,
        format!("gone: renamed to {}", c.table("orders_old"))
    );
    assert_eq!(rows, 0, "rows of a table the stream does not capture");

    // A table renamed or dropped with no change after it says nothing in
    // the log: the reader finds it when the log is idle, once.
    c.db.exec("DROP TABLE items").await;
    let (table, reason, _) = held(&mut reader).await;
    assert_eq!((table, reason.as_str()), (c.table("items"), "gone"));

    // The name is a table again: its first change gives its shape, and
    // nothing holds it a second time.
    c.db.exec("CREATE TABLE orders (id bigint PRIMARY KEY, note text)")
        .await;
    c.db.exec(&format!(
        "ALTER PUBLICATION {} ADD TABLE orders",
        c.db.schema
    ))
    .await;
    c.db.exec("INSERT INTO orders VALUES (7, 'n')").await;
    let t = tx(&mut reader).await;
    assert!(t.marks.is_empty(), "{:?}", t.marks);
    assert_eq!(t.tables.len(), 1);
    assert_eq!(longs(t.only(), "id"), [Some(7)]);
    drop(reader);
    c.db.exec("DROP TABLE IF EXISTS orders_old").await;
    c.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_table_replaced_by_another_of_its_name_is_held_and_then_read_in_its_new_shape() {
    let Some(c) = Capture::new(ORDERS, &["orders", "items"]).await else {
        return;
    };
    let (_, mut reader) = c.open(&["orders"]).await;
    c.run(&["INSERT INTO orders VALUES (1, 'a', 1)"]).await;
    assert_eq!(tx(&mut reader).await.rows.len(), 1);

    // What an online schema change does: a copy takes the name.
    c.run(&[
        "CREATE TABLE orders_new (LIKE orders INCLUDING ALL)",
        "INSERT INTO orders_new VALUES (1, 'a', 1), (5, 'copied', 1)",
        &format!("ALTER PUBLICATION {} ADD TABLE orders_new", c.db.schema),
        "ALTER TABLE orders RENAME TO orders_old; ALTER TABLE orders_new RENAME TO orders",
        "INSERT INTO orders VALUES (6, 'after', 1)",
    ])
    .await;
    let mut events = Vec::new();
    loop {
        match next(&mut reader).await.unwrap() {
            LogEvent::Held { table, reason } => events.push(format!("held {table}: {reason}")),
            LogEvent::Table(t) => events.push(format!("table {}", t.table)),
            LogEvent::Rows { batch, .. } => {
                events.push(format!("rows {:?}", longs(&batch, "id")));
                break;
            }
            _ => {}
        }
    }
    let orders = c.table("orders");
    assert_eq!(
        events,
        [
            format!("held {orders}: replaced"),
            format!("table {orders}"),
            "rows [Some(6)]".to_owned()
        ]
    );
    drop(reader);
    c.db.exec("DROP TABLE IF EXISTS orders_old").await;
    c.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_type_the_engine_cannot_map_stops_the_capture_and_names_the_column() {
    let setup = "CREATE TABLE places (id bigint PRIMARY KEY, spot point)";
    let Some(c) = Capture::new(setup, &["places"]).await else {
        return;
    };
    let (_, mut reader) = c.open(&["places"]).await;
    c.db.exec("INSERT INTO places VALUES (1, '(1,2)')").await;
    let stopped = loop {
        match next(&mut reader).await {
            Ok(LogEvent::Idle { .. } | LogEvent::Begin { .. }) => {}
            other => break other,
        }
    };
    assert!(
        matches!(&stopped, Err(Error::Invalid(m)) if m.contains("column spot") && m.contains("places")),
        "{stopped:?}"
    );
    drop(reader);
    c.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_next_dropped_while_it_waits_loses_nothing() {
    let setup = "CREATE TYPE mood AS ENUM ('ok'); \
                 CREATE TABLE moods (id bigint PRIMARY KEY, m mood)";
    let Some(c) = Capture::new(setup, &["moods"]).await else {
        return;
    };
    let (_, mut reader) = c.open(&["moods"]).await;
    c.db.exec("INSERT INTO moods SELECT g, 'ok' FROM generate_series(1, 50) g")
        .await;
    c.db.exec("INSERT INTO moods VALUES (51, 'ok')").await;
    // Each call is given no time at first, as a driver's stop would cut
    // it, at the socket and in the catalog lookups of the table's shape.
    let mut events = Vec::new();
    let mut patience = Duration::ZERO;
    let began = std::time::Instant::now();
    while events.len() < 7 {
        match tokio::time::timeout(patience, reader.next()).await {
            Ok(Ok(LogEvent::Idle { .. })) => {}
            Ok(event) => events.push(event.unwrap()),
            Err(_) => patience += Duration::from_micros(200),
        }
        assert!(began.elapsed() < Duration::from_secs(20));
    }
    let ids: Vec<Option<i64>> = events
        .iter()
        .filter_map(|e| match e {
            LogEvent::Rows { batch, .. } => Some(longs(batch, "id")),
            _ => None,
        })
        .flatten()
        .collect();
    assert_eq!(ids, (1..=51).map(Some).collect::<Vec<_>>());
    assert!(matches!(events[0], LogEvent::Begin { .. }));
    assert!(matches!(events[1], LogEvent::Table(_)));
    assert!(matches!(events[3], LogEvent::Commit { .. }));
    assert!(matches!(events[6], LogEvent::Commit { .. }));
    drop(reader);
    c.drop().await;
}

/// Variable naming the PEM root that signed the test server's certificate,
/// issued to `localhost`. CI sets it; locally the TLS test skips without it.
const TLS_ROOT: &str = "DEXAFLOW_ENGINE_TEST_PG_TLS_ROOT";

#[tokio::test(flavor = "multi_thread")]
async fn the_log_connection_uses_tls_and_checks_the_server() {
    let Some(c) = Capture::new(ORDERS, &["orders"]).await else {
        return;
    };
    let Ok(root) = std::env::var(TLS_ROOT) else {
        assert!(std::env::var_os("CI").is_none(), "{TLS_ROOT} is not set");
        eprintln!("{TLS_ROOT} is not set: skipping");
        c.drop().await;
        return;
    };
    let pem = std::fs::read(&root).unwrap();
    let over = |host: &str, tls: Tls| {
        let mut config = tokio_postgres::Config::new();
        config
            .host(host)
            .port(c.db.config.get_ports().first().copied().unwrap_or(5432))
            .user(c.db.config.get_user().unwrap_or("postgres"))
            .dbname(c.db.config.get_dbname().unwrap_or("postgres"));
        if let Some(p) = c.db.config.get_password() {
            config.password(p);
        }
        let name = c.db.schema.clone();
        PostgresLogSource::new(
            Arc::new(move || Ok((config.clone(), tls.clone()))),
            LogOptions::new(name.clone(), name),
        )
    };
    let table = [c.table("orders")];
    let trusted = Tls::verify_full_with_roots(&pem).unwrap();
    let source = over("localhost", trusted.clone());
    let from = source.start_position().await.unwrap();
    let mut reader = source.open(&from, &table).await.unwrap();
    let ssl: bool = c
        .db
        .client
        .query_one(
            "SELECT s.ssl FROM pg_stat_ssl s JOIN pg_replication_slots r ON r.active_pid = s.pid \
             WHERE r.slot_name = $1",
            &[&c.db.schema],
        )
        .await
        .unwrap()
        .get(0);
    assert!(ssl, "the log connection is under TLS");
    c.db.exec("INSERT INTO orders VALUES (1, 'a', 1)").await;
    assert_eq!(longs(tx(&mut reader).await.only(), "id"), vec![Some(1)]);
    drop(reader);

    // The public roots do not vouch for the test root, and the right root
    // does not vouch for another name.
    for source in [
        over("localhost", Tls::verify_full()),
        over("127.0.0.1", trusted),
    ] {
        let err = source.open(&from, &table).await.unwrap_err();
        assert!(err.to_string().contains("certificate"), "{err}");
    }
    c.drop().await;
}

/// A server that decodes a large transaction of a table outside the
/// publication sends nothing, not even an answer to a status, for as long
/// as the decoding takes. The reader waits past its silence limit while
/// the server's sender runs, and the changes after it arrive.
#[tokio::test(flavor = "multi_thread")]
async fn a_server_silent_over_a_large_uncaptured_transaction_is_waited_for() {
    let Some(c) = Capture::with(ORDERS, &["orders"], |o| {
        o.silence = Duration::from_millis(150);
        o.status_every = Duration::from_millis(50);
    })
    .await
    else {
        return;
    };
    let (_, mut reader) = c.open(&["orders"]).await;
    let began = std::time::Instant::now();
    c.db.exec(
        "CREATE TABLE elsewhere AS \
         SELECT g AS id, repeat('x', 50) AS pad FROM generate_series(1, 3000000) g",
    )
    .await;
    c.db.exec("INSERT INTO orders VALUES (1, 'a', 1)").await;
    let wrote = began.elapsed();
    let until = tokio::time::Instant::now() + Duration::from_secs(30);
    let tx = loop {
        let event = tokio::time::timeout_at(until, reader.next())
            .await
            .expect("the change after the large transaction did not come in 30 s");
        match event.unwrap() {
            LogEvent::Rows { batch, .. } => break batch,
            LogEvent::Table(_)
            | LogEvent::Idle { .. }
            | LogEvent::Begin { .. }
            | LogEvent::Truncated { .. }
            | LogEvent::Held { .. }
            | LogEvent::Commit { .. } => {}
        }
    };
    assert_eq!(longs(&tx, "id"), vec![Some(1)]);
    // The server had more to decode than the silence limit allows for.
    assert!(wrote > Duration::from_millis(600), "{wrote:?}");
    drop(reader);
    c.drop().await;
}

/// Carries every connection to the server and, once told, the third one
/// (the log stream, after the two the test's source asks its questions
/// over) no further: what the server sends is dropped and its
/// end of the connection is not passed on, as a network that lost the
/// route does.
async fn relay(to: (String, u16), cut: Arc<std::sync::atomic::AtomicBool>) -> u16 {
    use std::sync::atomic::Ordering::SeqCst;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        let mut nth = 0;
        while let Ok((client, _)) = listener.accept().await {
            nth += 1;
            let cut = (nth == 3).then(|| Arc::clone(&cut));
            let server = tokio::net::TcpStream::connect((to.0.as_str(), to.1))
                .await
                .unwrap();
            let (mut from_client, mut to_client) = client.into_split();
            let (mut from_server, mut to_server) = server.into_split();
            let up = cut.clone();
            tokio::spawn(async move {
                let mut buf = vec![0u8; 16 * 1024];
                while let Ok(n) = from_client.read(&mut buf).await {
                    if n == 0 {
                        break;
                    }
                    let lost = up.as_ref().is_some_and(|c| c.load(SeqCst));
                    if !lost && to_server.write_all(&buf[..n]).await.is_err() {
                        break;
                    }
                }
            });
            tokio::spawn(async move {
                let mut buf = vec![0u8; 16 * 1024];
                loop {
                    let n = from_server.read(&mut buf).await.unwrap_or(0);
                    let lost = cut.as_ref().is_some_and(|c| c.load(SeqCst));
                    if lost {
                        if n == 0 {
                            // The client never learns the server left.
                            std::future::pending::<()>().await;
                        }
                        continue;
                    }
                    if n == 0 || to_client.write_all(&buf[..n]).await.is_err() {
                        break;
                    }
                }
            });
        }
    });
    port
}

/// A connection that went silent because its route is gone: the server
/// ended its sender long ago and the reader never heard. Past the silence
/// limit the reader asks the server, finds no sender, and gives up the
/// connection.
#[tokio::test(flavor = "multi_thread")]
async fn a_silent_connection_whose_sender_is_gone_is_lost() {
    let Some(c) = Capture::new(ORDERS, &["orders"]).await else {
        return;
    };
    let host = match c.db.config.get_hosts().first() {
        Some(tokio_postgres::config::Host::Tcp(host)) => host.clone(),
        _ => panic!("the test server is reached over TCP"),
    };
    let port = c.db.config.get_ports().first().copied().unwrap_or(5432);
    let cut = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let relayed = relay((host, port), Arc::clone(&cut)).await;
    let mut config = tokio_postgres::Config::new();
    config.host("127.0.0.1").port(relayed);
    config.user(c.db.config.get_user().unwrap());
    config.dbname(c.db.config.get_dbname().unwrap());
    if let Some(password) = c.db.config.get_password() {
        config.password(password);
    }
    let mut options = LogOptions::new(&c.db.schema, &c.db.schema);
    options.idle_every = Duration::from_millis(20);
    options.status_every = Duration::from_millis(50);
    options.silence = Duration::from_millis(200);
    let source = PostgresLogSource::new(
        Arc::new(move || Ok((config.clone(), Tls::disabled()))),
        options,
    );
    let from = source.start_position().await.unwrap();
    let mut reader = source.open(&from, &[c.table("orders")]).await.unwrap();
    c.db.exec("INSERT INTO orders VALUES (1, 'a', 1)").await;
    assert_eq!(longs(tx(&mut reader).await.only(), "id"), vec![Some(1)]);

    cut.store(true, std::sync::atomic::Ordering::SeqCst);
    c.db.exec(&format!(
        "SELECT pg_terminate_backend(active_pid) FROM pg_replication_slots \
         WHERE slot_name = '{}' AND active",
        c.db.schema
    ))
    .await;
    let lost = loop {
        match next(&mut reader).await {
            Ok(LogEvent::Idle { .. }) => {}
            Ok(other) => panic!("{other:?}"),
            Err(e) => break e,
        }
    };
    assert!(
        matches!(&lost, Error::Store(e) if e.to_string().contains("its sender is gone")),
        "{lost:?}"
    );
    drop(reader);
    c.drop().await;
}

/// Before a load the driver asks for a table's shape; it is the shape the
/// log sends at the table's next change, whatever its replica identity.
#[tokio::test(flavor = "multi_thread")]
async fn the_shape_asked_for_is_the_shape_the_log_sends() {
    let setup = "CREATE TABLE keyed (b bigint, a text, n numeric(12,2), PRIMARY KEY (b, a)); \
                 CREATE TABLE whole (id bigint PRIMARY KEY, v text, g bigint GENERATED ALWAYS AS (id * 2) STORED); \
                 ALTER TABLE whole REPLICA IDENTITY FULL; \
                 CREATE TABLE bare (id bigint, v text); \
                 ALTER TABLE bare REPLICA IDENTITY FULL; \
                 CREATE TABLE other (id bigint PRIMARY KEY, code text NOT NULL, gone int); \
                 CREATE UNIQUE INDEX other_code ON other (code); \
                 ALTER TABLE other REPLICA IDENTITY USING INDEX other_code; \
                 ALTER TABLE other DROP COLUMN gone";
    let names = ["keyed", "whole", "bare", "other"];
    let Some(c) = Capture::new(setup, &names).await else {
        return;
    };
    let (_, mut reader) = c.open(&names).await;
    c.run(&[
        "INSERT INTO keyed VALUES (1, 'a', 1.5)",
        "INSERT INTO whole VALUES (1, 'a')",
        "INSERT INTO bare VALUES (1, 'a')",
        "INSERT INTO other VALUES (1, 'a')",
    ])
    .await;
    let keys = [vec!["b", "a"], vec!["id"], vec![], vec!["code"]];
    for (name, key) in names.iter().zip(keys) {
        let asked = c.source.table(&c.table(name)).await.unwrap();
        assert_eq!(asked.key, key, "{name}");
        let sent = tx(&mut reader).await.tables;
        assert_eq!(sent, [asked], "{name}");
    }
    let missing = c.source.table(&c.table("nowhere")).await;
    assert!(
        matches!(&missing, Err(Error::Invalid(m)) if m.contains("does not exist")),
        "{missing:?}"
    );
    drop(reader);
    c.drop().await;
}

/// Chunks follow each other in the order of the key index, each row once,
/// with a key of several columns whose text sorts by its own collation and
/// whose numbers do not survive a careless trip through text.
#[tokio::test(flavor = "multi_thread")]
async fn a_table_is_read_in_chunks_by_key_each_row_once() {
    let setup = "CREATE TABLE parts (
            region text COLLATE \"C\", price numeric(12,4), ratio float8, at timestamptz, id bigint,
            note text, PRIMARY KEY (region, price, ratio, at));
         INSERT INTO parts
         SELECT (ARRAY['a', 'B', 'it''s', 'Z z', 'é'])[1 + g % 5], (g % 7) / 3.0, g / 7.0,
                timestamptz '2026-01-01 00:00:00.123456+00' + g * interval '1 microsecond',
                g, repeat('n', g % 40)
         FROM generate_series(1, 53) g";
    let Some(c) = Capture::new(setup, &["parts"]).await else {
        return;
    };
    let shape = c.source.table(&c.table("parts")).await.unwrap();
    let before: String =
        c.db.client
            .query_one("SELECT pg_current_wal_insert_lsn()::text", &[])
            .await
            .unwrap()
            .get(0);
    let (mut ids, mut after, mut chunks) = (Vec::new(), None::<String>, 0);
    loop {
        let chunk = c.source.chunk(&shape, after.as_deref(), 10).await.unwrap();
        chunks += 1;
        assert!(chunk.batch.num_rows() <= 10);
        assert_eq!(chunk.batch.num_columns(), 8);
        assert!(
            texts(&chunk.batch, "_op")
                .iter()
                .all(|op| op.as_deref() == Some("read"))
        );
        assert!(
            texts(&chunk.batch, "_unchanged")
                .iter()
                .all(Option::is_none)
        );
        // Everything the chunk shows committed before the position it names.
        assert_ne!(
            c.source.compare(&chunk.as_of, &before).unwrap(),
            Ordering::Less
        );
        ids.extend(longs(&chunk.batch, "id"));
        match chunk.next {
            Some(next) => after = Some(next),
            None => break,
        }
    }
    // Five full chunks and the three rows left: the end is told with the
    // last rows, not by an empty chunk after them.
    assert_eq!(chunks, 6);
    let ordered: Vec<Option<i64>> =
        c.db.client
            .query(
                "SELECT id FROM parts ORDER BY region, price, ratio, at",
                &[],
            )
            .await
            .unwrap()
            .iter()
            .map(|row| Some(row.get(0)))
            .collect();
    assert_eq!(ids, ordered);

    // A table that fills its last chunk ends with it too.
    let full = c.source.chunk(&shape, None, 53).await.unwrap();
    assert_eq!((full.batch.num_rows(), full.next), (53, None));
    // A key that is not one of the table is refused.
    for bad in ["x", "[]", "[\"a\"]", "[1, 2, 3, 4]"] {
        let refused = c.source.chunk(&shape, Some(bad), 10).await;
        assert!(
            matches!(refused, Err(Error::Invalid(_))),
            "{bad}: {refused:?}"
        );
    }
    // An empty table is one empty chunk.
    c.db.exec("DELETE FROM parts").await;
    let empty = c.source.chunk(&shape, None, 10).await.unwrap();
    assert_eq!((empty.batch.num_rows(), empty.next), (0, None));
    assert_eq!(empty.batch.num_columns(), 8);

    // A table that changed since its shape was taken: the attempt ends
    // and the next one asks for the shape again.
    c.db.exec("ALTER TABLE parts ADD COLUMN more int").await;
    let changed = c.source.chunk(&shape, None, 10).await;
    assert!(
        matches!(&changed, Err(Error::Store(e)) if e.to_string().contains("changed")),
        "{changed:?}"
    );
    c.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_table_renamed_inside_a_transaction_hands_over_its_rows_and_sends_no_more() {
    let Some(c) = Capture::new(ORDERS, &["orders", "items"]).await else {
        return;
    };
    let (_, mut reader) = c.open(&["orders", "items"]).await;
    c.run(&[
        "INSERT INTO orders VALUES (1, 'a', 1)",
        "INSERT INTO items VALUES (1, 1, 'x')",
    ])
    .await;
    assert_eq!(tx(&mut reader).await.rows.len(), 1);
    assert_eq!(tx(&mut reader).await.rows.len(), 1);

    c.run(&["BEGIN; INSERT INTO orders VALUES (2, 'b', 1); \
             ALTER TABLE orders RENAME TO orders_old; \
             INSERT INTO orders_old VALUES (3, 'c', 1); \
             INSERT INTO items VALUES (1, 2, 'y'); COMMIT"])
        .await;
    let mut events = Vec::new();
    loop {
        match next(&mut reader).await.unwrap() {
            LogEvent::Held { table, reason } => events.push(format!("held {table}: {reason}")),
            LogEvent::Rows { table, batch } => {
                let key = if table == c.table("items") {
                    "line"
                } else {
                    "id"
                };
                events.push(format!("rows {table} {:?}", longs(&batch, key)));
            }
            LogEvent::Commit { .. } => break,
            _ => {}
        }
    }
    let (orders, items) = (c.table("orders"), c.table("items"));
    assert_eq!(
        events,
        [
            format!("rows {orders} [Some(2)]"),
            format!("held {orders}: gone: renamed to {}", c.table("orders_old")),
            format!("rows {items} [Some(2)]"),
        ]
    );
    drop(reader);
    c.db.exec("DROP TABLE IF EXISTS orders_old").await;
    c.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_idle_position_is_sent_once_and_no_more_often_than_the_idle_interval() {
    let tune = |o: &mut LogOptions| {
        o.status_every = Duration::from_millis(100);
        o.idle_every = Duration::from_secs(1);
    };
    let Some(c) = Capture::with(ORDERS, &["orders"], tune).await else {
        return;
    };
    let (from, mut reader) = c.open(&["orders"]).await;
    c.db.exec("CREATE TABLE elsewhere AS SELECT g FROM generate_series(1, 100) g")
        .await;
    // The server answers ten times a second for five seconds.
    let until = tokio::time::Instant::now() + Duration::from_secs(5);
    let mut idle: Vec<String> = Vec::new();
    while let Ok(event) = tokio::time::timeout_at(until, reader.next()).await {
        if let LogEvent::Idle { position } = event.unwrap() {
            idle.push(position);
        }
    }
    assert!(!idle.is_empty() && idle.len() <= 5, "{idle:?}");
    let mut before = from;
    for position in idle {
        assert_eq!(
            c.source.compare(&position, &before).unwrap(),
            Ordering::Greater,
            "{position} after {before}"
        );
        before = position;
    }
    drop(reader);
    c.drop().await;
}
