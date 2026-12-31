//! The binlog reader of log capture (#3188) against a real server: the
//! same Arrow as the scheduled read for every type, whole transactions in
//! commit order, resume at a commit edge, shape changes from the binlog,
//! compressed transactions, checksum changes, gaps and refusals. Each test
//! names the hazard of the catalogue it covers.
//!
//! The server needs `gtid_mode=ON` and `binlog_row_metadata=FULL`; some
//! tests change global settings, so every test holds one lock.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::too_many_lines
)]

mod common;

use std::time::Duration;

use arrow_array::cast::AsArray;
use arrow_array::{Array, RecordBatch};
use common::{Db, full, one_conn, read_all};
use dexaflow_engine_core::{
    Error as CoreError, LogEvent, LogReader, LogSource, OP, PositionOrder, UNCHANGED,
};
use dexaflow_source_mysql::log::{MySqlLogReader, MySqlLogSource};
use dexaflow_source_mysql::{BatchLimits, Source};
use tokio::sync::Mutex;

static SERVER: Mutex<()> = Mutex::const_new(());

fn concat(batches: &[RecordBatch]) -> RecordBatch {
    arrow_select::concat::concat_batches(&batches[0].schema(), batches).unwrap()
}

fn source(db: &Db, stream: &str) -> MySqlLogSource {
    MySqlLogSource::new(db.config.clone(), &format!("{}_{stream}", db.name))
        .with_heartbeat(Duration::from_millis(500))
}

/// What a reader handed out up to its next commit, idle reports skipped.
#[derive(Debug, Default)]
struct Tx {
    tables: Vec<String>,
    rows: Vec<(String, RecordBatch)>,
    position: String,
    xid: Option<String>,
    commit_micros: Option<i64>,
}

impl Tx {
    fn ops(&self) -> Vec<String> {
        self.rows
            .iter()
            .flat_map(|(t, b)| {
                let ops = b.column_by_name(OP).unwrap().as_string::<i32>().clone();
                (0..b.num_rows())
                    .map(move |i| format!("{t}:{}", ops.value(i)))
                    .collect::<Vec<_>>()
            })
            .collect()
    }
}

async fn next_tx(reader: &mut MySqlLogReader) -> Tx {
    let mut tx = Tx::default();
    loop {
        let e = tokio::time::timeout(Duration::from_secs(20), reader.next())
            .await
            .expect("the reader sent nothing for 20 s")
            .unwrap();
        match e {
            LogEvent::Table(t) => tx.tables.push(t.table),
            LogEvent::Rows { table, batch } => tx.rows.push((table, batch)),
            LogEvent::Commit {
                position,
                commit_micros,
                xid,
            } => {
                tx.position = position;
                tx.xid = xid;
                tx.commit_micros = commit_micros;
                return tx;
            }
            LogEvent::Idle { .. } => {}
        }
    }
}

/// Reads idle reports until one is at or past `position`.
async fn idle_past(reader: &mut MySqlLogReader, src: &MySqlLogSource, position: &str) -> String {
    loop {
        let e = tokio::time::timeout(Duration::from_secs(20), reader.next())
            .await
            .expect("no idle report for 20 s")
            .unwrap();
        match e {
            LogEvent::Idle { position: p } => {
                if src.compare(&p, position).unwrap() != std::cmp::Ordering::Less {
                    return p;
                }
            }
            other => panic!("expected only idle reports, got {other:?}"),
        }
    }
}

const TYPES: &str = "CREATE TABLE t (
    id int PRIMARY KEY,
    i8 tinyint, u8 tinyint unsigned, i16 smallint, u16 smallint unsigned,
    i24 mediumint, u24 mediumint unsigned, i32 int, u32 int unsigned,
    i64 bigint, u64 bigint unsigned,
    f32 float, f64 double,
    d0 decimal(5,0), d2 decimal(38,2), d65 decimal(65,30), dneg decimal(4,3),
    b5 bit(5), b64 bit(64), y year, y0 year,
    dt date, dtm datetime, dtm6 datetime(6), ts timestamp(6) NULL, ts0 timestamp NULL, tm time(6), tmn time,
    c char(4), c255 char(255), vc varchar(10), tx text, lt longtext,
    en enum('a','bé'), st set('x','y','z'), sn set('x','y'),
    js json, js2 json,
    bn binary(3), vb varbinary(4), bl blob,
    l1 varchar(8) CHARACTER SET latin1, l1c char(3) CHARACTER SET latin1,
    m3 varchar(8) CHARACTER SET utf8mb3, a7 varchar(8) CHARACTER SET ascii
)";

const ROWS: &str = "SET time_zone = '+00:00';
INSERT INTO t VALUES (1,
    -128, 255, -32768, 65535, -8388608, 16777215, -2147483648, 4294967295,
    -9223372036854775808, 18446744073709551615,
    1.5, -2.25,
    -12345, 123456789012345678901234567890123456.78,
    -99999999999999999999999999999999999.999999999999999999999999999999, -0.5,
    b'10101', b'1111111111111111111111111111111111111111111111111111111111111111', 2155, 0,
    '1000-01-01', '9999-12-31 23:59:59', '1969-12-31 23:59:59.999999',
    '1970-01-01 00:00:01.000001', '2038-01-19 03:14:07', '-838:59:59.000000', '838:59:59',
    'ab ', 'pad', 'ação', 'texto', REPEAT('x', 100000),
    'bé', 'x,z', '',
    '{\"zz\": 1, \"a\": [1.5, 100.0, 1e300, 0.00000015, true, null, \"é\\\\n\"], \"bb\": {}}', '[]',
    'ab', 0x00FF, 0xDEADBEEF,
    'çã€', 'é', 'ação', 'abc'
);
INSERT INTO t (id) VALUES (2);
INSERT INTO t (id, d2, f64, js, vc, bn) VALUES (3, 0.01, 1e-16, '\"s\"', '', 0x000000)";

/// The log path and the scheduled read give the same Arrow for every
/// type of the type table (H-MY-07 and the R3 rule: the same table read by
/// snapshot and by stream gives the same schema).
#[tokio::test(flavor = "multi_thread")]
async fn the_log_gives_the_arrow_of_the_scheduled_read() {
    let _g = SERVER.lock().await;
    let Some(mut db) = Db::new().await else {
        return;
    };
    db.exec(TYPES).await;
    let src = source(&db, "types");
    let from = src.start_position().await.unwrap();
    db.exec(ROWS).await;
    let table = format!("{}.t", db.name);
    let mut reader = src.open(&from, std::slice::from_ref(&table)).await.unwrap();
    let mut log = Vec::new();
    for _ in 0..3 {
        let tx = next_tx(&mut reader).await;
        log.extend(tx.rows.into_iter().map(|(_, b)| b));
    }
    let log = concat(&log);

    let batch_source = db.source(one_conn());
    let plan = batch_source.plan(&full(db.table("t"))).await.unwrap();
    let scheduled = concat(&read_all(&batch_source, &plan).await);
    assert_eq!(scheduled.num_rows(), 3);
    assert_eq!(log.num_rows(), 3);
    for field in scheduled.schema().fields() {
        let name = field.name();
        let want = scheduled.column_by_name(name).unwrap();
        let got = log
            .column_by_name(name)
            .unwrap_or_else(|| panic!("the log has no column {name}"));
        assert_eq!(got.data_type(), want.data_type(), "type of {name}");
        assert_eq!(
            got.field_metadata_free(),
            want.field_metadata_free(),
            "values of {name}"
        );
        let log_field = log.schema().field_with_name(name).unwrap().clone();
        assert_eq!(log_field.metadata(), field.metadata(), "metadata of {name}");
    }
    let ops = log.column_by_name(OP).unwrap().as_string::<i32>();
    assert!((0..3).all(|i| ops.value(i) == "insert"));
    assert_eq!(log.column_by_name(UNCHANGED).unwrap().null_count(), 3);
    db.drop().await;
}

/// Compares values only.
trait Values {
    fn field_metadata_free(&self) -> Vec<String>;
}

impl Values for std::sync::Arc<dyn Array> {
    fn field_metadata_free(&self) -> Vec<String> {
        let opts = arrow_cast::display::FormatOptions::default().with_null("NULL");
        match arrow_cast::display::ArrayFormatter::try_new(self.as_ref(), &opts) {
            Ok(f) => (0..self.len()).map(|i| f.value(i).to_string()).collect(),
            // Types the formatter does not print (durations): the debug
            // form of each value.
            Err(_) => (0..self.len())
                .map(|i| format!("{:?}", self.slice(i, 1)))
                .collect(),
        }
    }
}

/// Updates, deletes and key changes: a key change is a delete with the
/// old row and an insert, in the transaction's order (H-MY-09: the key
/// change as the last statement of a transaction is not lost).
#[tokio::test(flavor = "multi_thread")]
async fn updates_deletes_and_key_changes_keep_their_order() {
    let _g = SERVER.lock().await;
    let Some(mut db) = Db::new().await else {
        return;
    };
    db.exec("CREATE TABLE k (id int PRIMARY KEY, v varchar(10) NOT NULL)")
        .await;
    let src = source(&db, "keys");
    let from = src.start_position().await.unwrap();
    db.exec(
        "INSERT INTO k VALUES (1, 'a'), (2, 'b');
         START TRANSACTION;
         UPDATE k SET v = 'c' WHERE id = 1;
         DELETE FROM k WHERE id = 2;
         UPDATE k SET id = 10 WHERE id = 1;
         COMMIT",
    )
    .await;
    let table = format!("{}.k", db.name);
    let mut reader = src.open(&from, std::slice::from_ref(&table)).await.unwrap();
    let first = next_tx(&mut reader).await;
    assert_eq!(first.tables, vec![table.clone()]);
    assert_eq!(
        first.ops(),
        vec![format!("{table}:insert"), format!("{table}:insert")]
    );
    let second = next_tx(&mut reader).await;
    assert!(second.tables.is_empty(), "the shape did not change");
    assert_eq!(
        second.ops(),
        ["update", "delete", "delete", "insert"]
            .map(|o| format!("{table}:{o}"))
            .to_vec()
    );
    let b = concat(
        &second
            .rows
            .iter()
            .map(|(_, b)| b.clone())
            .collect::<Vec<_>>(),
    );
    let ids = b.column_by_name("id").unwrap().field_metadata_free();
    let vs = b.column_by_name("v").unwrap().field_metadata_free();
    assert_eq!(ids, ["1", "2", "1", "10"]);
    assert_eq!(
        vs,
        ["c", "b", "c", "c"],
        "a delete carries the whole old row"
    );
    assert!(second.xid.as_deref().unwrap().contains(':'));
    assert!(second.commit_micros.is_some());
    assert_eq!(
        src.compare(&first.position, &second.position).unwrap(),
        std::cmp::Ordering::Less
    );
    db.drop().await;
}

/// A transaction over two tables comes whole, its tables in its order,
/// one commit at its end; a reader opened at a commit position sends only
/// what came after it, nothing twice (rule R1).
#[tokio::test(flavor = "multi_thread")]
async fn a_reader_resumes_after_a_commit_and_repeats_nothing() {
    let _g = SERVER.lock().await;
    let Some(mut db) = Db::new().await else {
        return;
    };
    db.exec(
        "CREATE TABLE a (id int PRIMARY KEY);
         CREATE TABLE b (id int PRIMARY KEY);
         CREATE TABLE other (id int PRIMARY KEY)",
    )
    .await;
    let src = source(&db, "resume");
    let from = src.start_position().await.unwrap();
    db.exec(
        "START TRANSACTION;
         INSERT INTO a VALUES (1);
         INSERT INTO b VALUES (1);
         INSERT INTO a VALUES (2);
         COMMIT;
         INSERT INTO other VALUES (1);
         INSERT INTO b VALUES (2)",
    )
    .await;
    let tables = [format!("{}.a", db.name), format!("{}.b", db.name)];
    let (ta, tb) = (&tables[0], &tables[1]);
    let mut reader = src.open(&from, &tables).await.unwrap();
    let first = next_tx(&mut reader).await;
    assert_eq!(
        first.ops(),
        vec![
            format!("{ta}:insert"),
            format!("{tb}:insert"),
            format!("{ta}:insert")
        ]
    );
    let second = next_tx(&mut reader).await;
    assert_eq!(second.ops(), vec![format!("{tb}:insert")]);
    drop(reader);

    let mut again = src.open(&first.position, &tables).await.unwrap();
    let resumed = next_tx(&mut again).await;
    assert_eq!(resumed.ops(), second.ops());
    assert_eq!(resumed.position, second.position);
    db.drop().await;
}

/// Transactions of tables nobody captures move the position, reported
/// as idle, so a quiet table on a busy server moves its head.
#[tokio::test(flavor = "multi_thread")]
async fn other_tables_move_the_position_as_idle() {
    let _g = SERVER.lock().await;
    let Some(mut db) = Db::new().await else {
        return;
    };
    db.exec("CREATE TABLE quiet (id int PRIMARY KEY);\nCREATE TABLE busy (id int PRIMARY KEY)")
        .await;
    let src = source(&db, "idle");
    let from = src.start_position().await.unwrap();
    db.exec("INSERT INTO busy VALUES (1);\nINSERT INTO busy VALUES (2)")
        .await;
    let after = src.start_position().await.unwrap();
    let mut reader = src
        .open(&from, &[format!("{}.quiet", db.name)])
        .await
        .unwrap();
    let reached = idle_past(&mut reader, &src, &after).await;
    assert_eq!(
        src.compare(&reached, &after).unwrap(),
        std::cmp::Ordering::Equal
    );
    db.drop().await;
}

/// A column added while the reader streams arrives as a new shape before
/// the first rows that have it, from the table map, no DDL parsed (H-MY-03).
#[tokio::test(flavor = "multi_thread")]
async fn a_new_column_arrives_as_a_new_shape() {
    let _g = SERVER.lock().await;
    let Some(mut db) = Db::new().await else {
        return;
    };
    db.exec("CREATE TABLE s (id int PRIMARY KEY, a int)").await;
    let src = source(&db, "shape");
    let from = src.start_position().await.unwrap();
    db.exec(
        "INSERT INTO s VALUES (1, 1);
         ALTER TABLE s ADD COLUMN b decimal(6,2) NOT NULL DEFAULT 1.50;
         INSERT INTO s VALUES (2, 2, 3.25)",
    )
    .await;
    let table = format!("{}.s", db.name);
    let mut reader = src.open(&from, std::slice::from_ref(&table)).await.unwrap();
    let first = next_tx(&mut reader).await;
    assert_eq!(first.rows[0].1.num_columns(), 2 + 2);
    let second = next_tx(&mut reader).await;
    assert_eq!(
        second.tables,
        vec![table.clone()],
        "the new shape is announced"
    );
    let b = &second.rows[0].1;
    assert_eq!(
        b.column_by_name("b").unwrap().field_metadata_free(),
        ["3.25"]
    );
    db.drop().await;
}

/// Compressed transactions (`binlog_transaction_compression`) read the
/// same as plain ones (H-MY-08).
#[tokio::test(flavor = "multi_thread")]
async fn compressed_transactions_read_the_same() {
    let _g = SERVER.lock().await;
    let Some(mut db) = Db::new().await else {
        return;
    };
    db.exec("CREATE TABLE z (id int PRIMARY KEY, v longtext)")
        .await;
    let src = source(&db, "zstd").with_limits(BatchLimits {
        rows: 1000,
        bytes: 1 << 20,
    });
    let from = src.start_position().await.unwrap();
    db.exec(
        "SET SESSION binlog_transaction_compression = ON;
         INSERT INTO z SELECT n, REPEAT('v', 5000) FROM (WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 3000) SELECT n FROM r) q;
         SET SESSION binlog_transaction_compression = OFF",
    )
    .await;
    let table = format!("{}.z", db.name);
    let mut reader = src.open(&from, std::slice::from_ref(&table)).await.unwrap();
    let tx = next_tx(&mut reader).await;
    let total: usize = tx.rows.iter().map(|(_, b)| b.num_rows()).sum();
    assert_eq!(total, 3000);
    assert!(
        tx.rows.len() > 1,
        "the byte limit cut the transaction in batches"
    );
    db.drop().await;
}

/// A `binlog_checksum` changed while the reader streams: each binlog
/// file is read with the checksum its format description names (H-MY-02).
#[tokio::test(flavor = "multi_thread")]
async fn a_checksum_change_while_streaming_is_read() {
    let _g = SERVER.lock().await;
    let Some(mut db) = Db::new().await else {
        return;
    };
    db.exec("CREATE TABLE c (id int PRIMARY KEY)").await;
    let src = source(&db, "crc");
    let from = src.start_position().await.unwrap();
    let table = format!("{}.c", db.name);
    let mut reader = src.open(&from, std::slice::from_ref(&table)).await.unwrap();
    db.exec("INSERT INTO c VALUES (1)").await;
    assert_eq!(next_tx(&mut reader).await.ops().len(), 1);
    db.exec("SET GLOBAL binlog_checksum = NONE;\nINSERT INTO c VALUES (2)")
        .await;
    let second = next_tx(&mut reader).await;
    db.exec("SET GLOBAL binlog_checksum = CRC32;\nINSERT INTO c VALUES (3)")
        .await;
    let third = next_tx(&mut reader).await;
    assert_eq!(second.ops().len() + third.ops().len(), 2);
    db.drop().await;
}

/// A position whose binlogs are purged is a log gap, never a silent
/// start from what is left (I4).
#[tokio::test(flavor = "multi_thread")]
async fn purged_binlogs_are_a_log_gap() {
    let _g = SERVER.lock().await;
    let Some(mut db) = Db::new().await else {
        return;
    };
    db.exec("CREATE TABLE p (id int PRIMARY KEY)").await;
    let src = source(&db, "purged");
    let from = src.start_position().await.unwrap();
    db.exec("INSERT INTO p VALUES (1);\nFLUSH BINARY LOGS")
        .await;
    let file = db.query("SHOW BINARY LOG STATUS").await[0][0]
        .clone()
        .unwrap();
    db.exec(&format!("PURGE BINARY LOGS TO '{file}'")).await;
    let err = src
        .open(&from, &[format!("{}.p", db.name)])
        .await
        .unwrap_err();
    assert!(matches!(err, CoreError::LogGap(_)), "{err}");
    assert!(!err.is_retryable());
    db.drop().await;
}

/// A position with transactions the server never ran (another server,
/// errant transactions on a promoted replica) is a log gap too.
#[tokio::test(flavor = "multi_thread")]
async fn a_position_from_another_server_is_a_log_gap() {
    let _g = SERVER.lock().await;
    let Some(db) = Db::new().await else {
        return;
    };
    let src = source(&db, "errant");
    let from = src.start_position().await.unwrap();
    let errant = format!("{from},00000000-0000-0000-0000-0000000000ab:1-3");
    let err = src.open(&errant, &[]).await.unwrap_err();
    assert!(matches!(err, CoreError::LogGap(_)), "{err}");
    db.drop().await;
}

/// An XA transaction stops the reader with the reason, instead of rows
/// a later rollback may undo (H-MY-01).
#[tokio::test(flavor = "multi_thread")]
async fn an_xa_transaction_stops_the_reader() {
    let _g = SERVER.lock().await;
    let Some(mut db) = Db::new().await else {
        return;
    };
    db.exec("CREATE TABLE x (id int PRIMARY KEY)").await;
    let src = source(&db, "xa");
    let from = src.start_position().await.unwrap();
    db.exec(
        "XA START 'dexa1';
         INSERT INTO x VALUES (1);
         XA END 'dexa1';
         XA PREPARE 'dexa1';
         XA ROLLBACK 'dexa1'",
    )
    .await;
    let mut reader = src.open(&from, &[format!("{}.x", db.name)]).await.unwrap();
    let err = loop {
        match tokio::time::timeout(Duration::from_secs(20), reader.next())
            .await
            .unwrap()
        {
            Ok(LogEvent::Idle { .. }) => {}
            Ok(other) => panic!("rows of an XA transaction were sent: {other:?}"),
            Err(e) => break e,
        }
    };
    assert!(matches!(err, CoreError::Invalid(_)), "{err}");
    assert!(err.to_string().contains("H-MY-01"), "{err}");
    db.drop().await;
}

/// A session that logs a statement as SQL stops the reader: its rows are
/// not in the binlog.
#[tokio::test(flavor = "multi_thread")]
async fn a_statement_logged_as_sql_stops_the_reader() {
    let _g = SERVER.lock().await;
    let Some(mut db) = Db::new().await else {
        return;
    };
    db.exec("CREATE TABLE q (id int PRIMARY KEY)").await;
    let src = source(&db, "stmt");
    let from = src.start_position().await.unwrap();
    db.exec(
        "SET SESSION binlog_format = 'STATEMENT';
         INSERT INTO q VALUES (1);
         SET SESSION binlog_format = 'ROW'",
    )
    .await;
    let mut reader = src.open(&from, &[format!("{}.q", db.name)]).await.unwrap();
    let err = loop {
        match tokio::time::timeout(Duration::from_secs(20), reader.next())
            .await
            .unwrap()
        {
            Ok(LogEvent::Idle { .. }) => {}
            Ok(other) => panic!("unexpected {other:?}"),
            Err(e) => break e,
        }
    };
    assert!(err.to_string().contains("STATEMENT"), "{err}");
    db.drop().await;
}

/// The preflight names every setting the server lacks.
#[tokio::test(flavor = "multi_thread")]
async fn the_preflight_names_what_to_change() {
    let _g = SERVER.lock().await;
    let Some(mut db) = Db::new().await else {
        return;
    };
    let src = source(&db, "preflight");
    db.exec("SET GLOBAL binlog_row_metadata = MINIMAL").await;
    let err = src.start_position().await.unwrap_err();
    db.exec("SET GLOBAL binlog_row_metadata = FULL").await;
    assert!(matches!(err, CoreError::Invalid(_)), "{err}");
    assert!(err.to_string().contains("binlog_row_metadata"), "{err}");
    db.drop().await;
}

/// A zero date fails the log read as it fails the scheduled read
/// (H-MY-07): no value is invented.
#[tokio::test(flavor = "multi_thread")]
async fn a_zero_date_fails_as_in_the_scheduled_read() {
    let _g = SERVER.lock().await;
    let Some(mut db) = Db::new().await else {
        return;
    };
    db.exec("CREATE TABLE zd (id int PRIMARY KEY, d date)")
        .await;
    let src = source(&db, "zero");
    let from = src.start_position().await.unwrap();
    db.exec(
        "SET SESSION sql_mode = '';
         INSERT INTO zd VALUES (1, '0000-00-00')",
    )
    .await;
    let mut reader = src.open(&from, &[format!("{}.zd", db.name)]).await.unwrap();
    let err = loop {
        match tokio::time::timeout(Duration::from_secs(20), reader.next())
            .await
            .unwrap()
        {
            Ok(LogEvent::Idle { .. } | LogEvent::Table(_)) => {}
            Ok(other) => panic!("a zero date was sent: {other:?}"),
            Err(e) => break e,
        }
    };
    assert!(err.to_string().contains("zero date"), "{err}");
    db.drop().await;
}

/// Tagged GTIDs of MySQL 8.4 are positions like any other.
#[tokio::test(flavor = "multi_thread")]
async fn tagged_transactions_are_captured() {
    let _g = SERVER.lock().await;
    let Some(mut db) = Db::new().await else {
        return;
    };
    let version = db.query("SELECT VERSION()").await[0][0].clone().unwrap();
    if version.starts_with("8.0") {
        return;
    }
    db.exec("CREATE TABLE g (id int PRIMARY KEY)").await;
    let src = source(&db, "tagged");
    let from = src.start_position().await.unwrap();
    db.exec(
        "SET gtid_next = 'AUTOMATIC:dexa_test';
         INSERT INTO g VALUES (1);
         SET gtid_next = 'AUTOMATIC'",
    )
    .await;
    let mut reader = src.open(&from, &[format!("{}.g", db.name)]).await.unwrap();
    let tx = next_tx(&mut reader).await;
    assert!(
        tx.xid.as_deref().unwrap().contains(":dexa_test:"),
        "{:?}",
        tx.xid
    );
    assert!(tx.position.contains(":dexa_test:"), "{}", tx.position);
    let executed = src.start_position().await.unwrap();
    assert_eq!(
        src.compare(&tx.position, &executed).unwrap(),
        std::cmp::Ordering::Equal
    );
    db.drop().await;
}

/// A table of a non transactional engine commits with a `COMMIT` query,
/// not an XID event; its rows still come as a whole transaction.
#[tokio::test(flavor = "multi_thread")]
async fn a_non_transactional_table_commits_too() {
    let _g = SERVER.lock().await;
    let Some(mut db) = Db::new().await else {
        return;
    };
    db.exec("CREATE TABLE my (id int PRIMARY KEY) ENGINE = MyISAM")
        .await;
    let src = source(&db, "myisam");
    let from = src.start_position().await.unwrap();
    db.exec("INSERT INTO my VALUES (1);\nINSERT INTO my VALUES (2)")
        .await;
    let table = format!("{}.my", db.name);
    let mut reader = src.open(&from, std::slice::from_ref(&table)).await.unwrap();
    let first = next_tx(&mut reader).await;
    let second = next_tx(&mut reader).await;
    assert_eq!(first.ops(), vec![format!("{table}:insert")]);
    assert_eq!(second.ops(), vec![format!("{table}:insert")]);
    assert_ne!(first.position, second.position);
    db.drop().await;
}
