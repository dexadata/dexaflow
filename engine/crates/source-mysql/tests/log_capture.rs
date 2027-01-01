//! The binlog reader of log capture (#3188) against a real server: the
//! same Arrow as the scheduled read for every type, whole transactions in
//! commit order, resume at a commit edge, shape changes from the binlog,
//! compressed transactions, checksum changes, gaps and refusals. Each test
//! names the hazard of the catalogue it covers.
//!
//! The server needs `gtid_mode=ON` and `binlog_row_metadata=FULL`; some
//! tests change global settings, so every test holds one lock, shared
//! with other processes through a file.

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

/// Holds the server for one test: against the other tests of this binary,
/// and against other processes running these tests at once (mutation
/// testing runs several), since some tests change global settings.
struct ServerLock {
    _local: tokio::sync::MutexGuard<'static, ()>,
    _file: std::fs::File,
}

async fn server_lock() -> ServerLock {
    // Once a reader went silent the rest fail before they wait for the
    // server, which a silent reader of another process may hold.
    assert!(
        !SILENT.load(std::sync::atomic::Ordering::Relaxed),
        "an earlier reader went silent"
    );
    let local = SERVER.lock().await;
    let path = std::env::temp_dir().join("dexaflow-mysql-log-capture.lock");
    let file = tokio::task::spawn_blocking(move || {
        let f = std::fs::File::create(path).unwrap();
        f.lock().unwrap();
        f
    })
    .await
    .unwrap();
    ServerLock {
        _local: local,
        _file: file,
    }
}

/// How long one reader of a test may take for all it reads.
const READ_FOR: Duration = Duration::from_secs(10);

/// Set once a reader of this binary went silent past its deadline: the
/// tests after it fail at once, so a change that silences the reader
/// fails the suite in one deadline, not one per test.
static SILENT: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// A reader whose reads end by a deadline, idle reports included.
#[derive(Debug)]
struct Timed {
    reader: MySqlLogReader,
    until: tokio::time::Instant,
}

impl Timed {
    async fn next(&mut self) -> Result<LogEvent, CoreError> {
        use std::sync::atomic::Ordering;
        assert!(
            !SILENT.load(Ordering::Relaxed),
            "an earlier reader went silent"
        );
        if let Ok(e) = tokio::time::timeout_at(self.until, self.reader.next()).await {
            e
        } else {
            SILENT.store(true, Ordering::Relaxed);
            panic!("the reader gave nothing that ends the test in {READ_FOR:?}")
        }
    }
}

async fn open(src: &MySqlLogSource, from: &str, tables: &[String]) -> Result<Timed, CoreError> {
    Ok(Timed {
        reader: src.open(from, tables).await?,
        until: tokio::time::Instant::now() + READ_FOR,
    })
}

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

async fn next_tx(reader: &mut Timed) -> Tx {
    let mut tx = Tx::default();
    let mut begun = None;
    loop {
        let e = tokio::time::timeout(Duration::from_secs(20), reader.next())
            .await
            .expect("the reader sent nothing for 20 s")
            .unwrap();
        match e {
            LogEvent::Table(t) => tx.tables.push(t.table),
            LogEvent::Begin {
                position,
                commit_micros,
                xid,
            } => {
                assert!(begun.is_none(), "a transaction began inside another");
                begun = Some(position);
                tx.xid = xid;
                tx.commit_micros = commit_micros;
            }
            LogEvent::Rows { table, batch } => {
                assert!(begun.is_some(), "rows outside a transaction");
                tx.rows.push((table, batch));
            }
            LogEvent::Commit { position } => {
                assert_eq!(
                    begun.as_deref(),
                    Some(position.as_str()),
                    "the commit its begin gave"
                );
                tx.position = position;
                return tx;
            }
            LogEvent::Idle { .. } => assert!(begun.is_none(), "idle inside a transaction"),
            other => panic!("not expected here: {other:?}"),
        }
    }
}

/// Reads idle reports until one is at or past `position`.
async fn idle_past(reader: &mut Timed, src: &MySqlLogSource, position: &str) -> String {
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
INSERT INTO t (id, i24, u24) VALUES (2, 8388607, 5);
INSERT INTO t (id, d2, f64, js, vc, bn) VALUES (3, 0.01, 1e-16, '\"s\"', '', 0x000000)";

/// The log path and the scheduled read give the same Arrow for every
/// type of the type table (H-MY-07 and the R3 rule: the same table read by
/// snapshot and by stream gives the same schema).
#[tokio::test(flavor = "multi_thread")]
async fn the_log_gives_the_arrow_of_the_scheduled_read() {
    let _g = server_lock().await;
    let Some(mut db) = Db::new().await else {
        return;
    };
    db.exec(TYPES).await;
    let src = source(&db, "types");
    let from = src.start_position().await.unwrap();
    db.exec(ROWS).await;
    let table = format!("{}.t", db.name);
    let mut reader = open(&src, &from, std::slice::from_ref(&table))
        .await
        .unwrap();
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
    let _g = server_lock().await;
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
    let mut reader = open(&src, &from, std::slice::from_ref(&table))
        .await
        .unwrap();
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
    let _g = server_lock().await;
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
    let mut reader = open(&src, &from, &tables).await.unwrap();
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

    let mut again = open(&src, &first.position, &tables).await.unwrap();
    let resumed = next_tx(&mut again).await;
    assert_eq!(resumed.ops(), second.ops());
    assert_eq!(resumed.position, second.position);
    db.drop().await;
}

/// Transactions of tables nobody captures move the position, reported
/// as idle, so a quiet table on a busy server moves its head.
#[tokio::test(flavor = "multi_thread")]
async fn other_tables_move_the_position_as_idle() {
    let _g = server_lock().await;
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
    let mut reader = open(&src, &from, &[format!("{}.quiet", db.name)])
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
    let _g = server_lock().await;
    let Some(mut db) = Db::new().await else {
        return;
    };
    db.exec("CREATE TABLE s (id int PRIMARY KEY, a int)").await;
    let src = source(&db, "shape");
    let from = src.start_position().await.unwrap();
    db.exec(
        "INSERT INTO s VALUES (1, 1);
         ALTER TABLE s ADD COLUMN b decimal(6,2) NOT NULL DEFAULT 1.50;
         INSERT INTO s VALUES (2, 2, 3.25);
         ALTER TABLE s DROP COLUMN a;
         INSERT INTO s VALUES (3, 4);
         ALTER TABLE s MODIFY b decimal(12,4);
         INSERT INTO s VALUES (4, 5)",
    )
    .await;
    let table = format!("{}.s", db.name);
    let mut reader = open(&src, &from, std::slice::from_ref(&table))
        .await
        .unwrap();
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
    let third = next_tx(&mut reader).await;
    assert_eq!(third.tables, vec![table.clone()], "a dropped column");
    let b = &third.rows[0].1;
    assert!(b.column_by_name("a").is_none());
    assert_eq!(
        b.column_by_name("b").unwrap().field_metadata_free(),
        ["4.00"]
    );
    let fourth = next_tx(&mut reader).await;
    assert_eq!(fourth.tables, vec![table.clone()], "a wider type");
    let b = &fourth.rows[0].1;
    assert_eq!(
        b.schema().field_with_name("b").unwrap().data_type(),
        &arrow_schema::DataType::Decimal128(12, 4)
    );
    db.drop().await;
}

/// Compressed transactions (`binlog_transaction_compression`) read the
/// same as plain ones (H-MY-08).
#[tokio::test(flavor = "multi_thread")]
async fn compressed_transactions_read_the_same() {
    let _g = server_lock().await;
    let Some(mut db) = Db::new().await else {
        return;
    };
    db.exec("CREATE TABLE z (id int PRIMARY KEY, v longtext)")
        .await;
    let src = source(&db, "zstd").with_limits(BatchLimits {
        rows: 1000,
        bytes: 1 << 20,
        ..BatchLimits::default()
    });
    let from = src.start_position().await.unwrap();
    db.exec(
        "SET SESSION binlog_transaction_compression = ON;
         INSERT INTO z SELECT n, REPEAT('v', 5000) FROM (WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 3000) SELECT n FROM r) q;
         SET SESSION binlog_transaction_compression = OFF",
    )
    .await;
    let table = format!("{}.z", db.name);
    let mut reader = open(&src, &from, std::slice::from_ref(&table))
        .await
        .unwrap();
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
    let _g = server_lock().await;
    let Some(mut db) = Db::new().await else {
        return;
    };
    db.exec("CREATE TABLE c (id int PRIMARY KEY)").await;
    let src = source(&db, "crc");
    let from = src.start_position().await.unwrap();
    let table = format!("{}.c", db.name);
    let mut reader = open(&src, &from, std::slice::from_ref(&table))
        .await
        .unwrap();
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
    let _g = server_lock().await;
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
    let err = open(&src, &from, &[format!("{}.p", db.name)])
        .await
        .unwrap_err();
    assert!(matches!(err, CoreError::LogGap(_)), "{err}");
    assert!(!err.is_retryable());
    assert!(err.to_string().contains("take a new snapshot"), "{err}");
    db.drop().await;
}

/// A position with transactions the server never ran (another server,
/// errant transactions on a promoted replica) is a log gap too.
#[tokio::test(flavor = "multi_thread")]
async fn a_position_from_another_server_is_a_log_gap() {
    let _g = server_lock().await;
    let Some(db) = Db::new().await else {
        return;
    };
    let src = source(&db, "errant");
    let from = src.start_position().await.unwrap();
    let errant = format!("{from},00000000-0000-0000-0000-0000000000ab:1-3");
    let err = open(&src, &errant, &[]).await.unwrap_err();
    assert!(matches!(err, CoreError::LogGap(_)), "{err}");
    assert!(err.to_string().contains("failover"), "{err}");
    db.drop().await;
}

/// An XA transaction stops the reader with the reason, instead of rows
/// a later rollback may undo (H-MY-01).
#[tokio::test(flavor = "multi_thread")]
async fn an_xa_transaction_stops_the_reader() {
    let _g = server_lock().await;
    let Some(mut db) = Db::new().await else {
        return;
    };
    db.exec("CREATE TABLE x (id int PRIMARY KEY);\nCREATE TABLE y (id int PRIMARY KEY)")
        .await;
    let src = source(&db, "xa");
    let from = src.start_position().await.unwrap();
    // XA transactions of a table nobody captures pass, both phases and
    // one phase; then one on the captured table stops the reader.
    db.exec(
        "XA START 'other1';
         INSERT INTO y VALUES (1);
         XA END 'other1';
         XA PREPARE 'other1';
         XA COMMIT 'other1';
         XA START 'other2';
         INSERT INTO y VALUES (2);
         XA END 'other2';
         XA COMMIT 'other2' ONE PHASE;
         INSERT INTO x VALUES (10);
         XA START 'dexa1';
         INSERT INTO x VALUES (1);
         XA END 'dexa1';
         XA PREPARE 'dexa1';
         XA ROLLBACK 'dexa1'",
    )
    .await;
    let table = format!("{}.x", db.name);
    let mut reader = open(&src, &from, std::slice::from_ref(&table))
        .await
        .unwrap();
    assert_eq!(
        next_tx(&mut reader).await.ops(),
        vec![format!("{table}:insert")]
    );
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
    assert!(err.to_string().contains(&table), "{err}");
    db.drop().await;
}

/// A session that logs a statement as SQL stops the reader: its rows are
/// not in the binlog.
#[tokio::test(flavor = "multi_thread")]
async fn a_statement_logged_as_sql_stops_the_reader() {
    let _g = server_lock().await;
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
    let mut reader = open(&src, &from, &[format!("{}.q", db.name)])
        .await
        .unwrap();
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
    let _g = server_lock().await;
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
    let _g = server_lock().await;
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
    let mut reader = open(&src, &from, &[format!("{}.zd", db.name)])
        .await
        .unwrap();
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
    let _g = server_lock().await;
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
    let mut reader = open(&src, &from, &[format!("{}.g", db.name)])
        .await
        .unwrap();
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
    let _g = server_lock().await;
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
    let mut reader = open(&src, &from, std::slice::from_ref(&table))
        .await
        .unwrap();
    let first = next_tx(&mut reader).await;
    let second = next_tx(&mut reader).await;
    assert_eq!(first.ops(), vec![format!("{table}:insert")]);
    assert_eq!(second.ops(), vec![format!("{table}:insert")]);
    assert_ne!(first.position, second.position);
    db.drop().await;
}

/// Statements that change rows of a captured table without row events
/// are named to the driver: a truncate inside its transaction, the rest
/// as a hold of that table alone. The capture goes on for the others; a
/// table under a held name again is announced anew and its rows follow,
/// and the same statements on a table that is not captured do nothing.
#[tokio::test(flavor = "multi_thread")]
async fn dropping_truncating_or_renaming_a_captured_table_is_named() {
    let _g = server_lock().await;
    let Some(mut db) = Db::new().await else {
        return;
    };
    let other = format!("{}_x", db.name);
    // The statement, whether the table is still there to write to, and
    // what the reader says.
    for (n, (statement, there, want)) in [
        ("DROP TABLE c0", false, "held gone"),
        ("TRUNCATE TABLE c1", true, "truncated"),
        (
            "RENAME TABLE c2 TO c2_old",
            false,
            "held gone: renamed to {schema}.c2_old",
        ),
        (
            "ALTER TABLE c3 RENAME TO c3_old",
            false,
            "held gone: renamed to {schema}.c3_old",
        ),
        (
            "ALTER TABLE c4 TRUNCATE PARTITION p0",
            true,
            "held rows removed without a log record",
        ),
        ("DROP DATABASE {other}", false, "held gone"),
        (
            "CREATE TABLE c6_gho LIKE c6;\nRENAME TABLE c6 TO c6_del, c6_gho TO c6",
            true,
            "held replaced",
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let (schema, ddl) = if statement.contains("{other}") {
            (other.clone(), statement.replace("{other}", &other))
        } else {
            (db.name.clone(), statement.to_string())
        };
        let want = want.replace("{schema}", &schema);
        let table = format!("{schema}.c{n}");
        let keep = format!("{}.keep{n}", db.name);
        db.exec(&format!(
            "CREATE DATABASE IF NOT EXISTS {other};
             CREATE TABLE {table} (id int PRIMARY KEY) PARTITION BY HASH (id) PARTITIONS 2;
             CREATE TABLE {keep} (id int PRIMARY KEY);
             CREATE TABLE {schema}.free{n} (id int PRIMARY KEY)"
        ))
        .await;
        let src = source(&db, &format!("ddl{n}"));
        let from = src.start_position().await.unwrap();
        db.exec(&format!(
            "INSERT INTO {table} VALUES (1);
             DROP TABLE {schema}.free{n};
             INSERT INTO {table} VALUES (2);
             {ddl};
             {}
             INSERT INTO {keep} VALUES (1)",
            if there {
                format!("INSERT INTO {table} VALUES (3);")
            } else {
                String::new()
            }
        ))
        .await;
        let tables = [table.clone(), keep.clone()];
        let mut reader = open(&src, &from, &tables).await.unwrap();
        assert_eq!(
            next_tx(&mut reader).await.ops(),
            vec![format!("{table}:insert")]
        );
        assert_eq!(
            next_tx(&mut reader).await.ops(),
            vec![format!("{table}:insert")],
            "dropping another table does nothing"
        );
        let mut said = Vec::new();
        loop {
            match tokio::time::timeout(Duration::from_secs(20), reader.next())
                .await
                .expect("the reader sent nothing for 20 s")
                .unwrap_or_else(|e| panic!("{ddl}: {e}"))
            {
                LogEvent::Idle { .. } => {}
                // After a hold, a table under the name again is announced
                // anew before its rows.
                LogEvent::Table(t) => {
                    if t.table == table && said.iter().any(|s: &String| s.starts_with("held")) {
                        said.push(format!("table {}", t.table));
                    }
                }
                LogEvent::Begin { .. } => said.push("begin".to_string()),
                LogEvent::Truncated { table: t } => said.push(format!("truncated {t}")),
                LogEvent::Held { table: t, reason } => said.push(format!("held {t} {reason}")),
                LogEvent::Rows { table: t, .. } => said.push(format!("rows {t}")),
                LogEvent::Commit { .. } => {
                    said.push("commit".to_string());
                    if said.iter().any(|s| *s == format!("rows {keep}")) {
                        break;
                    }
                }
            }
        }
        let after = [
            "begin".to_string(),
            format!("rows {keep}"),
            "commit".to_string(),
        ];
        let mut expected = if want == "truncated" {
            vec![
                "begin".to_string(),
                format!("truncated {table}"),
                "commit".to_string(),
                "begin".to_string(),
                format!("rows {table}"),
                "commit".to_string(),
            ]
        } else {
            let (_, reason) = want.split_once(' ').unwrap();
            let mut held = vec![format!("held {table} {reason}")];
            if there {
                held.extend([
                    format!("table {table}"),
                    "begin".to_string(),
                    format!("rows {table}"),
                    "commit".to_string(),
                ]);
            }
            held
        };
        expected.extend(after);
        assert_eq!(said, expected, "{ddl}");
    }
    db.drop().await;
}

/// A `TIMESTAMP` written from a session in another time zone reads in UTC,
/// as the scheduled read gives it.
#[tokio::test(flavor = "multi_thread")]
async fn timestamps_read_in_utc_from_any_session_time_zone() {
    let _g = server_lock().await;
    let Some(mut db) = Db::new().await else {
        return;
    };
    db.exec("CREATE TABLE tz (id int PRIMARY KEY, ts timestamp(6) NULL, dt datetime(6), ts3 timestamp(3) NULL, ts1 timestamp(1) NULL)")
        .await;
    let src = source(&db, "tz");
    let from = src.start_position().await.unwrap();
    db.exec(
        "SET time_zone = '+05:30';
         INSERT INTO tz VALUES (1, '2026-12-31 05:30:00.250000', '2026-12-31 05:30:00.250000', '2026-12-31 05:30:00.5', '1970-01-01 05:30:01.5');
         SET time_zone = '+00:00'",
    )
    .await;
    let table = format!("{}.tz", db.name);
    let mut reader = open(&src, &from, std::slice::from_ref(&table))
        .await
        .unwrap();
    let tx = next_tx(&mut reader).await;
    let log = &tx.rows[0].1;
    let batch_source = db.source(one_conn());
    let plan = batch_source.plan(&full(db.table("tz"))).await.unwrap();
    let read = concat(&read_all(&batch_source, &plan).await);
    for col in ["ts", "dt", "ts3", "ts1"] {
        assert_eq!(
            log.column_by_name(col).unwrap().field_metadata_free(),
            read.column_by_name(col).unwrap().field_metadata_free(),
            "{col}"
        );
    }
    let ts = log.column_by_name("ts").unwrap().field_metadata_free();
    assert!(
        ts[0].contains("2026-12-31T00:00:00.250"),
        "the instant, in UTC: {ts:?}"
    );
    db.drop().await;
}

/// The server sends a compressed transaction as one event: one over the
/// reader's memory budget is refused with the settings to change, never
/// held past it.
#[tokio::test(flavor = "multi_thread")]
async fn a_compressed_transaction_over_the_budget_is_refused() {
    let _g = server_lock().await;
    let Some(mut db) = Db::new().await else {
        return;
    };
    db.exec("CREATE TABLE zb (id int PRIMARY KEY, v varchar(100))")
        .await;
    let src = source(&db, "zbudget").with_memory_budget(64 << 10);
    let from = src.start_position().await.unwrap();
    db.exec(
        "SET SESSION binlog_transaction_compression = ON;
         INSERT INTO zb SELECT n, SHA2(n, 256) FROM (WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 5000) SELECT n FROM r) q;
         SET SESSION binlog_transaction_compression = OFF",
    )
    .await;
    let table = format!("{}.zb", db.name);
    let mut reader = open(&src, &from, std::slice::from_ref(&table))
        .await
        .unwrap();
    let err = loop {
        match tokio::time::timeout(Duration::from_secs(20), reader.next())
            .await
            .expect("the reader sent nothing for 20 s")
        {
            Ok(LogEvent::Idle { .. }) => {}
            Ok(other) => panic!("expected a refusal, got {other:?}"),
            Err(e) => break e,
        }
    };
    assert!(matches!(err, CoreError::Invalid(_)), "{err}");
    assert!(
        err.to_string().contains("binlog_transaction_compression"),
        "{err}"
    );
    db.drop().await;
}

/// A user with only the grant the module documents reads the log:
/// `REPLICATION SLAVE`, nothing on the tables (their snapshot is a
/// scheduled read, which needs `SELECT`).
#[tokio::test(flavor = "multi_thread")]
async fn the_documented_grants_are_enough() {
    let _g = server_lock().await;
    let Some(mut db) = Db::new().await else {
        return;
    };
    let user = format!("{}_cap", db.name);
    db.exec(&format!(
        "CREATE TABLE g (id int PRIMARY KEY);
         DROP USER IF EXISTS '{user}'@'%';
         CREATE USER '{user}'@'%' IDENTIFIED BY 'capture-pw';
         GRANT REPLICATION SLAVE ON *.* TO '{user}'@'%'"
    ))
    .await;
    let mut config = db.config.clone();
    config.user.clone_from(&user);
    config.password = "capture-pw".into();
    let src = MySqlLogSource::new(config, &format!("{}_grants", db.name))
        .with_heartbeat(Duration::from_millis(500));
    let from = src.start_position().await.unwrap();
    db.exec("INSERT INTO g VALUES (1)").await;
    let table = format!("{}.g", db.name);
    let mut reader = open(&src, &from, std::slice::from_ref(&table))
        .await
        .unwrap();
    assert_eq!(
        next_tx(&mut reader).await.ops(),
        vec![format!("{table}:insert")]
    );
    let debug = format!("{reader:?}");
    assert!(
        debug.contains("MySqlLogReader") && debug.contains(&table),
        "{debug}"
    );
    drop(reader);
    db.exec(&format!("DROP USER '{user}'@'%'")).await;
    db.drop().await;
}

/// A dump is silent between heartbeats, so the stream reads with a
/// timeout of four heartbeats however short the connection's own is.
#[tokio::test(flavor = "multi_thread")]
async fn a_quiet_dump_outlasts_a_short_read_timeout() {
    use dexaflow_source_mysql::log::GtidSet;
    use dexaflow_source_mysql::log::binlog::{BinlogStream, DumpRequest};
    let _g = server_lock().await;
    let Some(db) = Db::new().await else {
        return;
    };
    let src = source(&db, "quiet");
    let from_text = src.start_position().await.unwrap();
    let from = GtidSet::parse(&from_text).unwrap();
    let mut config = db.config.clone();
    config.read_timeout = Duration::from_millis(300);
    let mut stream = BinlogStream::open(
        &config,
        &DumpRequest {
            server_id: src.server_id(),
            from,
            heartbeat: Duration::from_secs(1),
            report_host: "dexaflow-quiet".into(),
            max_event_bytes: 1 << 20,
        },
    )
    .await
    .unwrap();
    let debug = format!("{stream:?}");
    assert!(
        debug.contains("BinlogStream") && debug.contains("in_payload"),
        "{debug}"
    );
    let until = std::time::Instant::now() + Duration::from_millis(3500);
    let mut heartbeats = 0;
    while std::time::Instant::now() < until {
        let e = stream.next().await.unwrap();
        heartbeats += usize::from(BinlogStream::is_heartbeat(&e));
    }
    assert!(heartbeats >= 2, "{heartbeats} heartbeats");
    drop(stream);
    // The first event the dump sends fits a budget of exactly its size,
    // and not one byte less.
    let request = |max_event_bytes| DumpRequest {
        server_id: src.server_id(),
        from: GtidSet::parse(&from_text).unwrap(),
        heartbeat: Duration::from_secs(1),
        report_host: "dexaflow-quiet".into(),
        max_event_bytes,
    };
    let mut s = BinlogStream::open(&config, &request(1 << 20))
        .await
        .unwrap();
    let size = s.next().await.unwrap().header().event_size() as usize;
    drop(s);
    let mut s = BinlogStream::open(&config, &request(size)).await.unwrap();
    s.next().await.unwrap();
    drop(s);
    let mut s = BinlogStream::open(&config, &request(size - 1))
        .await
        .unwrap();
    let err = s.next().await.unwrap_err();
    assert!(err.to_string().contains("memory budget"), "{err}");
    db.drop().await;
}

/// JSON prints as the server prints it, for what only the binlog's binary
/// form holds: opaque decimals, dates, times and bytes, arrays and objects
/// past 64 KiB (the large form), and every control character.
#[tokio::test(flavor = "multi_thread")]
async fn json_prints_as_the_server_prints_it() {
    let _g = server_lock().await;
    let Some(mut db) = Db::new().await else {
        return;
    };
    db.exec("CREATE TABLE j (id int PRIMARY KEY, v json)").await;
    let src = source(&db, "json");
    let from = src.start_position().await.unwrap();
    db.exec(
        "SET time_zone = '+00:00';
         INSERT INTO j VALUES
          (1, JSON_OBJECT('d', CAST(1.50 AS DECIMAL(4,2)), 'n', CAST(-0.001 AS DECIMAL(10,4)),
                          'date', CAST('2026-12-31' AS DATE), 'dt', CAST('2026-12-31 10:11:12.5' AS DATETIME(6)),
                          'ts', CAST(TIMESTAMP '2026-12-31 10:11:12' AS DATETIME), 'tm', CAST('-10:11:12.25' AS TIME(6)),
                          'bin', CAST(x'00ff10' AS BINARY), 'bit', b'101', 'year', CAST(2026 AS YEAR))),
          (2, JSON_ARRAY(CONVERT(CONCAT(CHAR(1), CHAR(31), ' ~', CHAR(127), 'é') USING utf8mb4), CONCAT(CHAR(1), 'z'), 'a\\\"b', 'c\\\\d')),
          (3, (SELECT JSON_ARRAYAGG(REPEAT('x', 1000)) FROM (WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 80) SELECT n FROM r) q)),
          (4, (SELECT JSON_OBJECTAGG(CONCAT('k', n), REPEAT('y', 1000)) FROM (WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 80) SELECT n FROM r) q))",
    )
    .await;
    let table = format!("{}.j", db.name);
    let mut reader = open(&src, &from, std::slice::from_ref(&table))
        .await
        .unwrap();
    let tx = next_tx(&mut reader).await;
    let log = concat(&tx.rows.into_iter().map(|(_, b)| b).collect::<Vec<_>>());
    let batch_source = db.source(one_conn());
    let plan = batch_source.plan(&full(db.table("j"))).await.unwrap();
    let read = concat(&read_all(&batch_source, &plan).await);
    let got = log.column_by_name("v").unwrap().field_metadata_free();
    let want = read.column_by_name("v").unwrap().field_metadata_free();
    assert_eq!(got.len(), 4);
    for (i, (g, w)) in got.iter().zip(&want).enumerate() {
        assert_eq!(g, w, "row {}", i + 1);
    }
    assert!(want[0].contains("base64:type"), "{}", want[0]);
    assert!(want[1].contains("\\u0001"), "{}", want[1]);
    db.drop().await;
}

/// A replica that registered with the stream's id, and is not one of
/// ours, is refused; one with another id is not (H-MY-06).
#[tokio::test(flavor = "multi_thread")]
async fn a_replica_with_the_streams_id_is_refused() {
    use dexaflow_source_mysql::log::GtidSet;
    use dexaflow_source_mysql::log::binlog::{BinlogStream, DumpRequest};
    let _g = server_lock().await;
    let Some(db) = Db::new().await else {
        return;
    };
    let src = source(&db, "taken");
    let other = source(&db, "free");
    let from = GtidSet::parse(&src.start_position().await.unwrap()).unwrap();
    let intruder = BinlogStream::open(
        &db.config,
        &DumpRequest {
            server_id: src.server_id(),
            from,
            heartbeat: Duration::from_secs(1),
            report_host: "replica-b".into(),
            max_event_bytes: 1 << 20,
        },
    )
    .await
    .unwrap();
    let err = src.start_position().await.unwrap_err();
    assert!(err.to_string().contains("replica-b"), "{err}");
    other.start_position().await.unwrap();
    drop(intruder);
    db.drop().await;
}

/// A transaction without a GTID (a server moved off `gtid_mode=ON` while
/// the reader streams) stops it: its position could not be stored.
#[tokio::test(flavor = "multi_thread")]
async fn a_transaction_without_a_gtid_stops_the_reader() {
    let _g = server_lock().await;
    let Some(mut db) = Db::new().await else {
        return;
    };
    db.exec("CREATE TABLE an (id int PRIMARY KEY)").await;
    let src = source(&db, "anon");
    let from = src.start_position().await.unwrap();
    let table = format!("{}.an", db.name);
    let mut reader = open(&src, &from, std::slice::from_ref(&table))
        .await
        .unwrap();
    db.exec(
        "SET GLOBAL gtid_mode = ON_PERMISSIVE;
         SET SESSION gtid_next = 'ANONYMOUS';
         INSERT INTO an VALUES (1);
         SET SESSION gtid_next = 'AUTOMATIC';
         SET GLOBAL gtid_mode = ON",
    )
    .await;
    let err = loop {
        match tokio::time::timeout(Duration::from_secs(20), reader.next())
            .await
            .expect("the reader sent nothing for 20 s")
        {
            Ok(LogEvent::Idle { .. }) => {}
            Ok(other) => panic!("expected the reader to stop, got {other:?}"),
            Err(e) => break e,
        }
    };
    assert!(matches!(err, CoreError::Invalid(_)), "{err}");
    assert!(err.to_string().contains("gtid_mode=ON"), "{err}");
    db.drop().await;
}

/// Savepoints inside a transaction are statements of the transaction, not
/// statements logged as SQL; the rows a rollback to one undid are not
/// sent.
#[tokio::test(flavor = "multi_thread")]
async fn savepoints_pass_and_rolled_back_rows_are_not_sent() {
    let _g = server_lock().await;
    let Some(mut db) = Db::new().await else {
        return;
    };
    db.exec("CREATE TABLE sp (id int PRIMARY KEY)").await;
    let src = source(&db, "savepoint");
    let from = src.start_position().await.unwrap();
    db.exec(
        "START TRANSACTION;
         INSERT INTO sp VALUES (1);
         SAVEPOINT s1;
         INSERT INTO sp VALUES (2);
         ROLLBACK TO SAVEPOINT s1;
         INSERT INTO sp VALUES (3);
         RELEASE SAVEPOINT s1;
         COMMIT",
    )
    .await;
    let table = format!("{}.sp", db.name);
    let mut reader = open(&src, &from, std::slice::from_ref(&table))
        .await
        .unwrap();
    let tx = next_tx(&mut reader).await;
    let ids = concat(&tx.rows.into_iter().map(|(_, b)| b).collect::<Vec<_>>());
    assert_eq!(
        ids.column_by_name("id").unwrap().field_metadata_free(),
        ["1", "3"]
    );
    let micros = tx.commit_micros.unwrap();
    let now = i64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_micros(),
    )
    .unwrap();
    assert!(
        (now - micros).abs() < 60_000_000,
        "commit time {micros}, now {now}"
    );
    db.drop().await;
}

/// Every kind of row closes a batch at the row limit, deletes and key
/// changes included; the key columns stay not null and every other column
/// is nullable, as the change columns of the contract say.
#[tokio::test(flavor = "multi_thread")]
async fn batches_close_at_the_limit_for_every_kind_of_row() {
    let _g = server_lock().await;
    let Some(mut db) = Db::new().await else {
        return;
    };
    db.exec("CREATE TABLE bl (id int PRIMARY KEY, v int NOT NULL)")
        .await;
    db.exec("INSERT INTO bl VALUES (1, 1), (2, 2), (3, 3), (10, 10), (20, 20), (30, 30)")
        .await;
    let src = source(&db, "limits").with_limits(BatchLimits {
        rows: 2,
        bytes: 1 << 20,
        ..BatchLimits::default()
    });
    let from = src.start_position().await.unwrap();
    db.exec(
        "START TRANSACTION;
         DELETE FROM bl WHERE id = 1;
         DELETE FROM bl WHERE id = 2;
         DELETE FROM bl WHERE id = 3;
         COMMIT;
         START TRANSACTION;
         UPDATE bl SET id = 11 WHERE id = 10;
         UPDATE bl SET id = 21 WHERE id = 20;
         UPDATE bl SET id = 31 WHERE id = 30;
         COMMIT;
         START TRANSACTION;
         UPDATE bl SET v = 1 WHERE id = 11;
         UPDATE bl SET v = 2 WHERE id = 21;
         UPDATE bl SET v = 3 WHERE id = 31;
         COMMIT;
         START TRANSACTION;
         INSERT INTO bl VALUES (100, 0);
         INSERT INTO bl VALUES (101, 0);
         INSERT INTO bl VALUES (102, 0);
         COMMIT",
    )
    .await;
    let table = format!("{}.bl", db.name);
    let mut reader = open(&src, &from, std::slice::from_ref(&table))
        .await
        .unwrap();
    // Statements of one shape fill a batch together, and a batch closes
    // after the event that fills it: a key change is two rows.
    let mut tx = Tx::default();
    for want in [vec![2, 1], vec![2, 2, 2], vec![2, 1], vec![2, 1]] {
        tx = next_tx(&mut reader).await;
        let sizes: Vec<usize> = tx.rows.iter().map(|(_, b)| b.num_rows()).collect();
        assert_eq!(sizes, want, "{:?}", tx.ops());
    }
    let schema = tx.rows[0].1.schema();
    assert!(!schema.field_with_name("id").unwrap().is_nullable());
    assert!(schema.field_with_name("v").unwrap().is_nullable());
    db.drop().await;
}

/// ENUM and SET columns in several character sets: the table map names
/// each column's character set, and the values read as the scheduled read
/// gives them.
#[tokio::test(flavor = "multi_thread")]
async fn enum_and_set_columns_of_several_character_sets() {
    let _g = server_lock().await;
    let Some(mut db) = Db::new().await else {
        return;
    };
    db.exec(
        "CREATE TABLE es (id int PRIMARY KEY,
           e1 enum('à','b') CHARACTER SET latin1, e2 enum('à','b') CHARACTER SET utf8mb4,
           e3 enum('x','y') CHARACTER SET ascii, s1 set('é','f') CHARACTER SET latin1,
           s2 set('é','f') CHARACTER SET utf8mb3)",
    )
    .await;
    let src = source(&db, "enums");
    let from = src.start_position().await.unwrap();
    db.exec("INSERT INTO es VALUES (1, 'à', 'à', 'y', 'é,f', 'é')")
        .await;
    let table = format!("{}.es", db.name);
    let mut reader = open(&src, &from, std::slice::from_ref(&table))
        .await
        .unwrap();
    let tx = next_tx(&mut reader).await;
    let log = &tx.rows[0].1;
    let batch_source = db.source(one_conn());
    let plan = batch_source.plan(&full(db.table("es"))).await.unwrap();
    let read = concat(&read_all(&batch_source, &plan).await);
    for col in ["e1", "e2", "e3", "s1", "s2"] {
        assert_eq!(
            log.column_by_name(col).unwrap().field_metadata_free(),
            read.column_by_name(col).unwrap().field_metadata_free(),
            "{col}"
        );
    }
    assert_eq!(
        log.column_by_name("e1").unwrap().field_metadata_free(),
        ["à"]
    );
    db.drop().await;
}

/// A flood of transactions of other tables moves the position with idle
/// reports, at most about one a second when no heartbeat asks for one.
#[tokio::test(flavor = "multi_thread")]
async fn idle_reports_are_spaced_when_other_tables_are_busy() {
    let _g = server_lock().await;
    let Some(mut db) = Db::new().await else {
        return;
    };
    db.exec("CREATE TABLE busy (id int PRIMARY KEY);\nCREATE TABLE mine (id int PRIMARY KEY)")
        .await;
    let src = source(&db, "busy").with_heartbeat(Duration::from_secs(30));
    let from = src.start_position().await.unwrap();
    let table = format!("{}.mine", db.name);
    let mut reader = open(&src, &from, std::slice::from_ref(&table))
        .await
        .unwrap();
    let started = std::time::Instant::now();
    for n in 0..20 {
        let inserts: Vec<String> = (0..20)
            .map(|i| format!("INSERT INTO busy VALUES ({})", n * 20 + i))
            .collect();
        db.exec(&inserts.join(";\n")).await;
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    db.exec("INSERT INTO mine VALUES (1)").await;
    let mut idles = 0;
    loop {
        match tokio::time::timeout(Duration::from_secs(20), reader.next())
            .await
            .expect("the reader sent nothing for 20 s")
            .unwrap()
        {
            LogEvent::Idle { .. } => idles += 1,
            LogEvent::Commit { .. } => break,
            _ => {}
        }
    }
    let seconds = started.elapsed().as_secs_f64();
    assert!(
        idles >= 1,
        "no idle report in {seconds:.1} s of other tables' transactions"
    );
    assert!(
        f64::from(idles) <= seconds + 2.0,
        "{idles} idle reports in {seconds:.1} s"
    );
    db.drop().await;
}

/// A key on a prefix of a column (the table map's prefix key form) is the
/// key of the table as well.
#[tokio::test(flavor = "multi_thread")]
async fn a_key_on_a_column_prefix_is_the_key() {
    let _g = server_lock().await;
    let Some(mut db) = Db::new().await else {
        return;
    };
    db.exec("CREATE TABLE pk (a int NOT NULL, name varchar(40) NOT NULL, v int, PRIMARY KEY (a, name(4)))")
        .await;
    let src = source(&db, "prefix");
    let from = src.start_position().await.unwrap();
    db.exec(
        "INSERT INTO pk VALUES (1, 'alpha', 1);
         UPDATE pk SET v = 2 WHERE a = 1;
         UPDATE pk SET name = 'beta' WHERE a = 1",
    )
    .await;
    let table = format!("{}.pk", db.name);
    let mut reader = open(&src, &from, std::slice::from_ref(&table))
        .await
        .unwrap();
    let mut key = None;
    let mut ops = Vec::new();
    for _ in 0..3 {
        loop {
            match tokio::time::timeout(Duration::from_secs(20), reader.next())
                .await
                .unwrap()
                .unwrap()
            {
                LogEvent::Table(t) => key = Some(t.key),
                LogEvent::Rows { batch, .. } => {
                    let o = batch.column_by_name(OP).unwrap().as_string::<i32>().clone();
                    ops.extend((0..batch.num_rows()).map(|i| o.value(i).to_string()));
                }
                LogEvent::Commit { .. } => break,
                _ => {}
            }
        }
    }
    assert_eq!(key.unwrap(), ["a", "name"]);
    assert_eq!(ops, ["insert", "update", "delete", "insert"]);
    db.drop().await;
}

/// A heartbeat reports the position at once, even right after other
/// tables' transactions moved it: only those reports are spaced.
#[tokio::test(flavor = "multi_thread")]
async fn a_heartbeat_reports_the_position_at_once() {
    let _g = server_lock().await;
    let Some(mut db) = Db::new().await else {
        return;
    };
    db.exec("CREATE TABLE busy (id int PRIMARY KEY);\nCREATE TABLE mine (id int PRIMARY KEY)")
        .await;
    let src = source(&db, "beat").with_heartbeat(Duration::from_millis(100));
    let from = src.start_position().await.unwrap();
    let table = format!("{}.mine", db.name);
    let mut reader = open(&src, &from, std::slice::from_ref(&table))
        .await
        .unwrap();
    let opened = std::time::Instant::now();
    db.exec("INSERT INTO busy VALUES (1)").await;
    let moved = src.start_position().await.unwrap();
    loop {
        match tokio::time::timeout(Duration::from_secs(5), reader.next())
            .await
            .expect("no idle report in 5 s")
            .unwrap()
        {
            LogEvent::Idle { position } if position == moved => break,
            _ => {}
        }
    }
    let waited = opened.elapsed();
    assert!(
        waited < Duration::from_millis(900),
        "the heartbeat waited {waited:?} for the spacing of other reports"
    );
    db.drop().await;
}

/// The log path holds a value to the same size budget as the snapshot.
#[tokio::test(flavor = "multi_thread")]
async fn a_value_over_the_size_budget_is_refused() {
    let _g = server_lock().await;
    let Some(mut db) = Db::new().await else {
        return;
    };
    db.exec("CREATE TABLE big (id int PRIMARY KEY, note varchar(40))")
        .await;
    let src = source(&db, "budget").with_limits(BatchLimits {
        max_value_bytes: 4,
        ..BatchLimits::default()
    });
    let from = src.start_position().await.unwrap();
    db.exec("INSERT INTO big VALUES (1, 'abcd');\n INSERT INTO big VALUES (2, 'abcdefghij')")
        .await;
    let table = format!("{}.big", db.name);
    let mut reader = open(&src, &from, std::slice::from_ref(&table))
        .await
        .unwrap();
    let tx = next_tx(&mut reader).await;
    assert_eq!(tx.rows.len(), 1);
    let err = loop {
        match tokio::time::timeout(Duration::from_secs(20), reader.next())
            .await
            .unwrap()
        {
            Ok(LogEvent::Commit { .. }) => panic!("the long value was read"),
            Ok(_) => {}
            Err(e) => break e.to_string(),
        }
    };
    assert!(err.contains("note"), "{err}");
    db.drop().await;
}

/// A `next()` dropped before it finishes loses nothing: the driver races
/// it against stop and liveness. Reads are cut off at every point,
/// a payload over 16 MiB (several packets) included.
#[tokio::test(flavor = "multi_thread")]
async fn a_dropped_read_loses_nothing() {
    let _g = server_lock().await;
    let Some(mut db) = Db::new().await else {
        return;
    };
    db.exec("CREATE TABLE cut (id int PRIMARY KEY, b longblob)")
        .await;
    let src = source(&db, "cut");
    let from = src.start_position().await.unwrap();
    let small: Vec<String> = (0..300)
        .map(|i| {
            format!(
                "INSERT INTO cut VALUES ({i}, REPEAT('s', {}))",
                100 + i * 37
            )
        })
        .collect();
    db.exec(&format!(
        "START TRANSACTION;\n{};\nINSERT INTO cut VALUES (1000, REPEAT('x', {}));\nCOMMIT",
        small.join(";\n"),
        20 << 20
    ))
    .await;
    db.exec(
        &small
            .iter()
            .map(|s| s.replace("VALUES (", "VALUES (2000 + "))
            .collect::<Vec<_>>()
            .join(";\n"),
    )
    .await;
    let table = format!("{}.cut", db.name);
    let mut reader = open(&src, &from, std::slice::from_ref(&table))
        .await
        .unwrap();
    let deadline = std::time::Instant::now() + READ_FOR;
    let (mut rows, mut commits, mut longest, mut cut) = (0, 0, 0, 0u64);
    while commits < 301 {
        assert!(
            std::time::Instant::now() < deadline,
            "{rows} rows, {commits} commits"
        );
        cut += 1;
        let wait = Duration::from_micros(1 + (cut * 7919) % 400);
        let Ok(e) = tokio::time::timeout(wait, reader.next()).await else {
            continue;
        };
        match e.unwrap() {
            LogEvent::Rows { batch, .. } => {
                rows += batch.num_rows();
                let b = batch.column_by_name("b").unwrap().as_binary::<i32>();
                longest = longest.max((0..b.len()).map(|i| b.value(i).len()).max().unwrap_or(0));
            }
            LogEvent::Commit { .. } => commits += 1,
            _ => {}
        }
    }
    assert_eq!(rows, 601);
    assert_eq!(longest, 20 << 20);
    db.drop().await;
}

/// A session that turns partial JSON updates on writes a diff in place of
/// the value: the reader refuses it instead of losing the value.
#[tokio::test(flavor = "multi_thread")]
async fn a_partial_json_update_of_one_session_is_refused() {
    let _g = server_lock().await;
    let Some(mut db) = Db::new().await else {
        return;
    };
    db.exec("CREATE TABLE pj (id int PRIMARY KEY, doc json)")
        .await;
    db.exec(r#"INSERT INTO pj VALUES (1, '{"a": 1, "b": "long enough to update in place"}')"#)
        .await;
    let src = source(&db, "pj");
    let from = src.start_position().await.unwrap();
    db.exec(
        "SET SESSION binlog_row_value_options = 'PARTIAL_JSON';
         UPDATE pj SET doc = JSON_SET(doc, '$.a', 2) WHERE id = 1;
         SET SESSION binlog_row_value_options = ''",
    )
    .await;
    let table = format!("{}.pj", db.name);
    let mut reader = open(&src, &from, std::slice::from_ref(&table))
        .await
        .unwrap();
    let err = loop {
        match reader.next().await {
            Ok(LogEvent::Commit { .. }) => panic!("the partial update was read"),
            Ok(_) => {}
            Err(e) => break e,
        }
    };
    assert!(err.to_string().contains("partial JSON"), "{err}");
    db.drop().await;
}
