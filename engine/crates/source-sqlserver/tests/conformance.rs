//! Conformance kit of the SQL Server source against a real server (ADR
//! 0129 item 7). See `common` for the server it needs.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::too_many_lines,
    clippy::cast_possible_truncation,
    clippy::cast_possible_wrap,
    clippy::cast_sign_loss,
    clippy::print_stderr
)]

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use arrow_array::cast::AsArray;
use arrow_array::types::{
    Date32Type, Decimal128Type, Float32Type, Float64Type, Int16Type, Int32Type, Int64Type,
    Time64MicrosecondType, TimestampMicrosecondType, UInt8Type,
};
use arrow_array::{Array, RecordBatch};
use arrow_schema::DataType;
use common::{Db, full, numbers, one_conn, read_all, rows, sweep_dead_databases};
use dexaflow_source_sqlserver::conn::{connect, exec, query_text};
use dexaflow_source_sqlserver::types::{SOURCE_TYPE_KEY, UnknownTypes};
use dexaflow_source_sqlserver::{
    BatchLimits, ConnectionLimits, CursorValue, Error, Mode, OnSchemaChange, Source, SourcePlan,
    Split, ViewKind,
};
use futures_util::TryStreamExt;

fn concat(batches: &[RecordBatch]) -> RecordBatch {
    match batches.first() {
        Some(b) => arrow_select::concat::concat_batches(&b.schema(), batches).unwrap(),
        None => RecordBatch::new_empty(Arc::new(arrow_schema::Schema::empty())),
    }
}

fn micros(y: i64, mo: i64, d: i64, h: i64, mi: i64, s: i64, us: i64) -> i64 {
    let days = dexaflow_source_contract::civil::days_from_civil(y, mo, d);
    ((days * 24 + h) * 60 + mi) * 60 * 1_000_000 + s * 1_000_000 + us
}

fn incremental(cursor: &str, lag: Duration, previous: Option<CursorValue>) -> Mode {
    Mode::Incremental {
        cursor: cursor.into(),
        safety_lag: lag,
        previous_bound: previous,
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_type_table_round_trips() {
    let Some(mut db) = Db::new().await else {
        return;
    };
    db.exec(
        "CREATE TABLE t (
           id int NOT NULL PRIMARY KEY, b bit, u tinyint, s smallint, i int, g bigint,
           r real, f float, d decimal(38,10), n numeric(5,2), m money, sm smallmoney,
           dt date, d2 datetime2(7), d3 datetime2(3), dtt datetime, sdt smalldatetime,
           dto datetimeoffset(7), tm time(7), t0 time(0),
           c char(4), vc varchar(10), nc nvarchar(20), tx text, ntx ntext, x xml,
           guid uniqueidentifier, bin binary(4), vb varbinary(max), rv rowversion,
           h hierarchyid, geo geography, gm geometry, v sql_variant)",
    )
    .await;
    db.exec(
        "INSERT INTO t (id, b, u, s, i, g, r, f, d, n, m, sm, dt, d2, d3, dtt, sdt, dto, tm, t0,
           c, vc, nc, tx, ntx, x, guid, bin, vb, h, geo, gm, v) VALUES
         (1, 1, 255, -32768, -2147483648, -9223372036854775808, 1.5, -2.25,
          1234567890123456789012345678.0123456789, -999.99, -922337203685477.5808, 214748.3647,
          '0001-01-01', '9999-12-31 23:59:59.9999999', '2026-12-30 23:59:59.123',
          '1753-01-01 00:00:00.003', '2079-06-06 23:59', '2026-12-30 10:00:00.1234567 -03:00',
          '23:59:59.9999999', '12:34:56',
          'ab', 'olá', N'日本語 ✓', 'long text', N'ünïcode', '<a b=\"1\">x</a>',
          '6F9619FF-8B86-D011-B42D-00C04FC964FF', 0x01020304, 0xDEADBEEF,
          hierarchyid::Parse('/1/2/'), geography::Point(47.65, -122.34, 4326),
          geometry::STGeomFromText('POINT (1 2 3)', 0),
          CAST('2026-12-30 10:00:00.1234567' AS datetime2(7)));
         INSERT INTO t (id, b, u, s, i, g, r, f, d, n, m, sm, dt, d2, d3, dtt, sdt, dto, tm, t0,
           c, vc, nc, tx, ntx, x, guid, bin, vb, h, geo, gm, v) VALUES
         (2, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
          NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
          NULL, NULL, NULL, CAST(1.0E0/3 AS float))",
    )
    .await;
    let source = db.source(one_conn());
    let plan = source.plan(&full(db.table("t"))).await.unwrap();
    assert_eq!(plan.view, ViewKind::SessionSnapshot);
    assert_eq!(plan.truncated_columns(), vec!["d2", "dtt", "dto", "tm"]);
    assert_eq!(plan.text_columns(), vec!["h", "geo", "gm", "v"]);
    let b = concat(&read_all(&source, &plan).await);
    assert_eq!(b.num_rows(), 2);
    let schema = b.schema();
    let col = |name: &str| b.column(schema.index_of(name).unwrap());
    // Row order is the clustered key's in this small table.
    assert!(col("b").as_boolean().value(0));
    assert_eq!(col("u").as_primitive::<UInt8Type>().value(0), 255);
    assert_eq!(col("s").as_primitive::<Int16Type>().value(0), i16::MIN);
    assert_eq!(col("i").as_primitive::<Int32Type>().value(0), i32::MIN);
    assert_eq!(col("g").as_primitive::<Int64Type>().value(0), i64::MIN);
    assert!((col("r").as_primitive::<Float32Type>().value(0) - 1.5).abs() < f32::EPSILON);
    assert!((col("f").as_primitive::<Float64Type>().value(0) + 2.25).abs() < f64::EPSILON);
    assert_eq!(
        col("d").as_primitive::<Decimal128Type>().value_as_string(0),
        "1234567890123456789012345678.0123456789"
    );
    assert_eq!(col("n").data_type(), &DataType::Decimal128(5, 2));
    assert_eq!(
        col("m").as_primitive::<Decimal128Type>().value_as_string(0),
        "-922337203685477.5808",
        "money is exact"
    );
    assert_eq!(col("m").data_type(), &DataType::Decimal128(19, 4));
    assert_eq!(
        col("sm")
            .as_primitive::<Decimal128Type>()
            .value_as_string(0),
        "214748.3647"
    );
    assert_eq!(col("dt").as_primitive::<Date32Type>().value(0), -719_162);
    assert_eq!(
        col("d2")
            .as_primitive::<TimestampMicrosecondType>()
            .value(0),
        micros(9999, 12, 31, 23, 59, 59, 999_999),
        "truncated, still on 9999-12-31"
    );
    assert_eq!(
        col("d3")
            .as_primitive::<TimestampMicrosecondType>()
            .value(0),
        micros(2026, 12, 30, 23, 59, 59, 123_000)
    );
    assert_eq!(
        col("dtt")
            .as_primitive::<TimestampMicrosecondType>()
            .value(0),
        micros(1753, 1, 1, 0, 0, 0, 3_333),
        "1/300 s truncated"
    );
    assert_eq!(
        col("sdt")
            .as_primitive::<TimestampMicrosecondType>()
            .value(0),
        micros(2079, 6, 6, 23, 59, 0, 0)
    );
    let dto = col("dto").as_primitive::<TimestampMicrosecondType>();
    assert_eq!(
        dto.value(0),
        micros(2026, 12, 30, 13, 0, 0, 123_456),
        "the UTC instant"
    );
    assert_eq!(dto.timezone(), Some("UTC"));
    assert_eq!(
        col("tm").as_primitive::<Time64MicrosecondType>().value(0),
        86_399_999_999
    );
    assert_eq!(
        col("t0").as_primitive::<Time64MicrosecondType>().value(0),
        (12 * 3600 + 34 * 60 + 56) * 1_000_000
    );
    assert_eq!(
        col("c").as_string::<i32>().value(0),
        "ab  ",
        "char keeps its padding"
    );
    assert_eq!(
        col("vc").as_string::<i32>().value(0),
        "olá",
        "code page to UTF-8"
    );
    assert_eq!(col("nc").as_string::<i32>().value(0), "日本語 ✓");
    assert_eq!(col("tx").as_string::<i32>().value(0), "long text");
    assert_eq!(col("ntx").as_string::<i32>().value(0), "ünïcode");
    assert_eq!(col("x").as_string::<i32>().value(0), "<a b=\"1\">x</a>");
    // The RFC 4122 bytes of the GUID SQL Server prints.
    let guid = col("guid").as_fixed_size_binary().value(0).to_vec();
    assert_eq!(
        guid,
        [
            0x6F, 0x96, 0x19, 0xFF, 0x8B, 0x86, 0xD0, 0x11, 0xB4, 0x2D, 0x00, 0xC0, 0x4F, 0xC9,
            0x64, 0xFF
        ]
    );
    assert_eq!(col("bin").as_binary::<i32>().value(0), [1, 2, 3, 4]);
    assert_eq!(
        col("vb").as_binary::<i32>().value(0),
        [0xDE, 0xAD, 0xBE, 0xEF]
    );
    assert_eq!(col("rv").as_binary::<i32>().value(0).len(), 8);
    assert_eq!(col("h").as_string::<i32>().value(0), "/1/2/");
    assert_eq!(
        col("geo").as_string::<i32>().value(0),
        "POINT (-122.34 47.65)"
    );
    assert_eq!(col("gm").as_string::<i32>().value(0), "POINT (1 2 3)");
    assert_eq!(
        col("v").as_string::<i32>().value(0),
        "2026-12-30 10:00:00.1234567",
        "a variant datetime2 keeps every digit"
    );
    assert_eq!(
        col("v").as_string::<i32>().value(1),
        "3.3333333333333331e-001",
        "a variant float has 17 digits"
    );
    // Row 2 is null everywhere but its key and the variant.
    for (i, f) in schema.fields().iter().enumerate() {
        if !["id", "rv", "v"].contains(&f.name().as_str()) {
            assert!(b.column(i).is_null(1), "{}", f.name());
        }
    }
    // Metadata names the source type where the read changed the value.
    let meta = |name: &str| {
        schema
            .field_with_name(name)
            .unwrap()
            .metadata()
            .get(SOURCE_TYPE_KEY)
            .cloned()
    };
    assert_eq!(meta("d2").as_deref(), Some("datetime2(7)"));
    assert_eq!(meta("geo").as_deref(), Some("geography"));
    assert_eq!(meta("d3"), None);
    assert!(!schema.field_with_name("id").unwrap().is_nullable());
    db.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn strict_mode_refuses_text_and_truncation_until_cast() {
    let Some(mut db) = Db::new().await else {
        return;
    };
    db.exec(
        "CREATE TABLE t (id int PRIMARY KEY, at datetime2, h hierarchyid);
         INSERT INTO t VALUES (1, '2026-12-30 10:00:00.1234567', '/1/')",
    )
    .await;
    let source = db.source(one_conn());
    let mut r = full(db.table("t"));
    r.unknown_types = UnknownTypes::Fail;
    let e = source.plan(&r).await.unwrap_err();
    assert!(
        matches!(&e, Error::Refused { column, .. } if column == "at"),
        "{e}"
    );
    r.casts.insert("at".into(), "nvarchar".into());
    let e = source.plan(&r).await.unwrap_err();
    assert!(
        matches!(&e, Error::Refused { column, .. } if column == "h"),
        "{e}"
    );
    r.casts.insert("h".into(), "nvarchar(max)".into());
    let plan = source.plan(&r).await.unwrap();
    let b = concat(&read_all(&source, &plan).await);
    let schema = b.schema();
    assert_eq!(
        b.column(schema.index_of("at").unwrap())
            .as_string::<i32>()
            .value(0),
        "2026-12-30 10:00:00.1234567",
        "every digit, as text"
    );
    // A cast to datetime2(6) says the rounding out loud: SQL Server rounds.
    let mut r = full(db.table("t"));
    r.columns = Some(vec!["at".into()]);
    r.casts.insert("at".into(), "datetime2(6)".into());
    let plan = source.plan(&r).await.unwrap();
    assert_eq!(plan.truncated_columns(), Vec::<&str>::new());
    let b = concat(&read_all(&source, &plan).await);
    assert_eq!(
        b.column(0)
            .as_primitive::<TimestampMicrosecondType>()
            .value(0),
        micros(2026, 12, 30, 10, 0, 0, 123_457)
    );
    db.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_full_refresh_needs_snapshot_isolation() {
    let Some(mut db) = Db::with_snapshot(false).await else {
        return;
    };
    db.exec("CREATE TABLE t (id int PRIMARY KEY)").await;
    let source = db.source(one_conn());
    let e = source.plan(&full(db.table("t"))).await.unwrap_err();
    assert!(matches!(e, Error::SnapshotNotAllowed { .. }), "{e}");
    assert!(e.is_deterministic());
    assert!(e.to_string().contains("ALLOW_SNAPSHOT_ISOLATION ON"), "{e}");
    // An incremental stream reads a window and needs no snapshot.
    let mut r = full(db.table("t"));
    r.mode = incremental("id", Duration::ZERO, None);
    let plan = source.plan(&r).await.unwrap();
    assert_eq!(plan.view, ViewKind::BoundedWindow);
    assert!(plan.splits.is_empty(), "{}", plan.split_reason);
    db.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_session_snapshot_reads_one_state_under_concurrent_writes() {
    let Some(mut db) = Db::new().await else {
        return;
    };
    db.exec(&format!(
        "CREATE TABLE acct (id int PRIMARY KEY, balance bigint NOT NULL);
         INSERT INTO acct SELECT i, 100 FROM ({}) n",
        numbers(20_000)
    ))
    .await;
    let source = db
        .source(ConnectionLimits {
            max_connections: 4,
            ..ConnectionLimits::default()
        })
        .with_batch_limits(dexaflow_source_sqlserver::BatchLimits {
            rows: 500,
            bytes: 1 << 20,
        });
    let plan = source.plan(&full(db.table("acct"))).await.unwrap();
    assert_eq!(plan.view, ViewKind::SessionSnapshot);
    assert_eq!(plan.connections, 1, "one connection holds the snapshot");
    assert_eq!(plan.max_data_tasks, 1);
    // Transfers keep the total at 2,000,000 in every committed state.
    let stop = Arc::new(AtomicBool::new(false));
    let mut writer = db.other().await;
    let s = Arc::clone(&stop);
    let w = tokio::spawn(async move {
        let mut n = 0u64;
        while !s.load(Ordering::Relaxed) {
            let (a, b) = (1 + n * 7919 % 20000, 1 + n * 104_729 % 20000);
            if a != b {
                exec(
                    &mut writer,
                    &format!(
                        "UPDATE acct SET balance = balance + IIF(id = {a}, -10, 10) WHERE id IN ({a}, {b})"
                    ),
                )
                .await
                .unwrap();
            }
            n += 1;
        }
        n
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    let session = source.open(&plan).await.unwrap();
    let mut r = session.read(&plan.splits[0]).await.unwrap();
    let (mut sum, mut n) = (0i64, 0usize);
    while let Some(b) = r.try_next().await.unwrap() {
        sum += b
            .column(1)
            .as_primitive::<Int64Type>()
            .values()
            .iter()
            .sum::<i64>();
        n += b.num_rows();
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    stop.store(true, Ordering::Relaxed);
    let updates = w.await.unwrap();
    assert!(updates > 10, "{updates} updates ran during the read");
    assert_eq!(n, 20_000);
    assert_eq!(sum, 2_000_000, "the read saw one state");
    session.close().await.unwrap();
    db.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_rowversion_bound_stays_below_open_transactions() {
    let Some(mut db) = Db::new().await else {
        return;
    };
    db.exec(&format!(
        "CREATE TABLE t (id int PRIMARY KEY, v int NOT NULL, rv rowversion);
         INSERT INTO t (id, v) SELECT i, 0 FROM ({}) n",
        numbers(100)
    ))
    .await;
    let source = db.source(ConnectionLimits::default());
    let table = db.table("t");
    let request = |previous| {
        let mut r = full(table.clone());
        r.mode = incremental("rv", Duration::from_secs(3600), previous);
        r
    };
    let plan = source.plan(&request(None)).await.unwrap();
    assert_eq!(plan.view, ViewKind::BoundedWindow);
    assert_eq!(
        rows(&read_all(&source, &plan).await),
        100,
        "the lag does not apply"
    );
    let first = plan.window.clone().unwrap().upper_inclusive;

    // An update stays open while another commits after it: the bound
    // stops below the open one, and the committed one waits with it.
    let mut open = db.other().await;
    exec(
        &mut open,
        "BEGIN TRANSACTION; UPDATE t SET v = 1 WHERE id = 5",
    )
    .await
    .unwrap();
    db.exec("UPDATE t SET v = 2 WHERE id = 6").await;
    let plan = source.plan(&request(Some(first))).await.unwrap();
    let seen = rows(&read_all(&source, &plan).await);
    assert_eq!(seen, 0, "nothing above the open transaction's version yet");
    let held = plan.window.clone().map_or(first, |w| w.upper_inclusive);
    exec(&mut open, "COMMIT TRANSACTION").await.unwrap();
    let plan = source.plan(&request(Some(held))).await.unwrap();
    let b = concat(&read_all(&source, &plan).await);
    let mut ids: Vec<i32> = b.column(0).as_primitive::<Int32Type>().values().to_vec();
    ids.sort_unstable();
    assert_eq!(ids, vec![5, 6], "both rows, once each");
    db.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_integer_cursor_waits_for_writers_inside_its_window() {
    let Some(mut db) = Db::new().await else {
        return;
    };
    db.exec(&format!(
        "CREATE TABLE t (id int IDENTITY PRIMARY KEY, v int NOT NULL);
         INSERT INTO t (v) SELECT i FROM ({}) n",
        numbers(10)
    ))
    .await;
    let source = db.source(ConnectionLimits::default());
    let table = db.table("t");
    let request = |lag, previous| {
        let mut r = full(table.clone());
        r.mode = incremental("id", lag, previous);
        r
    };
    // An insert takes id 11 and stays open; another commits id 12.
    let mut open = db.other().await;
    exec(
        &mut open,
        "BEGIN TRANSACTION; INSERT INTO t (v) VALUES (11)",
    )
    .await
    .unwrap();
    db.exec("INSERT INTO t (v) VALUES (12)").await;
    let e = source
        .plan(&request(
            Duration::from_millis(300),
            Some(CursorValue::Integer(10)),
        ))
        .await
        .unwrap_err();
    assert!(matches!(e, Error::OpenTransactions { .. }), "{e}");
    assert!(!e.is_deterministic(), "the next run tries again");
    // Committed within the lag, the plan waits for it and reads both.
    let committer = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(300)).await;
        exec(&mut open, "COMMIT TRANSACTION").await.unwrap();
    });
    let plan = source
        .plan(&request(
            Duration::from_secs(10),
            Some(CursorValue::Integer(10)),
        ))
        .await
        .unwrap();
    committer.await.unwrap();
    assert_eq!(
        plan.window.as_ref().unwrap().upper_inclusive,
        CursorValue::Integer(12)
    );
    let b = concat(&read_all(&source, &plan).await);
    let mut ids: Vec<i32> = b.column(0).as_primitive::<Int32Type>().values().to_vec();
    ids.sort_unstable();
    assert_eq!(ids, vec![11, 12]);
    db.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_scale_seven_cursor_never_skips_nor_repeats_within_a_microsecond() {
    let Some(mut db) = Db::new().await else {
        return;
    };
    // Two rows 100 ns apart inside one microsecond.
    db.exec(
        "CREATE TABLE t (id int PRIMARY KEY, at datetime2(7) NOT NULL);
         INSERT INTO t VALUES (1, '2020-01-01 00:00:00.0000001'), (2, '2020-01-01 00:00:00.0000002')",
    )
    .await;
    let source = db.source(ConnectionLimits::default());
    let table = db.table("t");
    let request = |previous| {
        let mut r = full(table.clone());
        r.mode = incremental("at", Duration::ZERO, previous);
        r
    };
    let ids = |b: &RecordBatch| {
        let mut v: Vec<i32> = b.column(0).as_primitive::<Int32Type>().values().to_vec();
        v.sort_unstable();
        v
    };
    let ticks = |us: i64, t: i64| CursorValue::TimestampTicks(us * 10 + t);
    let base = micros(2020, 1, 1, 0, 0, 0, 0);
    let plan = source.plan(&request(None)).await.unwrap();
    let bound = plan.window.clone().unwrap().upper_inclusive;
    assert_eq!(bound, ticks(base, 2), "the highest value, every digit");
    assert_eq!(ids(&concat(&read_all(&source, &plan).await)), vec![1, 2]);
    // A row written late above the highest value but inside its
    // microsecond, which a bound rounded up would skip, and rows 100 ns on
    // either side of the next microsecond.
    db.exec(
        "INSERT INTO t VALUES (3, '2020-01-01 00:00:00.0000005'),
                              (4, '2020-01-01 00:00:00.0000019'), (5, '2020-01-01 00:00:00.0000021')",
    )
    .await;
    let plan = source.plan(&request(Some(bound))).await.unwrap();
    let bound = plan.window.clone().unwrap().upper_inclusive;
    assert_eq!(bound, ticks(base + 2, 1));
    assert_eq!(
        ids(&concat(&read_all(&source, &plan).await)),
        vec![3, 4, 5],
        "once each, the late row too"
    );
    let plan = source.plan(&request(Some(bound))).await.unwrap();
    assert_eq!(
        rows(&read_all(&source, &plan).await),
        0,
        "nothing read twice"
    );
    // A bound of another kind says the source changed under the sink.
    let e = source
        .plan(&request(Some(CursorValue::Timestamp(base))))
        .await
        .unwrap_err();
    assert!(e.to_string().contains("changed"), "{e}");
    db.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_plan_past_its_timeout_names_the_session_that_blocks_it() {
    let Some(mut db) = Db::new().await else {
        return;
    };
    db.exec("CREATE TABLE t (id int PRIMARY KEY, rv rowversion); INSERT INTO t (id) VALUES (1)")
        .await;
    // A schema change left open holds the table's schema lock, which even
    // a read without locks waits for.
    let mut ddl = db.other().await;
    exec(
        &mut ddl,
        "BEGIN TRANSACTION; ALTER TABLE t ADD extra int NULL",
    )
    .await
    .unwrap();
    let source = db.source_timed(one_conn(), Duration::from_secs(2));
    let mut r = full(db.table("t"));
    r.mode = incremental("rv", Duration::ZERO, None);
    let started = std::time::Instant::now();
    let e = source.plan(&r).await.unwrap_err();
    assert!(
        started.elapsed() < Duration::from_secs(20),
        "the plan gave up"
    );
    let Error::PlanTimeout { blocked_by, .. } = &e else {
        panic!("{e}");
    };
    let ddl_session = query_text(&mut ddl, "SELECT @@SPID").await.unwrap()[0][0]
        .clone()
        .unwrap();
    let blocker = blocked_by.as_deref().unwrap_or_default();
    assert!(
        blocker.starts_with(&format!("session {ddl_session} ")),
        "{e}"
    );
    assert!(!e.is_deterministic(), "{e}");
    exec(&mut ddl, "ROLLBACK TRANSACTION").await.unwrap();
    assert!(source.plan(&r).await.is_ok(), "the next run passes");
    db.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn key_ranges_cover_every_row_once() {
    let Some(mut db) = Db::new().await else {
        return;
    };
    db.exec(&format!(
        "CREATE TABLE t (id bigint PRIMARY KEY, pad char(100) NOT NULL, rv rowversion);
         INSERT INTO t (id, pad) SELECT i, 'x' FROM ({}) n",
        numbers(50_000)
    ))
    .await;
    let source = db.source(ConnectionLimits {
        max_connections: 4,
        target_split_bytes: 1,
        ..ConnectionLimits::default()
    });
    let mut r = full(db.table("t"));
    r.mode = incremental("rv", Duration::ZERO, None);
    let plan = source.plan(&r).await.unwrap();
    assert_eq!(plan.splits.len(), 4, "{}", plan.split_reason);
    assert!(
        plan.split_reason.contains("\"id\""),
        "{}",
        plan.split_reason
    );
    assert_eq!(plan.connections, 4);
    let session = Arc::new(source.open(&plan).await.unwrap());
    let mut tasks = Vec::new();
    for split in plan.splits.clone() {
        let s = Arc::clone(&session);
        tasks.push(tokio::spawn(async move {
            let mut r = s.read(&split).await.unwrap();
            let mut ids = Vec::new();
            while let Some(b) = r.try_next().await.unwrap() {
                ids.extend_from_slice(b.column(0).as_primitive::<Int64Type>().values());
            }
            ids
        }));
    }
    let mut all = Vec::new();
    for t in tasks {
        all.extend(t.await.unwrap());
    }
    all.sort_unstable();
    assert_eq!(all, (1..=50_000).collect::<Vec<i64>>());
    let cost = Arc::into_inner(session).unwrap().close().await.unwrap();
    assert_eq!(cost.unmeasured_connections, 0);
    db.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_integer_cursor_cuts_its_window_into_ranges() {
    let Some(mut db) = Db::new().await else {
        return;
    };
    db.exec(&format!(
        "CREATE TABLE t (id int IDENTITY PRIMARY KEY, pad char(200) NOT NULL);
         INSERT INTO t (pad) SELECT 'x' FROM ({}) n",
        numbers(40_000)
    ))
    .await;
    let source = db.source(ConnectionLimits {
        max_connections: 4,
        target_split_bytes: 1,
        ..ConnectionLimits::default()
    });
    let mut r = full(db.table("t"));
    r.mode = incremental("id", Duration::ZERO, Some(CursorValue::Integer(30_000)));
    let plan = source.plan(&r).await.unwrap();
    assert_eq!(
        plan.estimate.rows, 10_000,
        "the window's rows, not the table's"
    );
    assert_eq!(plan.splits.len(), 4, "{}", plan.split_reason);
    assert!(matches!(
        &plan.splits[1],
        Split::KeyRange { low: Some(l), .. } if *l > 30_000
    ));
    let b = concat(&read_all(&source, &plan).await);
    let mut ids: Vec<i32> = b.column(0).as_primitive::<Int32Type>().values().to_vec();
    ids.sort_unstable();
    assert_eq!(ids, (30_001..=40_000).collect::<Vec<i32>>());
    db.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_changed_schema_fails_the_read() {
    let Some(mut db) = Db::new().await else {
        return;
    };
    db.exec("CREATE TABLE t (id int PRIMARY KEY, a int, b nvarchar(10)); INSERT INTO t VALUES (1, 1, 'x')")
        .await;
    let source = db.source(one_conn());
    let plan = source.plan(&full(db.table("t"))).await.unwrap();
    db.exec("ALTER TABLE t DROP COLUMN b").await;
    let e = source.open(&plan).await.unwrap_err();
    assert!(matches!(&e, Error::SchemaChanged { .. }), "{e}");
    assert!(e.to_string().contains("\"b\" was dropped"), "{e}");
    let plan = source.plan(&full(db.table("t"))).await.unwrap();
    db.exec("ALTER TABLE t ALTER COLUMN a bigint").await;
    let e = source.open(&plan).await.unwrap_err();
    assert!(e.to_string().contains("from int to bigint"), "{e}");
    // A column added after the plan is not read.
    let plan = source.plan(&full(db.table("t"))).await.unwrap();
    db.exec("ALTER TABLE t ADD c int").await;
    assert_eq!(rows(&read_all(&source, &plan).await), 1);
    db.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn on_schema_change_decides_the_next_plan() {
    let Some(mut db) = Db::new().await else {
        return;
    };
    db.exec("CREATE TABLE t (id int PRIMARY KEY)").await;
    let source = db.source(one_conn());
    let first = source.plan(&full(db.table("t"))).await.unwrap();
    db.exec("ALTER TABLE t ADD extra int").await;
    let mut r = full(db.table("t"));
    r.previous_schema = Some(first.columns.clone());
    let e = source.plan(&r).await.unwrap_err();
    assert!(e.to_string().contains("\"extra\" was added"), "{e}");
    r.on_schema_change = OnSchemaChange::IgnoreNew;
    assert_eq!(source.plan(&r).await.unwrap().columns.len(), 1);
    r.on_schema_change = OnSchemaChange::AddColumns;
    assert_eq!(source.plan(&r).await.unwrap().columns.len(), 2);
    db.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn tls_verifies_the_server_certificate() {
    let Some(db) = Db::new().await else {
        return;
    };
    let server = &db.server;
    if !server.extras.contains_key("server_ca") {
        eprintln!("the test server has no server_ca: TLS checks skip");
        db.drop().await;
        return;
    }
    // The kit's own settings verify the private root: every test above
    // already read through it. Without the root, the public roots refuse
    // the certificate.
    let mut no_ca = server.extras.clone();
    no_ca.remove("server_ca");
    let cfg = dexaflow_source_sqlserver::Config::from_connection(
        Some(&server.host),
        Some(server.port),
        None,
        Some(&server.user),
        Some(&server.password),
        &no_ca,
    )
    .unwrap();
    let Err(e) = connect(&cfg).await else {
        panic!("an unknown issuer is refused");
    };
    assert!(
        matches!(e, Error::Tls(_) | Error::Io(_) | Error::Protocol(_)),
        "{e}"
    );
    // The right root, a name the certificate does not carry.
    let mut wrong_name = server.extras.clone();
    wrong_name.insert("host_name_in_certificate".into(), "not-this-host".into());
    let cfg = dexaflow_source_sqlserver::Config::from_connection(
        Some(&server.host),
        Some(server.port),
        None,
        Some(&server.user),
        Some(&server.password),
        &wrong_name,
    )
    .unwrap();
    assert!(connect(&cfg).await.is_err(), "a name mismatch is refused");
    // TDS 8 strict: SQL Server 2022 and later on Windows, 2025 on Linux,
    // Azure SQL. The kit checks it where the server says it has it.
    if std::env::var_os("DEXAFLOW_ENGINE_TEST_SQLSERVER_STRICT").is_some() {
        let mut strict = server.extras.clone();
        strict.insert("encrypt".into(), "strict".into());
        let cfg = dexaflow_source_sqlserver::Config::from_connection(
            Some(&server.host),
            Some(server.port),
            None,
            Some(&server.user),
            Some(&server.password),
            &strict,
        )
        .unwrap();
        let mut c = connect(&cfg).await.unwrap();
        let r = query_text(
            &mut c,
            "SELECT encrypt_option FROM sys.dm_exec_connections WHERE session_id = @@SPID",
        )
        .await
        .unwrap();
        assert_eq!(r[0][0].as_deref(), Some("TRUE"));
        c.close().await.unwrap();
    }
    // The kit's own connection is encrypted end to end.
    let mut c = connect(&db.config).await.unwrap();
    let r = query_text(
        &mut c,
        "SELECT encrypt_option FROM sys.dm_exec_connections WHERE session_id = @@SPID",
    )
    .await
    .unwrap();
    assert_eq!(r[0][0].as_deref(), Some("TRUE"));
    c.close().await.unwrap();
    db.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_reader_with_select_only_reads_and_is_measured() {
    let Some(mut db) = Db::new().await else {
        return;
    };
    db.exec(&format!(
        "CREATE TABLE t (id int PRIMARY KEY, n bigint NOT NULL);
         INSERT INTO t SELECT i, i * i FROM ({}) n",
        numbers(200_000)
    ))
    .await;
    let reader = db.reader_login(&format!("{}_r", db.name)).await;
    let source = dexaflow_source_sqlserver::SqlServerSource::new(reader, one_conn());
    let plan = source.plan(&full(db.table("t"))).await.unwrap();
    let session = source.open(&plan).await.unwrap();
    let mut r = session.read(&plan.splits[0]).await.unwrap();
    let mut n = 0;
    while let Some(b) = r.try_next().await.unwrap() {
        n += b.num_rows();
    }
    assert_eq!(n, 200_000);
    let cost = session.close().await.unwrap();
    assert_eq!(
        cost.unmeasured_connections, 0,
        "a login sees its own session"
    );
    assert!(cost.user_seconds > 0.0, "{cost:?}");
    db.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn discovery_lists_relations_and_their_mappings() {
    let Some(mut db) = Db::new().await else {
        return;
    };
    db.exec(
        "CREATE TABLE t (id int PRIMARY KEY, g geography, at datetime2);
         EXEC('CREATE VIEW v AS SELECT id FROM t')",
    )
    .await;
    let source = db.source(one_conn());
    let rels = source.discover().await.unwrap();
    let t = rels.iter().find(|r| r.table.name == "t").unwrap();
    assert_eq!(t.kind, "table");
    assert_eq!(t.columns.len(), 3);
    assert!(t.columns[1].as_text);
    assert!(t.columns[2].truncated);
    assert_eq!(t.columns[2].source_type, "datetime2(7)");
    let v = rels.iter().find(|r| r.table.name == "v").unwrap();
    assert_eq!(v.kind, "view");
    let plan = source.plan(&full(db.table("v"))).await.unwrap();
    assert_eq!(plan.splits, vec![Split::Whole]);
    assert_eq!(rows(&read_all(&source, &plan).await), 0);
    db.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn splits_of_another_plan_are_refused_and_bounds_never_go_back() {
    let Some(mut db) = Db::new().await else {
        return;
    };
    db.exec("CREATE TABLE t (id int PRIMARY KEY); INSERT INTO t VALUES (1), (2)")
        .await;
    let source = db.source(one_conn());
    let plan = source.plan(&full(db.table("t"))).await.unwrap();
    let session = source.open(&plan).await.unwrap();
    let other = Split::KeyRange {
        column: "id".into(),
        low: Some(1),
        high: None,
    };
    assert!(matches!(
        session.read(&other).await,
        Err(Error::InvalidRequest(_))
    ));
    session.close().await.unwrap();
    // A stored bound above the table's highest value is kept.
    let mut r = full(db.table("t"));
    r.mode = incremental("id", Duration::ZERO, Some(CursorValue::Integer(99)));
    let plan = source.plan(&r).await.unwrap();
    assert_eq!(
        SourcePlan::bound(&plan),
        Some(CursorValue::Integer(99).to_cursor())
    );
    assert_eq!(rows(&read_all(&source, &plan).await), 0);
    db.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_core_contract_sees_plans_sessions_and_readers() {
    let Some(mut db) = Db::new().await else {
        return;
    };
    db.exec(&format!(
        "CREATE TABLE t (id bigint PRIMARY KEY, pad char(100) NOT NULL, rv rowversion);
         INSERT INTO t (id, pad) SELECT i, 'x' FROM ({}) n",
        numbers(20_000)
    ))
    .await;
    let limits = ConnectionLimits {
        max_connections: 3,
        target_split_bytes: 1,
        ..ConnectionLimits::default()
    };
    let source = db.source(limits).with_batch_limits(BatchLimits {
        rows: 1000,
        bytes: 1 << 20,
    });
    let mut r = full(db.table("t"));
    r.mode = incremental("rv", Duration::ZERO, None);
    let plan = source.plan(&r).await.unwrap();
    assert_eq!(plan.view, ViewKind::BoundedWindow);
    assert!(plan.max_data_tasks > 1 && plan.connections > 1, "{plan:?}");
    // The runtime sees the plan through the core contract.
    assert_eq!(SourcePlan::splits(&plan), plan.splits.as_slice());
    assert_eq!(SourcePlan::max_data_tasks(&plan), plan.max_data_tasks);
    assert_eq!(SourcePlan::connections(&plan), plan.connections);
    assert_eq!(SourcePlan::estimate(&plan), plan.estimate);
    assert_eq!(SourcePlan::planning_cost(&plan), plan.planning_cost);
    assert!(
        plan.planning_cost.user_seconds < 30.0,
        "milliseconds of CPU are seconds: {:?}",
        plan.planning_cost
    );
    // Per reader: four batches of 1 MiB and the 1 MiB the client holds.
    assert_eq!(
        source.declared_memory_bytes(&plan),
        u64::try_from(plan.connections).unwrap() * (4 * (1 << 20) + (1 << 20))
    );
    // A window over every row estimates what a full refresh does, from the
    // bytes per row.
    let everything = source.plan(&full(db.table("t"))).await.unwrap();
    assert_eq!(everything.max_data_tasks, 1, "a snapshot is one task");
    assert_eq!(
        plan.estimate, everything.estimate,
        "rowversion reads it all"
    );
    // An integer window counts its rows, and its bytes from the bytes per
    // row of the table.
    let mut by_id = full(db.table("t"));
    by_id.mode = incremental("id", Duration::ZERO, None);
    let (w, f) = (
        source.plan(&by_id).await.unwrap().estimate,
        everything.estimate,
    );
    assert_eq!(w.rows, f.rows);
    assert!(
        w.bytes <= f.bytes && f.bytes - w.bytes < w.rows,
        "{w:?} against {f:?}"
    );

    let session = source.open(&plan).await.unwrap();
    assert_eq!(session.readers(), plan.connections);
    assert!(
        format!("{session:?}").contains(&format!("readers: {}", plan.connections)),
        "{session:?}"
    );
    let mut total = 0;
    for split in &plan.splits[1..] {
        let mut reader = session.read(split).await.unwrap();
        let mut here = 0;
        while let Some(b) = reader.try_next().await.unwrap() {
            here += b.num_rows();
        }
        assert_eq!(reader.rows(), u64::try_from(here).unwrap());
        assert!(
            format!("{reader:?}").contains(&format!("rows: {here}")),
            "{reader:?}"
        );
        total += here;
    }
    assert!(total > 0);
    // A reader dropped before its end takes its connection with it.
    let mut reader = session.read(&plan.splits[0]).await.unwrap();
    assert!(reader.try_next().await.unwrap().is_some());
    drop(reader);
    let cost = session.close().await.unwrap();
    assert_eq!(cost.unmeasured_connections, 1, "{cost:?}");
    db.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_snapshot_session_reads_the_table_as_it_was_at_open() {
    let Some(mut db) = Db::new().await else {
        return;
    };
    db.exec("CREATE TABLE t (id int PRIMARY KEY); INSERT INTO t VALUES (1), (2)")
        .await;
    let source = db.source(one_conn());
    let plan = source.plan(&full(db.table("t"))).await.unwrap();
    assert_eq!(plan.view, ViewKind::SessionSnapshot);
    let session = source.open(&plan).await.unwrap();
    db.exec("INSERT INTO t VALUES (3); DELETE FROM t WHERE id = 1")
        .await;
    let mut reader = session.read(&plan.splits[0]).await.unwrap();
    let mut ids = Vec::new();
    while let Some(b) = reader.try_next().await.unwrap() {
        ids.extend_from_slice(b.column(0).as_primitive::<Int32Type>().values());
    }
    ids.sort_unstable();
    assert_eq!(ids, vec![1, 2], "the state at open, not at the read");
    session.close().await.unwrap();
    db.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_snapshot_fails_when_the_table_or_the_database_changes_under_it() {
    let Some(mut db) = Db::new().await else {
        return;
    };
    db.exec("CREATE TABLE t (id int PRIMARY KEY); INSERT INTO t VALUES (1)")
        .await;
    let source = db.source(one_conn());
    let plan = source.plan(&full(db.table("t"))).await.unwrap();
    // A schema change after the snapshot was taken.
    let session = source.open(&plan).await.unwrap();
    db.exec("ALTER TABLE t ADD extra int NULL").await;
    let mut reader = session.read(&plan.splits[0]).await.unwrap();
    let e = reader.try_next().await.unwrap_err();
    assert!(matches!(e, Error::DefinitionChanged { .. }), "{e}");
    drop(reader);
    // The failed read lost its connection, and the snapshot with it.
    let cost = session.close().await.unwrap();
    assert_eq!(cost.unmeasured_connections, 1, "{cost:?}");
    // Snapshot isolation turned off between the plan and the open.
    let plan = source.plan(&full(db.table("t"))).await.unwrap();
    db.exec(&format!(
        "ALTER DATABASE [{}] SET ALLOW_SNAPSHOT_ISOLATION OFF",
        db.name
    ))
    .await;
    let e = source.open(&plan).await.unwrap_err();
    assert!(matches!(e, Error::SnapshotNotAllowed { .. }), "{e}");
    assert!(e.is_deterministic(), "{e}");
    db.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_time_cursor_holds_back_the_safety_lag() {
    let Some(mut db) = Db::new().await else {
        return;
    };
    db.exec(
        "CREATE TABLE t (id int PRIMARY KEY, at datetime2(7) NOT NULL);
         INSERT INTO t VALUES (1, DATEADD(hour, -2, SYSDATETIME())), (2, SYSDATETIME())",
    )
    .await;
    let source = db.source(ConnectionLimits::default());
    let mut r = full(db.table("t"));
    r.mode = incremental("at", Duration::from_hours(1), None);
    let plan = source.plan(&r).await.unwrap();
    let b = concat(&read_all(&source, &plan).await);
    assert_eq!(
        b.column(0).as_primitive::<Int32Type>().values().to_vec(),
        vec![1],
        "the row inside the lag waits for a later run"
    );
    let CursorValue::TimestampTicks(bound) = plan.window.unwrap().upper_inclusive else {
        panic!("a datetime2 bound is in ticks");
    };
    // The bound is the clock minus the hour, a little before now.
    let now = db
        .query(
            "SELECT DATEDIFF_BIG(microsecond, CONVERT(datetime2(7), '1970-01-01', 121), SYSDATETIME())",
        )
        .await;
    let now: i64 = now[0][0].as_deref().unwrap().parse().unwrap();
    let held = now * 10 - bound;
    assert!(
        (36_000_000_000..36_600_000_000).contains(&held),
        "held back {held} ticks"
    );
    db.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn split_keys_are_unique_not_null_integers() {
    let Some(mut db) = Db::new().await else {
        return;
    };
    db.exec(&format!(
        "CREATE TABLE t (id int NOT NULL CONSTRAINT t_pk PRIMARY KEY NONCLUSTERED,
                         c int NOT NULL, u varchar(10) NOT NULL, n int NULL, k bigint NOT NULL,
                         rv rowversion);
         CREATE UNIQUE CLUSTERED INDEX t_c ON t (c);
         CREATE UNIQUE INDEX t_u ON t (u);
         CREATE UNIQUE INDEX t_n ON t (n);
         CREATE UNIQUE INDEX t_k ON t (k);
         INSERT INTO t (id, c, u, n, k) SELECT i, i, CONVERT(varchar(10), i), i, i FROM ({}) x",
        numbers(5000)
    ))
    .await;
    let source = db.source(ConnectionLimits {
        max_connections: 4,
        target_split_bytes: 1,
        ..ConnectionLimits::default()
    });
    let request = |key: Option<&str>| {
        let mut r = full(db.table("t"));
        r.mode = incremental("rv", Duration::ZERO, None);
        r.split_key = key.map(str::to_owned);
        r
    };
    // Without a clustered primary key of one integer, no key is guessed.
    let plan = source.plan(&request(None)).await.unwrap();
    assert_eq!(plan.splits, vec![Split::Whole], "{}", plan.split_reason);
    // A named key must be a not null integer with a unique index.
    for bad in ["u", "n"] {
        let e = source.plan(&request(Some(bad))).await.unwrap_err();
        assert!(matches!(e, Error::InvalidRequest(_)), "{bad}: {e}");
    }
    let plan = source.plan(&request(Some("k"))).await.unwrap();
    assert_eq!(plan.splits.len(), 4, "{}", plan.split_reason);
    assert!(plan.split_reason.contains("\"k\""), "{}", plan.split_reason);
    db.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn databases_of_dead_test_processes_are_dropped() {
    let Some(mut db) = Db::new().await else {
        return;
    };
    if !std::path::Path::new("/proc/self").exists() {
        db.drop().await;
        return;
    }
    // No process has a pid past the kernel's limit of 2^22.
    let dead = "conf_9999999_0";
    let q = format!(
        "SELECT COUNT(*) FROM sys.databases WHERE name IN ('{dead}', '{}')",
        db.name
    );
    db.exec(&format!("CREATE DATABASE [{dead}]")).await;
    assert_eq!(db.query(&q).await[0][0].as_deref(), Some("2"));
    sweep_dead_databases(&mut db.conn).await;
    assert_eq!(
        db.query(&q).await[0][0].as_deref(),
        Some("1"),
        "only the dead one is gone"
    );
    db.drop().await;
}
