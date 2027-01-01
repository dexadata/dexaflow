//! The conformance kit of the MySQL source (ADR 0129 item 7), against a
//! real server: the type table round trips, refusals and value faults,
//! empty, wide and large inputs, the session snapshot under concurrent
//! writes, schema changes, the snapshot budget, cursor windows, key ranges,
//! connection limits, privileges and the source cost.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::too_many_lines,
    clippy::many_single_char_names
)]

mod common;

use std::collections::BTreeMap;
use std::time::Duration;

use arrow_array::cast::AsArray;
use arrow_array::types::{
    Date32Type, Decimal128Type, Decimal256Type, DurationMicrosecondType, Float32Type, Float64Type,
    Int8Type, Int16Type, Int32Type, Int64Type, TimestampMicrosecondType, UInt8Type, UInt16Type,
    UInt32Type, UInt64Type,
};
use arrow_array::{Array, RecordBatch};
use arrow_buffer::i256;
use arrow_schema::{DataType, TimeUnit};
use common::{Db, full, one_conn, read_all, rows};
use dexaflow_source_mysql::{
    ConnectionLimits, CursorValue, Error, Mode, MySqlSource, OnSchemaChange, Source, Split,
    ViewKind,
};
use futures_util::TryStreamExt;

fn concat(batches: &[RecordBatch]) -> RecordBatch {
    arrow_select::concat::concat_batches(&batches[0].schema(), batches).unwrap()
}

/// Microseconds since 1970 of a civil time.
fn micros(y: i64, mo: i64, d: i64, h: i64, mi: i64, s: i64, us: i64) -> i64 {
    let y2 = if mo <= 2 { y - 1 } else { y };
    let era = if y2 >= 0 { y2 } else { y2 - 399 } / 400;
    let yoe = y2 - era * 400;
    let doy = (153 * ((mo + 9) % 12) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe - 719_468;
    ((days * 24 + h) * 60 + mi) * 60_000_000 + s * 1_000_000 + us
}

#[tokio::test(flavor = "multi_thread")]
async fn the_type_table_round_trips() {
    let Some(mut db) = Db::new().await else {
        return;
    };
    db.exec(
        "CREATE TABLE t (
            id int PRIMARY KEY,
            i8 tinyint, u8 tinyint unsigned, i16 smallint, u16 smallint unsigned,
            i24 mediumint, u24 mediumint unsigned, i32 int, u32 int unsigned,
            i64 bigint, u64 bigint unsigned,
            f32 float, f64 double,
            d0 decimal(5,0), d2 decimal(38,2), d65 decimal(65,30),
            b5 bit(5), b64 bit(64), y year,
            dt date, dtm datetime, dtm6 datetime(6), ts timestamp(6) NULL, tm time(6),
            c char(4), vc varchar(10), tx text, lt longtext,
            en enum('a','bé'), st set('x','y'),
            js json,
            bn binary(3), vb varbinary(4), bl blob,
            l1 varchar(4) CHARACTER SET latin1
        )",
    )
    .await;
    db.exec(
        "SET time_zone = '+00:00';
         INSERT INTO t VALUES (1,
            -128, 255, -32768, 65535, -8388608, 16777215, -2147483648, 4294967295,
            -9223372036854775808, 18446744073709551615,
            1.5, -2.25,
            -12345, 123456789012345678901234567890123456.78,
            -99999999999999999999999999999999999.999999999999999999999999999999,
            b'10101', b'1111111111111111111111111111111111111111111111111111111111111111', 2155,
            '1000-01-01', '9999-12-31 23:59:59', '1969-12-31 23:59:59.999999',
            '1970-01-01 00:00:01.000001', '-838:59:59.000000',
            'ab', 'ação', 'texto', REPEAT('x', 100000),
            'bé', 'x,y',
            '{\"k\": [1, \"é\"]}',
            'ab', 0x00FF, 0xDEADBEEF,
            'çã'
         );
         INSERT INTO t (id) VALUES (2)",
    )
    .await;
    let source = db.source(one_conn());
    let plan = source.plan(&full(db.table("t"))).await.unwrap();
    assert_eq!(plan.view, ViewKind::SessionSnapshot);
    let b = concat(&read_all(&source, &plan).await);
    assert_eq!(b.num_rows(), 2);
    let col = |n: &str| b.column_by_name(n).unwrap().clone();
    assert_eq!(col("i8").as_primitive::<Int8Type>().value(0), -128);
    assert_eq!(col("u8").as_primitive::<UInt8Type>().value(0), 255);
    assert_eq!(col("i16").as_primitive::<Int16Type>().value(0), -32768);
    assert_eq!(col("u16").as_primitive::<UInt16Type>().value(0), 65535);
    assert_eq!(col("i24").as_primitive::<Int32Type>().value(0), -8_388_608);
    assert_eq!(col("u24").as_primitive::<UInt32Type>().value(0), 16_777_215);
    assert_eq!(col("i32").as_primitive::<Int32Type>().value(0), i32::MIN);
    assert_eq!(col("u32").as_primitive::<UInt32Type>().value(0), u32::MAX);
    assert_eq!(col("i64").as_primitive::<Int64Type>().value(0), i64::MIN);
    assert_eq!(col("u64").as_primitive::<UInt64Type>().value(0), u64::MAX);
    assert!((col("f32").as_primitive::<Float32Type>().value(0) - 1.5).abs() < f32::EPSILON);
    assert!((col("f64").as_primitive::<Float64Type>().value(0) + 2.25).abs() < f64::EPSILON);
    assert_eq!(col("d0").as_primitive::<Decimal128Type>().value(0), -12345);
    assert_eq!(col("d0").data_type(), &DataType::Decimal128(5, 0));
    assert_eq!(
        col("d2").as_primitive::<Decimal128Type>().value(0),
        12_345_678_901_234_567_890_123_456_789_012_345_678
    );
    assert_eq!(col("d65").data_type(), &DataType::Decimal256(65, 30));
    assert_eq!(
        col("d65").as_primitive::<Decimal256Type>().value(0),
        i256::from_string(&format!("-{}", "9".repeat(65))).unwrap()
    );
    assert_eq!(col("b5").as_primitive::<UInt64Type>().value(0), 0b10101);
    assert_eq!(col("b64").as_primitive::<UInt64Type>().value(0), u64::MAX);
    assert_eq!(col("y").as_primitive::<Int16Type>().value(0), 2155);
    assert_eq!(
        i64::from(col("dt").as_primitive::<Date32Type>().value(0)),
        micros(1000, 1, 1, 0, 0, 0, 0) / 86_400_000_000
    );
    assert_eq!(
        col("dtm")
            .as_primitive::<TimestampMicrosecondType>()
            .value(0),
        micros(9999, 12, 31, 23, 59, 59, 0)
    );
    assert_eq!(
        col("dtm6")
            .as_primitive::<TimestampMicrosecondType>()
            .value(0),
        -1
    );
    assert_eq!(
        col("dtm").data_type(),
        &DataType::Timestamp(TimeUnit::Microsecond, None)
    );
    assert_eq!(
        col("ts").data_type(),
        &DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
    );
    assert_eq!(
        col("ts")
            .as_primitive::<TimestampMicrosecondType>()
            .value(0),
        1_000_001
    );
    assert_eq!(
        col("tm").as_primitive::<DurationMicrosecondType>().value(0),
        -(838 * 3600 + 59 * 60 + 59) * 1_000_000
    );
    assert_eq!(col("c").as_string::<i32>().value(0), "ab");
    assert_eq!(col("vc").as_string::<i32>().value(0), "ação");
    assert_eq!(col("tx").as_string::<i32>().value(0), "texto");
    assert_eq!(col("lt").as_string::<i32>().value(0).len(), 100_000);
    assert_eq!(col("en").as_string::<i32>().value(0), "bé");
    assert_eq!(col("st").as_string::<i32>().value(0), "x,y");
    assert_eq!(col("js").as_string::<i32>().value(0), r#"{"k": [1, "é"]}"#);
    assert_eq!(
        b.schema()
            .field_with_name("js")
            .unwrap()
            .metadata()
            .get("ARROW:extension:name")
            .map(String::as_str),
        Some("arrow.json")
    );
    assert_eq!(col("bn").as_binary::<i32>().value(0), b"ab\0");
    assert_eq!(col("vb").as_binary::<i32>().value(0), [0x00, 0xFF]);
    assert_eq!(
        col("bl").as_binary::<i32>().value(0),
        [0xDE, 0xAD, 0xBE, 0xEF]
    );
    assert_eq!(col("l1").as_string::<i32>().value(0), "çã");
    for f in b.schema().fields().iter().skip(1) {
        assert!(col(f.name()).is_null(1), "{} of row 2 is NULL", f.name());
    }
    db.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn types_without_a_lossless_mapping_are_refused_until_cast() {
    let Some(mut db) = Db::new().await else {
        return;
    };
    db.exec(
        "CREATE TABLE g (id int PRIMARY KEY, p point, n int);
         INSERT INTO g VALUES (1, ST_GeomFromText('POINT(1 2)'), 5)",
    )
    .await;
    let source = db.source(one_conn());
    let e = source.plan(&full(db.table("g"))).await.unwrap_err();
    assert!(
        matches!(e, Error::Refused { ref column, ref reason, .. } if column == "p" && reason.contains("cast to BINARY")),
        "{e}"
    );
    let mut r = full(db.table("g"));
    r.casts.insert("p".into(), "binary".into());
    r.casts.insert("n".into(), "char".into());
    let plan = source.plan(&r).await.unwrap();
    let b = concat(&read_all(&source, &plan).await);
    // MySQL's internal format: a 4 byte SRID, then WKB of 21 bytes.
    assert_eq!(b.column(1).as_binary::<i32>().value(0).len(), 25);
    assert_eq!(b.column(2).as_string::<i32>().value(0), "5");
    let mut r = full(db.table("g"));
    r.casts.insert("p".into(), "geometry".into());
    assert!(matches!(
        source.plan(&r).await,
        Err(Error::InvalidRequest(_))
    ));
    db.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn values_a_column_cannot_hold_fail_the_read_with_their_row() {
    let Some(mut db) = Db::new().await else {
        return;
    };
    db.exec(
        "CREATE TABLE z (id int PRIMARY KEY, d date, s varchar(10) CHARACTER SET utf8mb4);
         SET SESSION sql_mode = '';
         INSERT INTO z VALUES (1, '2020-01-01', 'ok'), (2, '0000-00-00', 'zero'), (3, '2020-00-10', 'x')",
    )
    .await;
    let source = db.source(one_conn());
    let plan = source.plan(&full(db.table("z"))).await.unwrap();
    let session = source.open(&plan).await.unwrap();
    let mut r = session.read(&plan.splits[0]).await.unwrap();
    let e = r.try_next().await.unwrap_err();
    assert!(
        matches!(e, Error::Value { ref column, row: 1, ref reason } if column == "d" && reason.contains("zero date")),
        "{e}"
    );
    drop(r);
    // The connection that failed mid stream is gone; the session says so.
    assert!(session.read(&plan.splits[0]).await.is_err());
    let cost = session.close().await.unwrap();
    assert_eq!(cost.unmeasured_connections, 1);
    db.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn empty_wide_and_large_inputs() {
    let Some(mut db) = Db::new().await else {
        return;
    };
    let cols: Vec<String> = (0..300).map(|i| format!("c{i} int")).collect();
    db.exec(&format!(
        "CREATE TABLE e (id int PRIMARY KEY);
         CREATE TABLE w (id int PRIMARY KEY, {});
         INSERT INTO w (id, c0, c299) VALUES (1, 7, 9);
         CREATE TABLE big (id int PRIMARY KEY, v longblob)",
        cols.join(", ")
    ))
    .await;
    let source = db.source(one_conn());
    let plan = source.plan(&full(db.table("e"))).await.unwrap();
    assert_eq!(rows(&read_all(&source, &plan).await), 0);
    let plan = source.plan(&full(db.table("w"))).await.unwrap();
    let b = concat(&read_all(&source, &plan).await);
    assert_eq!(b.num_columns(), 301);
    assert_eq!(b.column(300).as_primitive::<Int32Type>().value(0), 9);
    assert!(b.column(150).is_null(0));
    // A value of 40 MiB spans several 16 MiB packets.
    db.exec("INSERT INTO big VALUES (1, REPEAT('ab', 20971520)), (2, 'small')")
        .await;
    let plan = source.plan(&full(db.table("big"))).await.unwrap();
    let batches = read_all(&source, &plan).await;
    let b = concat(&batches);
    assert_eq!(b.column(1).as_binary::<i32>().value(0).len(), 40 << 20);
    assert_eq!(b.column(1).as_binary::<i32>().value(1), b"small");
    assert_eq!(
        batches.len(),
        2,
        "a row past the byte limit closes its batch"
    );
    db.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_session_snapshot_reads_one_state_under_concurrent_writes() {
    let Some(mut db) = Db::new().await else {
        return;
    };
    db.exec(
        "CREATE TABLE acct (id int PRIMARY KEY, balance bigint NOT NULL);
         INSERT INTO acct WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 20000)
           SELECT i, 100 FROM n",
    )
    .await;
    let limits = ConnectionLimits {
        max_connections: 5,
        target_split_bytes: 1,
        ..ConnectionLimits::default()
    };
    let source = db.source(limits).with_synchronized_snapshot(true);
    let plan = source.plan(&full(db.table("acct"))).await.unwrap();
    assert_eq!(plan.view, ViewKind::SessionSnapshot);
    assert_eq!(plan.splits.len(), 4, "{}", plan.split_reason);
    assert_eq!(plan.connections, 5);
    assert_eq!(plan.max_data_tasks, 1);
    // Transfers keep the total at 2,000,000 in every committed state.
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut writer = db.other().await;
    let s = std::sync::Arc::clone(&stop);
    let w = tokio::spawn(async move {
        let mut n = 0u64;
        while !s.load(std::sync::atomic::Ordering::Relaxed) {
            let (a, b) = (1 + n * 7919 % 20000, 1 + n * 104_729 % 20000);
            writer
                .exec(&format!(
                    "UPDATE acct SET balance = balance + IF(id = {a}, -10, 10) WHERE id IN ({a}, {b}) AND {a} <> {b}"
                ))
                .await
                .unwrap();
            n += 1;
        }
        n
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    let session = std::sync::Arc::new(source.open(&plan).await.unwrap());
    assert_eq!(session.readers(), 4, "{:?}", session.note());
    let mut tasks = Vec::new();
    for split in plan.splits.clone() {
        let session = std::sync::Arc::clone(&session);
        tasks.push(tokio::spawn(async move {
            let mut r = session.read(&split).await.unwrap();
            let mut sum = 0i64;
            let mut n = 0usize;
            while let Some(b) = r.try_next().await.unwrap() {
                let c = b.column(1).as_primitive::<Int64Type>();
                sum += c.values().iter().sum::<i64>();
                n += b.num_rows();
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            (sum, n)
        }));
    }
    let (mut sum, mut n) = (0i64, 0usize);
    for t in tasks {
        let (s, c) = t.await.unwrap();
        sum += s;
        n += c;
    }
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    let updates = w.await.unwrap();
    assert!(updates > 0);
    assert_eq!(n, 20_000);
    assert_eq!(sum, 2_000_000, "the splits saw one state");
    std::sync::Arc::into_inner(session)
        .unwrap()
        .close()
        .await
        .unwrap();
    db.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_source_cost_covers_the_read_itself() {
    let Some(mut db) = Db::new().await else {
        return;
    };
    db.exec(
        "UPDATE performance_schema.setup_consumers SET ENABLED = 'YES' WHERE NAME = 'events_statements_cpu';
         CREATE TABLE c (id int PRIMARY KEY, v varchar(100));
         INSERT INTO c WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 200000)
           SELECT i, REPEAT('v', 100) FROM n",
    )
    .await;
    let source = db.source(one_conn());
    let plan = source.plan(&full(db.table("c"))).await.unwrap();
    assert!(plan.planning_cost.user_seconds > 0.0);
    assert_eq!(plan.planning_cost.statements, 1);
    // The runtime sees the plan through the core contract.
    {
        use dexaflow_source_mysql::SourcePlan as _;
        let core: &dyn Fn(&dexaflow_source_mysql::Plan) -> _ = &|p| {
            (
                p.splits().to_vec(),
                p.max_data_tasks(),
                p.connections(),
                p.estimate(),
                p.planning_cost(),
            )
        };
        assert_eq!(
            core(&plan),
            (
                plan.splits.clone(),
                plan.max_data_tasks,
                plan.connections,
                plan.estimate,
                plan.planning_cost,
            )
        );
        assert!(plan.connections >= 1 && !plan.splits.is_empty());
    }
    let session = source.open(&plan).await.unwrap();
    let mut r = session.read(&plan.splits[0]).await.unwrap();
    while r.try_next().await.unwrap().is_some() {}
    drop(r);
    let cost = session.close().await.unwrap();
    assert!(
        cost.user_seconds > plan.planning_cost.user_seconds,
        "{cost:?}"
    );
    assert_eq!(cost.unmeasured_connections, 0);
    assert!(cost.statements >= 1, "{cost:?}");
    let off = source
        .clone()
        .with_cost_mode(dexaflow_source_mysql::CostMode::Off);
    let plan = off.plan(&full(db.table("c"))).await.unwrap();
    assert!(plan.planning_cost.user_seconds.abs() < f64::EPSILON);
    db.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_changed_schema_fails_the_read() {
    let Some(mut db) = Db::new().await else {
        return;
    };
    db.exec(
        "CREATE TABLE s (id int PRIMARY KEY, a int, b int);
         INSERT INTO s VALUES (1, 1, 1)",
    )
    .await;
    let source = db.source(one_conn());
    let plan = source.plan(&full(db.table("s"))).await.unwrap();
    db.exec("ALTER TABLE s MODIFY b bigint").await;
    let e = source.open(&plan).await.unwrap_err();
    assert!(matches!(e, Error::SchemaChanged { .. }), "{e}");
    let plan = source.plan(&full(db.table("s"))).await.unwrap();
    db.exec("ALTER TABLE s DROP COLUMN a").await;
    let e = source.open(&plan).await.unwrap_err();
    assert!(e.to_string().contains("\"a\" was dropped"), "{e}");
    // Any DDL after the snapshot started, a rebuild or an instant change:
    // the read fails, it does not mix definitions.
    for (i, algorithm) in ["COPY", "INSTANT"].iter().enumerate() {
        let plan = source.plan(&full(db.table("s"))).await.unwrap();
        let session = source.open(&plan).await.unwrap();
        db.exec(&format!(
            "ALTER TABLE s ADD COLUMN c{i} int, ALGORITHM = {algorithm}"
        ))
        .await;
        let e = match session.read(&plan.splits[0]).await {
            Err(e) => e,
            Ok(mut r) => r.try_next().await.unwrap_err(),
        };
        assert!(
            matches!(e, Error::DefinitionChanged { .. }),
            "{algorithm}: {e}"
        );
        session.close().await.unwrap();
    }
    // Outside a snapshot a dropped column fails the statement itself; the
    // connection stays usable and goes back to the session.
    let mut r = full(db.table("s"));
    r.mode = Mode::Incremental {
        cursor: "id".into(),
        safety_lag: Duration::ZERO,
        previous_bound: None,
    };
    let windowed = db.source(ConnectionLimits {
        max_connections: 1,
        read_bytes_per_second: 1,
        ..ConnectionLimits::default()
    });
    let plan = windowed.plan(&r).await.unwrap();
    assert_eq!(plan.view, ViewKind::BoundedWindow);
    let session = windowed.open(&plan).await.unwrap();
    let col = plan.columns.last().unwrap().name.clone();
    db.exec(&format!("ALTER TABLE s DROP COLUMN `{col}`")).await;
    for _ in 0..2 {
        let e = session.read(&plan.splits[0]).await.unwrap_err();
        assert_eq!(e.server_code(), Some(1054), "{e}");
    }
    session.close().await.unwrap();
    // A table gone before the readers lock it: the error, not a fallback.
    db.exec(
        "CREATE TABLE g (id int PRIMARY KEY);
         INSERT INTO g WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 3000)
           SELECT i FROM n",
    )
    .await;
    let many = db
        .source(ConnectionLimits {
            max_connections: 4,
            target_split_bytes: 1,
            ..ConnectionLimits::default()
        })
        .with_synchronized_snapshot(true);
    let plan = many.plan(&full(db.table("g"))).await.unwrap();
    assert_eq!(plan.view, ViewKind::SessionSnapshot);
    db.exec("DROP TABLE g").await;
    let e = many.open(&plan).await.unwrap_err();
    assert_eq!(e.server_code(), Some(1146), "{e}");
    db.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn on_schema_change_decides_the_next_plan() {
    let Some(mut db) = Db::new().await else {
        return;
    };
    db.exec("CREATE TABLE p (id int PRIMARY KEY, a int)").await;
    let source = db.source(one_conn());
    let first = source.plan(&full(db.table("p"))).await.unwrap();
    db.exec("ALTER TABLE p ADD COLUMN n int").await;
    let table = db.table("p");
    let next = |policy| {
        let mut r = full(table.clone());
        r.previous_schema = Some(first.columns.clone());
        r.on_schema_change = policy;
        r
    };
    let e = source.plan(&next(OnSchemaChange::Fail)).await.unwrap_err();
    assert!(e.to_string().contains("\"n\" was added"), "{e}");
    let p = source
        .plan(&next(OnSchemaChange::AddColumns))
        .await
        .unwrap();
    assert_eq!(p.columns.len(), 3);
    let p = source.plan(&next(OnSchemaChange::IgnoreNew)).await.unwrap();
    assert_eq!(p.columns.len(), 2);
    db.exec("ALTER TABLE p MODIFY a bigint").await;
    let e = source
        .plan(&next(OnSchemaChange::AddColumns))
        .await
        .unwrap_err();
    assert!(
        e.to_string().contains("changed type from int to bigint"),
        "{e}"
    );
    db.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_published_names_decide_the_next_plan_through_the_sinks_fold() {
    use dexaflow_engine_core::NameFold;
    let Some(mut db) = Db::new().await else {
        return;
    };
    db.exec("CREATE TABLE pn (id int PRIMARY KEY, Amount int, note text)")
        .await;
    let source = db.source(one_conn());
    let table = db.table("pn");
    let next = |previous: &[&str], policy, fold| {
        let mut r = full(table.clone());
        r.previous_columns = Some(previous.iter().map(|&p| p.to_owned()).collect());
        r.on_schema_change = policy;
        r.name_fold = fold;
        r
    };
    // The sink's upper case names are the source's columns.
    let p = source
        .plan(&next(
            &["ID", "AMOUNT", "NOTE"],
            OnSchemaChange::Fail,
            NameFold::Upper,
        ))
        .await
        .unwrap();
    assert_eq!(p.columns.len(), 3);
    // A new column is named as the source spells it; ignore_new leaves it.
    let e = source
        .plan(&next(
            &["ID", "NOTE"],
            OnSchemaChange::Fail,
            NameFold::Upper,
        ))
        .await
        .unwrap_err();
    assert!(e.to_string().contains("\"Amount\" was added"), "{e}");
    let p = source
        .plan(&next(
            &["ID", "NOTE"],
            OnSchemaChange::IgnoreNew,
            NameFold::Upper,
        ))
        .await
        .unwrap();
    let names: Vec<&str> = p.columns.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(names, ["id", "note"]);
    // A dropped column is named as the sink stores it, under every policy.
    for policy in [
        OnSchemaChange::Fail,
        OnSchemaChange::AddColumns,
        OnSchemaChange::IgnoreNew,
    ] {
        let e = source
            .plan(&next(
                &["ID", "AMOUNT", "NOTE", "GONE"],
                policy,
                NameFold::Upper,
            ))
            .await
            .unwrap_err();
        assert!(e.to_string().contains("\"GONE\" was dropped"), "{e}");
    }
    // Without the fold the sink's names are other columns.
    let e = source
        .plan(&next(
            &["ID", "AMOUNT", "NOTE"],
            OnSchemaChange::AddColumns,
            NameFold::Exact,
        ))
        .await
        .unwrap_err();
    assert!(e.to_string().contains("\"ID\" was dropped"), "{e}");
    db.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_snapshot_budget_refuses_or_falls_back() {
    let Some(mut db) = Db::new().await else {
        return;
    };
    db.exec(
        "CREATE TABLE b (id int PRIMARY KEY, u datetime(6));
         INSERT INTO b VALUES (1, '2020-01-01');
         ANALYZE TABLE b",
    )
    .await;
    let slow = ConnectionLimits {
        max_connections: 1,
        read_bytes_per_second: 1,
        max_snapshot_age: Duration::from_secs(1),
        ..ConnectionLimits::default()
    };
    let source = db.source(slow);
    let e = source.plan(&full(db.table("b"))).await.unwrap_err();
    assert!(
        matches!(e, Error::SnapshotTooLong { max_seconds: 1, .. }),
        "{e}"
    );
    let mut r = full(db.table("b"));
    r.mode = Mode::Incremental {
        cursor: "u".into(),
        safety_lag: Duration::ZERO,
        previous_bound: None,
    };
    let plan = source.plan(&r).await.unwrap();
    assert_eq!(plan.view, ViewKind::BoundedWindow);
    assert_eq!(rows(&read_all(&source, &plan).await), 1);
    db.exec("CREATE TABLE m (id int PRIMARY KEY) ENGINE = MyISAM")
        .await;
    let e = db
        .source(one_conn())
        .plan(&full(db.table("m")))
        .await
        .unwrap_err();
    assert!(e.to_string().contains("MyISAM"), "{e}");
    db.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn windows_read_past_the_bound_and_leave_the_lag_for_later() {
    let Some(mut db) = Db::new().await else {
        return;
    };
    db.exec(
        "CREATE TABLE w (id int PRIMARY KEY, seq bigint, dt datetime(6), ts timestamp(6) NULL);
         SET time_zone = '+00:00';
         INSERT INTO w VALUES
           (1, 10, NOW(6) - INTERVAL 2 HOUR, UTC_TIMESTAMP(6) - INTERVAL 2 HOUR),
           (2, 20, NOW(6) - INTERVAL 1 HOUR, UTC_TIMESTAMP(6) - INTERVAL 1 HOUR),
           (3, 30, NOW(6), UTC_TIMESTAMP(6))",
    )
    .await;
    let source = db.source(one_conn());
    let incremental = |cursor: &str, lag: u64, previous| {
        let mut r = full(db.table("w"));
        r.mode = Mode::Incremental {
            cursor: cursor.into(),
            safety_lag: Duration::from_secs(lag),
            previous_bound: previous,
        };
        r
    };
    // Integer cursor: no clock, no lag.
    let plan = source.plan(&incremental("seq", 600, None)).await.unwrap();
    let w = plan.window.clone().unwrap();
    assert_eq!(w.upper_inclusive, CursorValue::Integer(30));
    assert_eq!(rows(&read_all(&source, &plan).await), 3);
    let plan = source
        .plan(&incremental("seq", 600, Some(CursorValue::Integer(20))))
        .await
        .unwrap();
    assert_eq!(
        plan.window.as_ref().unwrap().lower_exclusive,
        Some(CursorValue::Integer(20))
    );
    assert_eq!(rows(&read_all(&source, &plan).await), 1);
    // Time cursors: the newest row is inside the 30 minute lag.
    for cursor in ["dt", "ts"] {
        let plan = source.plan(&incremental(cursor, 1800, None)).await.unwrap();
        let w = plan.window.clone().unwrap();
        assert_eq!(rows(&read_all(&source, &plan).await), 2, "{cursor} {w:?}");
        // The next run starts at the committed bound, the lag held once at
        // the top (ADR 0128 item 3, amended 2026-12-30), and never moves the
        // bound back.
        let again = source
            .plan(&incremental(cursor, 1800, Some(w.upper_inclusive)))
            .await
            .unwrap();
        let w2 = again.window.clone().unwrap();
        assert!(w2.upper_inclusive >= w.upper_inclusive);
        assert_eq!(w2.lower_exclusive, Some(w.upper_inclusive), "{cursor}");
        assert_eq!(rows(&read_all(&source, &again).await), 0, "{cursor}");
    }
    assert!(matches!(
        source.plan(&incremental("nope", 0, None)).await,
        Err(Error::InvalidRequest(_))
    ));
    db.exec("CREATE TABLE e (id int PRIMARY KEY, seq int)")
        .await;
    let mut r = full(db.table("e"));
    r.mode = Mode::Incremental {
        cursor: "seq".into(),
        safety_lag: Duration::ZERO,
        previous_bound: None,
    };
    let plan = source.plan(&r).await.unwrap();
    assert!(plan.window.is_none() && plan.splits.is_empty(), "{plan:?}");
    db.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn key_ranges_cover_every_row_once() {
    let Some(mut db) = Db::new().await else {
        return;
    };
    db.exec(
        "CREATE TABLE k (id bigint PRIMARY KEY, v int);
         INSERT INTO k WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 10000)
           SELECT i, i FROM n;
         CREATE TABLE sparse (id bigint PRIMARY KEY);
         INSERT INTO sparse WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 1000)
           SELECT i * 1000 FROM n;
         CREATE TABLE uk (a varchar(10) PRIMARY KEY, u int NOT NULL, UNIQUE KEY (u));
         INSERT INTO uk WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 1000)
           SELECT CONCAT('k', i), i FROM n;
         ANALYZE TABLE k, sparse, uk",
    )
    .await;
    let limits = ConnectionLimits {
        max_connections: 4,
        target_split_bytes: 1,
        ..ConnectionLimits::default()
    };
    let source = db.source(limits).with_synchronized_snapshot(true);
    let plan = source.plan(&full(db.table("k"))).await.unwrap();
    assert_eq!(plan.splits.len(), 3, "{}", plan.split_reason);
    assert!(matches!(&plan.splits[0], Split::KeyRange { low: None, .. }));
    let b = concat(&read_all(&source, &plan).await);
    let mut ids: Vec<i64> = b.column(0).as_primitive::<Int64Type>().values().to_vec();
    ids.sort_unstable();
    assert_eq!(ids, (1..=10_000).collect::<Vec<_>>());
    let plan = source.plan(&full(db.table("sparse"))).await.unwrap();
    assert_eq!(plan.splits, vec![Split::Whole]);
    assert!(
        plan.split_reason.contains("sparse"),
        "{}",
        plan.split_reason
    );
    let plan = source.plan(&full(db.table("uk"))).await.unwrap();
    assert_eq!(plan.splits, vec![Split::Whole], "{}", plan.split_reason);
    assert!(
        plan.split_reason
            .contains("no unique, not null integer key"),
        "{}",
        plan.split_reason
    );
    let mut r = full(db.table("uk"));
    r.split_key = Some("u".into());
    let plan = source.plan(&r).await.unwrap();
    assert_eq!(plan.splits.len(), 3, "{}", plan.split_reason);
    assert_eq!(rows(&read_all(&source, &plan).await), 1000);
    db.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_integer_cursor_cuts_its_window_into_ranges() {
    let Some(mut db) = Db::new().await else {
        return;
    };
    // A cursor with repeated values and no index of its own: the ranges
    // partition its values, so no unique key is needed.
    db.exec(
        "CREATE TABLE e (id bigint PRIMARY KEY, seq int NOT NULL);
         INSERT INTO e WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 10000)
           SELECT i, i DIV 2 FROM n;
         ANALYZE TABLE e",
    )
    .await;
    let source = db.source(ConnectionLimits {
        max_connections: 4,
        target_split_bytes: 1,
        ..ConnectionLimits::default()
    });
    let mut r = full(db.table("e"));
    r.mode = Mode::Incremental {
        cursor: "seq".into(),
        safety_lag: Duration::ZERO,
        previous_bound: Some(CursorValue::Integer(4000)),
    };
    // One data task: a snapshot on one connection, one read.
    let plan = source.plan(&r).await.unwrap();
    assert_eq!(plan.view, ViewKind::SessionSnapshot);
    assert_eq!(plan.splits, vec![Split::Whole], "{}", plan.split_reason);
    // Spread over data tasks: a bounded window, each range its own read.
    r.spread = true;
    let plan = source.plan(&r).await.unwrap();
    assert_eq!(plan.view, ViewKind::BoundedWindow);
    assert_eq!(plan.splits.len(), 4, "{}", plan.split_reason);
    for s in &plan.splits {
        let Split::KeyRange { column, low, high } = s else {
            panic!("{s:?}");
        };
        assert_eq!(column, "seq");
        for cut in [low, high].into_iter().flatten() {
            assert!((4001..=5000).contains(cut), "{plan:#?}");
        }
    }
    // Sized by the window's rows, not the table's, at the table's bytes
    // per row.
    assert_eq!(plan.estimate.rows, 1999);
    let whole = source.plan(&full(db.table("e"))).await.unwrap().estimate;
    assert_eq!(
        plan.estimate.bytes,
        1999 * (whole.bytes / whole.rows.max(1))
    );
    let b = concat(&read_all(&source, &plan).await);
    let mut ids: Vec<i64> = b.column(0).as_primitive::<Int64Type>().values().to_vec();
    ids.sort_unstable();
    assert_eq!(ids, (8002..=10_000).collect::<Vec<_>>());
    // The bound the stream stores is the window's top.
    {
        use dexaflow_source_mysql::SourcePlan as _;
        assert_eq!(plan.bound(), Some(CursorValue::Integer(5000).to_cursor()));
        let full_plan = source.plan(&full(db.table("e"))).await.unwrap();
        assert_eq!(full_plan.bound(), None);
    }
    // A named split key keeps the table's own ranges.
    r.split_key = Some("id".into());
    let plan = source.plan(&r).await.unwrap();
    assert!(
        plan.splits
            .iter()
            .any(|s| matches!(s, Split::KeyRange { column, .. } if column == "id")),
        "{}",
        plan.split_reason
    );
    assert_eq!(rows(&read_all(&source, &plan).await), 1999);
    // A time cursor is not cut: its window splits on the table's key.
    db.exec(
        "CREATE TABLE t (id bigint PRIMARY KEY, at datetime(6) NOT NULL);
         INSERT INTO t WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 10000)
           SELECT i, TIMESTAMP('2026-01-01') + INTERVAL i SECOND FROM n;
         ANALYZE TABLE t",
    )
    .await;
    let mut r = full(db.table("t"));
    r.mode = Mode::Incremental {
        cursor: "at".into(),
        safety_lag: Duration::ZERO,
        previous_bound: None,
    };
    r.spread = true;
    let plan = source.plan(&r).await.unwrap();
    assert_eq!(plan.view, ViewKind::BoundedWindow);
    assert!(
        plan.splits
            .iter()
            .all(|s| !matches!(s, Split::KeyRange { column, .. } if column == "at")),
        "{plan:#?}"
    );
    assert_eq!(rows(&read_all(&source, &plan).await), 10_000);
    db.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn reads_never_exceed_the_connection_limit() {
    let Some(mut db) = Db::new().await else {
        return;
    };
    db.exec(
        "CREATE TABLE r (id int PRIMARY KEY);
         INSERT INTO r WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 5000)
           SELECT i FROM n",
    )
    .await;
    let config = db.reader_user("conf_limit", "SELECT, LOCK TABLES").await;
    for max in [1usize, 2, 3] {
        let limits = ConnectionLimits {
            max_connections: max,
            target_split_bytes: 1,
            ..ConnectionLimits::default()
        };
        let source = MySqlSource::new(config.clone(), limits).with_synchronized_snapshot(true);
        let plan = source.plan(&full(db.table("r"))).await.unwrap();
        assert!(plan.connections <= max, "{max}: {plan:?}");
        // Per reader: four batches of 16 MiB and the 1 MiB read buffer.
        assert_eq!(
            source.declared_memory_bytes(&plan),
            u64::try_from(plan.connections.max(1)).unwrap() * 68_157_440
        );
        let session = source.open(&plan).await.unwrap();
        let open = db
            .query(&format!(
                "SELECT COUNT(*) FROM information_schema.PROCESSLIST WHERE USER = '{}'",
                config.user
            ))
            .await;
        let open: usize = open[0][0].as_deref().unwrap().parse().unwrap();
        assert!(open <= max, "{max}: {open} connections");
        assert_eq!(session.readers(), (max - 1).max(1).min(plan.splits.len()));
        assert!(session.note().is_none(), "{:?}", session.note());
        session.close().await.unwrap();
    }
    db.exec("DROP USER 'conf_limit'@'%'").await;
    db.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_user_without_lock_or_measure_privileges_still_reads() {
    let Some(mut db) = Db::new().await else {
        return;
    };
    db.exec(
        "CREATE TABLE q (id int PRIMARY KEY);
         INSERT INTO q WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 3000)
           SELECT i FROM n",
    )
    .await;
    let config = db.reader_user("conf_reader", "SELECT").await;
    let limits = ConnectionLimits {
        max_connections: 4,
        target_split_bytes: 1,
        ..ConnectionLimits::default()
    };
    let source = MySqlSource::new(config.clone(), limits).with_synchronized_snapshot(true);
    let plan = source.plan(&full(db.table("q"))).await.unwrap();
    assert!(plan.splits.len() > 1);
    let session = source.open(&plan).await.unwrap();
    assert_eq!(session.readers(), 1);
    assert!(format!("{session:?}").contains("readers: 1"), "{session:?}");
    assert!(
        session.note().unwrap().contains("one connection"),
        "{:?}",
        session.note()
    );
    let mut n = 0;
    for s in &plan.splits {
        let mut r = session.read(s).await.unwrap();
        let mut here = 0;
        while let Some(b) = r.try_next().await.unwrap() {
            here += b.num_rows();
        }
        assert_eq!(r.rows(), u64::try_from(here).unwrap());
        assert!(format!("{r:?}").contains(&format!("rows: {here}")), "{r:?}");
        n += here;
    }
    assert_eq!(n, 3000);
    let cost = session.close().await.unwrap();
    assert_eq!(cost.unmeasured_connections, 1);
    // By default a snapshot reads on one connection and takes no lock.
    let default_source = MySqlSource::new(config.clone(), limits);
    let plan = default_source.plan(&full(db.table("q"))).await.unwrap();
    assert_eq!(plan.view, ViewKind::SessionSnapshot);
    assert_eq!((plan.connections, plan.splits.len()), (1, 1), "{plan:?}");
    let session = default_source.open(&plan).await.unwrap();
    assert_eq!(session.readers(), 1);
    assert!(session.note().is_none(), "{:?}", session.note());
    session.close().await.unwrap();
    // Without a lock to take, nothing falls back: one snapshot reader, or
    // several readers outside a snapshot.
    let one = MySqlSource::new(
        config.clone(),
        ConnectionLimits {
            max_connections: 2,
            target_split_bytes: 1,
            ..ConnectionLimits::default()
        },
    )
    .with_synchronized_snapshot(true);
    let plan = one.plan(&full(db.table("q"))).await.unwrap();
    let session = one.open(&plan).await.unwrap();
    assert_eq!(session.readers(), 1);
    assert!(session.note().is_none(), "{:?}", session.note());
    session.close().await.unwrap();
    // An integer cursor needs to see the table's writers: the lock tables,
    // and nothing else beyond SELECT.
    db.exec("GRANT SELECT ON performance_schema.data_locks TO 'conf_reader'@'%'")
        .await;
    let mut r = full(db.table("q"));
    r.mode = Mode::Incremental {
        cursor: "id".into(),
        safety_lag: Duration::ZERO,
        previous_bound: None,
    };
    let windowed = MySqlSource::new(
        config.clone(),
        ConnectionLimits {
            max_connections: 4,
            target_split_bytes: 1,
            read_bytes_per_second: 1,
            ..ConnectionLimits::default()
        },
    );
    let plan = windowed.plan(&r).await.unwrap();
    assert_eq!(plan.view, ViewKind::BoundedWindow, "{plan:?}");
    {
        // A window may fan out: the core contract sees the same counts.
        use dexaflow_source_mysql::SourcePlan as _;
        assert!(plan.max_data_tasks > 1, "{plan:?}");
        assert_eq!(plan.max_data_tasks(), plan.max_data_tasks);
        assert!(plan.connections > 1, "{plan:?}");
        assert_eq!(plan.connections(), plan.connections);
    }
    let session = windowed.open(&plan).await.unwrap();
    assert!(session.readers() > 1, "{plan:?}");
    assert!(session.note().is_none(), "{:?}", session.note());
    session.close().await.unwrap();
    db.exec("DROP USER 'conf_reader'@'%'").await;
    db.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn discovery_lists_relations_and_their_mappings() {
    let Some(mut db) = Db::new().await else {
        return;
    };
    db.exec(
        "CREATE TABLE a (id int PRIMARY KEY, g geometry);
         CREATE VIEW v AS SELECT id FROM a",
    )
    .await;
    let source = db.source(one_conn());
    let all = source.discover().await.unwrap();
    let mine: Vec<_> = all.iter().filter(|r| r.table.database == db.name).collect();
    assert_eq!(mine.len(), 2);
    assert_eq!(
        (mine[0].table.name.as_str(), mine[0].kind.as_str()),
        ("a", "table")
    );
    assert_eq!(
        (mine[1].table.name.as_str(), mine[1].kind.as_str()),
        ("v", "view")
    );
    assert_eq!(mine[0].columns.len(), 2);
    assert!(mine[0].columns[0].mapping.is_ok());
    assert!(mine[0].columns[1].mapping.is_err());
    assert!(all.iter().all(|r| r.table.database != "mysql"));
    let plan = source.plan(&full(db.table("v"))).await.unwrap();
    assert_eq!(plan.splits, vec![Split::Whole]);
    assert!(plan.split_reason.contains("view") || plan.splits.len() == 1);
    assert!(matches!(
        source.plan(&full(db.table("nope"))).await,
        Err(Error::InvalidRequest(_))
    ));
    db.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn splits_of_another_plan_are_refused() {
    let Some(mut db) = Db::new().await else {
        return;
    };
    db.exec("CREATE TABLE o (id int PRIMARY KEY)").await;
    let source = db.source(one_conn());
    let plan = source.plan(&full(db.table("o"))).await.unwrap();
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
    let r = session.read(&plan.splits[0]).await.unwrap();
    assert_eq!(r.schema().fields().len(), 1);
    drop(r);
    session.close().await.unwrap();
    let _ = BTreeMap::<String, String>::new();
    db.drop().await;
}

/// An incremental request on `id` past `previous`, with `lag`.
fn on_id(
    table: dexaflow_source_mysql::TableRef,
    lag: Duration,
    previous: Option<CursorValue>,
) -> dexaflow_source_mysql::PlanRequest {
    let mut r = full(table);
    r.mode = Mode::Incremental {
        cursor: "id".into(),
        safety_lag: lag,
        previous_bound: previous,
    };
    r
}

#[tokio::test(flavor = "multi_thread")]
async fn an_integer_cursor_waits_for_open_writers_and_never_skips_their_rows() {
    let Some(mut db) = Db::new().await else {
        return;
    };
    db.exec("CREATE TABLE o (id bigint AUTO_INCREMENT PRIMARY KEY, v int)")
        .await;
    db.exec("CREATE TABLE other (id int PRIMARY KEY)").await;
    db.exec("INSERT INTO o (v) VALUES (1), (2)").await;
    let source = db.source(one_conn());
    let lag = Duration::from_secs(2);
    let p1 = source.plan(&on_id(db.table("o"), lag, None)).await.unwrap();
    let b1 = p1.window.clone().unwrap().upper_inclusive;
    assert_eq!(b1, CursorValue::Integer(2));
    // T1 takes id 3 and stays open; T2 takes id 4 and commits; a writer
    // of another table is not waited for.
    // A reader of information_schema.innodb_trx (a monitoring agent) fills
    // its cache just before T1 begins: the plan must still see T1.
    let mut monitor = db.other().await;
    monitor
        .query("SELECT COUNT(*) FROM information_schema.innodb_trx")
        .await
        .unwrap();
    let mut t1 = db.other().await;
    t1.exec("START TRANSACTION").await.unwrap();
    t1.exec("INSERT INTO o (v) VALUES (3)").await.unwrap();
    let mut t2 = db.other().await;
    t2.exec("INSERT INTO o (v) VALUES (4)").await.unwrap();
    let mut t3 = db.other().await;
    t3.exec("START TRANSACTION").await.unwrap();
    t3.exec("INSERT INTO other VALUES (1)").await.unwrap();
    // T1 outlives the lag: the plan fails, and a later plan may pass.
    let started = std::time::Instant::now();
    match source.plan(&on_id(db.table("o"), lag, Some(b1))).await {
        Err(e @ Error::OpenTransactions { count: 1, .. }) => {
            assert!(e.to_string().contains("safety_lag_seconds"), "{e}");
        }
        other => panic!("{other:?}"),
    }
    assert!(started.elapsed() >= lag);
    // T1 ends inside the lag: the plan waits for it, and the window holds
    // both its row and T2's.
    let commit = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(300)).await;
        t1.exec("COMMIT").await.unwrap();
        t1
    });
    let p2 = source
        .plan(&on_id(db.table("o"), lag, Some(b1)))
        .await
        .unwrap();
    commit.await.unwrap();
    assert_eq!(
        p2.window.clone().unwrap().upper_inclusive,
        CursorValue::Integer(4)
    );
    assert_eq!(rows(&read_all(&source, &p2).await), 2);
    t3.exec("ROLLBACK").await.unwrap();
    // No open writer: no wait.
    let started = std::time::Instant::now();
    let p3 = source
        .plan(&on_id(db.table("o"), lag, Some(CursorValue::Integer(4))))
        .await
        .unwrap();
    assert!(started.elapsed() < lag);
    assert!(p3.splits.is_empty() || rows(&read_all(&source, &p3).await) == 0);
    db.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_integer_cursor_is_refused_where_its_writers_cannot_be_seen() {
    let Some(mut db) = Db::new().await else {
        return;
    };
    db.exec("CREATE TABLE w (id int PRIMARY KEY, v int)").await;
    db.exec("INSERT INTO w VALUES (1, 1)").await;
    db.exec("CREATE VIEW wv AS SELECT id, v FROM w").await;
    let source = db.source(one_conn());
    match source
        .plan(&on_id(db.table("wv"), Duration::from_secs(1), None))
        .await
    {
        Err(e @ Error::InvalidRequest(_)) => {
            assert!(e.to_string().contains("is a view"), "{e}");
        }
        other => panic!("{other:?}"),
    }
    // A user who may not read the lock tables is told what to grant.
    let config = db.reader_user("conf_nolocks", "SELECT").await;
    let reader = MySqlSource::new(config, one_conn());
    match reader
        .plan(&on_id(db.table("w"), Duration::from_secs(1), None))
        .await
    {
        Err(e @ Error::InvalidRequest(_)) => {
            assert!(e.to_string().contains("grant SELECT on it"), "{e}");
        }
        other => panic!("{other:?}"),
    }
    db.drop().await;
}
