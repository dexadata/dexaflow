//! The conformance kit of the Postgres source (ADR 0129 item 7), against a
//! real server: correctness (the type table round trips, nulls, empty input,
//! a wide row, a very large value), protocol (snapshot consistency under
//! concurrent writes, schema change, the snapshot budget, windows), bounds
//! (the connection limit) and cost (the source's CPU is reported).

#![allow(
    clippy::panic,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::too_many_lines
)]

mod common;

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use arrow_array::cast::AsArray;
use arrow_array::types::IntervalMonthDayNano;
use arrow_array::types::{
    Date32Type, Decimal128Type, Decimal256Type, Float32Type, Float64Type, Int16Type, Int32Type,
    Int64Type, IntervalMonthDayNanoType, Time64MicrosecondType, TimestampMicrosecondType,
    UInt32Type,
};
use arrow_array::{Array, RecordBatch};
use arrow_buffer::i256;
use common::{Db, full, read_all, rows};
use dexaflow_source_postgres::contract::{ConnectionLimits, CursorValue, Mode, Plan, Window};
use dexaflow_source_postgres::error::SchemaChange;
use dexaflow_source_postgres::{
    CostMode, Error, OnBadValue, OnSchemaChange, PostgresSource, Source, SourceCost, Split, Tls,
    UnknownTypes, ViewKind,
};

fn one_conn() -> ConnectionLimits {
    ConnectionLimits {
        max_connections: 1,
        ..ConnectionLimits::default()
    }
}

/// Value of a column of a batch's first row as the server computes it with
/// the generic driver, our oracle.
async fn oracle_i64(db: &Db, sql: &str) -> i64 {
    db.client
        .query_one(sql, &[])
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .get(0)
}

/// The one batch of a small read.
fn concat(batches: &[RecordBatch]) -> RecordBatch {
    assert_eq!(
        batches.len(),
        1,
        "expected one batch, got {}",
        batches.len()
    );
    batches[0].clone()
}

#[tokio::test(flavor = "multi_thread")]
async fn the_type_table_round_trips() {
    let Some(db) = Db::new().await else { return };
    db.exec(
        "CREATE TYPE mood AS ENUM ('sad', 'happy');
         CREATE DOMAIN positive AS int8 CHECK (VALUE > 0);
         CREATE TABLE types (
           id int8 PRIMARY KEY, b bool, i2 int2, i4 int4, i8 int8, o oid, f4 float4, f8 float8,
           n numeric(12,3), nbig numeric(50,10), t text, vc varchar(5), bp char(4), nm name,
           j json, jb jsonb, by bytea, u uuid, d date, ts timestamp, tz timestamptz, tm time,
           iv interval, ints int4[], at text[], md mood, dom positive);
         INSERT INTO types VALUES
          (1, true, -32768, -2147483648, -9223372036854775808, 4294967295, 'NaN', '-Infinity',
           -123456789.123, '-1234567890123456789012345678901234567890.0123456789',
           'héllo 🦀', 'abcde', 'ab', 'nm', '{\"a\": [1, 2]}', '{\"b\": 1, \"a\": 2}',
           '\\x00ff', 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', '4713-01-01 BC',
           '4713-01-01 00:00:00 BC', '2026-12-26 04:00:00.123456+00', '23:59:59.999999',
           '1 year 2 months 3 days 04:05:06.789', '{1,NULL,3}', '{\"a\",\"b c\"}', 'happy', 5),
          (2, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
           NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL),
          (3, false, 32767, 2147483647, 9223372036854775807, 0, 'Infinity', 1e308,
           999999999.999, '0.0000000001', '', '', '', '', '[]', 'null', '\\x',
           '00000000-0000-0000-0000-000000000000', '294246-12-31', '294246-12-31 23:59:59.999999',
           '1970-01-01 00:00:00+05', '00:00', '-1 mon -2 days -00:00:00.000001', '{}', '{NULL}',
           'sad', 9223372036854775807);",
    )
    .await;
    let mut req = full(db.table("types"));
    req.columns = None;
    let source = db.source(one_conn());
    let plan = source.plan(&req).await.unwrap();
    assert_eq!(plan.view, ViewKind::SessionSnapshot);
    let mut batches = read_all(&source, &plan).await;
    // One split and one connection: rows come in heap order, sort to be sure.
    batches.retain(|b| b.num_rows() > 0);
    let b = concat(&batches);
    assert_eq!(b.num_rows(), 3);
    let ids = b.column(0).as_primitive::<Int64Type>();
    let row = |id: i64| (0..3).find(|i| ids.value(*i) == id).unwrap();
    let (r1, r2, r3) = (row(1), row(2), row(3));
    let col = |name: &str| b.column_by_name(name).unwrap().clone();

    // Row 2 is null everywhere but its key.
    for (i, c) in b.columns().iter().enumerate().skip(1) {
        assert!(c.is_null(r2), "column {i} is not null");
    }

    assert!(col("b").as_boolean().value(r1));
    assert!(!col("b").as_boolean().value(r3));
    assert_eq!(col("i2").as_primitive::<Int16Type>().value(r1), i16::MIN);
    assert_eq!(col("i2").as_primitive::<Int16Type>().value(r3), i16::MAX);
    assert_eq!(col("i4").as_primitive::<Int32Type>().value(r1), i32::MIN);
    assert_eq!(col("i4").as_primitive::<Int32Type>().value(r3), i32::MAX);
    assert_eq!(col("i8").as_primitive::<Int64Type>().value(r1), i64::MIN);
    assert_eq!(col("i8").as_primitive::<Int64Type>().value(r3), i64::MAX);
    assert_eq!(col("o").as_primitive::<UInt32Type>().value(r1), u32::MAX);
    assert!(col("f4").as_primitive::<Float32Type>().value(r1).is_nan());
    assert_eq!(
        col("f4").as_primitive::<Float32Type>().value(r3),
        f32::INFINITY
    );
    assert_eq!(
        col("f8").as_primitive::<Float64Type>().value(r1),
        f64::NEG_INFINITY
    );
    assert_eq!(col("f8").as_primitive::<Float64Type>().value(r3), 1e308);
    assert_eq!(
        col("n").as_primitive::<Decimal128Type>().value(r1),
        -123_456_789_123
    );
    assert_eq!(
        col("n").as_primitive::<Decimal128Type>().value(r3),
        999_999_999_999
    );
    assert_eq!(
        col("nbig").as_primitive::<Decimal256Type>().value(r1),
        i256::from_string("-12345678901234567890123456789012345678900123456789").unwrap()
    );
    assert_eq!(
        col("nbig").as_primitive::<Decimal256Type>().value(r3),
        i256::from_i128(1)
    );
    assert_eq!(col("t").as_string::<i32>().value(r1), "héllo 🦀");
    assert_eq!(col("t").as_string::<i32>().value(r3), "");
    assert_eq!(col("vc").as_string::<i32>().value(r1), "abcde");
    assert_eq!(
        col("bp").as_string::<i32>().value(r1),
        "ab  ",
        "char(n) keeps its padding"
    );
    assert_eq!(col("nm").as_string::<i32>().value(r1), "nm");
    assert_eq!(col("j").as_string::<i32>().value(r1), r#"{"a": [1, 2]}"#);
    assert_eq!(
        col("jb").as_string::<i32>().value(r1),
        r#"{"a": 2, "b": 1}"#
    );
    assert_eq!(col("jb").as_string::<i32>().value(r3), "null");
    assert_eq!(col("by").as_binary::<i32>().value(r1), &[0x00, 0xff]);
    assert_eq!(col("by").as_binary::<i32>().value(r3), b"");
    assert_eq!(
        col("u").as_fixed_size_binary().value(r1),
        &[
            0xa0, 0xee, 0xbc, 0x99, 0x9c, 0x0b, 0x4e, 0xf8, 0xbb, 0x6d, 0x6b, 0xb9, 0xbd, 0x38,
            0x0a, 0x11
        ]
    );
    // Dates and times against the server's own arithmetic.
    for (id, r) in [(1, r1), (3, r3)] {
        let days = oracle_i64(
            &db,
            &format!(
                "SELECT (d - date '1970-01-01')::int8 FROM {}.types WHERE id = {id}",
                db.schema
            ),
        )
        .await;
        assert_eq!(
            i64::from(col("d").as_primitive::<Date32Type>().value(r)),
            days
        );
        for c in ["ts", "tz", "tm"] {
            let micros = oracle_i64(
                &db,
                &format!(
                    "SELECT (extract(epoch FROM {c}) * 1000000)::int8 FROM {}.types WHERE id = {id}",
                    db.schema
                ),
            )
            .await;
            let got = match c {
                "tm" => col(c).as_primitive::<Time64MicrosecondType>().value(r),
                _ => col(c).as_primitive::<TimestampMicrosecondType>().value(r),
            };
            assert_eq!(got, micros, "{c} of row {id}");
        }
    }
    assert_eq!(
        col("iv")
            .as_primitive::<IntervalMonthDayNanoType>()
            .value(r1),
        IntervalMonthDayNano::new(14, 3, 14_706_789_000_000)
    );
    assert_eq!(
        col("iv")
            .as_primitive::<IntervalMonthDayNanoType>()
            .value(r3),
        IntervalMonthDayNano::new(-1, -2, -1_000)
    );
    let ints = col("ints");
    let ints = ints.as_list::<i32>();
    let first = ints.value(r1);
    let first = first.as_primitive::<Int32Type>();
    assert_eq!(first.len(), 3);
    assert_eq!(first.value(0), 1);
    assert!(first.is_null(1));
    assert_eq!(first.value(2), 3);
    assert_eq!(ints.value(r3).len(), 0, "an empty array is an empty list");
    let at = col("at");
    let at = at.as_list::<i32>();
    let texts = at.value(r1);
    assert_eq!(texts.as_string::<i32>().value(1), "b c");
    assert!(at.value(r3).is_null(0));
    assert_eq!(col("md").as_string::<i32>().value(r1), "happy");
    assert_eq!(col("dom").as_primitive::<Int64Type>().value(r3), i64::MAX);
    assert_eq!(
        b.schema()
            .field_with_name("u")
            .unwrap()
            .metadata()
            .get("ARROW:extension:name")
            .map(String::as_str),
        Some("arrow.uuid")
    );
    db.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn types_without_a_lossless_mapping_are_refused_until_cast_when_strict() {
    let Some(db) = Db::new().await else { return };
    db.exec(
        "CREATE TABLE odd (id int, tt timetz, m money, ip inet, n numeric);
         INSERT INTO odd VALUES (1, '04:05:06+02', 12.34, '10.0.0.1/8', 1.5)",
    )
    .await;
    let source = db.source(one_conn());
    for column in ["tt", "m", "ip", "n"] {
        let mut req = full(db.table("odd"));
        req.unknown_types = UnknownTypes::Fail;
        req.columns = Some(vec!["id".into(), column.into()]);
        match source.plan(&req).await {
            Err(Error::Refused {
                column: c, reason, ..
            }) => {
                assert_eq!(c, column);
                assert!(reason.contains("cast to"), "{reason}");
            }
            other => panic!("{column}: {other:?}"),
        }
    }
    let mut req = full(db.table("odd"));
    req.casts = BTreeMap::from([
        ("tt".into(), "text".into()),
        ("m".into(), "numeric(20,2)".into()),
        ("ip".into(), "text".into()),
        ("n".into(), "numeric(10,4)".into()),
    ]);
    let plan = source.plan(&req).await.unwrap();
    let cast = plan.schema.columns.iter().find(|c| c.name == "m").unwrap();
    assert_eq!(cast.source_type, "money");
    assert_eq!(cast.cast.as_deref(), Some("numeric(20,2)"));
    let b = read_all(&source, &plan).await;
    let b = concat(&b);
    assert_eq!(b.column(1).as_string::<i32>().value(0), "04:05:06+02");
    assert_eq!(b.column(2).as_primitive::<Decimal128Type>().value(0), 1234);
    assert_eq!(b.column(3).as_string::<i32>().value(0), "10.0.0.1/8");
    assert_eq!(
        b.column(4).as_primitive::<Decimal128Type>().value(0),
        15_000
    );
    // A bad cast is refused before it reaches the server.
    let mut bad = full(db.table("odd"));
    bad.casts = BTreeMap::from([("n".into(), "text; select 1".into())]);
    assert!(matches!(
        source.plan(&bad).await,
        Err(Error::InvalidRequest(_))
    ));
    db.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn types_without_a_mapping_are_read_as_the_servers_text_by_default() {
    let Some(db) = Db::new().await else { return };
    db.exec(
        "CREATE TABLE odd (id int, tt timetz, m money, ip inet[], n numeric);
         INSERT INTO odd VALUES (1, '04:05:06+02', 12.34, '{10.0.0.1/8}', 1.5)",
    )
    .await;
    let source = db.source(one_conn());
    let mut req = full(db.table("odd"));
    // A cast the stream names still wins over the default.
    req.casts = BTreeMap::from([("n".into(), "numeric(10,4)".into())]);
    let plan = source.plan(&req).await.unwrap();
    let col = |name: &str| plan.schema.columns.iter().find(|c| c.name == name).unwrap();
    for (name, ty) in [
        ("tt", "time with time zone"),
        ("m", "money"),
        ("ip", "inet[]"),
    ] {
        let c = col(name);
        assert!(c.as_text, "{name}");
        assert_eq!(c.cast.as_deref(), Some("text"), "{name}");
        assert_eq!(c.source_type, ty);
        // The read receives text, with no modifier.
        assert_eq!((c.type_oid, c.typmod), (25, -1), "{name}");
    }
    assert!(!col("id").as_text && !col("n").as_text);
    let schema = plan.schema.arrow_schema();
    let field = schema.field_with_name("ip").unwrap();
    assert_eq!(field.data_type(), &arrow_schema::DataType::Utf8);
    assert_eq!(
        field
            .metadata()
            .get(dexaflow_engine_core::SOURCE_TYPE_KEY)
            .map(String::as_str),
        Some("inet[]")
    );
    assert!(schema.field_with_name("id").unwrap().metadata().is_empty());
    let b = concat(&read_all(&source, &plan).await);
    assert_eq!(b.column(1).as_string::<i32>().value(0), "04:05:06+02");
    assert_eq!(b.column(2).as_string::<i32>().value(0), "$12.34");
    assert_eq!(b.column(3).as_string::<i32>().value(0), "{10.0.0.1/8}");
    assert_eq!(
        b.column(4).as_primitive::<Decimal128Type>().value(0),
        15_000
    );
    // A mapped type the caller names is read as text the same way, for a
    // sink that cannot hold it; a name it does not read, or casts, is
    // refused.
    let mut req = full(db.table("odd"));
    req.unknown_types = UnknownTypes::Fail;
    req.columns = Some(vec!["id".into(), "tt".into()]);
    req.text_columns = ["id".to_owned(), "tt".to_owned()].into();
    let text = source.plan(&req).await.unwrap();
    assert!(
        text.schema
            .columns
            .iter()
            .all(|c| c.as_text && c.cast.as_deref() == Some("text"))
    );
    assert_eq!(
        text.schema.arrow_schema().field(0).metadata()[dexaflow_engine_core::SOURCE_TYPE_KEY],
        "integer"
    );
    let b = concat(&read_all(&source, &text).await);
    assert_eq!(b.column(0).as_string::<i32>().value(0), "1");
    for (names, casts) in [
        (vec!["id".to_owned(), "nope".to_owned()], BTreeMap::new()),
        (
            vec!["id".to_owned()],
            BTreeMap::from([("id".into(), "bigint".into())]),
        ),
    ] {
        let mut req = full(db.table("odd"));
        req.text_columns = names.into_iter().collect();
        req.casts = casts;
        assert!(
            matches!(source.plan(&req).await, Err(Error::InvalidRequest(m)) if m.contains("read as text")),
        );
    }
    // The schema round trips through the plan's JSON, as the data tasks
    // read it (the estimates are floats, so the whole plan may not).
    let again: Plan = serde_json::from_str(&serde_json::to_string(&plan).unwrap()).unwrap();
    assert_eq!(again.schema, plan.schema);
    db.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn values_a_column_cannot_hold_fail_the_read_with_their_row() {
    let Some(db) = Db::new().await else { return };
    db.exec(
        "CREATE TABLE inf (id int, d date, n numeric(10,2));
         INSERT INTO inf VALUES (1, '2020-01-01', 1), (2, 'infinity', 'NaN')",
    )
    .await;
    let source = db.source(one_conn());
    for column in ["d", "n"] {
        let mut req = full(db.table("inf"));
        req.columns = Some(vec!["id".into(), column.into()]);
        let plan = source.plan(&req).await.unwrap();
        let session = source.open(&plan).await.unwrap();
        let mut r = session.read(&plan.splits[0]).await.unwrap();
        match r.next_batch().await {
            Err(Error::Value { column: c, row, .. }) => {
                assert_eq!(c, column);
                assert_eq!(row, 1);
            }
            other => panic!("{column}: {other:?}"),
        }
    }
    db.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stream_that_asks_keeps_the_row_and_rescues_the_value() {
    let Some(db) = Db::new().await else { return };
    db.exec(
        "CREATE TABLE inf (id int NOT NULL, d date, n numeric(10,2), t timestamptz);
         INSERT INTO inf VALUES (1, '2020-01-01', 1, '2020-01-01'),
           (2, 'infinity', 'NaN', '-infinity'), (3, '2021-01-01', 2.5, NULL)",
    )
    .await;
    let source = db.source(one_conn());
    let mut req = full(db.table("inf"));
    req.on_bad_value = OnBadValue::Rescue;
    let plan = source.plan(&req).await.unwrap();
    assert!(plan.schema.rescue);
    let schema = plan.schema.arrow_schema();
    let last = schema.fields().last().unwrap();
    assert_eq!(last.name(), "_rescued_data");
    assert!(last.is_nullable());
    let b = concat(&read_all(&source, &plan).await);
    assert_eq!(b.num_rows(), 3);
    assert!(b.column(1).is_null(1) && b.column(2).is_null(1) && b.column(3).is_null(1));
    let rescued = b.column(4).as_string::<i32>();
    assert!(rescued.is_null(0) && rescued.is_null(2));
    let row: serde_json::Value = serde_json::from_str(rescued.value(1)).unwrap();
    assert_eq!(
        row,
        serde_json::json!({"d": "infinity", "n": "NaN", "t": "-infinity"})
    );
    // A source column with the rescue column's name is refused while the
    // stream rescues, and read as any column when it does not.
    db.exec("ALTER TABLE inf RENAME COLUMN n TO _rescued_data")
        .await;
    match source.plan(&req).await {
        Err(Error::InvalidRequest(m)) => assert!(m.contains("on_bad_value: fail"), "{m}"),
        other => panic!("{other:?}"),
    }
    req.on_bad_value = OnBadValue::Fail;
    assert!(!source.plan(&req).await.unwrap().schema.rescue);
    db.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn empty_wide_and_large_inputs() {
    let Some(db) = Db::new().await else { return };
    let wide_cols: Vec<String> = (0..400).map(|i| format!("c{i} int4")).collect();
    db.exec(&format!(
        "CREATE TABLE empty (id int);
         CREATE TABLE wide ({});
         INSERT INTO wide SELECT {} FROM generate_series(1, 50) g;
         CREATE TABLE large (id int, v text);
         INSERT INTO large VALUES (1, repeat('x', 64 * 1024 * 1024)), (2, 'small');",
        wide_cols.join(", "),
        (0..400)
            .map(|i| format!("g + {i}"))
            .collect::<Vec<_>>()
            .join(", ")
    ))
    .await;
    let source =
        db.source(one_conn())
            .with_batch_limits(dexaflow_source_postgres::decode::BatchLimits {
                rows: 1000,
                bytes: 1 << 20,
                max_value_bytes: usize::MAX,
            });
    let plan = source.plan(&full(db.table("empty"))).await.unwrap();
    assert_eq!(plan.splits, vec![Split::Whole]);
    assert_eq!(rows(&read_all(&source, &plan).await), 0);

    let plan = source.plan(&full(db.table("wide"))).await.unwrap();
    let batches = read_all(&source, &plan).await;
    assert_eq!(rows(&batches), 50);
    assert_eq!(batches[0].num_columns(), 400);
    assert_eq!(
        batches[0].column(399).as_primitive::<Int32Type>().value(0),
        400
    );

    let plan = source.plan(&full(db.table("large"))).await.unwrap();
    let batches = read_all(&source, &plan).await;
    // The 64 MiB value is a batch of its own: it is above the byte limit.
    assert_eq!(batches.len(), 2);
    assert_eq!(batches[0].num_rows(), 1);
    assert_eq!(
        batches[0].column(1).as_string::<i32>().value(0).len(),
        64 << 20
    );
    db.drop().await;
}

/// Reads every split through the core contract alone, as an engine driver
/// that knows no connector would.
async fn drive<S>(source: &S, request: &S::Request) -> (usize, usize, SourceCost)
where
    S: dexaflow_engine_core::Source,
    S::Error: std::fmt::Debug,
{
    use dexaflow_engine_core::{Session as _, SourcePlan as _};
    use futures_util::TryStreamExt;
    let plan = source.plan(request).await.unwrap();
    let session = source.open(&plan).await.unwrap();
    let mut rows = 0;
    for split in plan.splits() {
        let batches: Vec<RecordBatch> = session
            .read(split)
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        rows += batches.iter().map(RecordBatch::num_rows).sum::<usize>();
    }
    (rows, plan.splits().len(), session.close().await.unwrap())
}

#[tokio::test(flavor = "multi_thread")]
async fn the_core_contract_drives_a_parallel_read() {
    let Some(db) = Db::new().await else { return };
    db.exec(
        "CREATE TABLE driven (id int8, pad text);
         INSERT INTO driven SELECT g, repeat('p', 100) FROM generate_series(1, 50000) g;
         ANALYZE driven;",
    )
    .await;
    let source = db.source(ConnectionLimits {
        max_connections: 3,
        target_split_bytes: 1 << 20,
        ..ConnectionLimits::default()
    });
    let (rows, splits, cost) = drive(&source, &full(db.table("driven"))).await;
    assert_eq!(rows, 50_000);
    assert_eq!(splits, 2);
    assert_eq!(cost.unmeasured_connections, 0);
    assert!(cost.statements >= 2, "{cost:?}");
    db.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_read_never_looks_complete() {
    use futures_util::StreamExt;
    let Some(db) = Db::new().await else { return };
    db.exec("CREATE TABLE bad (n numeric(10, 2)); INSERT INTO bad VALUES (1), ('NaN'), (2)")
        .await;
    let source = db.source(one_conn());
    let plan = source.plan(&full(db.table("bad"))).await.unwrap();
    let session = source.open(&plan).await.unwrap();
    // As a stream: the error, then the end.
    let mut r = session.read(&plan.splits[0]).await.unwrap();
    assert!(r.next().await.unwrap().is_err());
    assert!(r.next().await.is_none());
    drop(r);
    // Batch by batch: the error, then the error again.
    let mut r = session.read(&plan.splits[0]).await.unwrap();
    assert!(r.next_batch().await.is_err());
    let again = r.next_batch().await.unwrap_err().to_string();
    assert!(again.contains("failed earlier"), "{again}");
    drop(r);
    session.close().await.unwrap();
    db.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_session_snapshot_reads_one_state_under_concurrent_writes() {
    let Some(db) = Db::new().await else { return };
    db.exec(
        "CREATE TABLE trips (id int8 PRIMARY KEY, v int8 NOT NULL, pad text);
         INSERT INTO trips SELECT g, g, repeat('p', 100) FROM generate_series(1, 200000) g;
         ANALYZE trips;",
    )
    .await;
    let limits = ConnectionLimits {
        max_connections: 4,
        target_split_bytes: 4 << 20,
        ..ConnectionLimits::default()
    };
    let source = db.source(limits);
    let plan = source.plan(&full(db.table("trips"))).await.unwrap();
    assert_eq!(plan.view, ViewKind::SessionSnapshot);
    assert_eq!(plan.max_data_tasks, 1);
    assert_eq!(plan.connections, 4, "the holder and three readers");
    assert_eq!(
        plan.splits.len(),
        3,
        "{:?} {}",
        plan.splits,
        plan.split_reason
    );
    assert!(matches!(plan.splits[0], Split::Blocks { start: 0, .. }));
    assert!(matches!(plan.splits[2], Split::Blocks { end: None, .. }));

    let session = source.open(&plan).await.unwrap();
    let shown = format!("{session:?}");
    assert!(
        shown.contains("SessionSnapshot") && shown.contains("trips"),
        "{shown}"
    );
    // After the snapshot: move rows between blocks, add, delete.
    let writer = db.other().await;
    writer
        .batch_execute(
            "UPDATE trips SET v = v + 1000000 WHERE id % 3 = 0;
             DELETE FROM trips WHERE id % 7 = 0;
             INSERT INTO trips SELECT g, g, 'new' FROM generate_series(200001, 210000) g;",
        )
        .await
        .unwrap();

    // Read the splits in parallel.
    let mut handles = Vec::new();
    let session = std::sync::Arc::new(session);
    for split in plan.splits.clone() {
        let s = std::sync::Arc::clone(&session);
        handles.push(tokio::spawn(async move {
            let mut r = s.read(&split).await.unwrap();
            let mut ids = Vec::new();
            let mut sum = 0i64;
            while let Some(b) = r.next_batch().await.unwrap() {
                let id = b.column(0).as_primitive::<Int64Type>();
                let v = b.column(1).as_primitive::<Int64Type>();
                ids.extend(id.values().iter().copied());
                sum += v.values().iter().sum::<i64>();
            }
            (ids, sum)
        }));
    }
    let mut all = Vec::new();
    let mut sum = 0i64;
    for h in handles {
        let (ids, s) = h.await.unwrap();
        all.extend(ids);
        sum += s;
    }
    let session = std::sync::Arc::into_inner(session).unwrap();
    let cost = session.close().await.unwrap();
    let distinct: BTreeSet<i64> = all.iter().copied().collect();
    assert_eq!(all.len(), 200_000, "every row once, as of the snapshot");
    assert_eq!(distinct.len(), 200_000);
    assert_eq!(distinct.first(), Some(&1));
    assert_eq!(distinct.last(), Some(&200_000));
    assert_eq!(sum, (1..=200_000i64).sum::<i64>());
    // The test server's user may measure: every connection reported.
    assert_eq!(cost.unmeasured_connections, 0);
    assert!(cost.statements >= 4, "{cost:?}");
    assert!(cost.user_seconds + cost.system_seconds > 0.0, "{cost:?}");
    db.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_source_cost_covers_the_read_itself() {
    let Some(db) = Db::new().await else { return };
    db.exec(
        "CREATE TABLE trips (id int8, pad text);
         INSERT INTO trips SELECT g, repeat('p', 200) FROM generate_series(1, 200000) g;
         ANALYZE trips;",
    )
    .await;
    // One connection: the holder reads, and a read adds only its COPY.
    let source = db.source(one_conn());
    let plan = source.plan(&full(db.table("trips"))).await.unwrap();
    assert_eq!(plan.splits.len(), 1);
    let idle = source.open(&plan).await.unwrap().close().await.unwrap();
    let session = source.open(&plan).await.unwrap();
    let mut r = session.read(&plan.splits[0]).await.unwrap();
    while r.next_batch().await.unwrap().is_some() {}
    drop(r);
    let read = session.close().await.unwrap();
    assert_eq!(read.statements, idle.statements + 1, "{idle:?} {read:?}");
    assert!(
        read.user_seconds + read.system_seconds > idle.user_seconds + idle.system_seconds,
        "{idle:?} {read:?}"
    );

    // Two connections: a reader of its own, dropped after one batch, still
    // reports what its connection cost.
    let source = db.source(ConnectionLimits {
        max_connections: 2,
        ..ConnectionLimits::default()
    });
    let plan = source.plan(&full(db.table("trips"))).await.unwrap();
    let idle = source.open(&plan).await.unwrap().close().await.unwrap();
    let session = source.open(&plan).await.unwrap();
    let mut r = session.read(&plan.splits[0]).await.unwrap();
    assert!(r.next_batch().await.unwrap().is_some());
    drop(r);
    let dropped = session.close().await.unwrap();
    assert!(dropped.statements > idle.statements, "{idle:?} {dropped:?}");
    db.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_snapshot_holds_the_schema_and_a_changed_schema_fails() {
    let Some(db) = Db::new().await else { return };
    db.exec(
        "CREATE TABLE s (id int, v int, w text);
         INSERT INTO s SELECT g, g, 'w' FROM generate_series(1, 10) g;",
    )
    .await;
    let source = db.source(ConnectionLimits {
        max_connections: 2,
        ..ConnectionLimits::default()
    });
    let plan = source.plan(&full(db.table("s"))).await.unwrap();

    // While the session is open the relation cannot be altered.
    let session = source.open(&plan).await.unwrap();
    let writer = db.other().await;
    let err = writer
        .batch_execute("SET lock_timeout = '200ms'; ALTER TABLE s ADD COLUMN x int")
        .await
        .unwrap_err();
    assert_eq!(
        err.code(),
        Some(&tokio_postgres::error::SqlState::LOCK_NOT_AVAILABLE)
    );
    session.close().await.unwrap();

    // A retyped or dropped planned column fails the open, in both views.
    writer
        .batch_execute("ALTER TABLE s ALTER COLUMN v TYPE int8")
        .await
        .unwrap();
    match source.open(&plan).await {
        Err(Error::SchemaChanged {
            change: SchemaChange::Retyped { column, from, to },
            ..
        }) => {
            assert_eq!(
                (column.as_str(), from.as_str(), to.as_str()),
                ("v", "integer", "bigint")
            );
        }
        other => panic!("{other:?}"),
    }
    let mut window_plan = plan.clone();
    window_plan.view = ViewKind::BoundedWindow;
    let session = source.open(&window_plan).await.unwrap();
    assert!(matches!(
        session.read(&window_plan.splits[0]).await,
        Err(Error::SchemaChanged { .. })
    ));
    writer
        .batch_execute("ALTER TABLE s DROP COLUMN w")
        .await
        .unwrap();
    let mut no_v = plan.clone();
    no_v.schema.columns.retain(|c| c.name != "v");
    match source.open(&no_v).await {
        Err(Error::SchemaChanged {
            change: SchemaChange::Dropped(c),
            ..
        }) => assert_eq!(c, "w"),
        other => panic!("{other:?}"),
    }
    db.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn on_schema_change_decides_the_next_plan() {
    let Some(db) = Db::new().await else { return };
    db.exec("CREATE TABLE e (id int, v text)").await;
    let source = db.source(one_conn());
    let first = source.plan(&full(db.table("e"))).await.unwrap();
    db.exec("ALTER TABLE e ADD COLUMN extra int").await;
    let with = |policy| {
        let mut r = full(db.table("e"));
        r.previous_schema = Some(first.schema.clone());
        r.on_schema_change = policy;
        r
    };
    match source.plan(&with(OnSchemaChange::Fail)).await {
        Err(Error::SchemaChanged {
            change: SchemaChange::Added(c),
            ..
        }) => assert_eq!(c, "extra"),
        other => panic!("{other:?}"),
    }
    let names = |p: &dexaflow_source_postgres::Plan| {
        p.schema
            .columns
            .iter()
            .map(|c| c.name.clone())
            .collect::<Vec<_>>()
    };
    let added = source
        .plan(&with(OnSchemaChange::AddColumns))
        .await
        .unwrap();
    assert_eq!(names(&added), ["id", "v", "extra"]);
    let ignored = source.plan(&with(OnSchemaChange::IgnoreNew)).await.unwrap();
    assert_eq!(names(&ignored), ["id", "v"]);
    assert_eq!(rows(&read_all(&source, &ignored).await), 0);
    db.exec("ALTER TABLE e ALTER COLUMN v TYPE varchar(10)")
        .await;
    assert!(matches!(
        source.plan(&with(OnSchemaChange::AddColumns)).await,
        Err(Error::SchemaChanged {
            change: SchemaChange::Retyped { .. },
            ..
        })
    ));
    db.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_sink_that_folds_names_compares_them_folded_and_refuses_two_as_one() {
    use dexaflow_engine_core::NameFold;
    let Some(db) = Db::new().await else { return };
    db.exec(r#"CREATE TABLE f (id int, "Amount" numeric(10,2), note text)"#)
        .await;
    let source = db.source(one_conn());
    let folded = |previous: &[&str]| {
        let mut r = full(db.table("f"));
        r.previous_columns = Some(previous.iter().map(|&p| p.to_owned()).collect());
        r.name_fold = NameFold::Upper;
        r
    };
    // The sink's upper case names are the source's columns.
    let plan = source
        .plan(&folded(&["ID", "AMOUNT", "NOTE"]))
        .await
        .unwrap();
    assert_eq!(plan.schema.columns.len(), 3);
    // A new column is named as the source spells it.
    match source.plan(&folded(&["ID", "NOTE"])).await {
        Err(Error::SchemaChanged {
            change: SchemaChange::Added(c),
            ..
        }) => assert_eq!(c, "Amount"),
        other => panic!("{other:?}"),
    }
    // Two columns one name in the sink fail, on a first load as on later.
    db.exec(r#"ALTER TABLE f ADD COLUMN "AMOUNT" int"#).await;
    let mut first = full(db.table("f"));
    first.name_fold = NameFold::Upper;
    for request in [first, folded(&["ID", "AMOUNT", "NOTE"])] {
        match source.plan(&request).await {
            Err(
                e @ Error::SchemaChanged {
                    change: SchemaChange::FoldCollision { .. },
                    ..
                },
            ) => assert!(
                e.to_string()
                    .contains(r#"columns "Amount" and "AMOUNT" are both stored as "AMOUNT""#),
                "{e}"
            ),
            other => panic!("{other:?}"),
        }
    }
    // A sink that keeps names as written holds both.
    assert_eq!(
        source
            .plan(&full(db.table("f")))
            .await
            .unwrap()
            .schema
            .columns
            .len(),
        4
    );
    db.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_snapshot_budget_refuses_or_falls_back() {
    let Some(db) = Db::new().await else { return };
    db.exec(
        "CREATE TABLE big (id int8, at timestamptz);
         INSERT INTO big SELECT g, '2020-01-01'::timestamptz + g * interval '1 second'
           FROM generate_series(1, 20000) g;
         ANALYZE big;",
    )
    .await;
    let slow = ConnectionLimits {
        max_connections: 2,
        read_bytes_per_second: 1,
        max_snapshot_age: Duration::from_secs(60),
        ..ConnectionLimits::default()
    };
    let source = db.source(slow);
    match source.plan(&full(db.table("big"))).await {
        Err(Error::SnapshotTooLong {
            estimate_seconds,
            max_seconds,
        }) => {
            assert!(estimate_seconds > 60, "{estimate_seconds}");
            assert_eq!(max_seconds, 60);
        }
        other => panic!("{other:?}"),
    }
    let mut inc = full(db.table("big"));
    inc.mode = Mode::Incremental {
        cursor: "at".into(),
        safety_lag: Duration::from_secs(0),
        previous_bound: None,
    };
    let plan = source.plan(&inc).await.unwrap();
    assert_eq!(plan.view, ViewKind::BoundedWindow);
    assert_eq!(rows(&read_all(&source, &plan).await), 20_000);
    db.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn bounded_window_splits_hold_rows_that_updates_move() {
    let Some(db) = Db::new().await else { return };
    db.exec(
        "CREATE TABLE moving (id int8 PRIMARY KEY, pad text NOT NULL);
         INSERT INTO moving SELECT g, repeat('p', 100) FROM generate_series(1, 40000) g;
         ANALYZE moving;",
    )
    .await;
    // Too slow for a snapshot: each split reads under a snapshot of its own.
    let source = db.source(ConnectionLimits {
        max_connections: 4,
        read_bytes_per_second: 1,
        target_split_bytes: 1 << 20,
        ..ConnectionLimits::default()
    });
    let mut inc = full(db.table("moving"));
    inc.mode = Mode::Incremental {
        cursor: "id".into(),
        safety_lag: Duration::from_secs(0),
        previous_bound: None,
    };
    inc.split_key = Some("id".into());
    let plan = source.plan(&inc).await.unwrap();
    assert_eq!(plan.view, ViewKind::BoundedWindow);
    assert!(
        plan.splits.len() > 1,
        "{:?} {}",
        plan.splits,
        plan.split_reason
    );
    assert!(
        plan.splits
            .iter()
            .all(|s| !matches!(s, Split::Blocks { .. })),
        "{:?}",
        plan.splits
    );
    let session = source.open(&plan).await.unwrap();
    let mut ids = Vec::new();
    for (i, split) in plan.splits.iter().enumerate() {
        if i == 1 {
            // Between two splits, an update grows every other row: each one
            // moves to a new block, at the end of the heap.
            db.exec("UPDATE moving SET pad = repeat('q', 300) WHERE id % 2 = 0")
                .await;
        }
        let mut r = session.read(split).await.unwrap();
        while let Some(b) = r.next_batch().await.unwrap() {
            ids.extend(
                b.column(0)
                    .as_primitive::<Int64Type>()
                    .values()
                    .iter()
                    .copied(),
            );
        }
    }
    session.close().await.unwrap();
    let distinct: BTreeSet<i64> = ids.iter().copied().collect();
    assert_eq!(ids.len(), 40_000, "every row once");
    assert_eq!(distinct.len(), 40_000);
    db.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn windows_read_past_the_bound_and_leave_the_lag_for_later() {
    let Some(db) = Db::new().await else { return };
    db.exec(
        "CREATE TABLE ev (id int8, at timestamptz, ts timestamp);
         INSERT INTO ev SELECT g, '2020-01-01 00:00:00+00'::timestamptz + g * interval '1 hour',
           '2020-01-01 00:00:00'::timestamp + g * interval '1 hour'
           FROM generate_series(1, 10) g;
         INSERT INTO ev VALUES (100, now() - interval '1 second', localtimestamp);",
    )
    .await;
    let source = db.source(one_conn());
    let hour = 3_600_000_000i64;
    let base = 1_577_836_800_000_000i64; // 2020-01-01 UTC
    let inc = |cursor: &str, bound: Option<CursorValue>, lag| {
        let mut r = full(db.table("ev"));
        r.mode = Mode::Incremental {
            cursor: cursor.into(),
            safety_lag: lag,
            previous_bound: bound,
        };
        r
    };
    let ids = |batches: &[RecordBatch]| {
        let mut v: Vec<i64> = batches
            .iter()
            .flat_map(|b| b.column(0).as_primitive::<Int64Type>().values().to_vec())
            .collect();
        v.sort_unstable();
        v
    };

    // Integer cursor: exclusive at the previous bound, no lag.
    let plan = source
        .plan(&inc(
            "id",
            Some(CursorValue::Integer(8)),
            Duration::from_secs(600),
        ))
        .await
        .unwrap();
    assert_eq!(
        plan.window,
        Some(Window {
            column: "id".into(),
            lower_exclusive: Some(CursorValue::Integer(8)),
            upper_inclusive: CursorValue::Integer(100),
        })
    );
    assert_eq!(ids(&read_all(&source, &plan).await), [9, 10, 100]);

    // Time cursor with a 10 minute lag: the fresh row waits for the next run,
    // and the window starts at the previous bound, rereading nothing.
    let prev = CursorValue::TimestampTz(base + 5 * hour + 300_000_000);
    let plan = source
        .plan(&inc("at", Some(prev), Duration::from_secs(600)))
        .await
        .unwrap();
    let w = plan.window.clone().unwrap();
    assert_eq!(
        w.lower_exclusive,
        Some(CursorValue::TimestampTz(base + 5 * hour + 300_000_000))
    );
    // The upper bound is the clock minus the lag, below the fresh row.
    let CursorValue::TimestampTz(upper) = w.upper_inclusive else {
        panic!("{w:?}");
    };
    assert!(upper > base + 10 * hour, "{w:?}");
    assert_eq!(ids(&read_all(&source, &plan).await), [6, 7, 8, 9, 10]);

    // The same on a timestamp without zone.
    let plan = source
        .plan(&inc(
            "ts",
            Some(CursorValue::Timestamp(base + 8 * hour)),
            Duration::from_secs(600),
        ))
        .await
        .unwrap();
    assert_eq!(ids(&read_all(&source, &plan).await), [9, 10]);

    // A stored cursor of another kind than the column is refused before
    // any window: the column's type changed since that publish.
    let err = source
        .plan(&inc(
            "at",
            Some(CursorValue::Integer(5)),
            Duration::from_secs(600),
        ))
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("not a value of cursor column at"), "{err}");

    // Nothing past the bound: no split, no window.
    let plan = source
        .plan(&inc(
            "id",
            Some(CursorValue::Integer(100)),
            Duration::from_secs(0),
        ))
        .await
        .unwrap();
    assert_eq!(plan.splits.len(), 0);
    assert_eq!(plan.window, None);
    assert_eq!(rows(&read_all(&source, &plan).await), 0);
    // A cursor that is not integer or time is refused.
    db.exec("ALTER TABLE ev ADD COLUMN label text").await;
    assert!(matches!(
        source
            .plan(&inc("label", None, Duration::from_secs(0)))
            .await,
        Err(Error::InvalidRequest(_))
    ));
    assert!(matches!(
        source
            .plan(&inc("nope", None, Duration::from_secs(0)))
            .await,
        Err(Error::InvalidRequest(_))
    ));
    db.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn key_ranges_for_relations_without_physical_ranges() {
    let Some(db) = Db::new().await else { return };
    db.exec(
        "CREATE TABLE k (id int8, nk int8, pad text) PARTITION BY RANGE (id);
         CREATE TABLE k1 PARTITION OF k FOR VALUES FROM (MINVALUE) TO (MAXVALUE);
         CREATE INDEX ON k (id);
         CREATE INDEX ON k (nk);
         INSERT INTO k SELECT g, CASE WHEN g % 10 = 0 THEN NULL ELSE g END, repeat('p', 200)
           FROM generate_series(1, 100000) g;
         ANALYZE k;
         CREATE VIEW kv AS SELECT * FROM k;",
    )
    .await;
    let limits = ConnectionLimits {
        max_connections: 4,
        target_split_bytes: 1 << 20,
        ..ConnectionLimits::default()
    };
    let source = db.source(limits);
    let mut req = full(db.table("k"));
    req.split_key = Some("id".into());
    let plan = source.plan(&req).await.unwrap();
    assert_eq!(plan.splits.len(), 3, "{}", plan.split_reason);
    assert!(matches!(plan.splits[0], Split::KeyRange { low: None, .. }));
    let batches = read_all(&source, &plan).await;
    let ids: BTreeSet<i64> = batches
        .iter()
        .flat_map(|b| b.column(0).as_primitive::<Int64Type>().values().to_vec())
        .collect();
    assert_eq!(rows(&batches), 100_000);
    assert_eq!(ids.len(), 100_000);

    // A key with nulls is one read.
    req.split_key = Some("nk".into());
    let plan = source.plan(&req).await.unwrap();
    assert_eq!(plan.splits, vec![Split::Whole]);
    assert!(
        plan.split_reason.contains("has nulls"),
        "{}",
        plan.split_reason
    );
    assert_eq!(rows(&read_all(&source, &plan).await), 100_000);
    // A key without an index is one read.
    req.split_key = Some("pad".into());
    assert!(matches!(
        source.plan(&req).await,
        Err(Error::InvalidRequest(_))
    ));
    // No key: one read.
    req.split_key = None;
    let plan = source.plan(&req).await.unwrap();
    assert_eq!(plan.splits, vec![Split::Whole]);
    // A view shows no index of its own: one read, never a guess.
    let mut view = full(db.table("kv"));
    view.split_key = Some("id".into());
    let plan = source.plan(&view).await.unwrap();
    assert_eq!(plan.splits, vec![Split::Whole]);
    assert!(
        plan.split_reason.contains("no valid btree index"),
        "{}",
        plan.split_reason
    );
    db.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn reads_never_exceed_the_connection_limit() {
    let Some(db) = Db::new().await else { return };
    db.exec(
        "CREATE TABLE c (id int8, pad text);
         INSERT INTO c SELECT g, repeat('p', 500) FROM generate_series(1, 20000) g;
         ANALYZE c;",
    )
    .await;
    let source = db.source(ConnectionLimits {
        max_connections: 2,
        target_split_bytes: 1 << 20,
        ..ConnectionLimits::default()
    });
    let mut plan = source.plan(&full(db.table("c"))).await.unwrap();
    // A plan for two readers, opened with a limit of two: the holder takes
    // one connection, so one reader at a time.
    plan.splits = vec![
        Split::Blocks {
            start: 0,
            end: Some(10),
        },
        Split::Blocks {
            start: 10,
            end: None,
        },
    ];
    let session = source.open(&plan).await.unwrap();
    let first = session.read(&plan.splits[0]).await.unwrap();
    let waiting =
        tokio::time::timeout(Duration::from_millis(300), session.read(&plan.splits[1])).await;
    assert!(waiting.is_err(), "a second reader started past the limit");
    drop(first);
    let mut second = session.read(&plan.splits[1]).await.unwrap();
    while second.next_batch().await.unwrap().is_some() {}
    assert!(matches!(
        session
            .read(&Split::Blocks {
                start: 99,
                end: None
            })
            .await,
        Err(Error::InvalidRequest(_))
    ));
    drop(second);
    session.close().await.unwrap();
    db.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_role_that_cannot_measure_still_reads() {
    let Some(db) = Db::new().await else { return };
    let role = format!("{}_reader", db.schema);
    // The role logs in like the test's own user: with its password where the
    // server asks for one (the CI service does), with none under trust.
    let password = db.config.get_password().map_or_else(String::new, |p| {
        format!(
            " PASSWORD '{}'",
            String::from_utf8_lossy(p).replace('\'', "''")
        )
    });
    db.exec(&format!(
        "CREATE TABLE r (id int); INSERT INTO r VALUES (1), (2);
         DROP ROLE IF EXISTS {role}; CREATE ROLE {role} LOGIN{password};
         GRANT USAGE ON SCHEMA {s} TO {role}; GRANT SELECT ON r TO {role};",
        s = db.schema
    ))
    .await;
    let mut config = db.config.clone();
    config.user(&role);
    let source = PostgresSource::new(config, one_conn()).with_cost_mode(CostMode::Measure);
    let plan = source.plan(&full(db.table("r"))).await.unwrap();
    assert_eq!(plan.planning_cost.unmeasured_connections, 1);
    let session = source.open(&plan).await.unwrap();
    let mut r = session.read(&plan.splits[0]).await.unwrap();
    assert_eq!(r.next_batch().await.unwrap().unwrap().num_rows(), 2);
    assert!(r.next_batch().await.unwrap().is_none());
    assert_eq!(r.rows(), 2);
    drop(r);
    let cost = session.close().await.unwrap();
    assert_eq!(cost.unmeasured_connections, 1);
    assert_eq!(cost.statements, 0);
    // Every connection of a parallel read is counted: the holder and one
    // per split.
    db.exec("INSERT INTO r SELECT g FROM generate_series(3, 50000) g; ANALYZE r")
        .await;
    let mut config = db.config.clone();
    config.user(&role);
    let parallel = PostgresSource::new(
        config,
        ConnectionLimits {
            max_connections: 3,
            target_split_bytes: 64 << 10,
            ..ConnectionLimits::default()
        },
    )
    .with_cost_mode(CostMode::Measure);
    let plan = parallel.plan(&full(db.table("r"))).await.unwrap();
    assert_eq!(plan.splits.len(), 2, "{}", plan.split_reason);
    let batches = read_all(&parallel, &plan).await;
    assert_eq!(rows(&batches), 50_000);
    let session = parallel.open(&plan).await.unwrap();
    for split in &plan.splits {
        let mut r = session.read(split).await.unwrap();
        while r.next_batch().await.unwrap().is_some() {}
        assert!(r.next_batch().await.unwrap().is_none(), "the end is sticky");
    }
    assert_eq!(session.close().await.unwrap().unmeasured_connections, 3);
    // Measurement is off unless asked for, even for a role that may: the
    // connection counts as unmeasured.
    let off = PostgresSource::new(db.config.clone(), one_conn());
    let plan = off.plan(&full(db.table("r"))).await.unwrap();
    assert_eq!(plan.planning_cost.statements, 0);
    assert_eq!(plan.planning_cost.unmeasured_connections, 1);
    db.exec(&format!(
        "REVOKE ALL ON SCHEMA {s} FROM {role}; REVOKE ALL ON r FROM {role}; DROP ROLE {role}",
        s = db.schema
    ))
    .await;
    db.drop().await;
}

/// Ends the server backends of connections named `app`.
async fn terminate(db: &Db, app: &str) -> i64 {
    oracle_i64(
        db,
        &format!(
            "SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity \
             WHERE application_name = '{app}'"
        ),
    )
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn a_dead_snapshot_holder_fails_the_task_instead_of_a_short_read() {
    let Some(db) = Db::new().await else { return };
    db.exec(
        "CREATE TABLE held (id int8, pad text);
         INSERT INTO held SELECT g, repeat('p', 200) FROM generate_series(1, 200000) g;
         ANALYZE held;",
    )
    .await;
    let app = format!("{}_holder", db.schema);
    let mut config = db.config.clone();
    config.application_name(&app);

    // The holder reads alone: its end cuts the COPY, and the read fails.
    let source = PostgresSource::new(config.clone(), one_conn());
    let plan = source.plan(&full(db.table("held"))).await.unwrap();
    let session = source.open(&plan).await.unwrap();
    let mut r = session.read(&plan.splits[0]).await.unwrap();
    assert!(r.next_batch().await.unwrap().is_some());
    let shown = format!("{r:?}");
    assert!(
        shown.starts_with("SplitReader") && shown.contains("finished: false"),
        "{shown}"
    );
    assert_eq!(terminate(&db, &app).await, 1);
    let mut outcome = Ok(());
    loop {
        match r.next_batch().await {
            Ok(Some(_)) => {}
            Ok(None) => break,
            Err(e) => {
                outcome = Err(e);
                break;
            }
        }
    }
    assert!(outcome.is_err(), "a cut read must not end as if complete");
    drop(r);
    assert!(session.close().await.is_err());

    // Parallel readers: a reader that starts after the holder ended cannot
    // join the snapshot, and the session cannot commit it.
    let source = PostgresSource::new(
        config,
        ConnectionLimits {
            max_connections: 2,
            ..ConnectionLimits::default()
        },
    );
    let plan = source.plan(&full(db.table("held"))).await.unwrap();
    let session = source.open(&plan).await.unwrap();
    assert_eq!(terminate(&db, &app).await, 1, "only the holder is open");
    assert!(session.read(&plan.splits[0]).await.is_err());
    assert!(session.close().await.is_err());
    db.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_measurement_the_server_refuses_for_another_reason_fails() {
    let Some(db) = Db::new().await else { return };
    db.exec("CREATE TABLE t (id int8)").await;
    // Postgres refuses log_statement_stats while a per module statistic is
    // on: that is not a missing privilege, so the read must not go on
    // silently unmeasured.
    let mut config = db.config.clone();
    config.options("-c log_parser_stats=on");
    let source = PostgresSource::new(config, one_conn()).with_cost_mode(CostMode::Measure);
    let err = source.plan(&full(db.table("t"))).await.unwrap_err();
    assert!(err.to_string().contains("log_statement_stats"), "{err}");
    db.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_query_source_is_refused_with_the_way_out() {
    let Some(db) = Db::new().await else { return };
    db.exec("CREATE TABLE q (id int8)").await;
    let source = db.source(one_conn());
    let mut req = full(db.table("q"));
    req.query = Some("SELECT id FROM q WHERE id > 1".into());
    match source.plan(&req).await {
        Err(Error::InvalidRequest(why)) => assert!(why.contains("create a view"), "{why}"),
        other => panic!("{other:?}"),
    }
    db.drop().await;
}

/// Variable naming the PEM root that signed the test server's certificate,
/// issued to `localhost`. CI sets it; locally the TLS test skips without it.
const TLS_ROOT: &str = "DEXAFLOW_ENGINE_TEST_PG_TLS_ROOT";

/// The test server's settings on another host name, TLS required.
fn tls_config(db: &Db, host: &str) -> tokio_postgres::Config {
    let mut c = tokio_postgres::Config::new();
    c.host(host)
        .port(db.config.get_ports().first().copied().unwrap_or(5432))
        .user(db.config.get_user().unwrap_or("postgres"))
        .dbname(db.config.get_dbname().unwrap_or("postgres"))
        .ssl_mode(tokio_postgres::config::SslMode::Require);
    if let Some(p) = db.config.get_password() {
        c.password(p);
    }
    c
}

/// Whether the connection that read the view used TLS.
async fn read_ssl(source: &PostgresSource, db: &Db) -> Result<bool, Error> {
    let plan = source.plan(&full(db.table("tls_state"))).await?;
    let session = source.open(&plan).await?;
    let mut r = session.read(&plan.splits[0]).await?;
    let b = r.next_batch().await?.expect("one row");
    drop(r);
    session.close().await?;
    Ok(b.column(0).as_boolean().value(0))
}

#[tokio::test(flavor = "multi_thread")]
#[allow(clippy::print_stderr)] // says why it skips, as the kit's server check does
async fn connections_use_tls_and_check_the_server() {
    let Some(db) = Db::new().await else { return };
    let Ok(root) = std::env::var(TLS_ROOT) else {
        assert!(std::env::var_os("CI").is_none(), "{TLS_ROOT} is not set");
        eprintln!("{TLS_ROOT} is not set: skipping");
        db.drop().await;
        return;
    };
    db.exec("CREATE VIEW tls_state AS SELECT ssl FROM pg_stat_ssl WHERE pid = pg_backend_pid()")
        .await;
    let pem = std::fs::read(&root).unwrap();
    let trusted = Tls::verify_full_with_roots(&pem).unwrap();

    // The server's certificate chains to the given root and names the host.
    let source =
        PostgresSource::new(tls_config(&db, "localhost"), one_conn()).with_tls(trusted.clone());
    assert!(
        read_ssl(&source, &db).await.unwrap(),
        "the read went over TLS"
    );
    // The public roots do not vouch for a test root.
    let source = PostgresSource::new(tls_config(&db, "localhost"), one_conn());
    let err = read_ssl(&source, &db).await.unwrap_err().to_string();
    assert!(err.contains("certificate"), "{err}");
    // The right root, a name the certificate does not hold.
    let source =
        PostgresSource::new(tls_config(&db, "127.0.0.1"), one_conn()).with_tls(trusted.clone());
    let err = read_ssl(&source, &db).await.unwrap_err().to_string();
    assert!(err.contains("certificate"), "{err}");
    // verify-ca, with the root as PEM text in the connection's extras: the
    // chain is checked, the name is not, so the address reads over TLS.
    let mut extras = serde_json::Map::new();
    extras.insert("sslmode".into(), "verify-ca".into());
    extras.insert(
        "sslrootcert".into(),
        String::from_utf8(pem.clone()).unwrap().into(),
    );
    let verify_ca = dexaflow_source_postgres::tls(&extras).unwrap();
    let source = PostgresSource::new(tls_config(&db, "127.0.0.1"), one_conn()).with_tls(verify_ca);
    assert!(read_ssl(&source, &db).await.unwrap(), "verify-ca over TLS");
    // Without the name check the chain still has to reach the roots: the
    // public ones do not vouch for the test root.
    let source = PostgresSource::new(tls_config(&db, "127.0.0.1"), one_conn())
        .with_tls(Tls::verify_full().without_name_check());
    let err = read_ssl(&source, &db).await.unwrap_err().to_string();
    assert!(err.contains("certificate"), "{err}");
    // Plain text only when asked for: the kit's own config says disable.
    let plain = db.source(one_conn());
    assert!(!read_ssl(&plain, &db).await.unwrap());
    db.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn discovery_lists_relations_and_their_mappings() {
    let Some(db) = Db::new().await else { return };
    db.exec(
        "CREATE TABLE d1 (id int8, at timetz);
         CREATE VIEW d2 AS SELECT id FROM d1;
         CREATE TABLE dp (id int) PARTITION BY RANGE (id);
         CREATE TABLE dp1 PARTITION OF dp FOR VALUES FROM (0) TO (10);",
    )
    .await;
    let source = db.source(one_conn());
    let all = source.discover().await.unwrap();
    let mine: Vec<_> = all.iter().filter(|r| r.table.schema == db.schema).collect();
    let names: Vec<(&str, &str)> = mine
        .iter()
        .map(|r| (r.table.name.as_str(), r.kind.as_str()))
        .collect();
    assert_eq!(
        names,
        [("d1", "table"), ("d2", "view"), ("dp", "partitioned_table")],
        "partitions are listed through their parent"
    );
    let d1 = mine[0];
    assert_eq!(d1.columns[0].source_type, "bigint");
    assert!(d1.columns[0].mapping.is_ok());
    assert_eq!(d1.columns[1].source_type, "time with time zone");
    assert!(d1.columns[1].mapping.is_err());
    // Unknown relations fail the plan by name.
    assert!(matches!(
        source.plan(&full(db.table("nope"))).await,
        Err(Error::InvalidRequest(m)) if m.contains("does not exist")
    ));
    db.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn partitioned_tables_estimate_their_leaves() {
    let Some(db) = Db::new().await else { return };
    db.exec(
        "CREATE TABLE pt (id int8, pad text) PARTITION BY RANGE (id);
         CREATE TABLE pt1 PARTITION OF pt FOR VALUES FROM (0) TO (50001);
         CREATE TABLE pt2 PARTITION OF pt FOR VALUES FROM (50001) TO (100001);
         CREATE INDEX ON pt (id);
         INSERT INTO pt SELECT g, repeat('p', 100) FROM generate_series(1, 100000) g;
         ANALYZE pt;",
    )
    .await;
    let source = db.source(ConnectionLimits {
        max_connections: 4,
        target_split_bytes: 1 << 20,
        ..ConnectionLimits::default()
    });
    let mut req = full(db.table("pt"));
    req.split_key = Some("id".into());
    let plan = source.plan(&req).await.unwrap();
    assert!(plan.estimate.rows >= 90_000, "{:?}", plan.estimate);
    assert_eq!(plan.splits.len(), 3, "{}", plan.split_reason);
    assert_eq!(rows(&read_all(&source, &plan).await), 100_000);
    db.drop().await;
}

/// An integer cursor has no clock, so a sequence value taken by a
/// transaction still open when the plan reads the highest value would be
/// skipped forever once a later value commits first (ADR 0128 item 3). The
/// plan waits, up to the safety lag, for every transaction in flight at the
/// moment it read the highest value.
#[tokio::test(flavor = "multi_thread")]
async fn an_integer_cursor_waits_for_transactions_that_may_hold_lower_values() {
    let Some(db) = Db::new().await else { return };
    db.exec(
        "CREATE TABLE seq_ev (id bigserial PRIMARY KEY, pad text);
         INSERT INTO seq_ev (pad) SELECT 'p' FROM generate_series(1, 10);",
    )
    .await;
    let source = db.source(one_conn());
    let inc = |lag| {
        let mut r = full(db.table("seq_ev"));
        r.mode = Mode::Incremental {
            cursor: "id".into(),
            safety_lag: lag,
            previous_bound: Some(CursorValue::Integer(10)),
        };
        r
    };
    // A writer takes id 11 and stays open; a second writer commits id 12.
    let slow = db.other().await;
    slow.batch_execute("BEGIN; INSERT INTO seq_ev (pad) VALUES ('slow')")
        .await
        .unwrap();
    db.exec("INSERT INTO seq_ev (pad) VALUES ('fast')").await;

    // The open transaction outlives a short lag: the plan refuses to move
    // the bound past a value it may not see.
    let err = source.plan(&inc(Duration::from_millis(300))).await;
    assert!(
        matches!(err, Err(Error::OpenTransactions { count: 1, .. })),
        "{err:?}"
    );

    // Inside a longer lag the writer commits, and the window holds both.
    let commit = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(400)).await;
        slow.batch_execute("COMMIT").await.unwrap();
        slow
    });
    let plan = source.plan(&inc(Duration::from_secs(20))).await.unwrap();
    commit.await.unwrap();
    assert_eq!(
        plan.window.as_ref().map(|w| w.upper_inclusive),
        Some(CursorValue::Integer(12))
    );
    let got: Vec<i64> = {
        let mut v: Vec<i64> = read_all(&source, &plan)
            .await
            .iter()
            .flat_map(|b| b.column(0).as_primitive::<Int64Type>().values().to_vec())
            .collect();
        v.sort_unstable();
        v
    };
    assert_eq!(got, [11, 12]);

    // A zero lag waits for nothing, and still refuses to bound over an open
    // writer.
    let open = db.other().await;
    open.batch_execute("BEGIN; INSERT INTO seq_ev (pad) VALUES ('open')")
        .await
        .unwrap();
    db.exec("INSERT INTO seq_ev (pad) VALUES ('after')").await;
    let err = source.plan(&inc(Duration::ZERO)).await;
    assert!(
        matches!(err, Err(Error::OpenTransactions { count: 1, .. })),
        "{err:?}"
    );
    open.batch_execute("ROLLBACK").await.unwrap();
    let plan = source.plan(&inc(Duration::ZERO)).await.unwrap();
    assert_eq!(
        plan.window.map(|w| w.upper_inclusive),
        Some(CursorValue::Integer(14))
    );
    db.drop().await;
}

/// The stored cursor never moves backward (ADR 0127 item 13): when the
/// source's bound is at or below the previous one, as after raising the lag
/// or a clock step back, there is no window.
#[tokio::test(flavor = "multi_thread")]
async fn a_window_never_ends_below_the_previous_bound() {
    let Some(db) = Db::new().await else { return };
    db.exec(
        "CREATE TABLE late (id int8, at timestamptz);
         INSERT INTO late VALUES (1, now() - interval '30 minutes');",
    )
    .await;
    let source = db.source(one_conn());
    // The previous run used a short lag and bounded at five minutes ago; this
    // one uses an hour, so the source bound is below it.
    let row = db
        .client
        .query_one(
            "SELECT (extract(epoch FROM now() - interval '5 minutes') * 1000000)::int8",
            &[],
        )
        .await
        .unwrap();
    let previous = CursorValue::TimestampTz(row.get(0));
    let mut req = full(db.table("late"));
    req.mode = Mode::Incremental {
        cursor: "at".into(),
        safety_lag: Duration::from_hours(1),
        previous_bound: Some(previous),
    };
    let plan = source.plan(&req).await.unwrap();
    assert_eq!(plan.window, None, "{:?}", plan.window);
    assert_eq!(plan.splits, []);
    db.drop().await;
}

/// Writers of a partition hold values of the partitioned relation's cursor
/// too; writers of other relations are never waited for.
#[tokio::test(flavor = "multi_thread")]
async fn the_wait_covers_partitions_and_ignores_other_relations() {
    let Some(db) = Db::new().await else { return };
    db.exec(
        "CREATE SEQUENCE pev_id;
         CREATE TABLE pev (id int8 NOT NULL DEFAULT nextval('pev_id'), part int4 NOT NULL)
           PARTITION BY LIST (part);
         CREATE TABLE pev_1 PARTITION OF pev FOR VALUES IN (1);
         CREATE TABLE pev_2 PARTITION OF pev FOR VALUES IN (2);
         CREATE TABLE unrelated (id int8);
         INSERT INTO pev (part) SELECT 1 + g % 2 FROM generate_series(1, 10) g;",
    )
    .await;
    let source = db.source(one_conn());
    let mut req = full(db.table("pev"));
    req.mode = Mode::Incremental {
        cursor: "id".into(),
        safety_lag: Duration::from_millis(300),
        previous_bound: None,
    };
    // An open writer of another relation does not hold the plan back.
    let other = db.other().await;
    other
        .batch_execute("BEGIN; INSERT INTO unrelated VALUES (1)")
        .await
        .unwrap();
    assert!(source.plan(&req).await.is_ok());
    // An open writer of one partition does.
    let part = db.other().await;
    part.batch_execute("BEGIN; INSERT INTO pev_2 (part) VALUES (2)")
        .await
        .unwrap();
    let err = source.plan(&req).await;
    assert!(
        matches!(err, Err(Error::OpenTransactions { count: 1, .. })),
        "{err:?}"
    );
    part.batch_execute("ROLLBACK").await.unwrap();
    other.batch_execute("ROLLBACK").await.unwrap();
    db.drop().await;
}

/// Writers of a child under legacy inheritance hold values of the parent's
/// cursor; a view hides its writers, so an integer cursor on one is refused.
#[tokio::test(flavor = "multi_thread")]
async fn the_wait_follows_inheritance_and_refuses_views() {
    let Some(db) = Db::new().await else { return };
    db.exec(
        "CREATE SEQUENCE iev_id;
         CREATE TABLE iev (id int8 NOT NULL DEFAULT nextval('iev_id'));
         CREATE TABLE iev_child () INHERITS (iev);
         INSERT INTO iev SELECT FROM generate_series(1, 5);
         CREATE VIEW iev_view AS SELECT id FROM iev;",
    )
    .await;
    let source = db.source(one_conn());
    let inc = |table: &str| {
        let mut r = full(db.table(table));
        r.mode = Mode::Incremental {
            cursor: "id".into(),
            safety_lag: Duration::from_millis(300),
            previous_bound: None,
        };
        r
    };
    let child = db.other().await;
    child
        .batch_execute("BEGIN; INSERT INTO iev_child DEFAULT VALUES")
        .await
        .unwrap();
    let err = source.plan(&inc("iev")).await;
    assert!(
        matches!(err, Err(Error::OpenTransactions { count: 1, .. })),
        "{err:?}"
    );
    child.batch_execute("ROLLBACK").await.unwrap();
    assert!(source.plan(&inc("iev")).await.is_ok());
    let err = source.plan(&inc("iev_view")).await;
    assert!(matches!(err, Err(Error::InvalidRequest(_))), "{err:?}");
    // A time cursor on the view is fine: its bound comes from the clock.
    db.exec("CREATE VIEW iev_tview AS SELECT id, now() AS at FROM iev")
        .await;
    let mut req = full(db.table("iev_tview"));
    req.mode = Mode::Incremental {
        cursor: "at".into(),
        safety_lag: Duration::from_secs(1),
        previous_bound: None,
    };
    assert!(source.plan(&req).await.is_ok());
    db.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_integer_cursor_is_the_split_key_of_a_bounded_window() {
    let Some(db) = Db::new().await else { return };
    db.exec(
        "CREATE TABLE cursored (id int8 PRIMARY KEY, at timestamptz NOT NULL, pad text NOT NULL);
         INSERT INTO cursored SELECT g, '2026-01-01'::timestamptz + g * interval '1 second', repeat('p', 100)
           FROM generate_series(1, 40000) g;
         ANALYZE cursored;",
    )
    .await;
    let source = db.source(ConnectionLimits {
        max_connections: 4,
        read_bytes_per_second: 1,
        target_split_bytes: 1 << 20,
        ..ConnectionLimits::default()
    });
    let window = |cursor: &str| {
        let mut req = full(db.table("cursored"));
        req.mode = Mode::Incremental {
            cursor: cursor.into(),
            safety_lag: Duration::from_secs(0),
            previous_bound: None,
        };
        req
    };
    let plan = source.plan(&window("id")).await.unwrap();
    assert_eq!(plan.view, ViewKind::BoundedWindow);
    assert!(plan.splits.len() > 1, "{}", plan.split_reason);
    assert!(
        plan.split_reason.contains("key \"id\""),
        "{}",
        plan.split_reason
    );
    // A time cursor is no split key: without one the window is one read.
    let plan = source.plan(&window("at")).await.unwrap();
    assert_eq!(plan.view, ViewKind::BoundedWindow);
    assert_eq!(plan.splits.len(), 1, "{}", plan.split_reason);
    db.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn key_ranges_follow_the_rows_across_a_gap_and_within_the_window() {
    let Some(db) = Db::new().await else { return };
    // 40,000 analyzed keys, then a gap, then rows the statistics have not
    // seen: equal widths over 1..101,200 would put most rows in one range.
    // A statistics target of 1000 makes ANALYZE sample 300,000 rows, so it
    // reads every row and the cuts do not vary with its random sample.
    db.exec(
        "CREATE TABLE gapped (id int8 PRIMARY KEY, pad text NOT NULL);
         ALTER TABLE gapped ALTER COLUMN id SET STATISTICS 1000;
         INSERT INTO gapped SELECT g, repeat('p', 100) FROM generate_series(1, 40000) g;
         ANALYZE gapped;
         INSERT INTO gapped SELECT g, repeat('p', 100) FROM generate_series(100001, 101200) g;",
    )
    .await;
    let source = db.source(ConnectionLimits {
        max_connections: 4,
        read_bytes_per_second: 1,
        target_split_bytes: 1 << 20,
        ..ConnectionLimits::default()
    });
    let window = |previous: Option<i64>| {
        let mut req = full(db.table("gapped"));
        req.mode = Mode::Incremental {
            cursor: "id".into(),
            safety_lag: Duration::from_secs(0),
            previous_bound: previous.map(CursorValue::Integer),
        };
        req
    };
    let highs = |plan: &Plan| -> Vec<Option<i64>> {
        plan.splits
            .iter()
            .map(|s| match s {
                Split::KeyRange { high, .. } => *high,
                other => panic!("{other:?}"),
            })
            .collect()
    };
    let plan = source.plan(&window(None)).await.unwrap();
    assert_eq!(plan.splits.len(), 4, "{}", plan.split_reason);
    let h = highs(&plan);
    // Cut where the analyzed rows are, near 10,000, 20,000 and 30,000.
    for (got, want) in h.iter().take(3).zip([10_001, 20_001, 30_001]) {
        let got = got.unwrap();
        assert!((got - want).abs() <= 100, "{h:?}");
    }
    // The next run's window holds only new keys: its ranges cover its own
    // keys, not the relation's. (Analyzed: the server's estimate of rows it
    // has no statistics for is too small to ask for more than one split.)
    db.exec(
        "INSERT INTO gapped SELECT g, repeat('p', 100) FROM generate_series(200001, 240000) g;
         ANALYZE gapped;",
    )
    .await;
    let plan = source.plan(&window(Some(101_200))).await.unwrap();
    assert_eq!(plan.splits.len(), 4, "{}", plan.split_reason);
    let h = highs(&plan);
    assert_eq!(h[3], None, "{h:?}");
    for (got, want) in h.iter().take(3).zip([210_001, 220_001, 230_001]) {
        let got = got.unwrap();
        assert!((got - want).abs() <= 100, "{h:?}");
    }
    db.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_window_the_statistics_do_not_see_is_sparse_by_its_own_rows() {
    let Some(db) = Db::new().await else { return };
    // New keys past the statistics, 1 in 50: dense next to the relation's
    // 40,000 rows, sparse next to the window's own 400.
    db.exec(
        "CREATE TABLE unseen (id int8 PRIMARY KEY, pad text NOT NULL);
         INSERT INTO unseen SELECT g, repeat('p', 100) FROM generate_series(1, 40000) g;
         ANALYZE unseen;
         INSERT INTO unseen SELECT 100000 + g * 50, repeat('p', 100) FROM generate_series(1, 400) g;",
    )
    .await;
    let source = db.source(ConnectionLimits {
        max_connections: 4,
        read_bytes_per_second: 1,
        target_split_bytes: 1,
        ..ConnectionLimits::default()
    });
    let mut req = full(db.table("unseen"));
    req.mode = Mode::Incremental {
        cursor: "id".into(),
        safety_lag: Duration::from_secs(0),
        previous_bound: Some(CursorValue::Integer(40_000)),
    };
    let plan = source.plan(&req).await.unwrap();
    assert_eq!(plan.splits.len(), 1, "{}", plan.split_reason);
    assert!(
        plan.split_reason.contains("sparse"),
        "{}",
        plan.split_reason
    );
    db.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_spread_incremental_read_plans_a_bounded_window_a_snapshot_would_fit() {
    let Some(db) = Db::new().await else { return };
    db.exec(
        "CREATE TABLE spread (id int8 PRIMARY KEY, pad text NOT NULL);
         INSERT INTO spread SELECT g, repeat('p', 100) FROM generate_series(1, 40000) g;
         ANALYZE spread;",
    )
    .await;
    // Fast enough for a snapshot, with splits of a megabyte.
    let source = db.source(ConnectionLimits {
        max_connections: 4,
        target_split_bytes: 1 << 20,
        ..ConnectionLimits::default()
    });
    let mut req = full(db.table("spread"));
    req.mode = Mode::Incremental {
        cursor: "id".into(),
        safety_lag: Duration::from_secs(0),
        previous_bound: None,
    };
    assert_eq!(
        source.plan(&req).await.unwrap().view,
        ViewKind::SessionSnapshot
    );
    req.spread = true;
    let plan = source.plan(&req).await.unwrap();
    assert_eq!(plan.view, ViewKind::BoundedWindow);
    assert!(plan.splits.len() > 1, "{}", plan.split_reason);
    // A full refresh has no window to bound: spread changes nothing.
    let mut whole = full(db.table("spread"));
    whole.spread = true;
    assert_eq!(
        source.plan(&whole).await.unwrap().view,
        ViewKind::SessionSnapshot
    );
    db.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_server_error_is_classed_by_its_sqlstate_without_its_text() {
    let Some(db) = Db::new().await else { return };
    let raw = db
        .client
        .query("SELECT 'secretvalue'::int", &[])
        .await
        .expect_err("the cast fails");
    let err = Error::Postgres(raw);
    assert!(
        err.to_string().contains("secretvalue"),
        "the log keeps the text"
    );
    assert_eq!(err.sqlstate(), Some("22P02"));
    assert_eq!(err.kind(), "postgres");
    db.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stop_cancels_the_running_read_on_the_server() {
    use dexaflow_engine_core::{StopReason, WorkRegistry};
    let Some(db) = Db::new().await else { return };
    db.exec(
        "CREATE TABLE one (id int8); INSERT INTO one VALUES (1);
         CREATE VIEW slow AS SELECT id FROM one WHERE (SELECT true FROM pg_sleep(60));",
    )
    .await;
    let work = WorkRegistry::new();
    let source = db
        .source(one_conn())
        .with_work_registry(std::sync::Arc::clone(&work));
    let plan = source.plan(&full(db.table("slow"))).await.unwrap();
    assert!(
        work.is_empty(),
        "the plan's connections leave with the plan"
    );
    let session = source.open(&plan).await.unwrap();
    assert!(!work.is_empty(), "the session's connections are registered");
    let started = std::time::Instant::now();
    let (read, report) = tokio::join!(
        // Bounded well below the server's wait, so a read the stop does not
        // cancel fails the test at once instead of after the minute.
        tokio::time::timeout(Duration::from_secs(10), async {
            let mut r = session.read(&plan.splits[0]).await?;
            r.next_batch().await.map(|_| ())
        }),
        async {
            tokio::time::sleep(Duration::from_millis(500)).await;
            work.cancel_all(StopReason::Unknown).await
        }
    );
    assert!(report.cancelled >= 1, "{report:?}");
    let err = read
        .expect("the stop cancels the read before the bound")
        .expect_err("the cancelled read fails");
    assert!(err.to_string().contains("SQLSTATE 57014"), "{err}");
    assert!(
        started.elapsed() < Duration::from_secs(20),
        "the server stopped at once"
    );
    drop(session);
    assert!(work.is_empty(), "closed connections leave the registry");
    db.drop().await;
}
