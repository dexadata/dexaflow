//! The conformance kit of ADR 0129 item 7 for the object storage source:
//! type round trip, nulls, empty, wide and large values, the immutable
//! input view, schema agreement and policy, windows, splits and limits. Every
//! test runs on a local folder and, when configured, on an S3 compatible
//! server.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::print_stderr
)]

mod common;

use std::sync::Arc;
use std::time::Duration;

use arrow_array::builder::{ListBuilder, StringBuilder};
use arrow_array::cast::AsArray;
use arrow_array::types::{Decimal128Type, Int64Type};
use arrow_array::{
    Array, ArrayRef, BinaryArray, BooleanArray, Date32Array, Decimal128Array, Decimal256Array,
    FixedSizeBinaryArray, Float32Array, Float64Array, Int8Array, Int16Array, Int32Array,
    Int64Array, LargeStringArray, RecordBatch, StringArray, StructArray, Time64MicrosecondArray,
    TimestampMicrosecondArray, TimestampNanosecondArray, UInt8Array, UInt16Array, UInt32Array,
    UInt64Array,
};
use arrow_buffer::i256;
use arrow_schema::{DataType, Field, Schema};
use common::{Backend, Fixture, concat, parquet_bytes, plan_and_read, read_all};
use dexaflow_source_object_store::{
    BatchLimits, ConnectionLimits, CsvOptions, CsvType, CursorValue, Error, FileKind, Format,
    LAST_MODIFIED, Mode, NameFold, ObjectStoreSource, OnSchemaChange, PlanRequest, PlannedColumn,
    Source, SourceCost, ViewKind,
};
use futures_util::TryStreamExt as _;

fn batch(columns: Vec<(&str, ArrayRef)>) -> RecordBatch {
    RecordBatch::try_from_iter(columns).unwrap()
}

fn csv(columns: &[(&str, CsvType)]) -> Format {
    Format::Csv(CsvOptions {
        columns: columns.iter().map(|(n, t)| ((*n).to_owned(), *t)).collect(),
        ..CsvOptions::default()
    })
}

#[allow(clippy::too_many_lines)]
fn every_type() -> RecordBatch {
    let mut list = ListBuilder::new(StringBuilder::new());
    list.values().append_value("a");
    list.values().append_null();
    list.append(true);
    list.append(false);
    list.append(true);
    let strukt = StructArray::from(vec![
        (
            Arc::new(Field::new("x", DataType::Int32, true)),
            Arc::new(Int32Array::from(vec![Some(1), None, Some(3)])) as ArrayRef,
        ),
        (
            Arc::new(Field::new("y", DataType::Utf8, true)),
            Arc::new(StringArray::from(vec![Some("p"), Some("q"), None])) as ArrayRef,
        ),
    ]);
    batch(vec![
        (
            "b",
            Arc::new(BooleanArray::from(vec![Some(true), None, Some(false)])),
        ),
        ("i8", Arc::new(Int8Array::from(vec![i8::MIN, 0, i8::MAX]))),
        (
            "i16",
            Arc::new(Int16Array::from(vec![i16::MIN, 0, i16::MAX])),
        ),
        (
            "i32",
            Arc::new(Int32Array::from(vec![i32::MIN, 0, i32::MAX])),
        ),
        (
            "i64",
            Arc::new(Int64Array::from(vec![Some(i64::MIN), None, Some(i64::MAX)])),
        ),
        ("u8", Arc::new(UInt8Array::from(vec![0, 1, u8::MAX]))),
        ("u16", Arc::new(UInt16Array::from(vec![0, 1, u16::MAX]))),
        ("u32", Arc::new(UInt32Array::from(vec![0, 1, u32::MAX]))),
        ("u64", Arc::new(UInt64Array::from(vec![0, 1, u64::MAX]))),
        (
            "f32",
            Arc::new(Float32Array::from(vec![f32::NAN, f32::INFINITY, -0.0])),
        ),
        (
            "f64",
            Arc::new(Float64Array::from(vec![f64::NAN, f64::NEG_INFINITY, 1e308])),
        ),
        (
            "dec",
            Arc::new(
                Decimal128Array::from(vec![Some(-99_999_999_999_999_999i128), None, Some(1)])
                    .with_precision_and_scale(38, 9)
                    .unwrap(),
            ),
        ),
        (
            "dec256",
            Arc::new(
                Decimal256Array::from(vec![
                    i256::from_string(&"9".repeat(76)).unwrap(),
                    i256::ZERO,
                    i256::from_i128(-5),
                ])
                .with_precision_and_scale(76, 20)
                .unwrap(),
            ),
        ),
        (
            "date",
            Arc::new(Date32Array::from(vec![-719_162, 0, 2_932_896])),
        ),
        (
            "time",
            Arc::new(Time64MicrosecondArray::from(vec![0, 1, 86_399_999_999])),
        ),
        (
            "ts",
            Arc::new(TimestampMicrosecondArray::from(vec![
                i64::MIN + 1,
                0,
                253_402_300_799_999_999,
            ])),
        ),
        (
            "tstz",
            Arc::new(TimestampMicrosecondArray::from(vec![-1, 0, 1]).with_timezone("UTC")),
        ),
        (
            "tsns",
            Arc::new(TimestampNanosecondArray::from(vec![-1, 0, i64::MAX]).with_timezone("+02:00")),
        ),
        (
            "s",
            Arc::new(StringArray::from(vec![Some("é ✓"), Some(""), None])),
        ),
        ("ls", Arc::new(LargeStringArray::from(vec!["x", "y", "z"]))),
        (
            "bin",
            Arc::new(BinaryArray::from(vec![
                Some(&b"\x00\xff"[..]),
                Some(b""),
                None,
            ])),
        ),
        (
            "uuid",
            Arc::new(
                FixedSizeBinaryArray::try_from_iter(
                    vec![[1u8; 16], [0; 16], [255; 16]].into_iter(),
                )
                .unwrap(),
            ),
        ),
        ("list", Arc::new(list.finish())),
        ("struct", Arc::new(strukt)),
    ])
}

#[tokio::test]
async fn parquet_types_round_trip_unchanged() {
    for f in Fixture::all() {
        let want = every_type();
        f.put_parquet("t/a.parquet", std::slice::from_ref(&want), 2)
            .await;
        let source = f.source();
        let plan = source
            .plan(&PlanRequest::full("t", Format::Parquet))
            .await
            .unwrap();
        // One listing and one read of the footer: the first read fetches
        // enough of the file's end for its metadata.
        assert_eq!(source.requests(), 2);
        assert_eq!(
            plan.planning_cost,
            SourceCost {
                statements: 2,
                unmeasured_connections: 1,
                ..SourceCost::default()
            }
        );
        // A plan counts its own requests, not the source's earlier ones.
        let again = source
            .plan(&PlanRequest::full("t", Format::Parquet))
            .await
            .unwrap();
        assert_eq!(source.requests(), 4);
        assert_eq!(again.planning_cost.statements, 2);
        drop(plan);
        let (plan, got) = plan_and_read(&source, &PlanRequest::full("t", Format::Parquet)).await;
        assert_eq!(plan.view, ViewKind::Immutable);
        assert_eq!(plan.dataset, "t/");
        assert_eq!(plan.estimate.rows, 3);
        assert_eq!(got.num_rows(), 3);
        for (i, field) in want.schema().fields().iter().enumerate() {
            let g = got.column(i);
            assert_eq!(
                g.data_type(),
                field.data_type(),
                "{:?} {}",
                f.backend,
                field.name()
            );
            // NaN != NaN, so compare the bytes of the data.
            assert_eq!(g.to_data(), want.column(i).to_data(), "{}", field.name());
        }
    }
}

#[tokio::test]
async fn csv_declared_types_parse_exactly_and_empty_is_null() {
    for f in Fixture::all() {
        f.put(
            "c/a.csv",
            b"id,amount,day,at,at_tz,ok,f,note\n\
              1,12.30,2024-02-29,2024-01-01 10:00:00.5,2024-01-01T10:00:00+02:00,true,NaN,\"a,\"\"b\"\"\"\n\
              ,,,,,,,\n"
                .to_vec(),
        )
        .await;
        let source = f.source();
        let format = csv(&[
            ("id", CsvType::Int64),
            (
                "amount",
                CsvType::Decimal {
                    precision: 10,
                    scale: 2,
                },
            ),
            ("day", CsvType::Date),
            ("at", CsvType::Timestamp),
            ("at_tz", CsvType::TimestampTz),
            ("ok", CsvType::Boolean),
            ("f", CsvType::Float64),
        ]);
        let (plan, got) = plan_and_read(&source, &PlanRequest::full("c/", format)).await;
        assert_eq!(plan.file_columns.len(), 8);
        assert_eq!(plan.dataset, "c/");
        // The ranges in flight and the one being decoded, 4 MiB each.
        assert_eq!(plan.largest_buffer, 3 * (4 << 20));
        assert_eq!(got.num_rows(), 2);
        assert_eq!(got.column(0).as_primitive::<Int64Type>().value(0), 1);
        assert_eq!(
            got.column(1).as_primitive::<Decimal128Type>().value(0),
            1230
        );
        assert_eq!(
            got.column(4)
                .as_primitive::<arrow_array::types::TimestampMicrosecondType>()
                .value(0),
            1_704_096_000_000_000
        );
        assert_eq!(got.column(7).as_string::<i32>().value(0), "a,\"b\"");
        for c in got.columns() {
            assert!(c.is_null(1), "{:?}", f.backend);
        }
    }
}

#[tokio::test]
async fn faults_name_the_file_column_and_row() {
    for f in Fixture::all() {
        f.put("v/a.csv", b"n\n1\n2\n".to_vec()).await;
        f.put("v/b.csv", b"n\n3\n4.5\n".to_vec()).await;
        let source = f.source();
        let plan = source
            .plan(&PlanRequest::full("v", csv(&[("n", CsvType::Int64)])))
            .await
            .unwrap();
        let e = read_all(&source, &plan).await.unwrap_err();
        assert!(
            matches!(&e, Error::Value { path, column, row: 1, .. } if path == "v/b.csv" && column == "n"),
            "{e}"
        );

        f.put("p/x.parquet", b"PAR1 not really".to_vec()).await;
        let e = source
            .plan(&PlanRequest::full("p", Format::Parquet))
            .await
            .unwrap_err();
        assert!(
            matches!(&e, Error::Format { path, .. } if path == "p/x.parquet"),
            "{e}"
        );

        let e = source
            .plan(&PlanRequest::full("v", csv(&[("missing", CsvType::Int64)])))
            .await
            .unwrap_err();
        assert!(matches!(e, Error::InvalidRequest(_)), "{e}");
    }
}

#[tokio::test]
async fn empty_wide_and_large_values() {
    for f in Fixture::all() {
        let source = f.source();
        // A Parquet file with no rows.
        let empty = batch(vec![("a", Arc::new(Int64Array::from(Vec::<i64>::new())))]);
        f.put_parquet("e/a.parquet", &[empty], 10).await;
        let (_, got) = plan_and_read(&source, &PlanRequest::full("e", Format::Parquet)).await;
        assert_eq!(got.num_rows(), 0);
        // A CSV file with only its header.
        f.put("h/a.csv", b"a,b\n".to_vec()).await;
        let (plan, got) = plan_and_read(&source, &PlanRequest::full("h", csv(&[]))).await;
        assert_eq!((got.num_rows(), plan.columns.len()), (0, 2));
        // 300 columns.
        let cols: Vec<(String, ArrayRef)> = (0..300)
            .map(|i| {
                (
                    format!("c{i}"),
                    Arc::new(Int32Array::from(vec![i, -i])) as ArrayRef,
                )
            })
            .collect();
        let wide = RecordBatch::try_from_iter(cols).unwrap();
        f.put_parquet("w/a.parquet", std::slice::from_ref(&wide), 10)
            .await;
        let (_, got) = plan_and_read(&source, &PlanRequest::full("w", Format::Parquet)).await;
        assert_eq!(got.columns(), wide.columns());
        // A 40 MiB value in both formats.
        let big = "x".repeat(40 << 20);
        let large = batch(vec![(
            "s",
            Arc::new(StringArray::from(vec![big.as_str(), "y"])),
        )]);
        f.put_parquet("l/a.parquet", std::slice::from_ref(&large), 10)
            .await;
        let (_, got) = plan_and_read(&source, &PlanRequest::full("l", Format::Parquet)).await;
        assert_eq!(got.columns(), large.columns());
        f.put("lc/a.csv", format!("s\n{big}\ny\n").into_bytes())
            .await;
        let (_, got) = plan_and_read(&source, &PlanRequest::full("lc", csv(&[]))).await;
        assert_eq!(got.column(0).as_string::<i32>().value(0).len(), 40 << 20);
        assert_eq!(got.num_rows(), 2);
    }
}

#[tokio::test]
async fn the_input_is_the_one_the_plan_listed() {
    for f in Fixture::all() {
        let source = f.source();
        let b = |v: i64| batch(vec![("a", Arc::new(Int64Array::from(vec![v])))]);
        f.put_parquet("i/1.parquet", &[b(1)], 10).await;
        f.put_parquet("i/2.parquet", &[b(2)], 10).await;
        let plan = source
            .plan(&PlanRequest::full("i", Format::Parquet))
            .await
            .unwrap();
        // A file written after the plan waits for the next one.
        f.put_parquet("i/3.parquet", &[b(3)], 10).await;
        let got = concat(&plan, &read_all(&source, &plan).await.unwrap());
        assert_eq!(got.num_rows(), 2);
        // A file rewritten after the plan fails the read.
        tokio::time::sleep(Duration::from_millis(20)).await;
        f.put_parquet("i/2.parquet", &[b(20)], 10).await;
        let e = read_all(&source, &plan).await.unwrap_err();
        assert!(
            matches!(&e, Error::ObjectChanged { path } if path == "i/2.parquet"),
            "{e}"
        );
        // A file deleted after the plan fails the read too.
        let plan = source
            .plan(&PlanRequest::full("i", Format::Parquet))
            .await
            .unwrap();
        f.delete("i/1.parquet").await;
        let e = read_all(&source, &plan).await.unwrap_err();
        assert!(
            matches!(&e, Error::ObjectChanged { path } if path == "i/1.parquet"),
            "{e}"
        );

        // The same for CSV, rewritten with the same size.
        f.put("ic/a.csv", b"a\n1\n".to_vec()).await;
        let plan = source
            .plan(&PlanRequest::full("ic", csv(&[])))
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
        f.put("ic/a.csv", b"a\n2\n".to_vec()).await;
        let e = read_all(&source, &plan).await.unwrap_err();
        assert!(
            matches!(e, Error::ObjectChanged { .. }),
            "{:?}: {e}",
            f.backend
        );
    }
}

#[tokio::test]
async fn files_must_agree_and_the_schema_policy_applies() {
    for f in Fixture::all() {
        let source = f.source();
        f.put_parquet(
            "s/1.parquet",
            &[batch(vec![("a", Arc::new(Int64Array::from(vec![1])))])],
            10,
        )
        .await;
        f.put_parquet(
            "s/2.parquet",
            &[batch(vec![("a", Arc::new(Int32Array::from(vec![1])))])],
            10,
        )
        .await;
        let e = source
            .plan(&PlanRequest::full("s", Format::Parquet))
            .await
            .unwrap_err();
        assert!(
            matches!(&e, Error::SchemaChanged { dataset, .. } if dataset == "s/2.parquet"),
            "{e}"
        );
        assert!(
            e.to_string().contains("changed type from Int64 to Int32"),
            "{e}"
        );

        f.put("sc/1.csv", b"a,b\n1,2\n".to_vec()).await;
        f.put("sc/2.csv", b"a,c\n1,2\n".to_vec()).await;
        let e = source
            .plan(&PlanRequest::full("sc", csv(&[])))
            .await
            .unwrap_err();
        assert!(
            matches!(&e, Error::SchemaChanged { dataset, .. } if dataset == "sc/2.csv"),
            "{e}"
        );

        // Across plans: a new column fails, is read, or is left out.
        f.put("sp/1.csv", b"a\n1\n".to_vec()).await;
        let first = source
            .plan(&PlanRequest::full("sp", csv(&[])))
            .await
            .unwrap();
        f.delete("sp/1.csv").await;
        f.put("sp/2.csv", b"a,b\n1,2\n".to_vec()).await;
        let mut r = PlanRequest::full("sp", csv(&[]));
        r.previous_schema = Some(first.columns.clone());
        let e = source.plan(&r).await.unwrap_err();
        assert!(e.to_string().contains("column \"b\" was added"), "{e}");
        r.on_schema_change = OnSchemaChange::AddColumns;
        assert_eq!(source.plan(&r).await.unwrap().columns.len(), 2);
        r.on_schema_change = OnSchemaChange::IgnoreNew;
        let (plan, got) = plan_and_read(&source, &r).await;
        assert_eq!(plan.columns.len(), 1);
        assert_eq!(got.num_columns(), 1);
        assert_eq!(got.column(0).as_string::<i32>().value(0), "1");
        // A type change fails whatever the policy.
        let mut r = PlanRequest::full("sp", csv(&[("a", CsvType::Int64)]));
        r.previous_schema = Some(first.columns.clone());
        r.on_schema_change = OnSchemaChange::IgnoreNew;
        let e = source.plan(&r).await.unwrap_err();
        assert!(
            e.to_string().contains("changed type from utf8 to int64"),
            "{e}"
        );
    }
}

#[tokio::test]
async fn the_published_names_decide_the_next_plan_through_the_sinks_fold() {
    for f in Fixture::all() {
        let source = f.source();
        f.put("fold/1.csv", b"Id,Amount\n1,2\n".to_vec()).await;
        // The sink stores upper case names: the published ID and AMOUNT
        // are the file's Id and Amount, so nothing changed.
        let mut r = PlanRequest::full("fold", csv(&[]));
        r.previous_columns = Some(vec!["ID".into(), "AMOUNT".into()]);
        r.name_fold = NameFold::Upper;
        let plan = source.plan(&r).await.unwrap();
        let names: Vec<&str> = plan.columns.iter().map(|c| c.name.as_str()).collect();
        assert_eq!(names, ["Id", "Amount"]);
        // Compared exactly, both are new and the published ones dropped.
        r.name_fold = NameFold::Exact;
        let e = source.plan(&r).await.unwrap_err();
        assert!(matches!(e, Error::SchemaChanged { .. }), "{e}");
        // A new column follows the policy, compared folded.
        f.put("fold/2.csv", b"Id,Amount,note\n1,2,x\n".to_vec())
            .await;
        f.delete("fold/1.csv").await;
        r.name_fold = NameFold::Upper;
        let e = source.plan(&r).await.unwrap_err();
        assert!(e.to_string().contains("column \"note\" was added"), "{e}");
        r.on_schema_change = OnSchemaChange::IgnoreNew;
        assert_eq!(source.plan(&r).await.unwrap().columns.len(), 2);
        // Two columns the sink would store as one fail the first load too.
        f.put("twin/1.csv", b"amount,AMOUNT\n1,2\n".to_vec()).await;
        let mut r = PlanRequest::full("twin", csv(&[]));
        r.name_fold = NameFold::Upper;
        let e = source.plan(&r).await.unwrap_err();
        assert!(e.to_string().contains("both stored as \"AMOUNT\""), "{e}");
        r.name_fold = NameFold::Exact;
        assert_eq!(source.plan(&r).await.unwrap().columns.len(), 2);
    }
}

/// A file that lands after a plan with the very last modified time of its
/// top (S3 dates objects to the second) is read by the next plan, even with
/// a zero lag, and the file read before it is not read again.
#[tokio::test]
async fn a_file_dated_the_second_of_the_top_is_read_even_with_no_lag() {
    use dexaflow_source_object_store::SourcePlan as _;
    let f = Fixture::local();
    let dir = f.dir.clone().unwrap();
    let second = std::time::UNIX_EPOCH + Duration::from_secs(1_900_000_000);
    let date = |name: &str| {
        std::fs::File::options()
            .write(true)
            .open(dir.join("z").join(name))
            .unwrap()
            .set_modified(second)
            .unwrap();
    };
    let one = || {
        parquet_bytes(
            &[batch(vec![("a", Arc::new(Int64Array::from(vec![1])))])],
            10,
        )
    };
    let source = f.source().with_clock(Arc::new(|| 1_900_000_000_500_000));
    let request = |from: Option<&dexaflow_engine_core::Cursor>| {
        PlanRequest::incremental("z", Format::Detect, Duration::ZERO, from).unwrap()
    };
    f.put("z/1.parquet", one()).await;
    date("1.parquet");
    let first = source.plan(&request(None)).await.unwrap();
    let paths = |p: &dexaflow_source_object_store::Plan| -> Vec<String> {
        p.objects.iter().map(|o| o.path.clone()).collect()
    };
    assert_eq!(paths(&first), ["z/1.parquet"]);
    f.put("z/2.parquet", one()).await;
    date("2.parquet");
    let bound = first.bound().unwrap();
    let second_plan = source.plan(&request(Some(&bound))).await.unwrap();
    assert_eq!(paths(&second_plan), ["z/2.parquet"]);
    // Its cursor names both versions, so a third plan reads nothing.
    let third = source
        .plan(&request(Some(&second_plan.bound().unwrap())))
        .await
        .unwrap();
    assert_eq!(paths(&third), Vec::<String>::new());
}

#[tokio::test]
async fn hidden_files_are_skipped_and_strays_refused() {
    for f in Fixture::all() {
        let source = f.source();
        f.put("m/a.csv", b"a\n1\n".to_vec()).await;
        f.put("m/_SUCCESS", Vec::new()).await;
        f.put("m/.a.csv.crc", b"x".to_vec()).await;
        f.put("m/_tmp/b.csv", b"junk".to_vec()).await;
        let before = source.requests();
        let (plan, got) = plan_and_read(&source, &PlanRequest::full("m", csv(&[]))).await;
        assert_eq!((plan.objects.len(), got.num_rows()), (1, 1));
        // One listing, one read of the header, one read of the file.
        assert_eq!(source.requests() - before, 3);
        // A session reports the requests its reads made: one per read here.
        let session = source.open(&plan).await.unwrap();
        for _ in 0..2 {
            let mut r = session.read(&plan.splits[0]).await.unwrap();
            while r.try_next().await.unwrap().is_some() {}
            assert_eq!(r.rows(), 1);
        }
        assert_eq!(session.close().await.unwrap().statements, 2);
        f.put("m/notes.txt", b"x".to_vec()).await;
        let e = source
            .plan(&PlanRequest::full("m", csv(&[])))
            .await
            .unwrap_err();
        assert!(
            e.to_string().contains("m/notes.txt is not a CSV file"),
            "{e}"
        );
        f.put("z/a.csv.gz", b"x".to_vec()).await;
        let e = source
            .plan(&PlanRequest::full("z", csv(&[])))
            .await
            .unwrap_err();
        assert!(e.to_string().contains("compressed CSV"), "{e}");
        let e = source
            .plan(&PlanRequest::full("nothing", csv(&[])))
            .await
            .unwrap_err();
        assert!(e.to_string().contains("no data files"), "{e}");
    }
}

#[tokio::test]
async fn incremental_windows_follow_last_modified_with_the_lag() {
    for f in Fixture::all() {
        f.put("n/1.csv", b"a\n1\n".to_vec()).await;
        // The times a listing gives: a HEAD on S3 rounds them to seconds.
        let head = |p: &'static str| {
            let s = Arc::clone(&f.store);
            async move {
                use futures_util::TryStreamExt;
                let all: Vec<_> = s.list(None).try_collect().await.unwrap();
                all.iter()
                    .find(|m| m.location.as_ref() == p)
                    .unwrap()
                    .last_modified
                    .timestamp_micros()
            }
        };
        let t1 = head("n/1.csv").await;
        let lag = Duration::from_secs(5);
        let lag_us = 5_000_000;
        let at = |now: i64| f.source().with_clock(Arc::new(move || now));
        let request = |previous| PlanRequest {
            mode: Mode::Incremental {
                cursor: LAST_MODIFIED.into(),
                safety_lag: lag,
                previous_bound: previous,
            },
            ..PlanRequest::full("n", csv(&[]))
        };
        // Too recent: inside the lag, nothing is read yet.
        let plan = at(t1 + lag_us - 1).plan(&request(None)).await.unwrap();
        assert_eq!(plan.objects, vec![]);
        assert_eq!(plan.splits, vec![]);
        let w = plan.window.unwrap();
        assert_eq!(w.upper_inclusive, CursorValue::TimestampTz(t1 - 1));
        // Once the lag passed, the file is read and its time is the bound.
        let plan = at(t1 + lag_us + 10).plan(&request(None)).await.unwrap();
        assert_eq!(plan.objects.len(), 1);
        let bound = plan.window.as_ref().unwrap().upper_inclusive;
        assert_eq!(bound, CursorValue::TimestampTz(t1));
        // A later file is read on the next plan, and the previous one again
        // only while it is inside the lag before the bound.
        // S3 dates objects to the second: wait past it, so the two files
        // have distinct times.
        tokio::time::sleep(Duration::from_millis(1100)).await;
        f.put("n/2.csv", b"a\n2\n".to_vec()).await;
        let t2 = head("n/2.csv").await;
        let plan = at(t2 + lag_us).plan(&request(Some(bound))).await.unwrap();
        let paths: Vec<&str> = plan.objects.iter().map(|o| o.path.as_str()).collect();
        assert_eq!(paths, vec!["n/1.csv", "n/2.csv"], "{:?}", f.backend);
        let w = plan.window.unwrap();
        assert_eq!(
            w.lower_exclusive,
            Some(CursorValue::TimestampTz(t1 - lag_us))
        );
        // With the versions the first plan read inside the lag, the reread
        // skips them: the file at the bound is not read twice.
        let first = at(t1 + lag_us + 10).plan(&request(None)).await.unwrap();
        let first_read: Vec<&str> = first.read_in_lag.iter().map(|r| r.path.as_str()).collect();
        assert_eq!(first_read, vec!["n/1.csv"]);
        let skip = PlanRequest {
            previous_read: first.read_in_lag.clone(),
            ..request(Some(bound))
        };
        let plan = at(t2 + lag_us).plan(&skip).await.unwrap();
        let paths: Vec<&str> = plan.objects.iter().map(|o| o.path.as_str()).collect();
        assert_eq!(paths, vec!["n/2.csv"], "{:?}", f.backend);
        // Both stay in the lag below the new bound, the skipped one too.
        let kept: Vec<&str> = plan.read_in_lag.iter().map(|r| r.path.as_str()).collect();
        assert_eq!(kept, vec!["n/1.csv", "n/2.csv"]);
        // Another version of the same path is read.
        let mut other = first.read_in_lag.clone();
        other[0].version.push('x');
        let plan = at(t2 + lag_us)
            .plan(&PlanRequest {
                previous_read: other,
                ..request(Some(bound))
            })
            .await
            .unwrap();
        assert_eq!(plan.objects.len(), 2);
        // A full refresh keeps none.
        let full = f
            .source()
            .plan(&PlanRequest::full("n", csv(&[])))
            .await
            .unwrap();
        assert_eq!(full.read_in_lag, vec![]);
        // Only what lies inside the lag before the bound is read again
        // (ADR 0128 item 3): the file at the bound, not the older one.
        let mut r = request(Some(CursorValue::TimestampTz(t2)));
        if let Mode::Incremental { safety_lag, .. } = &mut r.mode {
            *safety_lag = Duration::from_millis(1);
        }
        let plan = at(t2 + 1000).plan(&r).await.unwrap();
        let paths: Vec<&str> = plan.objects.iter().map(|o| o.path.as_str()).collect();
        assert_eq!(paths, vec!["n/2.csv"]);
        // The bound never moves back, even with a clock behind it.
        let plan = at(0).plan(&request(Some(bound))).await.unwrap();
        assert_eq!(plan.window.unwrap().upper_inclusive, bound);
        // Only the object's own time is a cursor.
        let mut r = request(None);
        if let Mode::Incremental { cursor, .. } = &mut r.mode {
            *cursor = "updated_at".into();
        }
        assert!(matches!(
            at(0).plan(&r).await.unwrap_err(),
            Error::InvalidRequest(_)
        ));
        let e = at(0)
            .plan(&request(Some(CursorValue::Integer(1))))
            .await
            .unwrap_err();
        assert!(matches!(e, Error::InvalidRequest(_)), "{e}");
    }
}

#[tokio::test]
async fn splits_cut_row_groups_and_pack_small_files() {
    for f in Fixture::all() {
        // One file of 20 row groups, and 10 small files.
        let rows: Vec<i64> = (0..20_000).collect();
        let big = batch(vec![("a", Arc::new(Int64Array::from(rows)))]);
        f.put_parquet("sp/big.parquet", std::slice::from_ref(&big), 1000)
            .await;
        for i in 0..10 {
            let small = batch(vec![("a", Arc::new(Int64Array::from(vec![100_000 + i])))]);
            f.put_parquet(&format!("sp/s{i}.parquet"), &[small], 10)
                .await;
        }
        let limits = ConnectionLimits {
            target_split_bytes: 40_000,
            max_connections: 3,
            ..ConnectionLimits::default()
        };
        let source = ObjectStoreSource::new(Arc::clone(&f.store), limits);
        let (plan, got) = plan_and_read(&source, &PlanRequest::full("sp", Format::Parquet)).await;
        assert_eq!(got.num_rows(), 20_010);
        let mut values: Vec<i64> = got.column(0).as_primitive::<Int64Type>().values().to_vec();
        values.sort_unstable();
        values.dedup();
        assert_eq!(values.len(), 20_010);
        let big_parts = plan
            .splits
            .iter()
            .flat_map(|s| &s.parts)
            .filter(|p| p.object == 0)
            .count();
        assert!(big_parts > 2, "{plan:#?}");
        let small_split = plan
            .splits
            .iter()
            .find(|s| s.parts.iter().any(|p| p.object == 1))
            .unwrap();
        assert!(
            small_split.parts.len() > 1,
            "small files share a split: {plan:#?}"
        );
        assert_eq!(plan.max_data_tasks, plan.splits.len());
        assert_eq!(plan.connections, 3);
        // The runtime sees the plan through the core contract.
        {
            use dexaflow_source_object_store::SourcePlan as _;
            assert_eq!(plan.splits(), &plan.splits[..]);
            assert!(plan.max_data_tasks > 1);
            assert_eq!(plan.max_data_tasks(), plan.max_data_tasks);
            assert_eq!(plan.connections(), 3);
            assert!(plan.estimate.bytes > 0);
            assert_eq!(plan.estimate(), plan.estimate);
            assert_eq!(plan.planning_cost(), plan.planning_cost);
        }
        // Per reader: the largest row group's chunks and pages, four
        // batches and 1 MiB.
        let batch = BatchLimits::default().bytes as u64;
        assert_eq!(
            source.declared_memory_bytes(&plan),
            3 * (plan.largest_buffer + 4 * batch + (1 << 20))
        );
        assert!(plan.largest_buffer > 0);

        // Splits read in parallel, at most `connections` at once.
        let session = source.open(&plan).await.unwrap();
        let mut readers = Vec::new();
        for s in plan.splits.iter().take(3) {
            readers.push(session.read(s).await.unwrap());
        }
        let fourth =
            tokio::time::timeout(Duration::from_millis(200), session.read(&plan.splits[3])).await;
        assert!(fourth.is_err(), "a fourth read waits for a slot");
        let mut r = readers.pop().unwrap();
        let mut seen = 0;
        while let Some(b) = r.try_next().await.unwrap() {
            seen += b.num_rows() as u64;
        }
        assert_eq!(r.rows(), seen);
        assert!(seen > 1);
        drop(r);
        let mut fourth = session.read(&plan.splits[3]).await.unwrap();
        assert!(fourth.try_next().await.unwrap().is_some());
        assert_eq!(fourth.schema(), plan.arrow_schema());
        drop((readers, fourth));
        let foreign = dexaflow_source_object_store::Split { parts: vec![] };
        assert!(matches!(
            session.read(&foreign).await.unwrap_err(),
            Error::InvalidRequest(_)
        ));
        let cost = session.close().await.unwrap();
        assert!(cost.statements > 0);
        assert_eq!(cost.unmeasured_connections, 3);
    }
}

#[tokio::test]
async fn batches_respect_the_limits() {
    for f in Fixture::all() {
        let rows: Vec<String> = (0..10_000).map(|i| format!("{i:0100}")).collect();
        let b = batch(vec![("s", Arc::new(StringArray::from(rows.clone())))]);
        f.put_parquet("b/a.parquet", std::slice::from_ref(&b), 10_000)
            .await;
        f.put("bc/a.csv", format!("s\n{}\n", rows.join("\n")).into_bytes())
            .await;
        let source = f.source().with_batch_limits(BatchLimits {
            rows: 4096,
            bytes: 100_000,
            ..BatchLimits::default()
        });
        for (dataset, format) in [("b", Format::Parquet), ("bc", csv(&[]))] {
            let plan = source
                .plan(&PlanRequest::full(dataset, format))
                .await
                .unwrap();
            let batches = read_all(&source, &plan).await.unwrap();
            let sizes: Vec<usize> = batches.iter().map(RecordBatch::num_rows).collect();
            assert_eq!(sizes.iter().sum::<usize>(), 10_000);
            // About 100 bytes a row: about 1000 rows a batch after the first.
            assert!(
                sizes.iter().skip(1).all(|n| *n <= 1000),
                "{dataset}: {sizes:?}"
            );
            assert!(sizes.iter().all(|n| *n <= 4096), "{dataset}: {sizes:?}");
        }
    }
}

#[tokio::test]
async fn discovery_lists_datasets_with_their_columns() {
    for f in Fixture::all() {
        f.put_parquet(
            "d1/a.parquet",
            &[batch(vec![("x", Arc::new(Int64Array::from(vec![1])))])],
            10,
        )
        .await;
        f.put("d2/a.csv", b"p,q\n1,2\n".to_vec()).await;
        f.put("_hidden/a.csv", b"p\n1\n".to_vec()).await;
        let found = f.source().discover().await.unwrap();
        let names: Vec<&str> = found.iter().map(|r| r.dataset.as_str()).collect();
        assert_eq!(names, vec!["d1/", "d2/"]);
        assert_eq!(found[0].kind, FileKind::Parquet);
        assert_eq!(found[0].columns[0].data_type, DataType::Int64);
        assert_eq!(found[1].kind, FileKind::Csv);
        assert_eq!(found[1].columns.len(), 2);
        assert_eq!(found[1].objects, 1);
    }
}

#[tokio::test]
async fn headerless_csv_takes_the_declared_columns() {
    for f in Fixture::all() {
        f.put("nh/a.csv", b"1,x\n2,y\n".to_vec()).await;
        let format = Format::Csv(CsvOptions {
            header: false,
            columns: vec![("n".into(), CsvType::Int64), ("s".into(), CsvType::Utf8)],
            ..CsvOptions::default()
        });
        let (_, got) = plan_and_read(&f.source(), &PlanRequest::full("nh", format)).await;
        assert_eq!(
            got.column(0).as_primitive::<Int64Type>().values().to_vec(),
            vec![1, 2]
        );
        let format = Format::Csv(CsvOptions {
            header: false,
            ..CsvOptions::default()
        });
        let e = f
            .source()
            .plan(&PlanRequest::full("nh", format))
            .await
            .unwrap_err();
        assert!(matches!(e, Error::InvalidRequest(_)));
    }
}

#[tokio::test]
async fn the_default_clock_is_the_wall_clock() {
    for f in Fixture::all() {
        f.put("clock/a.csv", b"a\n1\n".to_vec()).await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        let r = PlanRequest {
            mode: Mode::Incremental {
                cursor: LAST_MODIFIED.into(),
                safety_lag: Duration::from_millis(10),
                previous_bound: None,
            },
            ..PlanRequest::full("clock", csv(&[]))
        };
        let plan = f.source().plan(&r).await.unwrap();
        assert_eq!(plan.objects.len(), 1, "{:?}", f.backend);
    }
}

#[test]
fn a_parquet_file_written_here_is_valid() {
    // Guards the fixture itself.
    let b = batch(vec![("a", Arc::new(Int64Array::from(vec![1])))]);
    let bytes = parquet_bytes(&[b], 10);
    assert_eq!(&bytes[..4], b"PAR1");
    let _ = Schema::empty();
    let _ = Backend::Local;
}

#[tokio::test]
async fn headers_long_reordered_and_runaway() {
    for f in Fixture::all() {
        let source = f.source();
        // A header past the first 64 KiB probe.
        let names: Vec<String> = (0..5000).map(|i| format!("column_number_{i:06}")).collect();
        let row: Vec<String> = (0..5000).map(|i| i.to_string()).collect();
        f.put(
            "lh/a.csv",
            format!("{}\n{}\n", names.join(","), row.join(",")).into_bytes(),
        )
        .await;
        let (plan, got) = plan_and_read(&source, &PlanRequest::full("lh", csv(&[]))).await;
        assert_eq!((plan.columns.len(), got.num_rows()), (5000, 1));
        // A header near the 1 MiB limit still reads.
        let wide: Vec<String> = (0..40_000)
            .map(|i| format!("column_number_{i:06}"))
            .collect();
        f.put("vh/a.csv", format!("{}\n", wide.join(",")).into_bytes())
            .await;
        let plan = source
            .plan(&PlanRequest::full("vh", csv(&[])))
            .await
            .unwrap();
        assert_eq!(plan.columns.len(), 40_000);
        // A header that never ends inside 1 MiB.
        f.put("rh/a.csv", vec![b'x'; (1 << 20) + 10]).await;
        let e = source
            .plan(&PlanRequest::full("rh", csv(&[])))
            .await
            .unwrap_err();
        assert!(e.to_string().contains("longer than 1 MiB"), "{e}");
        // The same columns in another order.
        f.put("ro/1.csv", b"a,b\n1,2\n".to_vec()).await;
        f.put("ro/2.csv", b"b,a\n2,1\n".to_vec()).await;
        let e = source
            .plan(&PlanRequest::full("ro", csv(&[])))
            .await
            .unwrap_err();
        assert!(
            matches!(&e, Error::Format { path, reason } if path == "ro/2.csv" && reason.contains("another order")),
            "{e}"
        );
    }
}

#[tokio::test]
async fn an_empty_window_keeps_the_bound_and_the_schema() {
    for f in Fixture::all() {
        let lag = Duration::from_secs(60);
        let mode = |previous| Mode::Incremental {
            cursor: LAST_MODIFIED.into(),
            safety_lag: lag,
            previous_bound: previous,
        };
        let bound = CursorValue::TimestampTz(1_000_000);
        // Nothing listed at all: the window is the previous bound's.
        let r = PlanRequest {
            mode: mode(Some(bound)),
            previous_schema: Some(vec![PlannedColumn::csv("a", CsvType::Int64)]),
            ..PlanRequest::full("none", csv(&[("a", CsvType::Int64)]))
        };
        let plan = f.source().plan(&r).await.unwrap();
        assert_eq!(plan.window.as_ref().unwrap().upper_inclusive, bound);
        assert_eq!(plan.columns, r.previous_schema.clone().unwrap());
        assert_eq!(plan.splits, vec![]);
        assert_eq!(plan.max_data_tasks, 1);
        let r = PlanRequest {
            mode: mode(Some(bound)),
            previous_schema: Some(vec![PlannedColumn::parquet("a", DataType::Int64)]),
            ..PlanRequest::full("none", Format::Parquet)
        };
        let plan = f.source().plan(&r).await.unwrap();
        assert_eq!(plan.columns, r.previous_schema.clone().unwrap());
        // Files listed, none in the window yet: the schema comes from the
        // newest file, or from the previous plan when there is one.
        f.put_parquet(
            "ew/a.parquet",
            &[batch(vec![("x", Arc::new(Int64Array::from(vec![1])))])],
            10,
        )
        .await;
        f.put("ewc/a.csv", b"x\n1\n".to_vec()).await;
        let early = f.source().with_clock(Arc::new(|| 0));
        for (dataset, format) in [("ew", Format::Parquet), ("ewc", csv(&[]))] {
            let r = PlanRequest {
                mode: mode(None),
                ..PlanRequest::full(dataset, format.clone())
            };
            let plan = early.plan(&r).await.unwrap();
            assert_eq!(plan.objects, vec![]);
            assert_eq!(plan.columns.len(), 1, "{dataset}");
            assert_eq!(plan.columns[0].name, "x");
            let r = PlanRequest {
                previous_schema: Some(plan.columns.clone()),
                ..r
            };
            assert_eq!(early.plan(&r).await.unwrap().columns, plan.columns);
        }
    }
}

#[tokio::test]
async fn files_at_the_root_form_a_dataset_and_plans_are_checked_at_open() {
    for f in Fixture::all() {
        f.put("top.csv", b"a\n1\n".to_vec()).await;
        f.put("d/x.json", b"{}".to_vec()).await;
        let source = f.source();
        let found = source.discover().await.unwrap();
        assert_eq!(found.len(), 1, "{found:?}");
        assert_eq!((found[0].dataset.as_str(), found[0].objects), ("", 1));
        // The root as a dataset reads every visible file under it.
        let e = source
            .plan(&PlanRequest::full("", csv(&[])))
            .await
            .unwrap_err();
        assert!(e.to_string().contains("d/x.json is not a CSV file"), "{e}");
        f.delete("d/x.json").await;
        let mut plan = source.plan(&PlanRequest::full("", csv(&[]))).await.unwrap();
        assert_eq!(plan.objects.len(), 1);
        assert_eq!(plan.dataset, "");
        assert!(format!("{source:?}").contains("ObjectStoreSource"));
        assert!(source.requests() > 0);
        let session = source.open(&plan).await.unwrap();
        let reader = session.read(&plan.splits[0]).await.unwrap();
        assert!(format!("{reader:?}").contains("SplitReader"));
        drop(reader);
        // A part read halfway still counts as left.
        f.put("half/a.csv", b"a\n1\n2\n".to_vec()).await;
        let one_row = f.source().with_batch_limits(BatchLimits {
            rows: 1,
            ..BatchLimits::default()
        });
        let half = one_row
            .plan(&PlanRequest::full("half", csv(&[])))
            .await
            .unwrap();
        let s = one_row.open(&half).await.unwrap();
        let mut reader = s.read(&half.splits[0]).await.unwrap();
        assert!(
            format!("{reader:?}").contains("parts_left: 1"),
            "{reader:?}"
        );
        reader.try_next().await.unwrap().unwrap();
        assert!(
            format!("{reader:?}").contains("parts_left: 1"),
            "{reader:?}"
        );
        while reader.try_next().await.unwrap().is_some() {}
        assert!(
            format!("{reader:?}").contains("parts_left: 0"),
            "{reader:?}"
        );
        drop(reader);
        s.close().await.unwrap();
        session.close().await.unwrap();
        plan.view = ViewKind::SessionSnapshot;
        assert!(matches!(
            source.open(&plan).await.unwrap_err(),
            Error::InvalidRequest(_)
        ));
    }
}

#[tokio::test]
async fn the_stored_cursor_carries_the_bound_and_the_versions_read_in_the_lag() {
    use dexaflow_source_object_store::{FileCursor, SourcePlan};
    for f in Fixture::all() {
        f.put(
            "fc/1.parquet",
            parquet_bytes(
                &[batch(vec![("a", Arc::new(Int64Array::from(vec![1])))])],
                10,
            ),
        )
        .await;
        let lag = Duration::from_secs(5);
        let late = f.source().with_clock(Arc::new(|| i64::MAX / 2));
        // A detected format: Parquet by the extension, recorded as such.
        let first = late
            .plan(&PlanRequest::incremental("fc", Format::Detect, lag, None).unwrap())
            .await
            .unwrap();
        assert_eq!(first.format, Format::Parquet);
        assert_eq!(first.objects.len(), 1);
        let cursor = first.bound().unwrap();
        let stored = FileCursor::from_cursor(&cursor).unwrap();
        assert_eq!(stored.bound, first.window.as_ref().unwrap().upper_inclusive);
        assert_eq!(stored.read_in_lag, first.read_in_lag);
        assert_eq!(stored.to_cursor(), cursor);
        // Past that cursor nothing is new: no split, and the same cursor,
        // so the engine publishes nothing.
        let again = late
            .plan(&PlanRequest::incremental("fc", Format::Detect, lag, Some(&cursor)).unwrap())
            .await
            .unwrap();
        assert_eq!(again.splits, vec![]);
        assert_eq!(again.bound(), Some(cursor.clone()));
        // A file in the lag changes the cursor and is the only one read.
        f.put(
            "fc/2.parquet",
            parquet_bytes(
                &[batch(vec![("a", Arc::new(Int64Array::from(vec![2])))])],
                10,
            ),
        )
        .await;
        let next = late
            .plan(&PlanRequest::incremental("fc", Format::Detect, lag, Some(&cursor)).unwrap())
            .await
            .unwrap();
        let paths: Vec<&str> = next.objects.iter().map(|o| o.path.as_str()).collect();
        assert_eq!(paths, vec!["fc/2.parquet"], "{:?}", f.backend);
        assert_ne!(next.bound(), Some(cursor.clone()));
        // A full refresh stores no cursor.
        let full = f
            .source()
            .plan(&PlanRequest::full("fc", Format::Detect))
            .await
            .unwrap();
        assert_eq!(full.bound(), None);
        // A cursor of another source is refused, and so is a dataset
        // with nothing to take a format from.
        let e = PlanRequest::incremental(
            "fc",
            Format::Detect,
            lag,
            Some(&CursorValue::Integer(4).to_cursor()),
        )
        .unwrap_err();
        assert!(matches!(e, Error::InvalidRequest(_)), "{e}");
        let e = f
            .source()
            .plan(&PlanRequest::full("nothing", Format::Detect))
            .await
            .unwrap_err();
        assert!(
            e.to_string().contains("no file to take its format from"),
            "{e}"
        );
        f.put("fd/a.csv", b"x\n1\n".to_vec()).await;
        let csv_plan = f
            .source()
            .plan(&PlanRequest::full("fd", Format::Detect))
            .await
            .unwrap();
        assert_eq!(csv_plan.format, Format::Csv(CsvOptions::default()));
        f.put("fe/a.json", b"{}".to_vec()).await;
        let e = f
            .source()
            .plan(&PlanRequest::full("fe", Format::Detect))
            .await
            .unwrap_err();
        assert!(e.to_string().contains("names no format"), "{e}");
    }
}
