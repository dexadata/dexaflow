//! The BigQuery sink against the real service, for the SQL and the job
//! handling the file warehouse cannot check. It runs only when
//! `DEXAFLOW_ENGINE_TEST_BIGQUERY` names a project, a dataset that exists,
//! a staging bucket and, optionally, a location:
//!
//! ```sh
//! export DEXAFLOW_ENGINE_TEST_BIGQUERY="project=my-proj dataset=dexaflow_test bucket=my-bucket location=US"
//! ```
//!
//! Credentials come from the environment the way Cloud Storage clients find
//! them (`GOOGLE_APPLICATION_CREDENTIALS`, or the metadata server). Each run
//! writes tables named after the process id and drops them at the end. It
//! costs a few load and query jobs on tiny tables.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "tests"
)]
#![allow(clippy::print_stderr, reason = "a skipped live test says why")]

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::{
    ArrayRef, BinaryArray, BooleanArray, Date32Array, Decimal128Array, Float64Array, Int64Array,
    RecordBatch, StringArray, Time64MicrosecondArray, TimestampMicrosecondArray,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use dexaflow_engine_commit::{AssumeLive, DataTask, run_commit_task, run_data_task};
use dexaflow_engine_core::{
    Attempt, CommitId, CommitOutcome, CommitPlan, Cursor, Error, Expected, Generation, LoadMode,
    NoObserver, Sink, StreamRef,
};
use dexaflow_sink_bigquery::{BigQuerySink, RestWarehouse, TableId, TokenSource, Warehouse};
use dexaflow_sink_parquet::{ParquetStaging, WriterOptions};
use object_store::gcp::GoogleCloudStorageBuilder;
use object_store::path::Path;

const ENV: &str = "DEXAFLOW_ENGINE_TEST_BIGQUERY";

struct Live {
    settings: BTreeMap<String, String>,
    store: Arc<object_store::gcp::GoogleCloudStorage>,
}

impl Live {
    fn new() -> Option<Self> {
        let Ok(raw) = std::env::var(ENV) else {
            eprintln!("{ENV} is not set: skipping");
            return None;
        };
        let settings: BTreeMap<String, String> = raw
            .split_whitespace()
            .filter_map(|kv| kv.split_once('='))
            .map(|(k, v)| (k.to_owned(), v.to_owned()))
            .collect();
        let store = GoogleCloudStorageBuilder::from_env()
            .with_bucket_name(&settings["bucket"])
            .build()
            .unwrap();
        Some(Self {
            settings,
            store: Arc::new(store),
        })
    }

    fn table(&self, name: &str) -> TableId {
        TableId::new(
            &self.settings["project"],
            &self.settings["dataset"],
            &format!("{name}_{}", std::process::id()),
        )
        .unwrap()
    }

    fn warehouse(&self) -> RestWarehouse {
        let tokens: Arc<dyn TokenSource> = Arc::new(Arc::clone(self.store.credentials()));
        RestWarehouse::new(
            &self.settings["project"],
            self.settings.get("location").map(String::as_str),
            tokens,
        )
    }

    fn sink(&self, target: &TableId, try_number: u32) -> BigQuerySink<RestWarehouse> {
        let prefix = format!("dexaflow-live/{}", target.table());
        let staging = ParquetStaging::new(
            self.store.clone(),
            Path::from(prefix.as_str()),
            &format!("gs://{}/{prefix}", self.settings["bucket"]),
            WriterOptions::default(),
        );
        BigQuerySink::new(self.warehouse(), staging, target.clone())
            .unwrap()
            .with_commit_attempt(try_number, 1)
    }

    async fn drop(&self, target: &TableId) {
        let w = self.warehouse();
        let tables = dexaflow_sink_bigquery::Tables::of(target.clone()).unwrap();
        for t in [&tables.target, &tables.head, &tables.log] {
            w.drop_table(t).await.unwrap();
        }
    }
}

fn stream() -> StreamRef {
    StreamRef::new("t", "d", "live").unwrap()
}

fn generation(run: &str) -> Generation {
    Generation {
        run_id: run.into(),
        plan_try: 1,
        plan_epoch: 1,
    }
}

async fn stage<W: Warehouse>(sink: &BigQuerySink<W>, g: &Generation, batch: RecordBatch) -> String {
    run_data_task(
        sink,
        &DataTask {
            stream: stream(),
            generation: g.clone(),
            attempt: Attempt::new("live.data", 1, 1).unwrap(),
            schema: batch.schema(),
        },
        futures::stream::iter([Ok(batch)]),
        futures::future::pending(),
        &NoObserver,
    )
    .await
    .unwrap()
}

fn ids(r: std::ops::Range<i64>) -> RecordBatch {
    let schema: SchemaRef = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from_iter_values(r))]).unwrap()
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "one live scenario whose steps build on each other"
)]
async fn appends_conflicts_and_replace_against_bigquery() {
    let Some(live) = Live::new() else { return };
    let target = live.table("dexaflow_live_protocol");
    let sink = live.sink(&target, 1);
    let commit = |g: &Generation, mode, expected, to: Option<&str>| CommitPlan {
        stream: stream(),
        generation: g.clone(),
        mode,
        expected,
        cursor_to: to.map(|c| Cursor(c.into())),
        cursor_column: to.map(|_| "id".to_owned()),
        capture: dexaflow_engine_core::Capture::Cursor,
        unique_key: Vec::new(),
    };

    let first = generation("r1");
    let marker = stage(&sink, &first, ids(0..100)).await;
    let report = run_commit_task(
        &sink,
        commit(
            &first,
            LoadMode::Append,
            Expected::Cursor(None),
            Some("100"),
        ),
        std::slice::from_ref(&marker),
        &AssumeLive,
        &NoObserver,
    )
    .await
    .unwrap();
    assert_eq!(report.outcome, CommitOutcome::Applied);
    // A later try of the same commit finds it applied.
    let again = run_commit_task(
        &live.sink(&target, 2),
        commit(
            &first,
            LoadMode::Append,
            Expected::Cursor(None),
            Some("100"),
        ),
        std::slice::from_ref(&marker),
        &AssumeLive,
        &NoObserver,
    )
    .await
    .unwrap();
    assert_eq!(again.outcome, CommitOutcome::AlreadyApplied);

    let g2 = generation("r2");
    let second_marker = stage(&sink, &g2, ids(100..150)).await;
    // Planned from a stale cursor: a conflict.
    let err = run_commit_task(
        &sink,
        commit(&g2, LoadMode::Append, Expected::Cursor(None), Some("150")),
        std::slice::from_ref(&second_marker),
        &AssumeLive,
        &NoObserver,
    )
    .await;
    assert!(matches!(err, Err(Error::Conflict)), "{err:?}");
    run_commit_task(
        &sink,
        commit(
            &g2,
            LoadMode::Append,
            Expected::Cursor(Some(Cursor("100".into()))),
            Some("150"),
        ),
        &[second_marker],
        &AssumeLive,
        &NoObserver,
    )
    .await
    .unwrap();
    let head = sink.read_cursor().await.unwrap().unwrap();
    assert_eq!(head.cursor, Some(Cursor("150".into())));

    // A full refresh replaces everything in one transaction.
    let g3 = generation("r3");
    let third_marker = stage(&sink, &g3, ids(0..7)).await;
    run_commit_task(
        &sink,
        commit(
            &g3,
            LoadMode::Replace,
            Expected::Replaces(Some(CommitId::of(&stream(), &g2))),
            None,
        ),
        &[third_marker],
        &AssumeLive,
        &NoObserver,
    )
    .await
    .unwrap();
    assert_eq!(sink.read_cursor().await.unwrap().unwrap().cursor, None);

    // The target never expires, whatever the stage it was made from did.
    let options = live.warehouse().table_options(&target).await.unwrap();
    assert!(
        options
            .iter()
            .all(|(name, _)| name != "expiration_timestamp"),
        "{options:?}"
    );

    // The script's own answer for a commit already in the log, without the
    // sink's check in front of it.
    let warehouse = live.warehouse();
    let tables = dexaflow_sink_bigquery::Tables::of(target.clone()).unwrap();
    let applied = dexaflow_sink_bigquery::Publish {
        tables: tables.clone(),
        stage: None,
        columns: vec![],
        mode: LoadMode::Append,
        expected: Expected::Replaces(Some(CommitId::of(&stream(), &g3))),
        commit_id: CommitId::of(&stream(), &g3),
        cursor_to: None,
        identity: dexaflow_engine_core::StreamIdentity {
            stream: stream(),
            mode: LoadMode::Append,
            cursor_column: None,
            capture: dexaflow_engine_core::Capture::Cursor,
            unique_key: Vec::new(),
        },
        stream: "t/d/live".into(),
        generation: g3.key(),
        rows: 0,
        merge: None,
    };
    let id = format!("dexaflow_live_again_{}", std::process::id());
    assert_eq!(
        warehouse.publish(&id, &applied).await.unwrap(),
        dexaflow_sink_bigquery::PublishOutcome::AlreadyApplied
    );

    // Two generations planned from the same head, published at once: one
    // applies, the other conflicts or loses to the concurrent transaction,
    // and the head moves once.
    let head = sink.read_cursor().await.unwrap().unwrap();
    let racer = |run: &str| dexaflow_sink_bigquery::Publish {
        commit_id: CommitId::of(&stream(), &generation(run)),
        generation: generation(run).key(),
        expected: Expected::Replaces(Some(head.commit_id.clone())),
        mode: LoadMode::Append,
        ..applied.clone()
    };
    let (a, b) = (racer("race_a"), racer("race_b"));
    let pid = std::process::id();
    let (job_a, job_b) = (
        format!("dexaflow_live_race_a_{pid}"),
        format!("dexaflow_live_race_b_{pid}"),
    );
    let (ra, rb) = tokio::join!(warehouse.publish(&job_a, &a), warehouse.publish(&job_b, &b));
    let applied_count = [&ra, &rb]
        .iter()
        .filter(|r| matches!(r, Ok(dexaflow_sink_bigquery::PublishOutcome::Applied)))
        .count();
    assert_eq!(applied_count, 1, "{ra:?} {rb:?}");
    let after = sink.read_cursor().await.unwrap().unwrap();
    assert!(after.commit_id == a.commit_id || after.commit_id == b.commit_id);
    live.drop(&target).await;
}

#[tokio::test]
async fn the_type_table_holds_against_bigquery() {
    let Some(live) = Live::new() else { return };
    let target = live.table("dexaflow_live_types");
    let sink = live.sink(&target, 1);
    let fields = vec![
        Field::new("b", DataType::Boolean, true),
        Field::new("i", DataType::Int64, true),
        Field::new("f", DataType::Float64, true),
        Field::new("n", DataType::Decimal128(18, 4), true),
        Field::new("bn", DataType::Decimal128(38, 20), true),
        Field::new("s", DataType::Utf8, true),
        Field::new("by", DataType::Binary, true),
        Field::new("d", DataType::Date32, true),
        Field::new("t", DataType::Time64(TimeUnit::Microsecond), true),
        Field::new("ts", DataType::Timestamp(TimeUnit::Microsecond, None), true),
        Field::new(
            "tz",
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            true,
        ),
    ];
    let columns: Vec<ArrayRef> = vec![
        Arc::new(BooleanArray::from(vec![Some(true)])),
        Arc::new(Int64Array::from(vec![Some(1)])),
        Arc::new(Float64Array::from(vec![Some(f64::NAN)])),
        Arc::new(
            Decimal128Array::from(vec![Some(12_345)])
                .with_precision_and_scale(18, 4)
                .unwrap(),
        ),
        Arc::new(
            Decimal128Array::from(vec![Some(1)])
                .with_precision_and_scale(38, 20)
                .unwrap(),
        ),
        Arc::new(StringArray::from(vec![Some("ação")])),
        Arc::new(BinaryArray::from(vec![Some(&b"\x00\xff"[..])])),
        Arc::new(Date32Array::from(vec![Some(19_000)])),
        Arc::new(Time64MicrosecondArray::from(vec![Some(1)])),
        Arc::new(TimestampMicrosecondArray::from(vec![Some(1)])),
        Arc::new(TimestampMicrosecondArray::from(vec![Some(1)]).with_timezone("UTC")),
    ];
    let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap();
    let g = generation("r1");
    let m = stage(&sink, &g, batch).await;
    run_commit_task(
        &sink,
        CommitPlan {
            stream: stream(),
            generation: g,
            mode: LoadMode::Replace,
            expected: Expected::Replaces(None),
            cursor_to: None,
            cursor_column: None,
            capture: dexaflow_engine_core::Capture::Cursor,
            unique_key: Vec::new(),
        },
        &[m],
        &AssumeLive,
        &NoObserver,
    )
    .await
    .unwrap();
    let types = live.warehouse().column_types(&target).await.unwrap();
    let want = [
        ("b", "BOOL"),
        ("i", "INT64"),
        ("f", "FLOAT64"),
        ("n", "NUMERIC"),
        ("bn", "BIGNUMERIC"),
        ("s", "STRING"),
        ("by", "BYTES"),
        ("d", "DATE"),
        ("t", "TIME"),
        ("ts", "DATETIME"),
        ("tz", "TIMESTAMP"),
    ];
    let got: Vec<(&str, &str)> = types
        .iter()
        .map(|(a, b)| (a.as_str(), b.as_str()))
        .collect();
    assert_eq!(got, want);
    live.drop(&target).await;
}

/// Positions are decimal numbers in this test.
struct Numbers;

impl dexaflow_engine_core::PositionOrder for Numbers {
    fn compare(&self, a: &str, b: &str) -> Result<std::cmp::Ordering, Error> {
        let n = |s: &str| {
            s.parse::<u64>()
                .map_err(|_| Error::Invalid(format!("position {s}")))
        };
        Ok(n(a)?.cmp(&n(b)?))
    }
}

#[tokio::test]
async fn the_stream_head_row_against_bigquery() {
    use dexaflow_engine_core::{StreamHead, StreamHeadStore};
    use dexaflow_sink_bigquery::{BigQueryStreamHeads, HeadWrite, PublishOutcome};

    let Some(live) = Live::new() else { return };
    let beside = live.table("dexaflow_live_heads");
    let identity = dexaflow_engine_core::StreamIdentity {
        stream: stream(),
        mode: LoadMode::Append,
        cursor_column: None,
        capture: dexaflow_engine_core::Capture::Log,
        unique_key: Vec::new(),
    };
    let store = BigQueryStreamHeads::new(live.warehouse(), &beside, &identity).unwrap();
    let table = store.table().clone();
    live.warehouse().drop_table(&table).await.unwrap();

    // Before the first write the table does not exist: no head.
    assert_eq!(store.read().await.unwrap(), None);
    let first = StreamHead::first(1, "100");
    let v1 = store.replace(None, &first).await.unwrap();
    let got = store.replace(None, &StreamHead::first(1, "5")).await;
    assert!(matches!(got, Err(Error::Conflict)), "{got:?}");

    let (read, version) = store.read().await.unwrap().unwrap();
    assert_eq!((read.clone(), version.clone()), (first, v1));
    let next = read.advance(2, "250", &Numbers).unwrap();
    let v2 = store.replace(Some(&version), &next).await.unwrap();
    // The version read before is stale now.
    let stale = read.advance(2, "300", &Numbers).unwrap();
    let got = store.replace(Some(&version), &stale).await;
    assert!(matches!(got, Err(Error::Conflict)), "{got:?}");
    // An older epoch at the current version is refused by the row itself.
    let mut forged = next.clone();
    forged.epoch = 1;
    forged.position = "900".into();
    let got = store.replace(Some(&v2), &forged).await;
    assert!(matches!(got, Err(Error::Conflict)), "{got:?}");

    // The same job id asked again answers what its job did.
    let write = HeadWrite {
        table: table.clone(),
        found: Some(v2.0.parse().unwrap()),
        version: v2.0.parse::<u64>().unwrap() + 1,
        epoch: 3,
        head: read.advance(3, "400", &Numbers).unwrap().encode().unwrap(),
    };
    let id = format!("dexaflow_live_head_{}", std::process::id());
    let w = live.warehouse();
    assert_eq!(
        w.replace_stream_head(&id, &write).await.unwrap(),
        PublishOutcome::Applied
    );
    assert_eq!(
        w.replace_stream_head(&id, &write).await.unwrap(),
        PublishOutcome::Applied
    );
    // A new job with the write already stored changes nothing.
    assert_eq!(
        w.replace_stream_head(&format!("{id}_again"), &write)
            .await
            .unwrap(),
        PublishOutcome::AlreadyApplied
    );
    let (head, version) = store.read().await.unwrap().unwrap();
    assert_eq!((head.position.as_str(), head.epoch), ("400", 3));
    assert_eq!(version.0, write.version.to_string());

    // Every write is a query job; the store reports what the last billed.
    assert!(
        store
            .write_attributes()
            .iter()
            .any(|(n, v)| *n == "dexaflow.sink.bytes_billed" && *v > 0),
        "{:?}",
        store.write_attributes()
    );
    store.remove().await.unwrap();
    assert_eq!(store.read().await.unwrap(), None);
}

/// The merge SQL on the service: a batch upsert with its replay and its
/// refusal of a key twice, then log changes with updates, deletes, kept
/// values and pruning by a partition column in the key.
#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "one live scenario whose steps build on each other"
)]
async fn merges_by_key_against_bigquery() {
    use dexaflow_engine_core::{Capture, Op, TableHead, changelog_schema};
    use dexaflow_sink_bigquery::PartitionBy;

    let Some(live) = Live::new() else { return };
    let read = |t: &TableId, cols: &str| {
        let sql = format!("SELECT {cols} FROM {} ORDER BY id", t.sql());
        let w = live.warehouse();
        async move { w.rows(&sql).await.unwrap() }
    };
    let text = |rows: Vec<Vec<Option<String>>>| -> Vec<Vec<String>> {
        rows.into_iter()
            .map(|r| r.into_iter().map(Option::unwrap_or_default).collect())
            .collect()
    };

    // Batch: upsert by id.
    let target = live.table("dexaflow_live_merge");
    live.drop(&target).await;
    let sink = live.sink(&target, 1);
    let named: SchemaRef = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, true),
    ]));
    let batch = |ids: &[i64], name: &str| {
        RecordBatch::try_new(
            Arc::clone(&named),
            vec![
                Arc::new(Int64Array::from(ids.to_vec())),
                Arc::new(StringArray::from(vec![name; ids.len()])),
            ],
        )
        .unwrap()
    };
    let merge = |g: &Generation, expected| CommitPlan {
        stream: stream(),
        generation: g.clone(),
        mode: LoadMode::Merge,
        expected,
        cursor_to: None,
        cursor_column: None,
        capture: Capture::Cursor,
        unique_key: vec!["id".into()],
    };
    let g1 = generation("m1");
    let m1 = stage(&sink, &g1, batch(&[0, 1, 2, 3], "a")).await;
    run_commit_task(
        &sink,
        merge(&g1, Expected::Replaces(None)),
        &[m1],
        &AssumeLive,
        &NoObserver,
    )
    .await
    .unwrap();
    let g2 = generation("m2");
    let m2 = stage(&sink, &g2, batch(&[1, 2, 3, 4], "b")).await;
    let c1 = CommitId::of(&stream(), &g1);
    run_commit_task(
        &sink,
        merge(&g2, Expected::Replaces(Some(c1.clone()))),
        std::slice::from_ref(&m2),
        &AssumeLive,
        &NoObserver,
    )
    .await
    .unwrap();
    let want = |rows: &[(i64, &str)]| -> Vec<Vec<String>> {
        rows.iter()
            .map(|(i, n)| vec![i.to_string(), (*n).to_owned()])
            .collect()
    };
    assert_eq!(
        text(read(&target, "id, name").await),
        want(&[(0, "a"), (1, "b"), (2, "b"), (3, "b"), (4, "b")])
    );
    // A later try of the same commit merges nothing again.
    let again = run_commit_task(
        &live.sink(&target, 2),
        merge(&g2, Expected::Replaces(Some(c1))),
        &[m2],
        &AssumeLive,
        &NoObserver,
    )
    .await
    .unwrap();
    assert_eq!(again.outcome, CommitOutcome::AlreadyApplied);
    // A run holding a key twice is a contract error; nothing changes.
    let g3 = generation("m3");
    let m3 = stage(&sink, &g3, batch(&[7, 7], "c")).await;
    let err = run_commit_task(
        &sink,
        merge(&g3, Expected::Replaces(Some(CommitId::of(&stream(), &g2)))),
        &[m3],
        &AssumeLive,
        &NoObserver,
    )
    .await;
    assert!(
        matches!(&err, Err(Error::Invalid(m)) if m.contains("dexaflow-merge-duplicate-key")),
        "{err:?}"
    );
    assert_eq!(text(read(&target, "COUNT(*) AS id").await), [["5"]]);
    live.drop(&target).await;

    // Log changes, partitioned by day on `at`, keyed by (id, at): every
    // change carries the partition value, so the merge prunes.
    let changes = live.table("dexaflow_live_merge_changes");
    live.drop(&changes).await;
    let sink = live
        .sink(&changes, 1)
        .with_layout(
            Some(PartitionBy {
                field: "at".into(),
                granularity: dexaflow_sink_bigquery::Granularity::Day,
                immutable: false,
            }),
            vec![],
        )
        .unwrap();
    let source: SchemaRef = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, true),
        Field::new(
            "at",
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            false,
        ),
    ]));
    let schema = Arc::new(changelog_schema(&source, &["id", "at"]).unwrap());
    let at = 1_798_675_200_000_000_i64;
    // (id, op, name, unchanged)
    let rows = |first_seq: i64, rows: &[(i64, Op, Option<&str>, Option<&str>)]| {
        let n = rows.len();
        RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.0))),
                Arc::new(StringArray::from_iter(rows.iter().map(|r| r.2))),
                Arc::new(TimestampMicrosecondArray::from(vec![at; n]).with_timezone("UTC")),
                Arc::new(StringArray::from_iter_values(
                    rows.iter().map(|r| r.1.as_str()),
                )),
                Arc::new(Int64Array::from_iter_values(
                    first_seq..first_seq + i64::try_from(n).unwrap(),
                )),
                Arc::new(StringArray::from(vec!["p"; n])),
                Arc::new(StringArray::from(vec![Some("7"); n])),
                Arc::new(TimestampMicrosecondArray::from(vec![Some(at); n]).with_timezone("UTC")),
                Arc::new(StringArray::from_iter(rows.iter().map(|r| r.3))),
            ],
        )
        .unwrap()
    };
    let start = TableHead::first("10");
    let h1 = start.advance("20", 3, &Numbers).unwrap();
    let capture = |g: &Generation, from: Option<&TableHead>, to: &TableHead| CommitPlan {
        stream: stream(),
        generation: g.clone(),
        mode: LoadMode::Merge,
        expected: Expected::Cursor(from.map(|h| h.encode().unwrap())),
        cursor_to: Some(to.encode().unwrap()),
        cursor_column: None,
        capture: Capture::Log,
        unique_key: vec!["id".into(), "at".into()],
    };
    let g1 = generation("c1");
    let first = rows(
        start.next_seq,
        &[
            (1, Op::Insert, Some("a"), None),
            (2, Op::Insert, Some("b"), None),
            (3, Op::Insert, Some("c"), None),
        ],
    );
    let m = stage(&sink, &g1, first).await;
    run_commit_task(
        &sink,
        capture(&g1, None, &h1),
        &[m],
        &AssumeLive,
        &NoObserver,
    )
    .await
    .unwrap();
    let second = [
        (1, Op::Update, None, Some(r#"["name"]"#)),
        (2, Op::Update, Some("z"), None),
        (2, Op::Update, Some("zz"), None),
        (3, Op::Delete, None, None),
        (4, Op::Insert, Some("d"), None),
        (4, Op::Update, None, Some(r#"["name"]"#)),
    ];
    let h2 = h1.advance("30", 6, &Numbers).unwrap();
    let g2 = generation("c2");
    let m = stage(&sink, &g2, rows(h1.next_seq, &second)).await;
    run_commit_task(
        &sink,
        capture(&g2, Some(&h1), &h2),
        &[m],
        &AssumeLive,
        &NoObserver,
    )
    .await
    .unwrap();
    let s = |k: i64| (h1.next_seq + k).to_string();
    assert_eq!(
        text(read(&changes, "id, name, _seq").await),
        [
            vec!["1".to_owned(), "a".to_owned(), s(0)],
            vec!["2".to_owned(), "zz".to_owned(), s(2)],
            vec!["4".to_owned(), "d".to_owned(), s(5)],
        ]
    );
    let columns: Vec<String> = live
        .warehouse()
        .column_types(&changes)
        .await
        .unwrap()
        .into_iter()
        .map(|(n, _)| n)
        .collect();
    assert_eq!(columns, ["id", "name", "at", "_seq", "_commit_ts"]);
    let attributes = sink.commit_attributes();
    assert!(
        !attributes
            .iter()
            .any(|(n, _)| *n == dexaflow_sink_bigquery::MERGED_UNPRUNED),
        "{attributes:?}"
    );
    // A kept value for a key the target does not hold is refused.
    let h3 = h2.advance("40", 1, &Numbers).unwrap();
    let g3 = generation("c3");
    let m = stage(
        &sink,
        &g3,
        rows(h2.next_seq, &[(9, Op::Update, None, Some(r#"["name"]"#))]),
    )
    .await;
    let err = run_commit_task(
        &sink,
        capture(&g3, Some(&h2), &h3),
        &[m],
        &AssumeLive,
        &NoObserver,
    )
    .await;
    assert!(
        matches!(&err, Err(Error::Invalid(m)) if m.contains("dexaflow-merge-unchanged-value-unknown")),
        "{err:?}"
    );
    // A delete then an insert of one key ends with the row, an insert then
    // a delete without it, whether the target holds the key at a lower
    // `_seq` (1, 2) or not (5, 6).
    let pairs = [
        (1, Op::Delete, None, None),
        (1, Op::Insert, Some("n"), None),
        (2, Op::Insert, Some("n"), None),
        (2, Op::Delete, None, None),
        (5, Op::Delete, None, None),
        (5, Op::Insert, Some("n"), None),
        (6, Op::Insert, Some("n"), None),
        (6, Op::Delete, None, None),
    ];
    let h4 = h2.advance("50", 8, &Numbers).unwrap();
    let g4 = generation("c4");
    let m = stage(&sink, &g4, rows(h2.next_seq, &pairs)).await;
    run_commit_task(
        &sink,
        capture(&g4, Some(&h2), &h4),
        &[m],
        &AssumeLive,
        &NoObserver,
    )
    .await
    .unwrap();
    let t = |k: i64| (h2.next_seq + k).to_string();
    assert_eq!(
        text(read(&changes, "id, name, _seq").await),
        [
            vec!["1".to_owned(), "n".to_owned(), t(1)],
            vec!["4".to_owned(), "d".to_owned(), s(5)],
            vec!["5".to_owned(), "n".to_owned(), t(5)],
        ]
    );
    live.drop(&changes).await;
}
