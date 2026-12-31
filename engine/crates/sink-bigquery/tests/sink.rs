//! The BigQuery sink through the task drivers, against the file warehouse
//! of `common`: incremental appends, a full refresh, conflicts, a commit
//! found applied, the row count check, transient failures inside one
//! attempt and across attempts, and the cleanup.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "tests"
)]
#![allow(
    clippy::similar_names,
    clippy::many_single_char_names,
    reason = "short names for tables and generations"
)]

mod common;

use std::path::Path as FsPath;
use std::sync::Arc;

use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use common::FileWarehouse;
use dexaflow_engine_commit::{AssumeLive, DataTask, NoCopy, run_commit_task, run_data_task};
use dexaflow_engine_core::{
    Attempt, CommitId, CommitOutcome, CommitPlan, CommitStatus, Cursor, Error, Expected,
    Generation, LoadMode, NoObserver, Sink, SinkClass, StreamRef,
};
use dexaflow_sink_bigquery::{
    BigQuerySink, Granularity, MAX_CLUSTER_COLUMNS, PartitionBy, TableId,
};
use dexaflow_sink_parquet::{ParquetStaging, WriterOptions};
use object_store::local::LocalFileSystem;
use object_store::path::Path;

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]))
}

fn stream() -> StreamRef {
    StreamRef::new("t", "d", "orders").unwrap()
}

fn generation(run: &str) -> Generation {
    Generation {
        run_id: run.into(),
        plan_try: 1,
        plan_epoch: 1,
    }
}

fn target() -> TableId {
    TableId::new("proj", "lake", "orders").unwrap()
}

struct Fixture {
    _dir: tempfile::TempDir,
    root: std::path::PathBuf,
    warehouse: FileWarehouse,
}

impl Fixture {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_path_buf();
        std::fs::create_dir_all(root.join("bucket")).unwrap();
        Self {
            warehouse: FileWarehouse::new(&root.join("bq")),
            root,
            _dir: dir,
        }
    }

    /// The sink of one commit task attempt.
    fn sink(&self, try_number: u32) -> BigQuerySink<FileWarehouse> {
        sink_at(&self.root, try_number)
    }
}

fn sink_at(root: &FsPath, try_number: u32) -> BigQuerySink<FileWarehouse> {
    let bucket = root.join("bucket");
    let store = Arc::new(LocalFileSystem::new_with_prefix(&bucket).unwrap());
    let location = bucket.join("staging/orders");
    let staging = ParquetStaging::new(
        store,
        Path::from("staging/orders"),
        location.to_str().unwrap(),
        WriterOptions::default(),
    );
    BigQuerySink::new(FileWarehouse::new(&root.join("bq")), staging, target())
        .unwrap()
        .with_commit_attempt(try_number, 1)
}

async fn stage(sink: &BigQuerySink<FileWarehouse>, g: &Generation, ids: &[i64]) -> String {
    let batch =
        RecordBatch::try_new(schema(), vec![Arc::new(Int64Array::from(ids.to_vec()))]).unwrap();
    run_data_task(
        sink,
        &DataTask {
            stream: stream(),
            generation: g.clone(),
            attempt: Attempt::new("orders.data", 1, 1).unwrap(),
            schema: schema(),
        },
        futures::stream::iter([Ok(batch)]),
        futures::future::pending(),
        &NoObserver,
    )
    .await
    .unwrap()
}

fn plan(g: &Generation, mode: LoadMode, expected: Expected, to: Option<&str>) -> CommitPlan {
    CommitPlan {
        stream: stream(),
        generation: g.clone(),
        mode,
        expected,
        cursor_to: to.map(|c| Cursor(c.into())),
        cursor_column: to.map(|_| "at".to_owned()),
        capture: dexaflow_engine_core::Capture::Cursor,
        unique_key: Vec::new(),
    }
}

fn cursor(c: &str) -> Expected {
    Expected::Cursor(Some(Cursor(c.into())))
}

#[tokio::test]
async fn incremental_appends_publish_each_window_once_with_its_cursor() {
    let f = Fixture::new();
    let sink = f.sink(1);
    assert_eq!(sink.class(LoadMode::Append), SinkClass::Transactional);
    assert_eq!(sink.read_cursor().await.unwrap(), None);

    let g1 = generation("r1");
    let m = stage(&sink, &g1, &[1, 2, 3]).await;
    let r = run_commit_task(
        &sink,
        plan(&g1, LoadMode::Append, Expected::Cursor(None), Some("3")),
        &[m],
        &AssumeLive,
        &NoObserver,
    )
    .await
    .unwrap();
    assert_eq!(r.outcome, CommitOutcome::Applied);
    assert_eq!(r.cleaned, 2, "one part file and the marker");

    let g2 = generation("r2");
    let m = stage(&sink, &g2, &[4, 5]).await;
    run_commit_task(
        &sink,
        plan(&g2, LoadMode::Append, cursor("3"), Some("5")),
        &[m],
        &AssumeLive,
        &NoObserver,
    )
    .await
    .unwrap();
    assert_eq!(f.warehouse.ids(&target()), [1, 2, 3, 4, 5]);
    let head = sink.read_cursor().await.unwrap().unwrap();
    assert_eq!(head.cursor, Some(Cursor("5".into())));
    assert_eq!(head.commit_id, CommitId::of(&stream(), &g2));
    assert_eq!(
        f.warehouse.cursors(sink.tables()),
        [Some("3".into()), Some("5".into())]
    );
    // The stages are dropped and the staging is empty.
    let stage1 = sink.tables().stage(&CommitId::of(&stream(), &g1)).unwrap();
    assert!(!f.warehouse.has_table(&stage1));
    assert_eq!(walk(&f.root.join("bucket/staging")), Vec::<String>::new());
}

#[tokio::test]
async fn a_commit_on_a_moved_cursor_is_a_conflict_and_loads_nothing() {
    let f = Fixture::new();
    let sink = f.sink(1);
    let g1 = generation("r1");
    let m = stage(&sink, &g1, &[1]).await;
    run_commit_task(
        &sink,
        plan(&g1, LoadMode::Append, Expected::Cursor(None), Some("1")),
        &[m],
        &AssumeLive,
        &NoObserver,
    )
    .await
    .unwrap();
    let g2 = generation("r2");
    let m = stage(&sink, &g2, &[2]).await;
    let err = run_commit_task(
        &sink,
        plan(&g2, LoadMode::Append, Expected::Cursor(None), Some("2")),
        &[m],
        &AssumeLive,
        &NoObserver,
    )
    .await;
    assert!(matches!(err, Err(Error::Conflict)), "{err:?}");
    assert_eq!(f.warehouse.ids(&target()), [1]);
    assert!(
        f.warehouse
            .read()
            .jobs
            .keys()
            .all(|j| !j.contains(&CommitId::of(&stream(), &g2).to_string())),
        "a commit that cannot apply starts no job"
    );
}

/// Two generations planned from the same cursor, committed at once: one
/// publishes, the other is a conflict.
#[tokio::test]
async fn two_commits_racing_on_one_cursor_publish_one_window() {
    let f = Fixture::new();
    let sink = f.sink(1);
    let (ga, gb) = (generation("ra"), generation("rb"));
    let ma = stage(&sink, &ga, &[1]).await;
    let mb = stage(&sink, &gb, &[1]).await;
    let builda = dexaflow_engine_core::Manifest::build(
        plan(&ga, LoadMode::Append, Expected::Cursor(None), Some("1")),
        vec![sink.read_marker(&ma).await.unwrap()],
    )
    .unwrap();
    let buildb = dexaflow_engine_core::Manifest::build(
        plan(&gb, LoadMode::Append, Expected::Cursor(None), Some("1")),
        vec![sink.read_marker(&mb).await.unwrap()],
    )
    .unwrap();
    let (a, b) = tokio::join!(sink.commit(&builda), sink.commit(&buildb));
    let outcomes = [a, b];
    assert_eq!(
        outcomes
            .iter()
            .filter(|o| matches!(o, Ok(CommitOutcome::Applied)))
            .count(),
        1,
        "{outcomes:?}"
    );
    assert_eq!(
        outcomes
            .iter()
            .filter(|o| matches!(o, Err(Error::Conflict)))
            .count(),
        1,
        "{outcomes:?}"
    );
    assert_eq!(f.warehouse.ids(&target()), [1]);
}

#[tokio::test]
async fn a_full_refresh_replaces_in_one_publish() {
    let f = Fixture::new();
    let sink = f.sink(1);
    let g1 = generation("r1");
    let m = stage(&sink, &g1, &[1, 2]).await;
    run_commit_task(
        &sink,
        plan(&g1, LoadMode::Replace, Expected::Replaces(None), None),
        &[m],
        &AssumeLive,
        &NoObserver,
    )
    .await
    .unwrap();
    let g2 = generation("r2");
    let m = stage(&sink, &g2, &[7]).await;
    run_commit_task(
        &sink,
        plan(
            &g2,
            LoadMode::Replace,
            Expected::Replaces(Some(CommitId::of(&stream(), &g1))),
            None,
        ),
        &[m],
        &AssumeLive,
        &NoObserver,
    )
    .await
    .unwrap();
    assert_eq!(f.warehouse.ids(&target()), [7]);
    assert_eq!(sink.read_cursor().await.unwrap().unwrap().cursor, None);
}

#[tokio::test]
async fn a_rerun_of_an_applied_commit_changes_nothing() {
    let f = Fixture::new();
    let sink = f.sink(1);
    let g = generation("r1");
    let m = stage(&sink, &g, &[1, 2]).await;
    let p = plan(&g, LoadMode::Append, Expected::Cursor(None), Some("2"));
    let manifest =
        dexaflow_engine_core::Manifest::build(p.clone(), vec![sink.read_marker(&m).await.unwrap()])
            .unwrap();
    assert_eq!(
        sink.commit(&manifest).await.unwrap(),
        CommitOutcome::Applied
    );
    // The same call again, and a later attempt of the commit task.
    assert_eq!(
        sink.commit(&manifest).await.unwrap(),
        CommitOutcome::AlreadyApplied
    );
    let later = f.sink(2);
    let r = run_commit_task(&later, p, &[m], &AssumeLive, &NoObserver)
        .await
        .unwrap();
    assert_eq!(r.outcome, CommitOutcome::AlreadyApplied);
    assert_eq!(f.warehouse.ids(&target()), [1, 2]);
    assert_eq!(
        sink.status(&CommitId::of(&stream(), &g)).await.unwrap(),
        CommitStatus::Applied
    );
}

#[tokio::test]
async fn a_transaction_that_lost_to_a_concurrent_one_runs_again_under_a_new_job_id() {
    let f = Fixture::new();
    f.warehouse.with(|db| db.concurrent_aborts = 2);
    let sink = f.sink(1);
    let g = generation("r1");
    let m = stage(&sink, &g, &[1]).await;
    run_commit_task(
        &sink,
        plan(&g, LoadMode::Append, Expected::Cursor(None), Some("1")),
        &[m],
        &AssumeLive,
        &NoObserver,
    )
    .await
    .unwrap();
    let jobs: Vec<String> = f
        .warehouse
        .read()
        .jobs
        .keys()
        .filter(|j| j.starts_with("dexaflow_publish_"))
        .cloned()
        .collect();
    assert_eq!(jobs.len(), 3, "{jobs:?}");
    assert_eq!(f.warehouse.ids(&target()), [1]);
}

#[tokio::test]
async fn too_many_lost_transactions_fail_the_attempt_for_a_retry() {
    let f = Fixture::new();
    f.warehouse
        .with(|db| db.concurrent_aborts = dexaflow_sink_bigquery::MAX_PUBLISH_RUNS + 1);
    let sink = f.sink(1);
    let g = generation("r1");
    let m = stage(&sink, &g, &[1]).await;
    let p = plan(&g, LoadMode::Append, Expected::Cursor(None), Some("1"));
    let err = run_commit_task(
        &sink,
        p.clone(),
        std::slice::from_ref(&m),
        &AssumeLive,
        &NoObserver,
    )
    .await
    .err()
    .unwrap();
    assert!(err.is_retryable(), "{err}");
    // The next try starts new jobs and publishes.
    let r = run_commit_task(&f.sink(2), p, &[m], &AssumeLive, &NoObserver)
        .await
        .unwrap();
    assert_eq!(r.outcome, CommitOutcome::Applied);
    assert_eq!(f.warehouse.ids(&target()), [1]);
}

/// A failed job's id cannot be reused: a transient load failure is followed
/// by a load under a new id in the same attempt; past the limit, the attempt
/// fails and the next try loads under ids of its own.
#[tokio::test]
async fn failed_loads_run_again_under_new_job_ids() {
    let f = Fixture::new();
    f.warehouse.with(|db| db.load_failures = 1);
    let g = generation("r1");
    let m = stage(&f.sink(1), &g, &[1, 2]).await;
    let p = plan(&g, LoadMode::Append, Expected::Cursor(None), Some("2"));
    run_commit_task(
        &f.sink(1),
        p,
        std::slice::from_ref(&m),
        &AssumeLive,
        &NoObserver,
    )
    .await
    .unwrap();
    assert_eq!(f.warehouse.ids(&target()), [1, 2]);

    let f = Fixture::new();
    f.warehouse
        .with(|db| db.load_failures = dexaflow_sink_bigquery::MAX_PUBLISH_RUNS);
    let m = stage(&f.sink(1), &g, &[1, 2]).await;
    let p = plan(&g, LoadMode::Append, Expected::Cursor(None), Some("2"));
    let err = run_commit_task(
        &f.sink(1),
        p.clone(),
        std::slice::from_ref(&m),
        &AssumeLive,
        &NoObserver,
    )
    .await
    .err()
    .unwrap();
    assert!(err.is_retryable(), "{err}");
    run_commit_task(&f.sink(2), p, &[m], &AssumeLive, &NoObserver)
        .await
        .unwrap();
    assert_eq!(f.warehouse.ids(&target()), [1, 2]);
}

/// A publish whose reply was lost is asked for again by its job id, so the
/// finished transaction answers and no second one starts.
#[tokio::test]
async fn a_publish_whose_reply_was_lost_is_asked_again_not_rerun() {
    let f = Fixture::new();
    f.warehouse.with(|db| db.lost_publish_replies = 1);
    let sink = f.sink(1);
    let g = generation("r1");
    let m = stage(&sink, &g, &[1]).await;
    let r = run_commit_task(
        &sink,
        plan(&g, LoadMode::Append, Expected::Cursor(None), Some("1")),
        &[m],
        &AssumeLive,
        &NoObserver,
    )
    .await
    .unwrap();
    assert_eq!(r.outcome, CommitOutcome::Applied);
    let publishes = f
        .warehouse
        .read()
        .jobs
        .keys()
        .filter(|j| j.starts_with("dexaflow_publish_"))
        .count();
    assert_eq!(publishes, 1);
}

#[tokio::test]
async fn a_load_that_reads_other_rows_than_the_markers_list_is_refused() {
    let f = Fixture::new();
    let sink = f.sink(1);
    let g = generation("r1");
    let m = stage(&sink, &g, &[1, 2]).await;
    let mut manifest = dexaflow_engine_core::Manifest::build(
        plan(&g, LoadMode::Append, Expected::Cursor(None), Some("2")),
        vec![sink.read_marker(&m).await.unwrap()],
    )
    .unwrap();
    manifest.rows = 3;
    let err = sink.commit(&manifest).await;
    assert!(matches!(err, Err(Error::Invalid(_))), "{err:?}");
    assert_eq!(f.warehouse.ids(&target()), Vec::<i64>::new());
}

#[tokio::test]
async fn an_empty_window_moves_the_cursor_of_an_existing_table_only() {
    let f = Fixture::new();
    let sink = f.sink(1);
    // The first publish needs rows to give the target its schema.
    let g0 = generation("r0");
    let empty = dexaflow_engine_core::Manifest::build(
        plan(&g0, LoadMode::Append, Expected::Cursor(None), Some("0")),
        vec![],
    )
    .unwrap();
    assert!(matches!(sink.commit(&empty).await, Err(Error::Invalid(_))));
    let g1 = generation("r1");
    let m = stage(&sink, &g1, &[1]).await;
    run_commit_task(
        &sink,
        plan(&g1, LoadMode::Append, Expected::Cursor(None), Some("1")),
        &[m],
        &AssumeLive,
        &NoObserver,
    )
    .await
    .unwrap();
    let g2 = generation("r2");
    let r = run_commit_task(
        &sink,
        plan(&g2, LoadMode::Append, cursor("1"), Some("2")),
        &[],
        &AssumeLive,
        &NoObserver,
    )
    .await
    .unwrap();
    assert_eq!(r.outcome, CommitOutcome::Applied);
    assert_eq!(f.warehouse.ids(&target()), [1]);
    assert_eq!(
        sink.read_cursor().await.unwrap().unwrap().cursor,
        Some(Cursor("2".into()))
    );
}

#[tokio::test]
async fn cleanup_before_the_publish_deletes_nothing() {
    let f = Fixture::new();
    let sink = f.sink(1);
    let g = generation("r1");
    stage(&sink, &g, &[1]).await;
    let err = sink.cleanup(&g, &CommitId::of(&stream(), &g)).await;
    assert!(matches!(err, Err(Error::Invalid(_))), "{err:?}");
    assert_eq!(walk(&f.root.join("bucket/staging")).len(), 2);
    let _ = NoCopy;
}

fn walk(dir: &FsPath) -> Vec<String> {
    let mut out = Vec::new();
    let Ok(entries) = std::fs::read_dir(dir) else {
        return out;
    };
    for e in entries {
        let p = e.unwrap().path();
        if p.is_dir() {
            out.extend(walk(&p));
        } else {
            out.push(p.display().to_string());
        }
    }
    out
}

/// A manifest whose format is unknown, or whose commit id is not the one
/// of its generation, is refused before anything reaches the warehouse.
#[tokio::test]
async fn a_manifest_that_does_not_match_its_generation_is_refused() {
    let f = Fixture::new();
    let sink = f.sink(1);
    let g = generation("r1");
    let m = stage(&sink, &g, &[1, 2]).await;
    let marker = sink.read_marker(&m).await.unwrap();
    let good = dexaflow_engine_core::Manifest::build(
        plan(&g, LoadMode::Append, Expected::Cursor(None), Some("2")),
        vec![marker],
    )
    .unwrap();

    let mut wrong_format = good.clone();
    wrong_format.format += 1;
    let err = sink.commit(&wrong_format).await.unwrap_err();
    assert!(matches!(err, Error::Invalid(_)), "{err:?}");

    let mut wrong_id = good.clone();
    wrong_id.commit_id = CommitId::of(&stream(), &generation("other"));
    let err = sink.commit(&wrong_id).await.unwrap_err();
    assert!(matches!(err, Error::Invalid(_)), "{err:?}");
    assert_eq!(sink.read_cursor().await.unwrap(), None);

    assert_eq!(sink.commit(&good).await.unwrap(), CommitOutcome::Applied);
    assert_eq!(f.warehouse.ids(&target()), vec![1, 2]);
}

/// Abort discards the staged files of one attempt.
#[tokio::test]
async fn abort_discards_the_attempt_staging() {
    let f = Fixture::new();
    let sink = f.sink(1);
    let g = generation("r1");
    let m = stage(&sink, &g, &[1]).await;
    let files = sink.read_marker(&m).await.unwrap().files;
    let staged = f.root.join("bucket/staging/orders").join(&files[0].path);
    assert!(staged.exists());
    sink.abort(&g, &Attempt::new("orders.data", 1, 1).unwrap())
        .await
        .unwrap();
    assert!(!staged.exists());
}

fn timed_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new(
            "at",
            DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, Some("UTC".into())),
            false,
        ),
        Field::new("day", DataType::Date32, false),
    ]))
}

async fn stage_timed(sink: &BigQuerySink<FileWarehouse>, g: &Generation, ids: &[i64]) -> String {
    use arrow_array::{Date32Array, TimestampMicrosecondArray};
    let n = ids.len();
    let batch = RecordBatch::try_new(
        timed_schema(),
        vec![
            Arc::new(Int64Array::from(ids.to_vec())),
            Arc::new(TimestampMicrosecondArray::from(vec![0_i64; n]).with_timezone("UTC")),
            Arc::new(Date32Array::from(vec![0_i32; n])),
        ],
    )
    .unwrap();
    run_data_task(
        sink,
        &DataTask {
            stream: stream(),
            generation: g.clone(),
            attempt: Attempt::new("orders.data", 1, 1).unwrap(),
            schema: timed_schema(),
        },
        futures::stream::iter([Ok(batch)]),
        futures::future::pending(),
        &NoObserver,
    )
    .await
    .unwrap()
}

fn by_hour() -> PartitionBy {
    PartitionBy {
        field: "at".into(),
        granularity: Granularity::Hour,
    }
}

/// The first publish creates the target with the stream's partitioning and
/// clustering; later ones find it so and load on.
#[tokio::test]
async fn a_layout_creates_the_target_partitioned_and_clustered() {
    let f = Fixture::new();
    let sink = f
        .sink(1)
        .with_layout(Some(by_hour()), vec!["id".into(), "day".into()])
        .unwrap();
    let g1 = generation("r1");
    let m = stage_timed(&sink, &g1, &[1, 2]).await;
    run_commit_task(
        &sink,
        plan(&g1, LoadMode::Append, Expected::Cursor(None), Some("2")),
        &[m],
        &AssumeLive,
        &NoObserver,
    )
    .await
    .unwrap();
    let layouts = f.warehouse.read().layouts;
    assert_eq!(
        layouts.get(&target().key()),
        Some(&(
            Some(("at".to_owned(), "HOUR".to_owned())),
            vec!["id".to_owned(), "day".to_owned()]
        ))
    );
    let g2 = generation("r2");
    let m = stage_timed(&sink, &g2, &[3]).await;
    run_commit_task(
        &sink,
        plan(&g2, LoadMode::Append, cursor("2"), Some("3")),
        &[m],
        &AssumeLive,
        &NoObserver,
    )
    .await
    .unwrap();
    assert_eq!(f.warehouse.ids(&target()), vec![1, 2, 3]);
}

/// A target that exists laid out otherwise is refused, and nothing is
/// published; a stream that asks for no layout takes the target as it is.
#[tokio::test]
async fn a_target_laid_out_otherwise_is_refused() {
    let f = Fixture::new();
    let plain = f.sink(1);
    let g1 = generation("r1");
    let m = stage_timed(&plain, &g1, &[1]).await;
    run_commit_task(
        &plain,
        plan(&g1, LoadMode::Append, Expected::Cursor(None), Some("1")),
        &[m],
        &AssumeLive,
        &NoObserver,
    )
    .await
    .unwrap();

    let laid_out = f.sink(1).with_layout(Some(by_hour()), vec![]).unwrap();
    let g2 = generation("r2");
    let m = stage_timed(&laid_out, &g2, &[2]).await;
    let err = run_commit_task(
        &laid_out,
        plan(&g2, LoadMode::Append, cursor("1"), Some("2")),
        &[m],
        &AssumeLive,
        &NoObserver,
    )
    .await;
    assert!(
        matches!(&err, Err(Error::Invalid(m)) if m.contains("laid out")),
        "{err:?}"
    );
    assert_eq!(f.warehouse.ids(&target()), vec![1]);
    assert_eq!(
        plain.read_cursor().await.unwrap().unwrap().cursor,
        Some(Cursor("1".into()))
    );
}

/// A partition or cluster column the stream does not have, or one that is
/// not a date or a timestamp, fails before any load job runs.
#[tokio::test]
async fn a_layout_on_a_column_that_cannot_hold_it_fails_before_loading() {
    let f = Fixture::new();
    let cases: [(Option<PartitionBy>, Vec<String>, &str); 4] = [
        (
            Some(PartitionBy {
                field: "id".into(),
                granularity: Granularity::Day,
            }),
            vec![],
            "date or timestamp",
        ),
        (
            Some(PartitionBy {
                field: "day".into(),
                granularity: Granularity::Hour,
            }),
            vec![],
            "no hour partitions",
        ),
        (
            Some(PartitionBy {
                field: "missing".into(),
                granularity: Granularity::Day,
            }),
            vec![],
            "no column missing",
        ),
        (None, vec!["gone".into()], "cluster_by"),
    ];
    for (i, (partition, cluster, want)) in cases.into_iter().enumerate() {
        let sink = f.sink(1).with_layout(partition, cluster).unwrap();
        let g = generation(&format!("r{i}"));
        let m = stage_timed(&sink, &g, &[1]).await;
        let err = run_commit_task(
            &sink,
            plan(&g, LoadMode::Append, Expected::Cursor(None), Some("1")),
            &[m],
            &AssumeLive,
            &NoObserver,
        )
        .await;
        assert!(
            matches!(&err, Err(Error::Invalid(m)) if m.contains(want)),
            "{want}: {err:?}"
        );
    }
    assert!(f.warehouse.read().jobs.is_empty(), "a load job ran");
}

#[test]
fn a_layout_the_service_would_refuse_is_refused_up_front() {
    let f = Fixture::new();
    let five: Vec<String> = ["a", "b", "c", "d", "e"].map(String::from).to_vec();
    assert!(matches!(
        f.sink(1).with_layout(None, five),
        Err(Error::Invalid(_))
    ));
    let twice = vec!["a".to_owned(), "a".to_owned()];
    assert!(matches!(
        f.sink(1).with_layout(None, twice),
        Err(Error::Invalid(_))
    ));
    let bad = Some(PartitionBy {
        field: "a`b".into(),
        granularity: Granularity::Day,
    });
    assert!(f.sink(1).with_layout(bad, vec![]).is_err());
    assert_eq!(MAX_CLUSTER_COLUMNS, 4);
    // As many as BigQuery takes is fine.
    let four: Vec<String> = ["a", "b", "c", "d"].map(String::from).to_vec();
    assert!(f.sink(1).with_layout(None, four).is_ok());
}

#[test]
fn a_sink_shows_its_target_and_attempt_but_no_credentials() {
    let f = Fixture::new();
    let shown = format!("{:?}", f.sink(3));
    assert!(shown.starts_with("BigQuerySink"), "{shown}");
    assert!(shown.contains("proj.lake.orders"), "{shown}");
    assert!(shown.contains("attempt: (3, 1)"), "{shown}");
}

/// The head row records who published, and a plan of another stream, mode
/// or cursor column on the same table is refused before the source plans.
#[tokio::test]
async fn the_head_row_records_the_stream_and_refuses_another() {
    use dexaflow_engine_commit::{PlanTask, run_plan_task};
    let f = Fixture::new();
    let sink = f.sink(1);
    let g1 = generation("r1");
    let m = stage(&sink, &g1, &[1, 2]).await;
    run_commit_task(
        &sink,
        plan(&g1, LoadMode::Append, Expected::Cursor(None), Some("2")),
        &[m],
        &AssumeLive,
        &NoObserver,
    )
    .await
    .unwrap();
    let task = PlanTask {
        stream: stream(),
        generation: generation("r2"),
        mode: LoadMode::Append,
        cursor_column: Some("at".into()),
        unique_key: Vec::new(),
    };
    let head = sink.read_cursor().await.unwrap().unwrap();
    assert_eq!(head.identity, Some(task.identity()));
    let mut other = task.clone();
    other.cursor_column = Some("n".into());
    let err = run_plan_task(&sink, &NoCopy, &other, |_| async {
        panic!("the source planned from another column's bound");
        #[allow(unreachable_code)]
        Ok(NoRows)
    })
    .await;
    assert!(
        matches!(&err, Err(Error::Invalid(m)) if m.contains("cursor column at")),
        "{err:?}"
    );
}

/// A source plan with nothing to read.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
struct NoRows;

impl dexaflow_engine_core::SourcePlan for NoRows {
    type Split = i64;
    fn view(&self) -> dexaflow_engine_core::ViewKind {
        dexaflow_engine_core::ViewKind::BoundedWindow
    }
    fn splits(&self) -> &[i64] {
        &[]
    }
    fn max_data_tasks(&self) -> usize {
        1
    }
    fn connections(&self) -> usize {
        1
    }
    fn estimate(&self) -> dexaflow_engine_core::Estimate {
        dexaflow_engine_core::Estimate::default()
    }
    fn planning_cost(&self) -> dexaflow_engine_core::SourceCost {
        dexaflow_engine_core::SourceCost::default()
    }
    fn bound(&self) -> Option<Cursor> {
        None
    }
}

#[tokio::test]
async fn the_published_columns_are_the_target_columns() {
    let f = Fixture::new();
    let sink = f.sink(1);
    assert_eq!(sink.published_columns().await.unwrap(), None);
    sink.accepts(&schema()).await.unwrap();
    let g = generation("r1");
    let m = stage(&sink, &g, &[1, 2]).await;
    run_commit_task(
        &sink,
        plan(&g, LoadMode::Append, Expected::Cursor(None), Some("2")),
        &[m],
        &AssumeLive,
        &NoObserver,
    )
    .await
    .unwrap();
    assert_eq!(
        sink.published_columns().await.unwrap(),
        Some(vec!["id".to_owned()])
    );
    sink.accepts(&schema()).await.unwrap();
}

#[tokio::test]
async fn a_schema_the_target_cannot_take_is_refused_at_plan_time() {
    let f = Fixture::new();
    let sink = f.sink(1);
    let g = generation("r1");
    let m = stage(&sink, &g, &[1]).await;
    run_commit_task(
        &sink,
        plan(&g, LoadMode::Append, Expected::Cursor(None), Some("1")),
        &[m],
        &AssumeLive,
        &NoObserver,
    )
    .await
    .unwrap();
    let wider = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, true),
    ]);
    let renamed = Schema::new(vec![Field::new("key", DataType::Int64, false)]);
    for (schema, names) in [(wider, ["name", ""]), (renamed, ["key", "id"])] {
        let err = sink.accepts(&schema).await;
        assert!(
            matches!(&err, Err(Error::SchemaMismatch(m)) if names.iter().all(|n| m.contains(n)) && m.contains("proj.lake.orders")),
            "{err:?}"
        );
    }
}

#[test]
fn a_column_the_staging_cannot_write_is_refused() {
    let f = Fixture::new();
    let sink = f.sink(1);
    sink.check_writable(&schema()).unwrap();
    let nested = Schema::new(vec![Field::new(
        "tags",
        DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))),
        true,
    )]);
    let err = sink.check_writable(&nested);
    assert!(
        matches!(&err, Err(Error::SchemaMismatch(m)) if m.contains("tags")),
        "{err:?}"
    );
}

#[tokio::test]
async fn a_commit_reports_what_its_publish_cost() {
    let f = Fixture::new();
    let sink = f.sink(1);
    assert_eq!(sink.commit_attributes(), Vec::new());
    let g = generation("r1");
    let m = stage(&sink, &g, &[1, 2]).await;
    run_commit_task(
        &sink,
        plan(&g, LoadMode::Append, Expected::Cursor(None), Some("2")),
        &[m],
        &AssumeLive,
        &NoObserver,
    )
    .await
    .unwrap();
    assert_eq!(
        sink.commit_attributes(),
        vec![
            ("dexaflow.sink.bytes_billed", common::BYTES_BILLED),
            ("dexaflow.sink.slot_ms", common::SLOT_MS),
        ]
    );
}

#[tokio::test]
async fn maintenance_reclaims_the_staging_of_abandoned_attempts() {
    let f = Fixture::new();
    let ahead = Arc::new(std::sync::Mutex::new(std::time::Duration::ZERO));
    let by = Arc::clone(&ahead);
    let clock: dexaflow_sink_parquet::Clock =
        Arc::new(move || std::time::SystemTime::now() + *by.lock().unwrap());
    let bucket = f.root.join("bucket");
    let staging = ParquetStaging::new(
        Arc::new(LocalFileSystem::new_with_prefix(&bucket).unwrap()),
        Path::from("staging/orders"),
        bucket.join("staging/orders").to_str().unwrap(),
        WriterOptions::default(),
    )
    .with_clock(clock);
    let sink = BigQuerySink::new(FileWarehouse::new(&f.root.join("bq")), staging, target())
        .unwrap()
        .with_commit_attempt(1, 1);
    // A plan whose run never reached its commit leaves its files staged.
    let abandoned = stage(&sink, &generation("r1"), &[1, 2]).await;
    assert_eq!(
        sink.maintain().await.unwrap(),
        Some(0),
        "nothing is old yet"
    );
    assert_eq!(sink.maintain().await.unwrap(), None, "not due again yet");
    *ahead.lock().unwrap() =
        dexaflow_sink_parquet::DEFAULT_RETENTION + std::time::Duration::from_secs(60);
    assert_eq!(
        sink.maintain().await.unwrap(),
        Some(2),
        "the abandoned part and its marker"
    );
    assert!(sink.read_marker(&abandoned).await.is_err());
}

#[tokio::test]
async fn a_column_of_another_type_is_refused_at_plan_time() {
    let f = Fixture::new();
    let sink = f.sink(1);
    let g = generation("r1");
    let m = stage(&sink, &g, &[1]).await;
    run_commit_task(
        &sink,
        plan(&g, LoadMode::Append, Expected::Cursor(None), Some("1")),
        &[m],
        &AssumeLive,
        &NoObserver,
    )
    .await
    .unwrap();
    // The column kept its name and changed its type in the table.
    f.warehouse.with(|db| {
        db.target_types
            .insert(target().key(), vec!["STRING".to_owned()]);
    });
    let err = sink.accepts(&schema()).await;
    assert!(
        matches!(&err, Err(Error::SchemaMismatch(m)) if m.contains("id") && m.contains("INT64") && m.contains("STRING")),
        "{err:?}"
    );
}

#[tokio::test]
async fn a_datetime_column_for_a_zoneless_timestamp_is_refused_never_retyped() {
    // A table that holds a zoneless timestamp as DATETIME (made by hand, or
    // by an older build that took either) is refused at plan time with the
    // column and both types named: the load would give the column TIMESTAMP.
    let f = Fixture::new();
    let sink = f.sink(1);
    let g = generation("r1");
    let m = stage(&sink, &g, &[1]).await;
    run_commit_task(
        &sink,
        plan(&g, LoadMode::Append, Expected::Cursor(None), Some("1")),
        &[m],
        &AssumeLive,
        &NoObserver,
    )
    .await
    .unwrap();
    f.warehouse.with(|db| {
        db.target_types
            .insert(target().key(), vec!["DATETIME".to_owned()]);
    });
    let zoneless = Schema::new(vec![Field::new(
        "id",
        DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, None),
        false,
    )]);
    let err = sink.accepts(&zoneless).await;
    assert!(
        matches!(&err, Err(Error::SchemaMismatch(m)) if m.contains("id is TIMESTAMP in the stream and DATETIME in the table")),
        "{err:?}"
    );
}

/// A commit attempt that dies after its load leaves the stage of its
/// commit filled; the next attempt, a new sink with job ids of its own,
/// loads the same files into the same stage again. The load replaces the
/// stage (`WRITE_TRUNCATE`, checked in the REST configuration test), so the
/// rows never double, and a late run of the dead attempt's load can only
/// rewrite that stage with the same rows, never the target.
#[tokio::test]
async fn a_second_load_of_one_commit_replaces_its_stage_never_doubles_it() {
    let f = Fixture::new();
    f.warehouse
        .with(|db| db.concurrent_aborts = dexaflow_sink_bigquery::MAX_PUBLISH_RUNS + 1);
    let dead = f.sink(1);
    let g = generation("r1");
    let m = stage(&dead, &g, &[1, 2, 3]).await;
    let p = plan(&g, LoadMode::Append, Expected::Cursor(None), Some("3"));
    // The first attempt loads, then never publishes.
    let err = run_commit_task(
        &dead,
        p.clone(),
        std::slice::from_ref(&m),
        &AssumeLive,
        &NoObserver,
    )
    .await
    .err()
    .unwrap();
    assert!(err.is_retryable(), "{err}");
    let stage_table = dead.tables().stage(&CommitId::of(&stream(), &g)).unwrap();
    assert_eq!(f.warehouse.ids(&stage_table), [1, 2, 3]);

    let r = run_commit_task(&f.sink(2), p, &[m], &AssumeLive, &NoObserver)
        .await
        .unwrap();
    assert_eq!(r.outcome, CommitOutcome::Applied);
    assert_eq!(f.warehouse.ids(&target()), [1, 2, 3]);
    let loads: Vec<String> = f
        .warehouse
        .read()
        .jobs
        .keys()
        .filter(|j| j.starts_with("dexaflow_load_"))
        .cloned()
        .collect();
    assert_eq!(loads.len(), 2, "{loads:?}");
}
