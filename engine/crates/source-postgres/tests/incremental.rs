//! An incremental stream from a real Postgres server into the Parquet sink,
//! through the plan, data and commit task drivers (ADR 0127, ADR 0128 item
//! 3): the second run loads only the rows past the first bound, a run with
//! nothing new publishes nothing, and the sink's cursor is the truth.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::sync::Arc;
use std::time::Duration;

use arrow_array::RecordBatch;
use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use common::{Db, full};
use dexaflow_engine_commit::{
    AssumeLive, DataTask, FileCursorCopy, PlanTask, PlannedGeneration, run_commit_task_with_copy,
    run_data_task, run_plan_task,
};
use dexaflow_engine_core::{
    Attempt, CommitOutcome, Error as CoreError, Generation, LoadMode, NoObserver, Sink, StreamRef,
};
use dexaflow_sink_parquet::{ParquetSink, WriterOptions};
use dexaflow_source_postgres::contract::{ConnectionLimits, CursorValue, Mode};
use dexaflow_source_postgres::{Plan, PostgresSource, Source};
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

fn stream() -> StreamRef {
    StreamRef::new("t", "d", "events").unwrap()
}

/// One run of the stream: plan, one data task, commit.
async fn run(
    db: &Db,
    source: &PostgresSource,
    sink: &ParquetSink,
    copy: &FileCursorCopy,
    run_id: &str,
) -> PlannedGeneration<Plan> {
    let generation = Generation {
        run_id: run_id.into(),
        plan_try: 1,
        plan_epoch: 1,
    };
    let table = db.table("events");
    let planned = run_plan_task(
        sink,
        copy,
        &PlanTask {
            stream: stream(),
            generation: generation.clone(),
            mode: LoadMode::Append,
            cursor_column: Some("id".into()),
            unique_key: Vec::new(),
        },
        |from| async move {
            let mut req = full(table);
            req.mode = Mode::Incremental {
                cursor: "id".into(),
                safety_lag: Duration::from_secs(5),
                previous_bound: from
                    .as_ref()
                    .map(CursorValue::from_cursor)
                    .transpose()
                    .map_err(CoreError::store)?,
            };
            source.plan(&req).await.map_err(CoreError::store)
        },
    )
    .await
    .unwrap();
    if !planned.publish {
        return planned;
    }
    let session = source.open(&planned.plan).await.unwrap();
    let mut batches: Vec<RecordBatch> = Vec::new();
    for split in &planned.plan.splits {
        let mut r = session.read(split).await.unwrap();
        while let Some(b) = r.next_batch().await.unwrap() {
            batches.push(b);
        }
    }
    session.close().await.unwrap();
    let schema = batches[0].schema();
    let marker = run_data_task(
        sink,
        &DataTask {
            stream: stream(),
            generation,
            attempt: Attempt::new("events.data", 1, 1).unwrap(),
            schema,
        },
        futures_util::stream::iter(batches.into_iter().map(Ok)),
        futures_util::future::pending(),
        &NoObserver,
    )
    .await
    .unwrap();
    let report = run_commit_task_with_copy(
        sink,
        planned.commit_plan(),
        &[marker],
        &AssumeLive,
        copy,
        &NoObserver,
    )
    .await
    .unwrap();
    assert_eq!(report.outcome, CommitOutcome::Applied);
    planned
}

async fn visible_ids(store: &Arc<dyn ObjectStore>, sink: &ParquetSink) -> Vec<i64> {
    let mut ids = Vec::new();
    for f in sink.visible_files().await.unwrap() {
        let bytes = store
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
            ids.extend(b.unwrap().column(0).as_primitive::<Int64Type>().values());
        }
    }
    ids.sort_unstable();
    ids
}

#[tokio::test(flavor = "multi_thread")]
async fn an_incremental_stream_loads_each_row_once_across_runs() {
    let Some(db) = Db::new().await else { return };
    db.exec(
        "CREATE TABLE events (id bigserial PRIMARY KEY, v text NOT NULL);
         INSERT INTO events (v) SELECT 'a' || g FROM generate_series(1, 100) g;",
    )
    .await;
    let source = db.source(ConnectionLimits {
        max_connections: 2,
        ..ConnectionLimits::default()
    });
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let sink = ParquetSink::new(
        Arc::clone(&store),
        Path::from("lake/events"),
        "mem://lake/events",
        WriterOptions::default(),
    );
    let dir = tempfile::tempdir().unwrap();
    let copy = FileCursorCopy::new(dir.path());

    let first = run(&db, &source, &sink, &copy, "r1").await;
    assert_eq!(first.from, None);
    assert_eq!(
        visible_ids(&store, &sink).await,
        (1..=100).collect::<Vec<_>>()
    );

    db.exec("INSERT INTO events (v) SELECT 'b' || g FROM generate_series(1, 50) g")
        .await;
    let second = run(&db, &source, &sink, &copy, "r2").await;
    assert_eq!(second.from, Some(CursorValue::Integer(100).to_cursor()));
    assert_eq!(
        second.cursor_to,
        Some(CursorValue::Integer(150).to_cursor())
    );
    assert_eq!(
        visible_ids(&store, &sink).await,
        (1..=150).collect::<Vec<_>>()
    );

    // Nothing new: no publish, the cursor stays.
    let idle = run(&db, &source, &sink, &copy, "r3").await;
    assert!(!idle.publish);
    assert_eq!(
        sink.read_cursor().await.unwrap().unwrap().cursor,
        Some(CursorValue::Integer(150).to_cursor())
    );
    assert_eq!(visible_ids(&store, &sink).await.len(), 150);
    db.drop().await;
}
