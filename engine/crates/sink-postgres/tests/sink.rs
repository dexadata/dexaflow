//! The Postgres sink against a real server: the protocol of ADR 0127 for
//! replace, append and merge, the type table round trip and the cleanup of
//! stages. Each test needs `DEXAFLOW_ENGINE_TEST_PG` (see `common`).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "tests"
)]

mod common;

use std::sync::Arc;

use arrow_array::{
    ArrayRef, BinaryArray, BooleanArray, Date32Array, Decimal128Array, Float32Array, Float64Array,
    Int16Array, Int32Array, Int64Array, RecordBatch, StringArray, Time64MicrosecondArray,
    TimestampMicrosecondArray, TimestampMillisecondArray, UInt32Array,
};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use common::{Pg, batch, commit, cursor, generation, plan, stage};
use dexaflow_engine_core::{
    CommitOutcome, CommitStatus, Error, Expected, LoadMode, Sink, SinkClass,
};

#[tokio::test]
async fn incremental_appends_publish_each_window_once_with_its_cursor() {
    let Some(pg) = Pg::new().await else { return };
    let sink = pg.sink();
    assert_eq!(sink.class(LoadMode::Append), SinkClass::Transactional);
    assert_eq!(sink.read_cursor().await.unwrap(), None);
    assert_eq!(sink.published_columns().await.unwrap(), None);

    let g1 = generation("r1");
    let a = stage(&sink, &g1, "orders.data.0", vec![batch(&[1, 2], "a")]).await;
    let b = stage(
        &sink,
        &g1,
        "orders.data.1",
        vec![batch(&[3], "a"), batch(&[], "a")],
    )
    .await;
    let markers = [a, b];
    let r = commit(
        &sink,
        plan(&g1, LoadMode::Append, Expected::Cursor(None), Some("3")),
        &markers,
    )
    .await
    .unwrap();
    assert_eq!(r.outcome, CommitOutcome::Applied);
    assert_eq!(pg.orders().await.len(), 3);
    let head = sink.read_cursor().await.unwrap().unwrap();
    assert_eq!(head.cursor.unwrap().0, "3");
    assert_eq!(head.identity.unwrap().mode, LoadMode::Append);
    assert_eq!(
        sink.status(&r.commit_id).await.unwrap(),
        CommitStatus::Applied
    );
    // The commit cleaned up its stages.
    assert!(pg.stages().await.is_empty(), "{:?}", pg.stages().await);

    // A replay of the same commit finds it applied and changes nothing; its
    // markers are gone, and the log answers first.
    let again = commit(
        &sink,
        plan(&g1, LoadMode::Append, Expected::Cursor(None), Some("3")),
        &markers,
    )
    .await;
    assert!(
        matches!(&again, Ok(r) if r.outcome == CommitOutcome::AlreadyApplied),
        "{again:?}"
    );
    assert_eq!(pg.orders().await.len(), 3);

    // Planned from a stale cursor: a conflict, nothing published.
    let g2 = generation("r2");
    let m = stage(&sink, &g2, "orders.data.0", vec![batch(&[4, 5], "b")]).await;
    let err = commit(
        &sink,
        plan(&g2, LoadMode::Append, Expected::Cursor(None), Some("5")),
        std::slice::from_ref(&m),
    )
    .await;
    assert!(matches!(err, Err(Error::Conflict)), "{err:?}");
    assert_eq!(pg.orders().await.len(), 3);
    commit(
        &sink,
        plan(&g2, LoadMode::Append, cursor("3"), Some("5")),
        &[m],
    )
    .await
    .unwrap();
    assert_eq!(
        pg.orders()
            .await
            .into_iter()
            .map(|r| r.0)
            .collect::<Vec<_>>(),
        [1, 2, 3, 4, 5]
    );
    assert_eq!(
        sink.published_columns().await.unwrap(),
        Some(vec!["id".to_owned(), "name".to_owned()])
    );
    pg.drop().await;
}

#[tokio::test]
async fn a_replace_swaps_the_rows_in_one_transaction() {
    let Some(pg) = Pg::new().await else { return };
    let sink = pg.sink();
    let g1 = generation("r1");
    let m = stage(&sink, &g1, "orders.data", vec![batch(&[1, 2, 3], "a")]).await;
    let r1 = commit(
        &sink,
        plan(&g1, LoadMode::Replace, Expected::Replaces(None), None),
        &[m],
    )
    .await
    .unwrap();
    let g2 = generation("r2");
    let m = stage(&sink, &g2, "orders.data", vec![batch(&[7], "b")]).await;
    // A replace planned before the first publish conflicts.
    let err = commit(
        &sink,
        plan(&g2, LoadMode::Replace, Expected::Replaces(None), None),
        std::slice::from_ref(&m),
    )
    .await;
    assert!(matches!(err, Err(Error::Conflict)), "{err:?}");
    commit(
        &sink,
        plan(
            &g2,
            LoadMode::Replace,
            Expected::Replaces(Some(r1.commit_id)),
            None,
        ),
        &[m],
    )
    .await
    .unwrap();
    assert_eq!(pg.orders().await, [(7, Some("b".to_owned()))]);
    assert_eq!(sink.read_cursor().await.unwrap().unwrap().cursor, None);
    pg.drop().await;
}

#[tokio::test]
async fn a_merge_upserts_by_key_and_refuses_a_key_twice_or_null() {
    let Some(pg) = Pg::new().await else { return };
    let sink = pg.sink();
    let g1 = generation("r1");
    let m = stage(&sink, &g1, "orders.data", vec![batch(&[1, 2, 3], "a")]).await;
    let r1 = commit(
        &sink,
        plan(&g1, LoadMode::Merge, Expected::Replaces(None), None),
        &[m],
    )
    .await
    .unwrap();
    let g2 = generation("r2");
    let a = stage(&sink, &g2, "orders.data.0", vec![batch(&[2, 3], "b")]).await;
    let b = stage(&sink, &g2, "orders.data.1", vec![batch(&[4], "b")]).await;
    let r2 = commit(
        &sink,
        plan(
            &g2,
            LoadMode::Merge,
            Expected::Replaces(Some(r1.commit_id)),
            None,
        ),
        &[a, b],
    )
    .await
    .unwrap();
    let b_ = Some("b".to_owned());
    assert_eq!(
        pg.orders().await,
        [
            (1, Some("a".to_owned())),
            (2, b_.clone()),
            (3, b_.clone()),
            (4, b_.clone())
        ]
    );

    // One key in two data tasks of one run: a contract error, target and
    // head untouched.
    let g3 = generation("r3");
    let a = stage(&sink, &g3, "orders.data.0", vec![batch(&[5, 9], "c")]).await;
    let b = stage(&sink, &g3, "orders.data.1", vec![batch(&[9], "c")]).await;
    let err = commit(
        &sink,
        plan(
            &g3,
            LoadMode::Merge,
            Expected::Replaces(Some(r2.commit_id.clone())),
            None,
        ),
        &[a, b],
    )
    .await;
    assert!(
        matches!(&err, Err(Error::Invalid(m)) if m.contains("a key twice") && m.contains("(9)")),
        "{err:?}"
    );
    assert_eq!(pg.orders().await.len(), 4);
    assert_eq!(
        sink.read_cursor().await.unwrap().unwrap().commit_id,
        r2.commit_id
    );

    // A null key, from a nullable key column.
    let g4 = generation("r4");
    let nulls = RecordBatch::try_new(
        common::schema(true),
        vec![
            Arc::new(Int64Array::from(vec![Some(6), None])),
            Arc::new(StringArray::from(vec!["d", "d"])),
        ],
    )
    .unwrap();
    let m = stage(&sink, &g4, "orders.data", vec![nulls]).await;
    let err = commit(
        &sink,
        plan(
            &g4,
            LoadMode::Merge,
            Expected::Replaces(Some(r2.commit_id)),
            None,
        ),
        &[m],
    )
    .await;
    assert!(
        matches!(&err, Err(Error::Invalid(m)) if m.contains("a null in its key")),
        "{err:?}"
    );
    assert_eq!(pg.orders().await.len(), 4);
    pg.drop().await;
}

#[tokio::test]
async fn a_merge_into_a_table_without_a_unique_key_index_is_refused() {
    let Some(pg) = Pg::new().await else { return };
    pg.client
        .batch_execute(&format!(
            "CREATE TABLE {} (id bigint NOT NULL, name text)",
            pg.target().sql()
        ))
        .await
        .unwrap();
    let sink = pg.sink();
    let g1 = generation("r1");
    let m = stage(&sink, &g1, "orders.data", vec![batch(&[1], "a")]).await;
    let err = commit(
        &sink,
        plan(&g1, LoadMode::Merge, Expected::Replaces(None), None),
        std::slice::from_ref(&m),
    )
    .await;
    assert!(
        matches!(&err, Err(Error::Invalid(m)) if m.contains("no unique index")),
        "{err:?}"
    );
    // With one, the merge goes through.
    pg.client
        .batch_execute(&format!(
            "CREATE UNIQUE INDEX ON {} (id)",
            pg.target().sql()
        ))
        .await
        .unwrap();
    commit(
        &sink,
        plan(&g1, LoadMode::Merge, Expected::Replaces(None), None),
        &[m],
    )
    .await
    .unwrap();
    assert_eq!(pg.orders().await, [(1, Some("a".to_owned()))]);
    pg.drop().await;
}

#[tokio::test]
async fn every_type_of_the_table_round_trips() {
    let Some(pg) = Pg::new().await else { return };
    let sink = pg.sink();
    let utc = Some(Arc::from("UTC"));
    let fields = vec![
        Field::new("id", DataType::Int64, false),
        Field::new("b", DataType::Boolean, true),
        Field::new("i16", DataType::Int16, true),
        Field::new("i32", DataType::Int32, true),
        Field::new("u32", DataType::UInt32, true),
        Field::new("f32", DataType::Float32, true),
        Field::new("f64", DataType::Float64, true),
        Field::new("s", DataType::Utf8, true),
        Field::new("bin", DataType::Binary, true),
        Field::new("d", DataType::Date32, true),
        Field::new("t", DataType::Time64(TimeUnit::Microsecond), true),
        Field::new("ts", DataType::Timestamp(TimeUnit::Microsecond, None), true),
        Field::new(
            "tz",
            DataType::Timestamp(TimeUnit::Millisecond, utc.clone()),
            true,
        ),
        Field::new("n", DataType::Decimal128(20, 4), true),
    ];
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from(vec![1, 2])),
        Arc::new(BooleanArray::from(vec![Some(true), None])),
        Arc::new(Int16Array::from(vec![Some(-7), None])),
        Arc::new(Int32Array::from(vec![Some(i32::MAX), None])),
        Arc::new(UInt32Array::from(vec![Some(u32::MAX), None])),
        Arc::new(Float32Array::from(vec![Some(1.5), None])),
        Arc::new(Float64Array::from(vec![Some(-0.25), None])),
        Arc::new(StringArray::from(vec![Some("é \"q\""), None])),
        Arc::new(BinaryArray::from(vec![Some(&[0_u8, 255][..]), None])),
        Arc::new(Date32Array::from(vec![Some(-1), None])),
        Arc::new(Time64MicrosecondArray::from(vec![
            Some(3_600_000_001),
            None,
        ])),
        Arc::new(TimestampMicrosecondArray::from(vec![
            Some(1_798_675_200_000_001),
            None,
        ])),
        Arc::new(
            TimestampMillisecondArray::from(vec![Some(1_798_675_200_123), None])
                .with_timezone("UTC"),
        ),
        Arc::new(
            Decimal128Array::from(vec![Some(-1_234_567_890_123), None])
                .with_precision_and_scale(20, 4)
                .unwrap(),
        ),
    ];
    let rows = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap();
    let g = generation("r1");
    let m = stage(&sink, &g, "orders.data", vec![rows]).await;
    let mut p = plan(&g, LoadMode::Replace, Expected::Replaces(None), None);
    p.cursor_column = None;
    commit(&sink, p, &[m]).await.unwrap();
    let got = pg
        .rows(&format!(
            "SET TimeZone = 'UTC'; SELECT b, i16, i32, u32, f32, f64, s, bin, d, t, ts, tz, n, \
             pg_typeof(u32)::text, pg_typeof(tz)::text, pg_typeof(n)::text FROM {} ORDER BY id",
            pg.target().sql()
        ))
        .await;
    let s = |v: &str| Some(v.to_owned());
    assert_eq!(
        got[0],
        [
            s("t"),
            s("-7"),
            s("2147483647"),
            s("4294967295"),
            s("1.5"),
            s("-0.25"),
            s("é \"q\""),
            s("\\x00ff"),
            s("1969-12-31"),
            s("01:00:00.000001"),
            s("2026-12-31 00:00:00.000001"),
            s("2026-12-31 00:00:00.123+00"),
            s("-123456789.0123"),
            s("bigint"),
            s("timestamp with time zone"),
            s("numeric"),
        ]
    );
    assert!(got[1][..13].iter().all(Option::is_none), "{:?}", got[1]);
    pg.drop().await;
}

#[tokio::test]
async fn an_aborted_attempt_leaves_no_stage_and_a_lost_stage_is_stale() {
    let Some(pg) = Pg::new().await else { return };
    let sink = pg.sink();
    let g = generation("r1");
    let attempt = dexaflow_engine_core::Attempt::new("orders.data", 1, 1).unwrap();
    let mut w = sink
        .open(&common::stream(), &g, &attempt, common::schema(false))
        .await
        .unwrap();
    dexaflow_engine_core::StagedWriter::write(&mut w, &batch(&[1], "a"))
        .await
        .unwrap();
    dexaflow_engine_core::StagedWriter::abort(w).await;
    assert_eq!(pg.stages().await, Vec::<String>::new());

    // A stage dropped behind the commit's back makes the commit stale, not
    // a silent empty publish.
    let m = stage(&sink, &g, "orders.data", vec![batch(&[1], "a")]).await;
    for t in pg.stages().await {
        pg.client
            .batch_execute(&format!("DROP TABLE {}.{t}", pg.schema))
            .await
            .unwrap();
    }
    let err = commit(
        &sink,
        plan(&g, LoadMode::Append, Expected::Cursor(None), Some("1")),
        &[m],
    )
    .await;
    assert!(matches!(err, Err(Error::Stale(_))), "{err:?}");
    assert!(pg.orders_missing().await);
    pg.drop().await;
}

#[tokio::test]
async fn an_abort_drops_the_attempts_stage_and_marker_and_no_other() {
    let Some(pg) = Pg::new().await else { return };
    let sink = pg.sink();
    let g = generation("r1");
    stage(&sink, &g, "orders.data_0", vec![batch(&[1], "a")]).await;
    stage(&sink, &g, "orders.data_1", vec![batch(&[2], "b")]).await;
    assert_eq!(pg.stages().await.len(), 2);
    let attempt = dexaflow_engine_core::Attempt::new("orders.data_0", 1, 1).unwrap();
    sink.abort(&g, &attempt).await.unwrap();
    let left = pg.stages().await;
    assert_eq!(left.len(), 1, "{left:?}");
    assert_eq!(
        left[0],
        sink.tables()
            .stage(
                &g,
                &dexaflow_engine_core::Attempt::new("orders.data_1", 1, 1).unwrap()
            )
            .name
    );
    let markers = pg
        .rows(&format!(
            "SELECT count(*) FROM {}",
            sink.tables().marker.sql()
        ))
        .await;
    assert_eq!(markers[0][0].as_deref(), Some("1"));
    pg.drop().await;
}

#[tokio::test]
async fn maintenance_drops_only_stages_past_the_retention() {
    let Some(pg) = Pg::new().await else { return };
    let sink = pg.sink();
    let g = generation("r1");
    stage(&sink, &g, "orders.data_0", vec![batch(&[1], "a")]).await;
    stage(&sink, &g, "orders.data_1", vec![batch(&[2], "b")]).await;
    stage(&sink, &g, "orders.data_2", vec![batch(&[3], "c")]).await;
    assert_eq!(sink.maintain().await.unwrap(), Some(0));
    pg.client
        .batch_execute(&format!(
            "UPDATE {} SET written_at = now() - interval '8 days' WHERE stage <> $${}$$",
            sink.tables().marker.sql(),
            sink.tables()
                .stage(
                    &g,
                    &dexaflow_engine_core::Attempt::new("orders.data_2", 1, 1).unwrap()
                )
                .name
        ))
        .await
        .unwrap();
    assert_eq!(sink.maintain().await.unwrap(), Some(2));
    assert_eq!(pg.stages().await.len(), 1);
    assert_eq!(sink.maintain().await.unwrap(), Some(0));
    pg.drop().await;
}

#[tokio::test]
async fn a_found_table_must_have_the_streams_columns() {
    let Some(pg) = Pg::new().await else { return };
    let sink = pg.sink();
    // No table yet: anything goes, the first publish creates it.
    sink.accepts(&common::schema(false)).await.unwrap();
    let g = generation("r1");
    let m = stage(&sink, &g, "orders.data", vec![batch(&[1], "a")]).await;
    commit(
        &sink,
        plan(&g, LoadMode::Replace, Expected::Cursor(None), None),
        &[m],
    )
    .await
    .unwrap();
    sink.accepts(&common::schema(false)).await.unwrap();

    let more = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, true),
        Field::new("note", DataType::Utf8, true),
    ]);
    let err = sink.accepts(&more).await.unwrap_err().to_string();
    assert!(err.contains("the stream adds note"), "{err}");
    assert!(!err.contains("also has"), "{err}");

    let fewer = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
    let err = sink.accepts(&fewer).await.unwrap_err().to_string();
    assert!(err.contains("the table also has name"), "{err}");
    assert!(!err.contains("adds"), "{err}");

    let other = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("label", DataType::Utf8, true),
    ]);
    let err = sink.accepts(&other).await.unwrap_err().to_string();
    assert!(
        err.contains("the stream adds label; the table also has name"),
        "{err}"
    );
    pg.drop().await;
}

#[test]
fn the_sink_refuses_a_column_postgres_has_no_type_for() {
    let sink = dexaflow_sink_postgres::PostgresSink::new(
        "host=localhost".parse().unwrap(),
        dexaflow_source_postgres::Tls::disabled(),
        dexaflow_source_postgres::TableRef::new("s", "t"),
    )
    .unwrap();
    let bad = Schema::new(vec![Field::new("n", DataType::UInt64, false)]);
    assert!(sink.check_writable(&bad).is_err());
    sink.check_writable(&common::schema(false)).unwrap();
    let shown = format!("{sink:?}");
    assert!(
        shown.contains("PostgresSink") && shown.contains("target"),
        "{shown}"
    );
}

#[tokio::test]
async fn a_marker_counts_the_bytes_its_stage_was_sent() {
    let Some(pg) = Pg::new().await else { return };
    let sink = pg.sink();
    let g = generation("r1");
    let ids: Vec<i64> = (1..=1000).collect();
    let m = stage(&sink, &g, "orders.data", vec![batch(&ids, "abcdefgh")]).await;
    let marker = sink.read_marker(&m).await.unwrap();
    let bytes: u64 = marker.files.iter().map(|f| f.bytes).sum();
    // Each row is at least its two values and their lengths.
    assert!(bytes > 1000 * (8 + 8 + 2 * 4), "{bytes}");
    let attempt = dexaflow_engine_core::Attempt::new("orders.data", 1, 1).unwrap();
    let w = sink
        .open(
            &common::stream(),
            &generation("r2"),
            &attempt,
            common::schema(false),
        )
        .await
        .unwrap();
    assert!(format!("{w:?}").contains("PostgresWriter"));
    dexaflow_engine_core::StagedWriter::abort(w).await;
    pg.drop().await;
}

#[tokio::test]
async fn a_commit_refuses_a_manifest_of_another_generation_or_a_log_merge() {
    let Some(pg) = Pg::new().await else { return };
    let sink = pg.sink();
    let g = generation("r1");
    let manifest = |g: &dexaflow_engine_core::Generation,
                    id_of: &dexaflow_engine_core::Generation| {
        dexaflow_engine_core::Manifest {
            format: dexaflow_engine_core::FORMAT,
            commit_id: dexaflow_engine_core::CommitId::of(&common::stream(), id_of),
            stream: common::stream(),
            generation: g.clone(),
            mode: LoadMode::Append,
            expected: Expected::Cursor(None),
            cursor_to: None,
            cursor_column: None,
            capture: dexaflow_engine_core::Capture::Cursor,
            unique_key: Vec::new(),
            schema: String::new(),
            table_schema: String::new(),
            rows: 0,
            attempts: Vec::new(),
            files: Vec::new(),
        }
    };
    let err = sink.commit(&manifest(&g, &generation("r2"))).await;
    assert!(matches!(err, Err(Error::Invalid(_))), "{err:?}");
    let mut old = manifest(&g, &g);
    old.format = dexaflow_engine_core::FORMAT + 1;
    let err = sink.commit(&old).await;
    assert!(matches!(err, Err(Error::Invalid(_))), "{err:?}");
    let mut log = manifest(&g, &g);
    log.mode = LoadMode::Merge;
    log.unique_key = vec!["id".into()];
    log.capture = dexaflow_engine_core::Capture::Log;
    let err = sink.commit(&log).await;
    assert!(
        matches!(&err, Err(Error::Invalid(m)) if m.contains("log changes")),
        "{err:?}"
    );
    // A log append and a cursor merge are not refused for that reason.
    for (mode, capture) in [
        (LoadMode::Append, dexaflow_engine_core::Capture::Log),
        (LoadMode::Merge, dexaflow_engine_core::Capture::Cursor),
    ] {
        let mut ok = manifest(&g, &g);
        ok.mode = mode;
        ok.capture = capture;
        let err = sink.commit(&ok).await;
        assert!(
            !matches!(&err, Err(Error::Invalid(m)) if m.contains("log changes") || m.contains("does not match")),
            "{err:?}"
        );
    }
    pg.drop().await;
}
