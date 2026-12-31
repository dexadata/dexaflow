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
async fn a_commit_refuses_a_manifest_of_another_generation() {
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
    pg.drop().await;
}

/// A found table takes the stream's columns only by the same type or a
/// widening: an assignment cast that rounds or drops the zone is refused at
/// plan, naming the column and both types.
#[tokio::test]
async fn a_found_table_must_take_each_column_without_loss() {
    let Some(pg) = Pg::new().await else { return };
    let sink = pg.sink();
    let target = pg.target().sql();
    let stream = Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("amount", DataType::Decimal128(12, 2), true),
        Field::new(
            "at",
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            true,
        ),
        Field::new("name", DataType::Utf8, true),
    ]);
    for (table, refused) in [
        (
            "id bigint, amount numeric(14,2), at timestamptz, name varchar",
            None,
        ),
        (
            "id numeric, amount numeric, at timestamptz, name text",
            None,
        ),
        (
            "id smallint, amount numeric(14,2), at timestamptz, name text",
            Some("id is smallint and the stream writes integer"),
        ),
        (
            "id bigint, amount integer, at timestamptz, name text",
            Some("amount is integer and the stream writes numeric(12,2)"),
        ),
        (
            "id bigint, amount numeric(12,1), at timestamptz, name text",
            Some("amount is numeric(12,1)"),
        ),
        (
            "id bigint, amount numeric(14,2), at timestamp, name text",
            Some(
                "at is timestamp without time zone and the stream writes timestamp with time zone",
            ),
        ),
        (
            "id bigint, amount numeric(14,2), at timestamptz, name varchar(10)",
            Some("name is character varying(10)"),
        ),
    ] {
        pg.client
            .batch_execute(&format!(
                "DROP TABLE IF EXISTS {target}; CREATE TABLE {target} ({table})"
            ))
            .await
            .unwrap();
        let got = sink.accepts(&stream).await;
        match refused {
            None => assert!(got.is_ok(), "{table}: {got:?}"),
            Some(want) => {
                let err = got.unwrap_err().to_string();
                assert!(err.contains(want), "{table}: {err}");
                assert!(err.contains("loses or changes values"), "{err}");
            }
        }
    }
    pg.drop().await;
}

/// What the server lost of a stage after its count (an unlogged table
/// after a crash or a failover) makes the commit stale: it never publishes
/// a short stage.
#[tokio::test]
async fn a_stage_the_server_emptied_is_stale() {
    let Some(pg) = Pg::new().await else { return };
    let sink = pg.sink();
    let g = generation("r1");
    let m = stage(&sink, &g, "orders.data", vec![batch(&[1, 2, 3], "a")]).await;
    for t in pg.stages().await {
        pg.client
            .batch_execute(&format!("TRUNCATE {}.{t}", pg.schema))
            .await
            .unwrap();
    }
    let err = commit(
        &sink,
        plan(&g, LoadMode::Append, Expected::Cursor(None), Some("3")),
        &[m],
    )
    .await;
    assert!(
        matches!(&err, Err(Error::Stale(m)) if m.contains("lost")),
        "{err:?}"
    );
    assert!(pg.orders_missing().await);
    pg.drop().await;
}

/// A real crash: `DEXAFLOW_ENGINE_TEST_PG_CRASH` is a shell command that
/// stops the test server without a checkpoint and starts it again (for
/// example `pg_ctl -m immediate restart`). Recovery empties the unlogged
/// stage and keeps the logged marker, so the commit is stale and publishes
/// nothing.
#[tokio::test]
async fn a_crash_of_the_server_makes_a_staged_run_stale() {
    let Ok(crash) = std::env::var("DEXAFLOW_ENGINE_TEST_PG_CRASH") else {
        return;
    };
    let Some(pg) = Pg::new().await else { return };
    let sink = pg.sink();
    let g = generation("r1");
    let m = stage(&sink, &g, "orders.data", vec![batch(&[1, 2, 3], "a")]).await;
    let status = std::process::Command::new("sh")
        .arg("-c")
        .arg(&crash)
        .status()
        .unwrap();
    assert!(status.success(), "{crash}");
    let pg = pg.reconnected().await;
    let marker = sink.read_marker(&m).await.unwrap();
    assert_eq!(marker.files[0].rows, 3, "the marker is logged and survives");
    let err = commit(
        &sink,
        plan(&g, LoadMode::Append, Expected::Cursor(None), Some("3")),
        &[m],
    )
    .await;
    assert!(matches!(&err, Err(Error::Stale(_))), "{err:?}");
    assert!(pg.orders_missing().await);
    pg.drop().await;
}

/// Maintenance keeps the stages of a generation whose commit holds its lock,
/// however old, and takes the others past the retention the sink was given.
#[tokio::test]
async fn maintenance_keeps_a_running_commits_stages_and_uses_the_retention() {
    let Some(pg) = Pg::new().await else { return };
    assert!(
        pg.sink()
            .with_retention(std::time::Duration::from_hours(23))
            .is_err()
    );
    let sink = pg
        .sink()
        .with_retention(std::time::Duration::from_hours(48))
        .unwrap();
    let (old, young, running) = (
        generation("old"),
        generation("young"),
        generation("running"),
    );
    stage(&sink, &old, "orders.data", vec![batch(&[1], "a")]).await;
    stage(&sink, &young, "orders.data", vec![batch(&[2], "b")]).await;
    stage(&sink, &running, "orders.data", vec![batch(&[3], "c")]).await;
    let marker = sink.tables().marker.sql();
    pg.client
        .batch_execute(&format!(
            "UPDATE {marker} SET written_at = now() - interval '3 days' WHERE generation IN ($${}$$, $${}$$);
             UPDATE {marker} SET written_at = now() - interval '1 day' WHERE generation = $${}$$",
            old.key(),
            running.key(),
            young.key()
        ))
        .await
        .unwrap();
    // Another session runs the commit of `running`.
    let other =
        dexaflow_source_postgres::connect(&pg.config, &dexaflow_source_postgres::Tls::disabled())
            .await
            .unwrap();
    other
        .execute(
            "SELECT pg_advisory_lock_shared($1)",
            &[&sink.tables().lock_key(&running)],
        )
        .await
        .unwrap();
    assert_eq!(
        sink.maintain().await.unwrap(),
        Some(1),
        "only the old generation goes"
    );
    assert_eq!(pg.stages().await.len(), 2);
    drop(other);
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    assert_eq!(
        sink.maintain().await.unwrap(),
        Some(1),
        "the commit ended: its old stage goes"
    );
    assert_eq!(pg.stages().await.len(), 1, "the young one stays");
    pg.drop().await;
}

/// The stages can live in a schema of their own; the head, log and marker
/// stay beside the target.
#[tokio::test]
async fn stages_live_in_the_stage_schema_when_one_is_set() {
    let Some(pg) = Pg::new().await else { return };
    let scratch = format!("{}_stage", pg.schema);
    pg.client
        .batch_execute(&format!(
            "DROP SCHEMA IF EXISTS {scratch} CASCADE; CREATE SCHEMA {scratch}"
        ))
        .await
        .unwrap();
    let sink = pg.sink().with_stage_schema(&scratch).unwrap();
    let g = generation("r1");
    let m = stage(&sink, &g, "orders.data", vec![batch(&[1, 2], "a")]).await;
    assert_eq!(pg.stages().await, Vec::<String>::new());
    let count = format!("SELECT count(*) FROM pg_tables WHERE schemaname = '{scratch}'");
    assert_eq!(pg.rows(&count).await[0][0].as_deref(), Some("1"));
    let report = commit(
        &sink,
        plan(&g, LoadMode::Append, Expected::Cursor(None), Some("2")),
        &[m],
    )
    .await
    .unwrap();
    assert_eq!(report.outcome, CommitOutcome::Applied);
    assert_eq!(pg.orders().await.len(), 2);
    assert_eq!(
        pg.rows(&count).await[0][0].as_deref(),
        Some("0"),
        "the commit cleaned its stages up"
    );
    pg.client
        .batch_execute(&format!("DROP SCHEMA {scratch} CASCADE"))
        .await
        .unwrap();
    pg.drop().await;
}

/// Runs `sql` on a session of its own, from a thread of its own, the
/// moment the commit reports `step`, and keeps what the first column of
/// the first row says.
struct AtStep {
    step: dexaflow_engine_core::Step,
    config: tokio_postgres::Config,
    sql: String,
    seen: std::sync::Mutex<Option<String>>,
}

impl dexaflow_engine_core::StepObserver for AtStep {
    fn reached(&self, step: dexaflow_engine_core::Step) {
        if step != self.step {
            return;
        }
        let (config, sql) = (self.config.clone(), self.sql.clone());
        let got = std::thread::spawn(move || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(async move {
                    let c = dexaflow_source_postgres::connect(
                        &config,
                        &dexaflow_source_postgres::Tls::disabled(),
                    )
                    .await
                    .unwrap();
                    c.simple_query(&sql)
                        .await
                        .unwrap()
                        .into_iter()
                        .find_map(|m| match m {
                            tokio_postgres::SimpleQueryMessage::Row(r) => {
                                r.get(0).map(str::to_owned)
                            }
                            _ => None,
                        })
                })
        })
        .join()
        .unwrap();
        *self.seen.lock().unwrap() = got;
    }
}

fn at_step(pg: &Pg, step: dexaflow_engine_core::Step, sql: String) -> Arc<AtStep> {
    Arc::new(AtStep {
        step,
        config: pg.config.clone(),
        sql,
        seen: std::sync::Mutex::new(None),
    })
}

/// While its commit runs, a generation's advisory lock is held, so no
/// other session (maintenance) can take it alone.
#[tokio::test]
async fn a_running_commit_holds_its_generations_lock() {
    let Some(pg) = Pg::new().await else { return };
    let g = generation("r1");
    let key = pg.sink().tables().lock_key(&g);
    let probe = at_step(
        &pg,
        dexaflow_engine_core::Step::SnapshotWritten,
        format!("SELECT pg_try_advisory_lock({key})"),
    );
    let sink = pg.sink().with_observer(probe.clone());
    let m = stage(&sink, &g, "orders.data", vec![batch(&[1], "a")]).await;
    commit(
        &sink,
        plan(&g, LoadMode::Append, Expected::Cursor(None), Some("1")),
        &[m],
    )
    .await
    .unwrap();
    assert_eq!(probe.seen.lock().unwrap().as_deref(), Some("f"));
    pg.drop().await;
}

/// A stage dropped or emptied between the first count and the publish
/// transaction is caught by the count inside it: the commit is stale and
/// the target keeps nothing of the run.
#[tokio::test]
async fn a_stage_lost_right_before_the_publish_is_stale() {
    for change in ["DROP TABLE", "TRUNCATE"] {
        let Some(pg) = Pg::new().await else { return };
        let g = generation("r1");
        let stage_name = pg
            .sink()
            .tables()
            .stage(
                &g,
                &dexaflow_engine_core::Attempt::new("orders.data", 1, 1).unwrap(),
            )
            .sql();
        let probe = at_step(
            &pg,
            dexaflow_engine_core::Step::SnapshotWritten,
            format!("{change} {stage_name}"),
        );
        let sink = pg.sink().with_observer(probe.clone());
        let m = stage(&sink, &g, "orders.data", vec![batch(&[1, 2], "a")]).await;
        let err = commit(
            &sink,
            plan(&g, LoadMode::Append, Expected::Cursor(None), Some("2")),
            &[m],
        )
        .await;
        assert!(matches!(&err, Err(Error::Stale(_))), "{change}: {err:?}");
        assert_eq!(pg.orders().await, Vec::new(), "{change}");
        pg.drop().await;
    }
}

/// Publishes the same commit from a thread and a session of their own the
/// moment the first attempt reports its snapshot written, so that attempt
/// finds it in the log inside its own transaction.
struct RaceAtSnapshot {
    config: tokio_postgres::Config,
    target: dexaflow_source_postgres::TableRef,
    plan: dexaflow_engine_core::CommitPlan,
    markers: Vec<String>,
}

impl dexaflow_engine_core::StepObserver for RaceAtSnapshot {
    fn reached(&self, step: dexaflow_engine_core::Step) {
        if step != dexaflow_engine_core::Step::SnapshotWritten {
            return;
        }
        let (config, target, plan, markers) = (
            self.config.clone(),
            self.target.clone(),
            self.plan.clone(),
            self.markers.clone(),
        );
        std::thread::spawn(move || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(async move {
                    let racer = dexaflow_sink_postgres::PostgresSink::new(
                        config,
                        dexaflow_source_postgres::Tls::disabled(),
                        target,
                    )
                    .unwrap();
                    let r = commit(&racer, plan, &markers).await.unwrap();
                    assert_eq!(r.outcome, CommitOutcome::Applied);
                });
        })
        .join()
        .unwrap();
    }
}

#[tokio::test]
async fn a_commit_another_attempt_published_meanwhile_is_already_applied() {
    let Some(pg) = Pg::new().await else { return };
    let g = generation("r1");
    let m = stage(&pg.sink(), &g, "orders.data", vec![batch(&[1, 2], "a")]).await;
    let p = plan(&g, LoadMode::Append, Expected::Cursor(None), Some("2"));
    let sink = pg.sink().with_observer(Arc::new(RaceAtSnapshot {
        config: pg.config.clone(),
        target: pg.target(),
        plan: p.clone(),
        markers: vec![m.clone()],
    }));
    let r = commit(&sink, p, &[m]).await.unwrap();
    assert_eq!(r.outcome, CommitOutcome::AlreadyApplied);
    assert_eq!(pg.orders().await.len(), 2, "published once");
    pg.drop().await;
}

/// A marker row whose stage is not a stage of this sink never drops that
/// table: the cleanup leaves it and removes only the row.
#[tokio::test]
async fn a_marker_row_naming_another_table_never_drops_it() {
    let Some(pg) = Pg::new().await else { return };
    let sink = pg.sink();
    let g = generation("r1");
    let m = stage(&sink, &g, "orders.data", vec![batch(&[1], "a")]).await;
    commit(
        &sink,
        plan(&g, LoadMode::Replace, Expected::Replaces(None), None),
        &[m],
    )
    .await
    .unwrap();
    let marker = sink.tables().marker.sql();
    pg.client
        .batch_execute(&format!(
            "CREATE TABLE {s}.victim (x int); \
             INSERT INTO {marker} (location, generation, stage) VALUES ('bad', '{g}', 'victim')",
            s = pg.schema,
            g = g.key()
        ))
        .await
        .unwrap();
    let id = dexaflow_engine_core::CommitId::of(&common::stream(), &g);
    sink.cleanup(&g, &id).await.unwrap();
    assert_eq!(pg.tables_like("victim").await, vec!["victim".to_owned()]);
    let left = pg
        .rows(&format!(
            "SELECT location FROM {marker} WHERE location = 'bad'"
        ))
        .await;
    assert!(left.is_empty(), "{left:?}");
    pg.drop().await;
}

/// A replace with nothing staged on a target that does not exist yet
/// publishes the empty load and creates nothing.
#[tokio::test]
async fn an_empty_replace_of_a_missing_target_publishes_and_creates_nothing() {
    let Some(pg) = Pg::new().await else { return };
    let sink = pg.sink();
    let g = generation("r1");
    let r = commit(
        &sink,
        plan(&g, LoadMode::Replace, Expected::Replaces(None), None),
        &[],
    )
    .await
    .unwrap();
    assert_eq!(r.outcome, CommitOutcome::Applied);
    assert!(pg.orders_missing().await);
    assert!(sink.read_cursor().await.unwrap().is_some());
    pg.drop().await;
}
