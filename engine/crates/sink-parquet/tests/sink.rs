//! The Parquet sink against an in memory store and a local directory: what
//! a reader of the table sees after every protocol path.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::many_single_char_names,
    clippy::unchecked_time_subtraction,
    reason = "tests"
)]

use std::sync::Arc;
use std::time::{Duration, SystemTime};

use arrow_array::{Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use dexaflow_engine_core::{
    Attempt, CommitId, CommitOutcome, CommitPlan, CommitStatus, Cursor, Error, Expected,
    Generation, LoadMode, Manifest, Sink, SinkClass, StagedWriter, StreamRef,
};
use dexaflow_sink_parquet::{
    Clock, Codec, DEFAULT_RETENTION, MIN_RETENTION, ParquetSink, WriterOptions,
};
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, PutPayload};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, true),
    ]))
}

fn batch(ids: std::ops::Range<i64>) -> RecordBatch {
    let names: Vec<String> = ids.clone().map(|i| format!("row {i}")).collect();
    RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from_iter_values(ids)),
            Arc::new(StringArray::from(names)),
        ],
    )
    .unwrap()
}

fn stream() -> StreamRef {
    StreamRef::new("tenant", "sales", "orders").unwrap()
}

fn generation(run: &str) -> Generation {
    Generation {
        run_id: run.into(),
        plan_try: 1,
        plan_epoch: 1,
    }
}

fn attempt(task: &str, t: u32) -> Attempt {
    Attempt::new(task, t, 1).unwrap()
}

fn small_files() -> WriterOptions {
    WriterOptions {
        target_file_bytes: 1,
        ..WriterOptions::default()
    }
}

struct Fixture {
    store: Arc<dyn ObjectStore>,
    sink: ParquetSink,
}

fn fixture(options: WriterOptions) -> Fixture {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let sink = ParquetSink::new(
        Arc::clone(&store),
        Path::from("lake/orders"),
        "mem://lake/orders",
        options,
    );
    Fixture { store, sink }
}

async fn stage(sink: &ParquetSink, g: &Generation, a: &Attempt, batches: &[RecordBatch]) -> String {
    let mut w = sink.open(&stream(), g, a, schema()).await.unwrap();
    for b in batches {
        w.write(b).await.unwrap();
    }
    w.prepare().await.unwrap()
}

fn plan(g: &Generation, mode: LoadMode, expected: Expected, to: Option<&str>) -> CommitPlan {
    CommitPlan {
        stream: stream(),
        generation: g.clone(),
        mode,
        expected,
        cursor_to: to.map(|c| Cursor(c.into())),
        cursor_column: None,
        capture: dexaflow_engine_core::Capture::Cursor,
        unique_key: Vec::new(),
    }
}

async fn manifest(sink: &ParquetSink, p: CommitPlan, markers: &[String]) -> Manifest {
    let mut read = Vec::new();
    for m in markers {
        read.push(sink.read_marker(m).await.unwrap());
    }
    Manifest::build(p, read).unwrap()
}

/// Every id a reader of the table sees, sorted.
async fn visible_ids(f: &Fixture) -> Vec<i64> {
    let mut ids = Vec::new();
    for file in f.sink.visible_files().await.unwrap() {
        let bytes = f
            .store
            .get(&f.sink.location(&file.path).unwrap())
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        assert_eq!(bytes.len() as u64, file.bytes);
        let mut rows = 0;
        for b in ParquetRecordBatchReaderBuilder::try_new(bytes)
            .unwrap()
            .build()
            .unwrap()
        {
            let b = b.unwrap();
            rows += b.num_rows() as u64;
            let col = b
                .column_by_name("id")
                .unwrap()
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            ids.extend(col.values().iter().copied());
        }
        assert_eq!(rows, file.rows, "{}", file.path);
    }
    ids.sort_unstable();
    ids
}

/// How many table metadata versions exist under `root`.
async fn metadata_versions(store: &Arc<dyn ObjectStore>, root: &str) -> usize {
    names(store, &format!("{root}/metadata"))
        .await
        .iter()
        .filter(|n| n.ends_with(".metadata.json"))
        .count()
}

async fn names(store: &Arc<dyn ObjectStore>, prefix: &str) -> Vec<String> {
    use futures::TryStreamExt;
    let mut v: Vec<String> = store
        .list(Some(&Path::from(prefix)))
        .map_ok(|m| m.location.to_string())
        .try_collect()
        .await
        .unwrap();
    v.sort();
    v
}

#[tokio::test]
async fn a_published_generation_holds_exactly_its_rows() {
    let f = fixture(WriterOptions::default());
    let g = generation("r1");
    let m1 = stage(
        &f.sink,
        &g,
        &attempt("a", 1),
        &[batch(0..100), batch(100..150)],
    )
    .await;
    let m2 = stage(&f.sink, &g, &attempt("b", 1), &[batch(150..200)]).await;
    let m = manifest(
        &f.sink,
        plan(&g, LoadMode::Replace, Expected::Replaces(None), None),
        &[m1, m2],
    )
    .await;
    assert_eq!(m.rows, 200);
    assert_eq!(f.sink.commit(&m).await.unwrap(), CommitOutcome::Applied);
    assert_eq!(visible_ids(&f).await, (0..200).collect::<Vec<_>>());
    let head = f.sink.read_cursor().await.unwrap().unwrap();
    assert_eq!(head.commit_id, CommitId::of(&stream(), &g));
    assert_eq!(
        f.sink.status(&head.commit_id).await.unwrap(),
        CommitStatus::Applied
    );
    assert_eq!(f.sink.class(LoadMode::Append), SinkClass::Idempotent);
    assert_eq!(f.sink.class(LoadMode::Replace), SinkClass::Idempotent);
}

#[tokio::test]
async fn nothing_is_visible_before_the_publish() {
    let f = fixture(WriterOptions::default());
    let g = generation("r1");
    let m1 = stage(&f.sink, &g, &attempt("a", 1), &[batch(0..10)]).await;
    assert_eq!(f.sink.visible_files().await.unwrap().len(), 0);
    assert!(f.sink.read_cursor().await.unwrap().is_none());
    let id = CommitId::of(&stream(), &g);
    assert_eq!(f.sink.status(&id).await.unwrap(), CommitStatus::Absent);
    assert_ne!(m1.len(), 0);
}

#[tokio::test]
async fn files_roll_at_the_target_size_and_carry_their_checksums() {
    let f = fixture(small_files());
    let g = generation("r1");
    let loc = stage(
        &f.sink,
        &g,
        &attempt("a", 1),
        &[batch(0..10), batch(10..20), batch(20..30)],
    )
    .await;
    let marker = f.sink.read_marker(&loc).await.unwrap();
    assert_eq!(marker.files.len(), 3);
    let parts: Vec<_> = marker
        .files
        .iter()
        .map(|x| x.path.rsplit('/').next().unwrap().to_owned())
        .collect();
    assert_eq!(
        parts,
        [
            "part-00000.parquet",
            "part-00001.parquet",
            "part-00002.parquet"
        ]
    );
    assert!(marker.files.iter().all(|x| x.rows == 10));
    let m = Manifest::build(
        plan(&g, LoadMode::Append, Expected::Cursor(None), Some("30")),
        vec![marker],
    )
    .unwrap();
    f.sink.commit(&m).await.unwrap();
    assert_eq!(visible_ids(&f).await, (0..30).collect::<Vec<_>>());
}

#[tokio::test]
async fn a_large_target_keeps_one_file_and_zstd_works() {
    let f = fixture(WriterOptions {
        codec: Codec::Zstd(3),
        ..WriterOptions::default()
    });
    let g = generation("r1");
    let loc = stage(
        &f.sink,
        &g,
        &attempt("a", 1),
        &[batch(0..10), batch(10..20)],
    )
    .await;
    let marker = f.sink.read_marker(&loc).await.unwrap();
    assert_eq!(marker.files.len(), 1);
    assert_eq!(marker.files[0].rows, 20);
    let m = Manifest::build(
        plan(&g, LoadMode::Append, Expected::Cursor(None), None),
        vec![marker],
    )
    .unwrap();
    f.sink.commit(&m).await.unwrap();
    assert_eq!(visible_ids(&f).await, (0..20).collect::<Vec<_>>());
}

#[tokio::test]
async fn writer_options_are_checked_and_bounded() {
    let f = fixture(WriterOptions {
        codec: Codec::Zstd(99),
        ..WriterOptions::default()
    });
    let r = f
        .sink
        .open(&stream(), &generation("r"), &attempt("a", 1), schema())
        .await;
    assert!(matches!(r, Err(Error::Invalid(m)) if m.contains("zstd")));
    let none = fixture(WriterOptions {
        codec: Codec::None,
        ..WriterOptions::default()
    });
    let loc = stage(
        &none.sink,
        &generation("r"),
        &attempt("a", 1),
        &[batch(0..5)],
    )
    .await;
    assert_eq!(none.sink.read_marker(&loc).await.unwrap().files[0].rows, 5);
    let o = WriterOptions::default();
    assert_eq!(o.memory_bound(), 64 * 1024 * 1024 + 8 * 1024 * 1024 * 5);
}

#[tokio::test]
async fn a_batch_with_another_schema_is_refused() {
    let f = fixture(WriterOptions::default());
    let mut w = f
        .sink
        .open(&stream(), &generation("r"), &attempt("a", 1), schema())
        .await
        .unwrap();
    let other = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
    let b = RecordBatch::try_new(
        other,
        vec![Arc::new(arrow_array::Int32Array::from(vec![1]))],
    )
    .unwrap();
    assert!(matches!(w.write(&b).await, Err(Error::SchemaMismatch(_))));
}

#[tokio::test]
async fn empty_batches_write_no_file_and_an_empty_attempt_still_has_a_marker() {
    let f = fixture(WriterOptions::default());
    let g = generation("r");
    let loc = stage(&f.sink, &g, &attempt("a", 1), &[batch(0..0)]).await;
    let marker = f.sink.read_marker(&loc).await.unwrap();
    assert_eq!(marker.files.len(), 0);
    let m = Manifest::build(
        plan(&g, LoadMode::Replace, Expected::Replaces(None), None),
        vec![marker],
    )
    .unwrap();
    assert_eq!(f.sink.commit(&m).await.unwrap(), CommitOutcome::Applied);
    assert_eq!(visible_ids(&f).await.len(), 0);
}

#[tokio::test]
async fn a_second_commit_of_one_generation_changes_nothing() {
    let f = fixture(WriterOptions::default());
    let g = generation("r1");
    let loc = stage(&f.sink, &g, &attempt("a", 1), &[batch(0..10)]).await;
    let m = manifest(
        &f.sink,
        plan(&g, LoadMode::Append, Expected::Cursor(None), Some("10")),
        &[loc],
    )
    .await;
    assert_eq!(f.sink.commit(&m).await.unwrap(), CommitOutcome::Applied);
    assert_eq!(
        f.sink.commit(&m).await.unwrap(),
        CommitOutcome::AlreadyApplied
    );
    assert_eq!(metadata_versions(&f.store, "lake/orders").await, 1);
    assert_eq!(visible_ids(&f).await, (0..10).collect::<Vec<_>>());
}

#[tokio::test]
async fn an_already_applied_commit_is_found_below_newer_ones() {
    let f = fixture(WriterOptions::default());
    let g1 = generation("r1");
    let l1 = stage(&f.sink, &g1, &attempt("a", 1), &[batch(0..10)]).await;
    let m1 = manifest(
        &f.sink,
        plan(&g1, LoadMode::Append, Expected::Cursor(None), Some("10")),
        &[l1],
    )
    .await;
    f.sink.commit(&m1).await.unwrap();
    let g2 = generation("r2");
    let l2 = stage(&f.sink, &g2, &attempt("a", 1), &[batch(10..20)]).await;
    let m2 = manifest(
        &f.sink,
        plan(
            &g2,
            LoadMode::Append,
            Expected::Cursor(Some(Cursor("10".into()))),
            Some("20"),
        ),
        &[l2],
    )
    .await;
    f.sink.commit(&m2).await.unwrap();
    assert_eq!(
        f.sink.commit(&m1).await.unwrap(),
        CommitOutcome::AlreadyApplied
    );
    assert_eq!(
        f.sink.status(&m1.commit_id).await.unwrap(),
        CommitStatus::Applied
    );
    assert_eq!(visible_ids(&f).await, (0..20).collect::<Vec<_>>());
    assert_eq!(
        f.sink.read_cursor().await.unwrap().unwrap().cursor,
        Some(Cursor("20".into()))
    );
}

#[tokio::test]
async fn a_stale_cursor_is_a_conflict_and_publishes_nothing() {
    let f = fixture(WriterOptions::default());
    let g1 = generation("r1");
    let g2 = generation("r2");
    let l1 = stage(&f.sink, &g1, &attempt("a", 1), &[batch(0..10)]).await;
    let l2 = stage(&f.sink, &g2, &attempt("a", 1), &[batch(0..10)]).await;
    let m1 = manifest(
        &f.sink,
        plan(&g1, LoadMode::Append, Expected::Cursor(None), Some("10")),
        &[l1],
    )
    .await;
    let m2 = manifest(
        &f.sink,
        plan(&g2, LoadMode::Append, Expected::Cursor(None), Some("10")),
        &[l2],
    )
    .await;
    f.sink.commit(&m1).await.unwrap();
    assert!(matches!(f.sink.commit(&m2).await, Err(Error::Conflict)));
    assert_eq!(
        f.sink.status(&m2.commit_id).await.unwrap(),
        CommitStatus::Absent
    );
    assert_eq!(visible_ids(&f).await, (0..10).collect::<Vec<_>>());
}

#[tokio::test]
async fn a_full_refresh_compares_the_commit_it_replaces() {
    let f = fixture(WriterOptions::default());
    let g1 = generation("r1");
    let l1 = stage(&f.sink, &g1, &attempt("a", 1), &[batch(0..10)]).await;
    let m1 = manifest(
        &f.sink,
        plan(&g1, LoadMode::Replace, Expected::Replaces(None), None),
        &[l1],
    )
    .await;
    f.sink.commit(&m1).await.unwrap();
    let g2 = generation("r2");
    let l2 = stage(&f.sink, &g2, &attempt("a", 1), &[batch(100..105)]).await;
    let stale = manifest(
        &f.sink,
        plan(&g2, LoadMode::Replace, Expected::Replaces(None), None),
        std::slice::from_ref(&l2),
    )
    .await;
    assert!(matches!(f.sink.commit(&stale).await, Err(Error::Conflict)));
    let g3 = generation("r3");
    let l3 = stage(&f.sink, &g3, &attempt("a", 1), &[batch(100..105)]).await;
    let good = manifest(
        &f.sink,
        plan(
            &g3,
            LoadMode::Replace,
            Expected::Replaces(Some(m1.commit_id.clone())),
            None,
        ),
        &[l3],
    )
    .await;
    assert_eq!(f.sink.commit(&good).await.unwrap(), CommitOutcome::Applied);
    assert_eq!(visible_ids(&f).await, (100..105).collect::<Vec<_>>());
}

#[tokio::test]
async fn appends_stack_until_the_newest_replace() {
    let f = fixture(WriterOptions::default());
    let mut expected = Expected::Cursor(None);
    let mut last = None;
    for (i, (mode, range)) in [
        (LoadMode::Append, 0..5),
        (LoadMode::Replace, 10..15),
        (LoadMode::Append, 20..25),
        (LoadMode::Append, 30..35),
    ]
    .into_iter()
    .enumerate()
    {
        let g = generation(&format!("r{i}"));
        let to = format!("{i}");
        let loc = stage(&f.sink, &g, &attempt("a", 1), &[batch(range)]).await;
        if mode == LoadMode::Replace {
            expected = Expected::Replaces(last.clone());
        }
        let m = manifest(&f.sink, plan(&g, mode, expected.clone(), Some(&to)), &[loc]).await;
        f.sink.commit(&m).await.unwrap();
        last = Some(m.commit_id.clone());
        expected = Expected::Cursor(Some(Cursor(to)));
    }
    let want: Vec<i64> = (10..15).chain(20..25).chain(30..35).collect();
    assert_eq!(visible_ids(&f).await, want);
}

#[tokio::test]
async fn racing_commits_of_one_generation_apply_once() {
    let f = fixture(WriterOptions::default());
    let g = generation("r1");
    let loc = stage(&f.sink, &g, &attempt("a", 1), &[batch(0..10)]).await;
    let m = manifest(
        &f.sink,
        plan(&g, LoadMode::Append, Expected::Cursor(None), Some("10")),
        &[loc],
    )
    .await;
    let results = futures::future::join_all((0..8).map(|_| f.sink.commit(&m))).await;
    let applied = results
        .iter()
        .filter(|r| matches!(r, Ok(CommitOutcome::Applied)))
        .count();
    let already = results
        .iter()
        .filter(|r| matches!(r, Ok(CommitOutcome::AlreadyApplied)))
        .count();
    assert_eq!((applied, already), (1, 7), "{results:?}");
    assert_eq!(metadata_versions(&f.store, "lake/orders").await, 1);
    assert_eq!(visible_ids(&f).await, (0..10).collect::<Vec<_>>());
}

#[tokio::test]
async fn racing_generations_on_one_cursor_publish_one() {
    let f = fixture(WriterOptions::default());
    let mut ms = Vec::new();
    for i in 0..6 {
        let g = generation(&format!("r{i}"));
        let loc = stage(&f.sink, &g, &attempt("a", 1), &[batch(0..10)]).await;
        ms.push(
            manifest(
                &f.sink,
                plan(&g, LoadMode::Append, Expected::Cursor(None), Some("10")),
                &[loc],
            )
            .await,
        );
    }
    let results = futures::future::join_all(ms.iter().map(|m| f.sink.commit(m))).await;
    let applied = results
        .iter()
        .filter(|r| matches!(r, Ok(CommitOutcome::Applied)))
        .count();
    let conflicts = results
        .iter()
        .filter(|r| matches!(r, Err(Error::Conflict)))
        .count();
    assert_eq!((applied, conflicts), (1, 5), "{results:?}");
    assert_eq!(visible_ids(&f).await, (0..10).collect::<Vec<_>>());
}

#[tokio::test]
async fn a_missing_or_changed_file_stops_the_publish() {
    let f = fixture(WriterOptions::default());
    let g = generation("r1");
    let loc = stage(&f.sink, &g, &attempt("a", 1), &[batch(0..10)]).await;
    let m = manifest(
        &f.sink,
        plan(&g, LoadMode::Append, Expected::Cursor(None), None),
        &[loc],
    )
    .await;
    let path = f.sink.location(&m.files[0].path).unwrap();
    f.store
        .put(&path, PutPayload::from_static(b"short"))
        .await
        .unwrap();
    assert!(matches!(f.sink.commit(&m).await, Err(Error::Stale(e)) if e.contains("bytes")));
    f.store.delete(&path).await.unwrap();
    assert!(matches!(f.sink.commit(&m).await, Err(Error::Stale(e)) if e.contains("missing")));
    assert_eq!(f.sink.visible_files().await.unwrap().len(), 0);
}

#[tokio::test]
async fn a_manifest_whose_id_does_not_match_its_generation_is_refused() {
    let f = fixture(WriterOptions::default());
    let g = generation("r1");
    let mut m = Manifest::build(
        plan(&g, LoadMode::Append, Expected::Cursor(None), None),
        vec![],
    )
    .unwrap();
    m.commit_id = CommitId::parse(&"a".repeat(64)).unwrap();
    assert!(matches!(f.sink.commit(&m).await, Err(Error::Invalid(_))));
    let loc = stage(&f.sink, &g, &attempt("a", 1), &[batch(0..2)]).await;
    let mut m2 = manifest(
        &f.sink,
        plan(&g, LoadMode::Append, Expected::Cursor(None), None),
        &[loc],
    )
    .await;
    m2.format = 9;
    let err = f.sink.commit(&m2).await.unwrap_err();
    assert!(
        matches!(&err, Error::Invalid(s) if s.contains("does not match its generation")),
        "{err:?}"
    );
    assert_eq!(f.sink.metadata_location().await.unwrap(), None);
}

#[tokio::test]
async fn the_first_manifest_of_a_generation_is_the_one_that_publishes() {
    // A commit wrote its manifest and died before the metadata file; the data
    // task was then cleared and rerun, and the commit retried with the new
    // marker. The earlier manifest is still complete and wins.
    let f = fixture(WriterOptions::default());
    let g = generation("r1");
    let first = stage(&f.sink, &g, &attempt("a", 1), &[batch(0..10)]).await;
    let m1 = manifest(
        &f.sink,
        plan(&g, LoadMode::Append, Expected::Cursor(None), Some("10")),
        &[first],
    )
    .await;
    let body = serde_json::to_vec(&m1).unwrap();
    let mpath = Path::from(format!(
        "lake/orders/_dexaflow/manifests/{}.json",
        m1.commit_id
    ));
    f.store.put(&mpath, body.into()).await.unwrap();
    let second = stage(&f.sink, &g, &attempt("a", 2), &[batch(0..10)]).await;
    let m2 = manifest(
        &f.sink,
        plan(&g, LoadMode::Append, Expected::Cursor(None), Some("10")),
        &[second],
    )
    .await;
    assert_ne!(m1.files, m2.files);
    assert_eq!(f.sink.commit(&m2).await.unwrap(), CommitOutcome::Applied);
    let visible: Vec<(String, u64, u64)> = f
        .sink
        .visible_files()
        .await
        .unwrap()
        .into_iter()
        .map(|t| (t.path, t.rows, t.bytes))
        .collect();
    let first: Vec<(String, u64, u64)> = m1
        .files
        .iter()
        .map(|t| (t.path.clone(), t.rows, t.bytes))
        .collect();
    assert_eq!(visible, first);
    assert_eq!(visible_ids(&f).await, (0..10).collect::<Vec<_>>());
    let other_plan = manifest(
        &f.sink,
        plan(&g, LoadMode::Append, Expected::Cursor(None), Some("11")),
        &[],
    )
    .await;
    // The generation is published: any later commit of it changes nothing.
    assert_eq!(
        f.sink.commit(&other_plan).await.unwrap(),
        CommitOutcome::AlreadyApplied
    );
}

#[tokio::test]
async fn an_unpublished_manifest_with_another_plan_is_refused() {
    let f = fixture(WriterOptions::default());
    let g = generation("r1");
    let m1 = Manifest::build(
        plan(&g, LoadMode::Append, Expected::Cursor(None), Some("10")),
        vec![],
    )
    .unwrap();
    let mpath = Path::from(format!(
        "lake/orders/_dexaflow/manifests/{}.json",
        m1.commit_id
    ));
    f.store
        .put(&mpath, serde_json::to_vec(&m1).unwrap().into())
        .await
        .unwrap();
    let m2 = Manifest::build(
        plan(&g, LoadMode::Append, Expected::Cursor(None), Some("99")),
        vec![],
    )
    .unwrap();
    assert!(
        matches!(f.sink.commit(&m2).await, Err(Error::Invalid(e)) if e.contains("another plan"))
    );
}

#[tokio::test]
async fn markers_are_read_only_from_their_own_attempt() {
    let f = fixture(WriterOptions::default());
    let g = generation("r1");
    let loc = stage(&f.sink, &g, &attempt("a", 1), &[batch(0..10)]).await;
    for bad in [
        "data/x/a/1.1/_done.json",
        "metadata/v1.metadata.json",
        "../../etc/passwd",
    ] {
        assert!(
            matches!(f.sink.read_marker(bad).await, Err(Error::Invalid(_))),
            "{bad}"
        );
    }
    let absent = loc.replace("/a/1.1/", "/a/2.1/");
    assert!(
        matches!(f.sink.read_marker(&absent).await, Err(Error::Invalid(e)) if e.contains("does not exist"))
    );
    // A marker copied under another attempt's name is refused.
    let marker = f.sink.read_marker(&loc).await.unwrap();
    let copy = loc.replace("/a/1.1/", "/a/3.1/");
    f.store
        .put(
            &f.sink.location(&copy).unwrap(),
            serde_json::to_vec(&marker).unwrap().into(),
        )
        .await
        .unwrap();
    assert!(
        matches!(f.sink.read_marker(&copy).await, Err(Error::Invalid(e)) if e.contains("another attempt"))
    );
    // A marker that lists a file outside its attempt is refused.
    let mut tampered = marker.clone();
    tampered.files[0].path = format!("data/{}/b/1.1/part-00000.parquet", g.key());
    f.store
        .put(
            &f.sink.location(&loc).unwrap(),
            serde_json::to_vec(&tampered).unwrap().into(),
        )
        .await
        .unwrap();
    assert!(
        matches!(f.sink.read_marker(&loc).await, Err(Error::Invalid(e)) if e.contains("outside"))
    );
    let mut sneaky = marker;
    sneaky.files[0].path = format!(
        "{}/../../b/1.1/part-00000.parquet",
        loc.trim_end_matches("/_done.json")
    );
    f.store
        .put(
            &f.sink.location(&loc).unwrap(),
            serde_json::to_vec(&sneaky).unwrap().into(),
        )
        .await
        .unwrap();
    assert!(f.sink.read_marker(&loc).await.is_err());
    let mut dotted = tampered;
    dotted.files[0].path = format!(
        "{}/part-00000/../../../b/1.1/part-00000.parquet",
        loc.trim_end_matches("/_done.json")
    );
    f.store
        .put(
            &f.sink.location(&loc).unwrap(),
            serde_json::to_vec(&dotted).unwrap().into(),
        )
        .await
        .unwrap();
    assert!(
        matches!(f.sink.read_marker(&loc).await, Err(Error::Invalid(e)) if e.contains("outside"))
    );
    f.store
        .put(
            &f.sink.location(&loc).unwrap(),
            PutPayload::from_static(b"{"),
        )
        .await
        .unwrap();
    assert!(matches!(
        f.sink.read_marker(&loc).await,
        Err(Error::Invalid(_))
    ));
}

#[tokio::test]
async fn a_marker_is_written_once() {
    let f = fixture(WriterOptions::default());
    let g = generation("r1");
    stage(&f.sink, &g, &attempt("a", 1), &[batch(0..1)]).await;
    let mut w = f
        .sink
        .open(&stream(), &g, &attempt("a", 1), schema())
        .await
        .unwrap();
    w.write(&batch(5..6)).await.unwrap();
    assert!(matches!(w.prepare().await, Err(Error::Store(_))));
}

#[tokio::test]
async fn cleanup_keeps_the_published_files_and_deletes_the_rest() {
    let f = fixture(small_files());
    let g = generation("r1");
    let dead = f
        .sink
        .open(&stream(), &g, &attempt("a", 1), schema())
        .await
        .unwrap();
    drop(dead);
    let orphan = stage(
        &f.sink,
        &g,
        &attempt("a", 1),
        &[batch(0..10), batch(10..20)],
    )
    .await;
    let live = stage(
        &f.sink,
        &g,
        &attempt("a", 2),
        &[batch(0..10), batch(10..20)],
    )
    .await;
    let m = manifest(
        &f.sink,
        plan(&g, LoadMode::Append, Expected::Cursor(None), None),
        &[live],
    )
    .await;
    let id = m.commit_id.clone();
    assert!(
        matches!(f.sink.cleanup(&g, &id).await, Err(Error::Invalid(e)) if e.contains("not published"))
    );
    f.sink.commit(&m).await.unwrap();
    // Another generation's staging is untouched.
    let other = stage(&f.sink, &generation("r2"), &attempt("a", 1), &[batch(0..1)]).await;
    let deleted = f.sink.cleanup(&g, &id).await.unwrap();
    assert_eq!(
        deleted, 4,
        "two orphan parts, the orphan marker, the live marker"
    );
    let mut want: Vec<String> = m
        .files
        .iter()
        .map(|x| format!("lake/orders/{}", x.path))
        .collect();
    want.sort();
    assert_eq!(
        names(&f.store, &format!("lake/orders/data/{}", g.key())).await,
        want
    );
    assert!(f.sink.read_marker(&orphan).await.is_err());
    assert!(f.sink.read_marker(&other).await.is_ok());
    assert_eq!(visible_ids(&f).await, (0..20).collect::<Vec<_>>());
    assert_eq!(f.sink.cleanup(&g, &id).await.unwrap(), 0);
    assert!(matches!(
        f.sink.cleanup(&generation("r2"), &id).await,
        Err(Error::Invalid(e)) if e.contains("another generation")
    ));
}

#[tokio::test]
async fn abort_discards_one_attempt_only() {
    let f = fixture(small_files());
    let g = generation("r1");
    let keep = stage(&f.sink, &g, &attempt("b", 1), &[batch(0..1)]).await;
    stage(&f.sink, &g, &attempt("a", 1), &[batch(0..1), batch(1..2)]).await;
    f.sink.abort(&g, &attempt("a", 1)).await.unwrap();
    assert_eq!(
        names(&f.store, &format!("lake/orders/data/{}/a", g.key()))
            .await
            .len(),
        0
    );
    assert!(f.sink.read_marker(&keep).await.is_ok());
}

#[tokio::test]
async fn an_aborted_writer_leaves_no_marker_and_no_finished_file() {
    let f = fixture(small_files());
    let g = generation("r1");
    let mut w = f
        .sink
        .open(&stream(), &g, &attempt("a", 1), schema())
        .await
        .unwrap();
    w.write(&batch(0..10)).await.unwrap();
    w.write(&batch(10..20)).await.unwrap();
    w.abort().await;
    assert_eq!(names(&f.store, "lake/orders/data").await.len(), 0);
    let big = fixture(WriterOptions::default());
    let mut w = big
        .sink
        .open(&stream(), &g, &attempt("a", 1), schema())
        .await
        .unwrap();
    w.write(&batch(0..10)).await.unwrap();
    w.abort().await;
    assert_eq!(names(&big.store, "lake/orders/data").await.len(), 0);
}

#[tokio::test]
async fn a_local_directory_works_as_the_store() {
    let dir = tempfile::tempdir().unwrap();
    let store: Arc<dyn ObjectStore> =
        Arc::new(object_store::local::LocalFileSystem::new_with_prefix(dir.path()).unwrap());
    let f = Fixture {
        sink: ParquetSink::new(
            Arc::clone(&store),
            Path::from("orders"),
            "mem://orders",
            small_files(),
        ),
        store,
    };
    let g = generation("scheduled__2026-12-26T00:00:00+00:00");
    let loc = stage(
        &f.sink,
        &g,
        &attempt("a", 1),
        &[batch(0..10), batch(10..20)],
    )
    .await;
    let m = manifest(
        &f.sink,
        plan(&g, LoadMode::Append, Expected::Cursor(None), Some("20")),
        &[loc],
    )
    .await;
    assert_eq!(f.sink.commit(&m).await.unwrap(), CommitOutcome::Applied);
    assert_eq!(
        f.sink.commit(&m).await.unwrap(),
        CommitOutcome::AlreadyApplied
    );
    assert_eq!(visible_ids(&f).await, (0..20).collect::<Vec<_>>());
    let results = futures::future::join_all((0..4).map(|i| {
        let g = generation(&format!("x{i}"));
        let sink = &f.sink;
        async move {
            let loc = stage(sink, &g, &attempt("a", 1), &[batch(20..30)]).await;
            let m = manifest(
                sink,
                plan(
                    &g,
                    LoadMode::Append,
                    Expected::Cursor(Some(Cursor("20".into()))),
                    Some("30"),
                ),
                &[loc],
            )
            .await;
            sink.commit(&m).await
        }
    }))
    .await;
    assert_eq!(
        results.iter().filter(|r| r.is_ok()).count(),
        1,
        "{results:?}"
    );
    assert_eq!(visible_ids(&f).await, (0..30).collect::<Vec<_>>());
}

#[tokio::test]
async fn a_malformed_metadata_file_is_refused() {
    let f = fixture(WriterOptions::default());
    let g = generation("r1");
    let loc = stage(&f.sink, &g, &attempt("a", 1), &[batch(0..3)]).await;
    let m = manifest(
        &f.sink,
        plan(&g, LoadMode::Append, Expected::Cursor(None), None),
        &[loc],
    )
    .await;
    f.sink.commit(&m).await.unwrap();
    let file = Path::from("lake/orders/metadata/v1.metadata.json");
    let good: serde_json::Value =
        serde_json::from_slice(&f.store.get(&file).await.unwrap().bytes().await.unwrap()).unwrap();
    let mut v1 = good.clone();
    v1["format-version"] = serde_json::json!(1);
    let mut bad_id = good.clone();
    bad_id["properties"]["dexaflow.commit-id"] = serde_json::json!("nope");
    for bad in [
        serde_json::to_vec(&v1).unwrap(),
        b"{".to_vec(),
        serde_json::to_vec(&bad_id).unwrap(),
    ] {
        f.store.put(&file, bad.into()).await.unwrap();
        assert!(
            matches!(f.sink.read_cursor().await, Err(Error::Invalid(_))),
            "{:?}",
            f.sink.read_cursor().await
        );
    }
}

#[tokio::test]
async fn an_unpublished_manifest_must_match_the_plan_field_by_field() {
    let g = generation("r1");
    let base = Manifest::build(
        plan(&g, LoadMode::Append, Expected::Cursor(None), Some("10")),
        vec![],
    )
    .unwrap();
    let mut variants = Vec::new();
    let mut changed = base.clone();
    changed.mode = LoadMode::Replace;
    variants.push(("mode", changed));
    let mut changed = base.clone();
    changed.expected = Expected::Cursor(Some(Cursor("1".into())));
    variants.push(("expected", changed));
    let mut changed = base.clone();
    changed.cursor_to = None;
    variants.push(("cursor_to", changed));
    let mut changed = base.clone();
    changed.generation.plan_epoch = 9;
    variants.push(("generation", changed));
    let mut changed = base.clone();
    changed.stream = StreamRef::new("tenant", "sales", "other").unwrap();
    variants.push(("stream", changed));
    let mut changed = base.clone();
    changed.commit_id = CommitId::parse(&"b".repeat(64)).unwrap();
    variants.push(("commit_id", changed));
    for (what, stored) in variants {
        let f = fixture(WriterOptions::default());
        let mpath = Path::from(format!(
            "lake/orders/_dexaflow/manifests/{}.json",
            base.commit_id
        ));
        f.store
            .put(&mpath, serde_json::to_vec(&stored).unwrap().into())
            .await
            .unwrap();
        let r = f.sink.commit(&base).await;
        assert!(
            matches!(&r, Err(Error::Invalid(e)) if e.contains("another plan")),
            "{what}: {r:?}"
        );
    }
}

#[tokio::test]
async fn an_earlier_manifest_is_checked_before_it_publishes() {
    let f = fixture(WriterOptions::default());
    let g = generation("r1");
    let first = stage(&f.sink, &g, &attempt("a", 1), &[batch(0..10)]).await;
    let m1 = manifest(
        &f.sink,
        plan(&g, LoadMode::Append, Expected::Cursor(None), None),
        &[first],
    )
    .await;
    let mpath = Path::from(format!(
        "lake/orders/_dexaflow/manifests/{}.json",
        m1.commit_id
    ));
    f.store
        .put(&mpath, serde_json::to_vec(&m1).unwrap().into())
        .await
        .unwrap();
    f.store
        .delete(&f.sink.location(&m1.files[0].path).unwrap())
        .await
        .unwrap();
    let second = stage(&f.sink, &g, &attempt("a", 2), &[batch(0..10)]).await;
    let m2 = manifest(
        &f.sink,
        plan(&g, LoadMode::Append, Expected::Cursor(None), None),
        &[second],
    )
    .await;
    let r = f.sink.commit(&m2).await;
    // The superseded attempt's file is gone (aborted or swept): this commit
    // id can never publish, and the error says what to do.
    let err = r.unwrap_err();
    assert!(
        matches!(&err, Error::Stale(e) if e.contains("missing")),
        "{err:?}"
    );
    assert!(!err.is_retryable());
    assert!(err.to_string().contains("clear the plan task"), "{err}");
    assert_eq!(f.sink.visible_files().await.unwrap().len(), 0);
}

#[tokio::test]
async fn a_marker_copied_under_another_task_or_generation_is_refused() {
    let f = fixture(WriterOptions::default());
    let g = generation("r1");
    let loc = stage(&f.sink, &g, &attempt("a", 1), &[batch(0..1)]).await;
    let body = f
        .store
        .get(&f.sink.location(&loc).unwrap())
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    let other_gen = generation("r2").key();
    for copy in [
        loc.replace("/a/1.1/", "/b/1.1/"),
        loc.replace(&g.key(), &other_gen),
    ] {
        f.store
            .put(&f.sink.location(&copy).unwrap(), body.clone().into())
            .await
            .unwrap();
        let r = f.sink.read_marker(&copy).await;
        assert!(
            matches!(&r, Err(Error::Invalid(e)) if e.contains("another attempt")),
            "{copy}: {r:?}"
        );
    }
}

/// Runs a rival commit, on the same store, the moment this sink has written
/// its manifest and before it appends to the log: the race of two commit
/// attempts on two pods, made deterministic.
struct Rival {
    sink: ParquetSink,
    manifest: std::sync::Mutex<Option<Manifest>>,
    at: dexaflow_engine_core::Step,
}

impl dexaflow_engine_core::StepObserver for Rival {
    fn reached(&self, step: dexaflow_engine_core::Step) {
        if step != self.at {
            return;
        }
        if let Some(m) = self.manifest.lock().unwrap().take() {
            let r = futures::executor::block_on(self.sink.commit(&m));
            assert_eq!(r.unwrap(), CommitOutcome::Applied);
        }
    }
}

async fn race(rival_generation: &Generation) -> (Fixture, Result<CommitOutcome, Error>) {
    race_at(
        rival_generation,
        dexaflow_engine_core::Step::ManifestWritten,
        Some("10"),
    )
    .await
}

/// Commits generation r1 while a rival commits `rival_generation` the
/// moment the first commit reaches `at`; both store `cursor`.
async fn race_at(
    rival_generation: &Generation,
    at: dexaflow_engine_core::Step,
    cursor: Option<&str>,
) -> (Fixture, Result<CommitOutcome, Error>) {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let plain = ParquetSink::new(
        Arc::clone(&store),
        Path::from("lake/orders"),
        "mem://lake/orders",
        WriterOptions::default(),
    );
    let g = generation("r1");
    let mine_loc = stage(&plain, &g, &attempt("a", 1), &[batch(0..10)]).await;
    let mine = manifest(
        &plain,
        plan(&g, LoadMode::Append, Expected::Cursor(None), cursor),
        &[mine_loc],
    )
    .await;
    let rival_loc = stage(&plain, rival_generation, &attempt("a", 7), &[batch(10..20)]).await;
    let rival = manifest(
        &plain,
        plan(
            rival_generation,
            LoadMode::Append,
            Expected::Cursor(None),
            cursor,
        ),
        &[rival_loc],
    )
    .await;
    let observer = Arc::new(Rival {
        sink: ParquetSink::new(
            Arc::clone(&store),
            Path::from("lake/orders"),
            "mem://lake/orders",
            WriterOptions::default(),
        ),
        manifest: std::sync::Mutex::new(Some(rival)),
        at,
    });
    let racing = ParquetSink::new(
        Arc::clone(&store),
        Path::from("lake/orders"),
        "mem://lake/orders",
        WriterOptions::default(),
    )
    .with_observer(observer);
    let r = racing.commit(&mine).await;
    (Fixture { store, sink: plain }, r)
}

#[tokio::test]
async fn losing_the_metadata_race_to_another_generation_is_a_conflict() {
    for at in [
        dexaflow_engine_core::Step::ManifestWritten,
        dexaflow_engine_core::Step::SnapshotWritten,
    ] {
        let (f, r) = race_at(&generation("r2"), at, Some("10")).await;
        assert!(matches!(r, Err(Error::Conflict)), "{at}: {r:?}");
        assert_eq!(metadata_versions(&f.store, "lake/orders").await, 1);
        assert_eq!(visible_ids(&f).await, (10..20).collect::<Vec<_>>());
    }
}

#[tokio::test]
async fn a_lost_race_whose_precondition_still_holds_publishes_on_the_winner() {
    // Appends without a cursor: the rival leaves the precondition true, so
    // the loser rebuilds its snapshot on the rival's and publishes after it.
    for at in [
        dexaflow_engine_core::Step::ManifestWritten,
        dexaflow_engine_core::Step::SnapshotWritten,
    ] {
        let (f, r) = race_at(&generation("r2"), at, None).await;
        assert_eq!(r.unwrap(), CommitOutcome::Applied, "{at}");
        assert_eq!(metadata_versions(&f.store, "lake/orders").await, 2);
        assert_eq!(visible_ids(&f).await, (0..20).collect::<Vec<_>>());
        let t = table(&f).await;
        let snaps = t["snapshots"].as_array().unwrap();
        assert_eq!(snaps[1]["parent-snapshot-id"], snaps[0]["snapshot-id"]);
        assert_eq!(snaps[1]["summary"]["total-data-files"], "2");
    }
}

#[tokio::test]
async fn losing_the_metadata_race_to_the_same_generation_is_already_applied() {
    let (f, r) = race(&generation("r1")).await;
    assert_eq!(r.unwrap(), CommitOutcome::AlreadyApplied);
    assert_eq!(metadata_versions(&f.store, "lake/orders").await, 1);
    // The first manifest written for the generation, this commit's, is the
    // one that published.
    assert_eq!(visible_ids(&f).await, (0..10).collect::<Vec<_>>());
}

#[derive(Default)]
struct Steps(std::sync::Mutex<Vec<String>>);

impl dexaflow_engine_core::StepObserver for Steps {
    fn reached(&self, step: dexaflow_engine_core::Step) {
        self.0.lock().unwrap().push(step.to_string());
    }
}

#[tokio::test]
async fn the_writer_and_the_publish_report_their_steps() {
    let steps = Arc::new(Steps::default());
    let sink = ParquetSink::new(
        Arc::new(InMemory::new()),
        Path::from("x"),
        "mem://x",
        small_files(),
    )
    .with_observer(steps.clone());
    let g = generation("r1");
    let loc = stage(
        &sink,
        &g,
        &attempt("a", 1),
        &[batch(0..1), batch(1..2), batch(2..3)],
    )
    .await;
    let m = manifest(
        &sink,
        plan(&g, LoadMode::Append, Expected::Cursor(None), None),
        &[loc],
    )
    .await;
    sink.commit(&m).await.unwrap();
    assert_eq!(
        *steps.0.lock().unwrap(),
        [
            "batch_written:0",
            "file_finished:0",
            "batch_written:1",
            "file_finished:1",
            "batch_written:2",
            "file_finished:2",
            "marker_written",
            "manifest_written",
            "snapshot_written",
            "published"
        ]
    );
}

#[tokio::test]
async fn a_file_rolls_only_once_it_reaches_the_target() {
    let target = 40 * 1024;
    let f = fixture(WriterOptions {
        target_file_bytes: target,
        max_row_group_bytes: 8 * 1024,
        ..WriterOptions::default()
    });
    let g = generation("r1");
    let batches: Vec<RecordBatch> = (0..40).map(|i| batch(i * 500..(i + 1) * 500)).collect();
    let loc = stage(&f.sink, &g, &attempt("a", 1), &batches).await;
    let marker = f.sink.read_marker(&loc).await.unwrap();
    let n = marker.files.len();
    assert!(
        n > 1 && n < batches.len() / 2,
        "{n} files for {} batches",
        batches.len()
    );
    for file in &marker.files[..n - 1] {
        assert!(
            file.bytes >= target,
            "{} has {} bytes",
            file.path,
            file.bytes
        );
    }
    assert_eq!(marker.files.iter().map(|x| x.rows).sum::<u64>(), 20_000);
}

#[derive(Default)]
struct ClockState {
    fixed: Option<SystemTime>,
    jump: Option<(u32, Duration)>,
}

/// A clock the test moves; unset, it reads the real time.
#[derive(Clone, Default)]
struct TestClock(Arc<std::sync::Mutex<ClockState>>);

impl TestClock {
    fn clock(&self) -> Clock {
        let c = Arc::clone(&self.0);
        Arc::new(move || {
            let mut st = c.lock().unwrap();
            if let Some((left, by)) = st.jump {
                if left == 0 {
                    st.jump = None;
                    st.fixed = Some(SystemTime::now() + by);
                } else {
                    st.jump = Some((left - 1, by));
                }
            }
            st.fixed.unwrap_or_else(SystemTime::now)
        })
    }
    fn set(&self, at: SystemTime) {
        self.0.lock().unwrap().fixed = Some(at);
    }
    fn later(&self, by: Duration) {
        self.set(SystemTime::now() + by);
    }
    /// Lets `reads` more reads see the current time, then moves it by `by`.
    fn jump_after(&self, reads: u32, by: Duration) {
        self.0.lock().unwrap().jump = Some((reads, by));
    }
}

fn clocked(options: WriterOptions) -> (Fixture, TestClock) {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let clock = TestClock::default();
    let sink = ParquetSink::new(
        Arc::clone(&store),
        Path::from("lake/orders"),
        "mem://lake/orders",
        options,
    )
    .with_clock(clock.clock());
    (Fixture { store, sink }, clock)
}

#[tokio::test]
async fn sweep_deletes_old_unreferenced_staging_only() {
    let (f, clock) = clocked(small_files());
    let g = generation("r1");
    let orphan = stage(&f.sink, &g, &attempt("a", 1), &[batch(0..1)]).await;
    let live = stage(&f.sink, &g, &attempt("a", 2), &[batch(0..1)]).await;
    let m = manifest(
        &f.sink,
        plan(&g, LoadMode::Append, Expected::Cursor(None), None),
        &[live],
    )
    .await;
    f.sink.commit(&m).await.unwrap();
    assert_eq!(
        f.sink.sweep().await.unwrap(),
        0,
        "nothing is older than the retention"
    );
    clock.later(DEFAULT_RETENTION + Duration::from_secs(60));
    let deleted = f.sink.sweep().await.unwrap();
    assert_eq!(deleted, 3, "orphan part, orphan marker, live marker");
    assert!(f.sink.read_marker(&orphan).await.is_err());
    assert_eq!(visible_ids(&f).await, vec![0]);
}

#[tokio::test]
async fn sweep_deletes_a_probe_object_a_plan_left_once_it_is_older_than_the_retention() {
    // A plan that dies between the probe's create and its delete leaves it.
    let (f, clock) = clocked(WriterOptions::default());
    let probe = Path::from("lake/orders/_dexaflow/probe/r1.1.7");
    f.store.put(&probe, "1".into()).await.unwrap();
    assert_eq!(f.sink.sweep().await.unwrap(), 0, "a young probe stays");
    assert!(f.store.head(&probe).await.is_ok());
    clock.later(DEFAULT_RETENTION + Duration::from_secs(60));
    assert_eq!(f.sink.sweep().await.unwrap(), 1);
    assert!(f.store.head(&probe).await.is_err());
}

#[tokio::test]
async fn sweep_keeps_an_object_modified_exactly_at_the_cutoff() {
    let (f, clock) = clocked(WriterOptions::default());
    let loc = stage(&f.sink, &generation("r1"), &attempt("a", 1), &[]).await;
    let meta = f.store.head(&f.sink.location(&loc).unwrap()).await.unwrap();
    let at = SystemTime::from(meta.last_modified);
    clock.set(at + DEFAULT_RETENTION);
    assert_eq!(f.sink.sweep().await.unwrap(), 0);
    clock.set(at + DEFAULT_RETENTION + Duration::from_millis(1));
    assert_eq!(f.sink.sweep().await.unwrap(), 1);
}

#[tokio::test]
async fn a_due_sweep_runs_once_per_interval_and_reclaims_what_aged_out() {
    let (f, clock) = clocked(small_files());
    let g = generation("r1");
    let orphan = stage(&f.sink, &g, &attempt("a", 1), &[batch(0..1)]).await;
    // The first call has no record of a sweep: it runs, and records one.
    assert_eq!(f.sink.sweep_if_due().await.unwrap(), Some(0));
    assert_eq!(f.sink.sweep_if_due().await.unwrap(), None, "just ran");
    // The test clock is set from now, and the record carries the store's
    // own time, so each step is an offset from the last sweep.
    clock.later(f.sink.sweep_interval() - Duration::from_secs(60));
    assert_eq!(f.sink.sweep_if_due().await.unwrap(), None, "not due yet");
    clock.later(f.sink.sweep_interval() + Duration::from_secs(60));
    assert_eq!(f.sink.sweep_if_due().await.unwrap(), Some(0), "due again");
    clock.later(DEFAULT_RETENTION + Duration::from_secs(60));
    assert_eq!(
        f.sink.sweep_if_due().await.unwrap(),
        Some(2),
        "the orphan part and its marker"
    );
    assert!(f.sink.read_marker(&orphan).await.is_err());
    assert!(
        names(&f.store, "lake/orders/_dexaflow")
            .await
            .iter()
            .any(|n| n.ends_with("_dexaflow/sweep")),
        "the record of the sweep stays"
    );
}

#[tokio::test]
async fn the_sink_contract_runs_the_due_sweep() {
    let (f, clock) = clocked(small_files());
    stage(&f.sink, &generation("r1"), &attempt("a", 1), &[batch(0..1)]).await;
    assert_eq!(Sink::maintain(&f.sink).await.unwrap(), Some(0));
    assert_eq!(Sink::maintain(&f.sink).await.unwrap(), None);
    clock.later(DEFAULT_RETENTION + Duration::from_secs(60));
    assert_eq!(Sink::maintain(&f.sink).await.unwrap(), Some(2));
}

#[tokio::test]
async fn the_sweep_interval_follows_the_retention() {
    let f = fixture(WriterOptions::default());
    assert_eq!(f.sink.sweep_interval(), Duration::from_hours(6));
    let short = fixture(WriterOptions::default())
        .sink
        .with_retention(MIN_RETENTION)
        .unwrap();
    assert_eq!(short.sweep_interval(), Duration::from_hours(1));
    let long = fixture(WriterOptions::default())
        .sink
        .with_retention(Duration::from_hours(90 * 24))
        .unwrap();
    assert_eq!(long.sweep_interval(), Duration::from_hours(24));
}

#[tokio::test]
async fn the_retention_has_a_floor() {
    let f = fixture(WriterOptions::default());
    let short = f
        .sink
        .with_retention(MIN_RETENTION - Duration::from_secs(1));
    assert!(matches!(short, Err(Error::Invalid(e)) if e.contains("floor")));
    let g = fixture(WriterOptions::default());
    assert!(g.sink.with_retention(MIN_RETENTION).is_ok());
}

#[tokio::test]
async fn sweep_reclaims_replaced_generations_once_they_age_out() {
    let (f, clock) = clocked(WriterOptions::default());
    let g1 = generation("r1");
    let l1 = stage(&f.sink, &g1, &attempt("a", 1), &[batch(0..10)]).await;
    let m1 = manifest(
        &f.sink,
        plan(&g1, LoadMode::Replace, Expected::Replaces(None), None),
        &[l1],
    )
    .await;
    f.sink.commit(&m1).await.unwrap();
    let g2 = generation("r2");
    let l2 = stage(&f.sink, &g2, &attempt("a", 1), &[batch(10..20)]).await;
    let m2 = manifest(
        &f.sink,
        plan(
            &g2,
            LoadMode::Replace,
            Expected::Replaces(Some(m1.commit_id.clone())),
            None,
        ),
        &[l2],
    )
    .await;
    f.sink.commit(&m2).await.unwrap();
    // Within the retention the replaced generation stays.
    clock.later(DEFAULT_RETENTION - Duration::from_secs(60));
    f.sink.sweep().await.unwrap();
    assert!(
        f.store
            .head(&f.sink.location(&m1.files[0].path).unwrap())
            .await
            .is_ok()
    );
    // Past it, its data and its engine manifest go; the visible generation
    // and its record stay.
    clock.later(DEFAULT_RETENTION + Duration::from_secs(60));
    f.sink.sweep().await.unwrap();
    assert!(
        f.store
            .head(&f.sink.location(&m1.files[0].path).unwrap())
            .await
            .is_err()
    );
    assert_eq!(visible_ids(&f).await, (10..20).collect::<Vec<_>>());
    assert_eq!(
        f.sink.status(&m1.commit_id).await.unwrap(),
        CommitStatus::Applied
    );
    assert_eq!(
        names(&f.store, "lake/orders/_dexaflow/manifests")
            .await
            .len(),
        1
    );
    // A late rerun of the old commit changes nothing.
    assert_eq!(
        f.sink.commit(&m1).await.unwrap(),
        CommitOutcome::AlreadyApplied
    );
    assert_eq!(visible_ids(&f).await, (10..20).collect::<Vec<_>>());
}

#[tokio::test]
async fn sweep_keeps_the_files_of_a_young_manifest_that_is_not_logged_yet() {
    let (f, clock) = clocked(WriterOptions::default());
    let g = generation("r1");
    let loc = stage(&f.sink, &g, &attempt("a", 1), &[batch(0..10)]).await;
    let m = manifest(
        &f.sink,
        plan(&g, LoadMode::Append, Expected::Cursor(None), None),
        &[loc],
    )
    .await;
    let mpath = Path::from(format!(
        "lake/orders/_dexaflow/manifests/{}.json",
        m.commit_id
    ));
    f.store
        .put(&mpath, serde_json::to_vec(&m).unwrap().into())
        .await
        .unwrap();
    // The data files are old but the manifest that lists them is young.
    let file = f
        .store
        .head(&f.sink.location(&m.files[0].path).unwrap())
        .await
        .unwrap();
    let manifest_at = SystemTime::from(f.store.head(&mpath).await.unwrap().last_modified);
    clock.set(manifest_at + DEFAULT_RETENTION);
    assert!(SystemTime::from(file.last_modified) <= manifest_at);
    f.sink.sweep().await.unwrap();
    assert!(
        f.store
            .head(&f.sink.location(&m.files[0].path).unwrap())
            .await
            .is_ok()
    );
    // Once the manifest is older than the retention it can never publish,
    // and its files go.
    clock.set(manifest_at + DEFAULT_RETENTION + Duration::from_secs(1));
    f.sink.sweep().await.unwrap();
    assert!(
        f.store
            .head(&f.sink.location(&m.files[0].path).unwrap())
            .await
            .is_err()
    );
}

/// Runs a sweep the moment the commit has written its manifest, before it
/// verifies the files and appends to the log, with the clock set by `jump`.
struct SweepMidCommit {
    sink: ParquetSink,
    clock: TestClock,
    jump: Option<Duration>,
    deleted: std::sync::Mutex<Option<u64>>,
}

impl dexaflow_engine_core::StepObserver for SweepMidCommit {
    fn reached(&self, step: dexaflow_engine_core::Step) {
        if step != dexaflow_engine_core::Step::ManifestWritten {
            return;
        }
        if let Some(j) = self.jump {
            self.clock.later(j);
        }
        let n = futures::executor::block_on(self.sink.sweep()).unwrap();
        *self.deleted.lock().unwrap() = Some(n);
    }
}

async fn sweep_mid_commit(
    jump: Option<Duration>,
) -> (Fixture, Arc<SweepMidCommit>, Result<CommitOutcome, Error>) {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let clock = TestClock::default();
    let make = || {
        ParquetSink::new(
            Arc::clone(&store),
            Path::from("lake/orders"),
            "mem://lake/orders",
            small_files(),
        )
        .with_clock(clock.clock())
    };
    let plain = make();
    let g = generation("r1");
    stage(&plain, &g, &attempt("a", 1), &[batch(0..10)]).await;
    let live = stage(&plain, &g, &attempt("a", 2), &[batch(0..10), batch(10..20)]).await;
    let m = manifest(
        &plain,
        plan(&g, LoadMode::Append, Expected::Cursor(None), Some("20")),
        &[live],
    )
    .await;
    let observer = Arc::new(SweepMidCommit {
        sink: make(),
        clock: clock.clone(),
        jump,
        deleted: std::sync::Mutex::new(None),
    });
    let committing = make().with_observer(observer.clone());
    let r = committing.commit(&m).await;
    (Fixture { store, sink: plain }, observer, r)
}

#[tokio::test]
async fn a_sweep_between_the_manifest_and_the_log_spares_what_the_commit_publishes() {
    let (f, observer, r) = sweep_mid_commit(Some(DEFAULT_RETENTION / 4)).await;
    assert_eq!(*observer.deleted.lock().unwrap(), Some(0));
    assert_eq!(r.unwrap(), CommitOutcome::Applied);
    assert_eq!(visible_ids(&f).await, (0..20).collect::<Vec<_>>());
}

#[tokio::test]
async fn a_commit_frozen_past_the_retention_refuses_rather_than_publish_missing_files() {
    // The sweep runs as if the commit had been frozen past the retention:
    // it deletes the files. The commit then refuses; nothing is published
    // with a missing file.
    let (f, observer, r) =
        sweep_mid_commit(Some(DEFAULT_RETENTION + Duration::from_secs(60))).await;
    assert!(observer.deleted.lock().unwrap().is_some_and(|n| n > 0));
    let err = r.unwrap_err();
    assert!(matches!(err, Error::Stale(_)), "{err:?}");
    assert_eq!(f.sink.visible_files().await.unwrap().len(), 0);
    assert!(f.sink.read_cursor().await.unwrap().is_none());
}

#[tokio::test]
async fn a_commit_refuses_files_or_a_manifest_older_than_the_publish_window() {
    let (f, clock) = clocked(WriterOptions::default());
    let g = generation("r1");
    let loc = stage(&f.sink, &g, &attempt("a", 1), &[batch(0..10)]).await;
    let m = manifest(
        &f.sink,
        plan(&g, LoadMode::Append, Expected::Cursor(None), None),
        &[loc],
    )
    .await;
    clock.later(DEFAULT_RETENTION / 2 + Duration::from_secs(60));
    let r = f.sink.commit(&m).await;
    assert!(
        matches!(&r, Err(Error::Stale(e)) if e.contains("publish window") && e.contains("file")),
        "{r:?}"
    );
    // The manifest is written now; later it is too old itself.
    clock.later(DEFAULT_RETENTION);
    let r = f.sink.commit(&m).await;
    assert!(
        matches!(&r, Err(Error::Stale(e)) if e.contains("manifest")),
        "{r:?}"
    );
    assert_eq!(f.sink.visible_files().await.unwrap().len(), 0);
}

/// Freezes the commit right after it verified its files: the clock jumps on
/// the read that follows the verification (one read per file, then the
/// verification time).
struct FreezeAfterVerify {
    clock: TestClock,
    files: u32,
}

impl dexaflow_engine_core::StepObserver for FreezeAfterVerify {
    fn reached(&self, step: dexaflow_engine_core::Step) {
        if step == dexaflow_engine_core::Step::ManifestWritten {
            self.clock.jump_after(
                self.files + 1,
                DEFAULT_RETENTION / 4 + Duration::from_secs(60),
            );
        }
    }
}

#[tokio::test]
async fn a_commit_frozen_after_its_verification_does_not_append() {
    let (f, clock) = clocked(WriterOptions::default());
    let g = generation("r1");
    let loc = stage(&f.sink, &g, &attempt("a", 1), &[batch(0..10)]).await;
    let m = manifest(
        &f.sink,
        plan(&g, LoadMode::Append, Expected::Cursor(None), None),
        &[loc],
    )
    .await;
    let frozen = ParquetSink::new(
        Arc::clone(&f.store),
        Path::from("lake/orders"),
        "mem://lake/orders",
        WriterOptions::default(),
    )
    .with_clock(clock.clock())
    .with_observer(Arc::new(FreezeAfterVerify {
        clock: clock.clone(),
        files: 1,
    }));
    let r = frozen.commit(&m).await;
    assert!(
        matches!(&r, Err(Error::Stale(e)) if e.contains("verified")),
        "{r:?}"
    );
    assert!(f.sink.read_cursor().await.unwrap().is_none());
}

#[tokio::test]
async fn only_the_current_metadata_file_is_read() {
    let f = fixture(WriterOptions::default());
    for (i, run) in ["r0", "r1"].into_iter().enumerate() {
        let g = generation(run);
        let loc = stage(&f.sink, &g, &attempt("a", 1), &[batch(0..3)]).await;
        let cursor = (i > 0).then(|| "c0".to_owned());
        let m = manifest(
            &f.sink,
            plan(
                &g,
                LoadMode::Append,
                Expected::Cursor(cursor.map(Cursor)),
                Some(&format!("c{i}")),
            ),
            &[loc],
        )
        .await;
        f.sink.commit(&m).await.unwrap();
    }
    // Version 1 is unreadable: nothing that only needs the head opens it.
    f.store
        .put(
            &Path::from("lake/orders/metadata/v1.metadata.json"),
            PutPayload::from_static(b"{"),
        )
        .await
        .unwrap();
    assert_eq!(
        f.sink.read_cursor().await.unwrap().and_then(|h| h.cursor),
        Some(Cursor("c1".into()))
    );
    let s = StreamRef::new("tenant", "sales", "orders").unwrap();
    assert_eq!(
        f.sink
            .status(&CommitId::of(&s, &generation("r0")))
            .await
            .unwrap(),
        CommitStatus::Applied
    );
    assert_eq!(
        f.sink.metadata_location().await.unwrap().as_deref(),
        Some("mem://lake/orders/metadata/v2.metadata.json")
    );
    assert_eq!(visible_ids(&f).await, [0, 0, 1, 1, 2, 2]);
}

#[test]
fn the_retention_defaults_to_a_week_with_a_day_floor() {
    assert_eq!(DEFAULT_RETENTION, Duration::from_hours(168));
    assert_eq!(MIN_RETENTION, Duration::from_hours(24));
}

#[tokio::test]
async fn a_file_exactly_at_the_publish_window_still_publishes() {
    for (extra, publishes) in [(Duration::ZERO, true), (Duration::from_millis(1), false)] {
        let (f, clock) = clocked(WriterOptions::default());
        let g = generation("r1");
        let loc = stage(&f.sink, &g, &attempt("a", 1), &[batch(0..10)]).await;
        let m = manifest(
            &f.sink,
            plan(&g, LoadMode::Append, Expected::Cursor(None), None),
            &[loc],
        )
        .await;
        let at = SystemTime::from(
            f.store
                .head(&f.sink.location(&m.files[0].path).unwrap())
                .await
                .unwrap()
                .last_modified,
        );
        clock.set(at + DEFAULT_RETENTION / 2 + extra);
        let r = f.sink.commit(&m).await;
        assert_eq!(r.is_ok(), publishes, "{extra:?}: {r:?}");
    }
}

// ------------------------------------------------------------ the table

/// The current table metadata as JSON.
async fn table(f: &Fixture) -> serde_json::Value {
    let uri = f.sink.metadata_location().await.unwrap().unwrap();
    let rel = uri.strip_prefix("mem://").unwrap();
    serde_json::from_slice(
        &f.store
            .get(&Path::from(rel))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap(),
    )
    .unwrap()
}

/// The manifest list of the current snapshot, as (path, added, existing,
/// deleted) per manifest.
async fn manifest_list(f: &Fixture) -> Vec<(String, i32, i32, i32)> {
    use apache_avro::types::Value;
    let t = table(f).await;
    let current = t["current-snapshot-id"].as_i64().unwrap();
    let snap = t["snapshots"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["snapshot-id"].as_i64() == Some(current))
        .unwrap();
    let rel = snap["manifest-list"]
        .as_str()
        .unwrap()
        .strip_prefix("mem://")
        .unwrap()
        .to_owned();
    let bytes = f
        .store
        .get(&Path::from(rel))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    let mut out = Vec::new();
    for v in apache_avro::Reader::new(&bytes[..]).unwrap() {
        let Value::Record(fields) = v.unwrap() else {
            panic!()
        };
        let get = |n: &str| fields.iter().find(|(k, _)| k == n).unwrap().1.clone();
        let int = |n: &str| match get(n) {
            Value::Int(i) => i,
            other => panic!("{other:?}"),
        };
        let Value::String(path) = get("manifest_path") else {
            panic!()
        };
        out.push((
            path,
            int("added_files_count"),
            int("existing_files_count"),
            int("deleted_files_count"),
        ));
    }
    out
}

/// The records of the Avro file at `uri`, as JSON.
async fn avro_records(f: &Fixture, uri: &str) -> Vec<serde_json::Value> {
    let rel = uri.strip_prefix("mem://").unwrap();
    let bytes = f
        .store
        .get(&Path::from(rel))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    apache_avro::Reader::new(&bytes[..])
        .unwrap()
        .map(|v| serde_json::Value::try_from(v.unwrap()).unwrap())
        .collect()
}

/// The manifest list records of the current snapshot.
async fn current_list(f: &Fixture) -> Vec<serde_json::Value> {
    let t = table(f).await;
    let current = t["current-snapshot-id"].clone();
    let snap = t["snapshots"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["snapshot-id"] == current)
        .unwrap()
        .clone();
    avro_records(f, snap["manifest-list"].as_str().unwrap()).await
}

async fn publish(f: &Fixture, run: &str, mode: LoadMode, ids: std::ops::Range<i64>) -> Manifest {
    let g = generation(run);
    let loc = stage(&f.sink, &g, &attempt("a", 1), &[batch(ids)]).await;
    let head = f.sink.read_cursor().await.unwrap();
    let expected = match mode {
        LoadMode::Replace => Expected::Replaces(head.map(|h| h.commit_id)),
        LoadMode::Append | LoadMode::Merge => Expected::Cursor(head.and_then(|h| h.cursor)),
    };
    let m = manifest(&f.sink, plan(&g, mode, expected, Some(run)), &[loc]).await;
    assert_eq!(f.sink.commit(&m).await.unwrap(), CommitOutcome::Applied);
    m
}

#[tokio::test]
async fn a_commit_never_moves_the_hint_behind_a_newer_publish() {
    // The rival publishes version 2 and announces it the moment the first
    // commit has published version 1, before that commit announces.
    let (f, mine) = race_at(
        &generation("r2"),
        dexaflow_engine_core::Step::Published,
        None,
    )
    .await;
    assert_eq!(mine.unwrap(), CommitOutcome::Applied);
    let hint = f
        .store
        .get(&Path::from("lake/orders/metadata/version-hint.text"))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert_eq!(&hint[..], b"2");
}

#[tokio::test]
async fn a_long_cursor_is_kept_in_the_engine_manifest_and_checked_by_digest() {
    let f = fixture(WriterOptions::default());
    let long = |c: char| "p".repeat(5000) + &c.to_string();
    let g1 = generation("r1");
    let l1 = stage(&f.sink, &g1, &attempt("a", 1), &[batch(0..2)]).await;
    let m1 = manifest(
        &f.sink,
        plan(
            &g1,
            LoadMode::Append,
            Expected::Cursor(None),
            Some(&long('a')),
        ),
        &[l1],
    )
    .await;
    f.sink.commit(&m1).await.unwrap();
    let t = table(&f).await;
    assert!(t["properties"].get("dexaflow.cursor").is_none());
    assert_eq!(
        t["properties"]["dexaflow.cursor-sha256"]
            .as_str()
            .unwrap()
            .len(),
        64
    );
    let head = f.sink.read_cursor().await.unwrap().unwrap();
    assert_eq!(head.cursor, Some(Cursor(long('a'))));
    assert_eq!(head.commit_id, m1.commit_id);
    // The precondition compares the whole value through its digest.
    let g2 = generation("r2");
    let l2 = stage(&f.sink, &g2, &attempt("a", 1), &[batch(2..4)]).await;
    let stale = manifest(
        &f.sink,
        plan(
            &g2,
            LoadMode::Append,
            Expected::Cursor(Some(Cursor(long('b')))),
            Some(&long('c')),
        ),
        std::slice::from_ref(&l2),
    )
    .await;
    assert!(matches!(f.sink.commit(&stale).await, Err(Error::Conflict)));
    let g3 = generation("r3");
    let l3 = stage(&f.sink, &g3, &attempt("a", 1), &[batch(2..4)]).await;
    let m3 = manifest(
        &f.sink,
        plan(
            &g3,
            LoadMode::Append,
            Expected::Cursor(Some(Cursor(long('a')))),
            Some("short"),
        ),
        &[l3],
    )
    .await;
    assert_eq!(f.sink.commit(&m3).await.unwrap(), CommitOutcome::Applied);
    assert_eq!(
        f.sink.read_cursor().await.unwrap().unwrap().cursor,
        Some(Cursor("short".into()))
    );
    assert_eq!(visible_ids(&f).await, [0, 1, 2, 3]);
}

#[tokio::test]
async fn a_long_cursor_whose_manifest_changed_or_vanished_is_refused() {
    let f = fixture(WriterOptions::default());
    let g = generation("r1");
    let loc = stage(&f.sink, &g, &attempt("a", 1), &[batch(0..2)]).await;
    let m = manifest(
        &f.sink,
        plan(
            &g,
            LoadMode::Append,
            Expected::Cursor(None),
            Some(&"q".repeat(4097)),
        ),
        &[loc],
    )
    .await;
    f.sink.commit(&m).await.unwrap();
    let rel = Path::from(format!(
        "lake/orders/_dexaflow/manifests/{}.json",
        m.commit_id
    ));
    let mut tampered = m.clone();
    tampered.cursor_to = Some(Cursor("q".repeat(4098)));
    f.store
        .put(&rel, serde_json::to_vec(&tampered).unwrap().into())
        .await
        .unwrap();
    let err = f.sink.read_cursor().await.unwrap_err();
    assert!(
        matches!(&err, Error::Invalid(s) if s.contains("does not hold the cursor")),
        "{err:?}"
    );
    f.store.delete(&rel).await.unwrap();
    let err = f.sink.read_cursor().await.unwrap_err();
    assert!(
        matches!(&err, Error::Invalid(s) if s.contains("is missing")),
        "{err:?}"
    );
}

#[tokio::test]
async fn snapshots_chain_and_carry_the_commit_and_the_cursor() {
    let f = fixture(WriterOptions::default());
    let m1 = publish(&f, "r1", LoadMode::Append, 0..5).await;
    let m2 = publish(&f, "r2", LoadMode::Append, 5..8).await;
    let t = table(&f).await;
    assert_eq!(t["format-version"], 2);
    assert_eq!(t["location"], "mem://lake/orders");
    assert_eq!(t["last-sequence-number"], 2);
    assert_eq!(t["properties"]["dexaflow.commit-id"], m2.commit_id.as_str());
    assert_eq!(t["properties"]["dexaflow.cursor"], "r2");
    let snaps = t["snapshots"].as_array().unwrap();
    assert_eq!(snaps.len(), 2);
    assert_eq!(
        snaps[0]["summary"]["dexaflow.commit-id"],
        m1.commit_id.as_str()
    );
    assert_eq!(snaps[1]["parent-snapshot-id"], snaps[0]["snapshot-id"]);
    assert_eq!(snaps[1]["sequence-number"], 2);
    let list = current_list(&f).await;
    let seqs: Vec<_> = list
        .iter()
        .map(|m| {
            (
                m["sequence_number"].clone(),
                m["min_sequence_number"].clone(),
            )
        })
        .collect();
    assert_eq!(seqs, [(2.into(), 2.into()), (1.into(), 1.into())]);
    assert_eq!(snaps[1]["summary"]["operation"], "append");
    assert_eq!(snaps[1]["summary"]["total-records"], "8");
    assert_eq!(snaps[1]["summary"]["total-data-files"], "2");
    assert_eq!(t["metadata-log"].as_array().unwrap().len(), 1);
    assert_eq!(t["refs"]["main"]["snapshot-id"], t["current-snapshot-id"]);
    let hint = f
        .store
        .get(&Path::from("lake/orders/metadata/version-hint.text"))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert_eq!(&hint[..], b"2");
}

#[tokio::test]
async fn a_replace_records_what_it_removes_and_the_next_append_forgets_it() {
    let f = fixture(small_files());
    let g = generation("r1");
    let loc = stage(
        &f.sink,
        &g,
        &attempt("a", 1),
        &[batch(0..2), batch(2..4), batch(4..6)],
    )
    .await;
    let m = manifest(
        &f.sink,
        plan(&g, LoadMode::Append, Expected::Cursor(None), None),
        &[loc],
    )
    .await;
    f.sink.commit(&m).await.unwrap();
    assert_eq!(
        manifest_list(&f)
            .await
            .iter()
            .map(|m| m.1)
            .collect::<Vec<_>>(),
        [3]
    );
    let r2 = publish(&f, "r2", LoadMode::Replace, 10..12).await;
    let list = manifest_list(&f).await;
    assert_eq!(list.len(), 2, "{list:?}");
    assert_eq!((list[0].1, list[0].2, list[0].3), (1, 0, 0));
    assert_eq!((list[1].1, list[1].2, list[1].3), (0, 0, 3));
    assert!(list[1].0.ends_with("-v1-d0.avro"), "{}", list[1].0);
    let current = table(&f).await["current-snapshot-id"].clone();
    let gone = avro_records(&f, &list[1].0).await;
    assert_eq!(gone.len(), 3);
    for e in &gone {
        assert_eq!(e["status"], 2, "{e}");
        assert_eq!(e["snapshot_id"], current, "{e}");
        assert_eq!(e["sequence_number"], 1, "{e}");
    }
    let t = table(&f).await;
    let summary = &t["snapshots"][1]["summary"];
    assert_eq!(summary["operation"], "overwrite");
    assert_eq!(summary["deleted-data-files"], "3");
    assert_eq!(summary["deleted-records"], "6");
    assert_eq!(summary["total-data-files"], "1");
    assert_eq!(visible_ids(&f).await, [10, 11]);
    publish(&f, "r3", LoadMode::Append, 20..21).await;
    let list = manifest_list(&f).await;
    assert_eq!(
        list.iter().map(|m| (m.1, m.3)).collect::<Vec<_>>(),
        [(1, 0), (1, 0)]
    );
    assert!(list[1].0.contains(r2.commit_id.as_str()));
    assert_eq!(visible_ids(&f).await, [10, 11, 20]);
}

#[tokio::test]
async fn appends_merge_their_manifests_past_one_hundred() {
    let f = fixture(WriterOptions::default());
    for i in 0..100 {
        publish(&f, &format!("r{i:03}"), LoadMode::Append, i..i + 1).await;
    }
    assert_eq!(manifest_list(&f).await.len(), 100);
    publish(&f, "r100", LoadMode::Append, 100..101).await;
    let list = manifest_list(&f).await;
    assert_eq!(list.len(), 2, "{list:?}");
    assert_eq!((list[0].1, list[0].2), (1, 0));
    assert_eq!((list[1].1, list[1].2), (0, 100));
    assert!(list[1].0.ends_with("-v100-merged.avro"), "{}", list[1].0);
    let merged = avro_records(&f, &list[1].0).await;
    assert_eq!(merged.len(), 100);
    assert!(merged.iter().all(|e| e["status"] == 0), "{:?}", merged[0]);
    let summary = &table(&f).await["snapshots"][100]["summary"];
    assert_eq!(summary["total-records"], "101");
    assert_eq!(summary["total-data-files"], "101");
    publish(&f, "r101", LoadMode::Append, 101..102).await;
    assert_eq!(manifest_list(&f).await.len(), 3);
    assert_eq!(visible_ids(&f).await, (0..102).collect::<Vec<_>>());
    assert_eq!(
        table(&f).await["snapshots"][101]["summary"]["total-data-files"],
        "102"
    );
}

/// Sets the modification time of every file under `dir` to `at`.
fn age_everything(dir: &std::path::Path, at: SystemTime) {
    for e in std::fs::read_dir(dir).unwrap() {
        let p = e.unwrap().path();
        if p.is_dir() {
            age_everything(&p, at);
        } else {
            std::fs::File::options()
                .write(true)
                .open(&p)
                .unwrap()
                .set_modified(at)
                .unwrap();
        }
    }
}

#[tokio::test]
async fn old_snapshots_expire_and_the_sweep_then_reclaims_their_files() {
    let dir = tempfile::tempdir().unwrap();
    let store: Arc<dyn ObjectStore> =
        Arc::new(object_store::local::LocalFileSystem::new_with_prefix(dir.path()).unwrap());
    let clock = TestClock::default();
    let f = Fixture {
        sink: ParquetSink::new(
            Arc::clone(&store),
            Path::from("lake/orders"),
            "mem://lake/orders",
            WriterOptions::default(),
        )
        .with_clock(clock.clock()),
        store,
    };
    // Two publishes a retention and an hour ago.
    let then = SystemTime::now() - DEFAULT_RETENTION - Duration::from_secs(3600);
    clock.set(then);
    let m1 = publish(&f, "r1", LoadMode::Append, 0..3).await;
    let m2 = publish(&f, "r2", LoadMode::Replace, 3..6).await;
    let old_list = table(&f).await["snapshots"][0]["manifest-list"]
        .as_str()
        .unwrap()
        .to_owned();
    age_everything(dir.path(), then);
    clock.set(SystemTime::now());
    // The replaced snapshot is expired for the sweep before any publish
    // drops it from the metadata; the current one never is.
    assert!(f.sink.sweep().await.unwrap() > 0);
    let gone = |p: String| {
        let p = Path::from(p.strip_prefix("mem://").unwrap_or(&p).to_owned());
        let s = Arc::clone(&f.store);
        async move { s.head(&p).await.is_err() }
    };
    assert!(gone(format!("lake/orders/{}", m1.files[0].path)).await);
    assert!(gone(old_list).await);
    assert!(!gone(format!("lake/orders/{}", m2.files[0].path)).await);
    assert_eq!(visible_ids(&f).await, [3, 4, 5]);
    // The next publish drops both old snapshots from the metadata. The
    // sweep already took the engine manifest of the expired one; the
    // current snapshot's and the new one stay.
    publish(&f, "r3", LoadMode::Append, 6..7).await;
    let t = table(&f).await;
    assert_eq!(t["snapshots"].as_array().unwrap().len(), 1);
    assert_eq!(t["snapshot-log"].as_array().unwrap().len(), 1);
    assert_eq!(
        f.sink.status(&m1.commit_id).await.unwrap(),
        CommitStatus::Absent
    );
    assert_eq!(visible_ids(&f).await, [3, 4, 5, 6]);
    assert_eq!(
        names(&f.store, "lake/orders/_dexaflow/manifests")
            .await
            .len(),
        2
    );
    // A rerun of the expired commit cannot publish again.
    assert!(matches!(
        f.sink.commit(&m1).await,
        Err(Error::Conflict | Error::Stale(_))
    ));
    // Old metadata versions go with the sweep (the first one took v1); the
    // current one stays.
    assert_eq!(metadata_versions(&f.store, "lake/orders").await, 2);
    f.sink.sweep().await.unwrap();
    assert_eq!(metadata_versions(&f.store, "lake/orders").await, 1);
    assert_eq!(visible_ids(&f).await, [3, 4, 5, 6]);
}

#[tokio::test]
async fn a_snapshot_inside_the_retention_keeps_the_files_it_names() {
    let (f, clock) = clocked(WriterOptions::default());
    let m1 = publish(&f, "r1", LoadMode::Append, 0..3).await;
    publish(&f, "r2", LoadMode::Replace, 3..6).await;
    clock.later(DEFAULT_RETENTION - Duration::from_secs(60));
    f.sink.sweep().await.unwrap();
    assert!(
        f.store
            .head(&f.sink.location(&m1.files[0].path).unwrap())
            .await
            .is_ok(),
        "time travel to r1 still works"
    );
}

#[tokio::test]
async fn a_table_with_other_columns_refuses_the_publish() {
    let f = fixture(WriterOptions::default());
    publish(&f, "r1", LoadMode::Append, 0..3).await;
    let other: SchemaRef = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
    let g = generation("r2");
    // Refused by the plan's check, and by the commit for files written
    // without it.
    assert!(matches!(
        f.sink.accepts(&other).await,
        Err(Error::SchemaMismatch(_))
    ));
    let mut w = f
        .sink
        .open(&stream(), &g, &attempt("a", 1), Arc::clone(&other))
        .await
        .unwrap();
    w.write(
        &RecordBatch::try_new(
            other,
            vec![Arc::new(arrow_array::Int32Array::from(vec![1]))],
        )
        .unwrap(),
    )
    .await
    .unwrap();
    let loc = w.prepare().await.unwrap();
    let head = f.sink.read_cursor().await.unwrap().unwrap();
    let m = manifest(
        &f.sink,
        plan(&g, LoadMode::Append, Expected::Cursor(head.cursor), None),
        &[loc],
    )
    .await;
    assert!(matches!(
        f.sink.commit(&m).await,
        Err(Error::SchemaMismatch(_))
    ));
    assert_eq!(visible_ids(&f).await, [0, 1, 2]);
    assert_eq!(metadata_versions(&f.store, "lake/orders").await, 1);
}

/// A batch of `ids` with a new `note` column first.
fn noted(ids: std::ops::Range<i64>) -> (SchemaRef, RecordBatch) {
    let schema: SchemaRef = Arc::new(Schema::new(vec![
        Field::new("note", DataType::Utf8, false),
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, true),
    ]));
    let notes: Vec<String> = ids.clone().map(|i| format!("note {i}")).collect();
    let names: Vec<String> = ids.clone().map(|i| format!("row {i}")).collect();
    let b = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(StringArray::from(notes)),
            Arc::new(Int64Array::from_iter_values(ids)),
            Arc::new(StringArray::from(names)),
        ],
    )
    .unwrap();
    (schema, b)
}

#[tokio::test]
async fn a_new_column_is_added_to_the_table_with_the_next_field_id() {
    let f = fixture(WriterOptions::default());
    publish(&f, "r1", LoadMode::Append, 0..3).await;
    let (schema, b) = noted(10..12);
    f.sink.accepts(&schema).await.unwrap();
    let g = generation("r2");
    let mut w = data_sink(&f, &schema)
        .await
        .open(&stream(), &g, &attempt("a", 1), Arc::clone(&schema))
        .await
        .unwrap();
    w.write(&b).await.unwrap();
    let loc = w.prepare().await.unwrap();
    let head = f.sink.read_cursor().await.unwrap().unwrap();
    let m = manifest(
        &f.sink,
        plan(
            &g,
            LoadMode::Append,
            Expected::Cursor(head.cursor),
            Some("r2"),
        ),
        &[loc],
    )
    .await;
    assert_eq!(f.sink.commit(&m).await.unwrap(), CommitOutcome::Applied);
    assert_eq!(visible_ids(&f).await, [0, 1, 2, 10, 11]);
    // The table has both schemas, the new one current, with the new column
    // appended as optional under the next field id.
    let uri = f.sink.metadata_location().await.unwrap().unwrap();
    let rel = uri.strip_prefix("mem://").unwrap();
    let md: serde_json::Value = serde_json::from_slice(
        &f.store
            .get(&Path::from(rel))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(md["current-schema-id"], 1, "{md}");
    assert_eq!(md["last-column-id"], 3, "{md}");
    assert_eq!(md["schemas"].as_array().unwrap().len(), 2, "{md}");
    let current = &md["schemas"][1]["fields"];
    assert_eq!(current[2]["name"], "note");
    assert_eq!(current[2]["id"], 3);
    assert_eq!(current[2]["required"], false);
    let snaps = md["snapshots"].as_array().unwrap();
    assert_eq!(snaps.last().unwrap()["schema-id"], 1);
    assert_eq!(snaps[0]["schema-id"], 0);
    // The new file carries the table's ids by name, not by position.
    let file = f
        .sink
        .visible_files()
        .await
        .unwrap()
        .into_iter()
        .find(|t| t.rows == 2)
        .unwrap();
    let bytes = f
        .store
        .get(&f.sink.location(&file.path).unwrap())
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    let reader = ParquetRecordBatchReaderBuilder::try_new(bytes).unwrap();
    let ids: Vec<(String, String)> = reader
        .schema()
        .fields()
        .iter()
        .map(|f| {
            (
                f.name().clone(),
                f.metadata()
                    .get("PARQUET:field_id")
                    .cloned()
                    .unwrap_or_default(),
            )
        })
        .collect();
    assert_eq!(
        ids,
        [
            ("note".to_owned(), "3".to_owned()),
            ("id".to_owned(), "1".to_owned()),
            ("name".to_owned(), "2".to_owned())
        ]
    );
    // A later generation with the old columns only is refused: the sink
    // never drops a column.
    publish_refused_without_note(&f).await;
}

async fn publish_refused_without_note(f: &Fixture) {
    let e = f.sink.table_schema(&schema()).await;
    assert!(
        matches!(&e, Err(Error::SchemaMismatch(m)) if m.contains("no longer there: note")),
        "{e:?}"
    );
    assert!(matches!(
        f.sink.accepts(&schema()).await,
        Err(Error::SchemaMismatch(_))
    ));
}

/// The sink a data task gets: on the fixture's store, writing under the
/// table schema the plan fixes for `schema` now.
async fn data_sink(f: &Fixture, schema: &Schema) -> ParquetSink {
    let planned = f.sink.table_schema(schema).await.unwrap();
    ParquetSink::new(
        Arc::clone(&f.store),
        Path::from("lake/orders"),
        "mem://lake/orders",
        WriterOptions::default(),
    )
    .with_table_schema(Some(&planned))
    .unwrap()
}

#[tokio::test]
async fn a_data_task_stamps_the_ids_its_plan_fixed_and_the_commit_refuses_them_once_taken() {
    let f = fixture(WriterOptions::default());
    publish(&f, "r1", LoadMode::Append, 0..3).await;
    let (schema, b) = noted(10..12);
    // The plan fixes `note` as field 3; another generation then gives
    // field 3 to a column of its own before this one's data task runs.
    let ours = data_sink(&f, &schema).await;
    let other: SchemaRef = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, true),
        Field::new("other", DataType::Int64, true),
    ]));
    let theirs = data_sink(&f, &other).await;
    let g2 = generation("r2");
    let mut w = theirs
        .open(&stream(), &g2, &attempt("a", 1), Arc::clone(&other))
        .await
        .unwrap();
    w.write(
        &RecordBatch::try_new(
            Arc::clone(&other),
            vec![
                Arc::new(Int64Array::from(vec![5])),
                Arc::new(StringArray::from(vec!["x"])),
                Arc::new(Int64Array::from(vec![1])),
            ],
        )
        .unwrap(),
    )
    .await
    .unwrap();
    let loc = w.prepare().await.unwrap();
    let head = f.sink.read_cursor().await.unwrap().unwrap();
    let m = manifest(
        &f.sink,
        plan(
            &g2,
            LoadMode::Append,
            Expected::Cursor(head.cursor),
            Some("r2"),
        ),
        &[loc],
    )
    .await;
    assert_eq!(f.sink.commit(&m).await.unwrap(), CommitOutcome::Applied);
    // The data task does not read the moved head: it stamps note as 3,
    // as its plan fixed, and the commit refuses files whose id 3 now
    // names another column.
    let g3 = generation("r3");
    let mut w = ours
        .open(&stream(), &g3, &attempt("a", 1), Arc::clone(&schema))
        .await
        .unwrap();
    w.write(&b).await.unwrap();
    let loc = w.prepare().await.unwrap();
    let marker = f.sink.read_marker(&loc).await.unwrap();
    assert!(
        marker.table_schema.contains("\"note\""),
        "{}",
        marker.table_schema
    );
    let head = f.sink.read_cursor().await.unwrap().unwrap();
    let m = manifest(
        &f.sink,
        plan(
            &g3,
            LoadMode::Append,
            Expected::Cursor(head.cursor),
            Some("r3"),
        ),
        &[loc],
    )
    .await;
    assert!(matches!(
        f.sink.commit(&m).await,
        Err(Error::SchemaMismatch(_))
    ));
    assert_eq!(visible_ids(&f).await, [0, 1, 2, 5]);
    // A data task whose columns differ from its plan's is refused before
    // it writes a file.
    let e = ours
        .open(&stream(), &generation("r4"), &attempt("a", 1), other)
        .await;
    assert!(matches!(e, Err(Error::SchemaMismatch(_))));
}

/// One row of `width` Int64 columns named c0.., each holding its index.
fn wide(width: usize) -> (SchemaRef, RecordBatch) {
    let schema: SchemaRef = Arc::new(Schema::new(
        (0..width)
            .map(|i| Field::new(format!("c{i}"), DataType::Int64, true))
            .collect::<Vec<_>>(),
    ));
    let columns: Vec<arrow_array::ArrayRef> = (0..width)
        .map(|i| {
            Arc::new(Int64Array::from(vec![i64::try_from(i).unwrap()])) as arrow_array::ArrayRef
        })
        .collect();
    let b = RecordBatch::try_new(Arc::clone(&schema), columns).unwrap();
    (schema, b)
}

#[tokio::test]
async fn a_two_thousand_column_table_takes_a_new_column_through_the_plan_value() {
    let f = fixture(WriterOptions::default());
    let mut runs = Vec::new();
    for (run, width) in [("r1", 2_000), ("r2", 2_001)] {
        let (schema, b) = wide(width);
        f.sink.accepts(&schema).await.unwrap();
        let planned = f.sink.table_schema(&schema).await.unwrap();
        runs.push(planned.len());
        let g = generation(run);
        let sink = data_sink(&f, &schema).await;
        let mut w = sink
            .open(&stream(), &g, &attempt("a", 1), Arc::clone(&schema))
            .await
            .unwrap();
        w.write(&b).await.unwrap();
        let loc = w.prepare().await.unwrap();
        let head = f.sink.read_cursor().await.unwrap();
        let m = manifest(
            &f.sink,
            plan(
                &g,
                LoadMode::Append,
                Expected::Cursor(head.and_then(|h| h.cursor)),
                Some(run),
            ),
            &[loc],
        )
        .await;
        assert_eq!(f.sink.commit(&m).await.unwrap(), CommitOutcome::Applied);
    }
    // The value the plan hands its data tasks grows with the columns, so
    // a plan value that carries it must be able to spill (ADR 0136).
    assert!(runs[1] > 64 * 1024, "{runs:?}");
    let uri = f.sink.metadata_location().await.unwrap().unwrap();
    let md: serde_json::Value = serde_json::from_slice(
        &f.store
            .get(&Path::from(uri.strip_prefix("mem://").unwrap()))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(md["last-column-id"], 2_001);
    assert_eq!(md["current-schema-id"], 1);
    assert_eq!(md["schemas"][1]["fields"][2_000]["name"], "c2000");
}

#[tokio::test]
async fn the_commit_refuses_files_under_a_schema_that_drops_a_table_column() {
    let f = fixture(WriterOptions::default());
    publish(&f, "r1", LoadMode::Append, 0..3).await;
    // Files stamped under a schema of their own that lacks `name`, as a
    // plan of another engine could hand a data task.
    let only_id: SchemaRef = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let pinned = r#"{"type":"struct","schema-id":5,"fields":[{"id":1,"name":"id","required":true,"type":"long"}]}"#;
    let sink = ParquetSink::new(
        Arc::clone(&f.store),
        Path::from("lake/orders"),
        "mem://lake/orders",
        WriterOptions::default(),
    )
    .with_table_schema(Some(pinned))
    .unwrap();
    let g = generation("r2");
    let mut w = sink
        .open(&stream(), &g, &attempt("a", 1), Arc::clone(&only_id))
        .await
        .unwrap();
    w.write(&RecordBatch::try_new(only_id, vec![Arc::new(Int64Array::from(vec![9]))]).unwrap())
        .await
        .unwrap();
    let loc = w.prepare().await.unwrap();
    let head = f.sink.read_cursor().await.unwrap().unwrap();
    let m = manifest(
        &f.sink,
        plan(
            &g,
            LoadMode::Append,
            Expected::Cursor(head.cursor),
            Some("r2"),
        ),
        &[loc],
    )
    .await;
    let e = f.sink.commit(&m).await;
    assert!(
        matches!(&e, Err(Error::SchemaMismatch(m)) if m.contains("no longer there: name")),
        "{e:?}"
    );
    assert_eq!(visible_ids(&f).await, [0, 1, 2]);
}

#[tokio::test]
async fn a_nullable_column_is_refused_where_the_table_requires_values() {
    let f = fixture(WriterOptions::default());
    publish(&f, "r1", LoadMode::Append, 0..3).await;
    // `id` is required in the table; files that may hold a null are not.
    let loose: SchemaRef = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("name", DataType::Utf8, true),
    ]));
    let e = f.sink.accepts(&loose).await;
    assert!(
        matches!(&e, Err(Error::SchemaMismatch(m)) if m.contains("of another type: id")),
        "{e:?}"
    );
    assert!(f.sink.table_schema(&loose).await.is_err());
}

#[tokio::test]
async fn a_first_publish_without_any_data_task_is_refused() {
    let f = fixture(WriterOptions::default());
    let g = generation("r1");
    let m = manifest(
        &f.sink,
        plan(&g, LoadMode::Append, Expected::Cursor(None), None),
        &[],
    )
    .await;
    assert!(matches!(f.sink.commit(&m).await, Err(Error::Invalid(e)) if e.contains("schema")));
    // Once the table exists, an empty generation publishes with its schema.
    publish(&f, "r2", LoadMode::Append, 0..1).await;
    let g3 = generation("r3");
    let m3 = manifest(
        &f.sink,
        plan(
            &g3,
            LoadMode::Append,
            Expected::Cursor(Some(Cursor("r2".into()))),
            None,
        ),
        &[],
    )
    .await;
    assert_eq!(f.sink.commit(&m3).await.unwrap(), CommitOutcome::Applied);
    assert_eq!(visible_ids(&f).await, [0]);
}

#[tokio::test]
async fn data_files_carry_the_field_ids_of_the_table() {
    let f = fixture(WriterOptions::default());
    publish(&f, "r1", LoadMode::Append, 0..3).await;
    let file = f.sink.visible_files().await.unwrap().remove(0);
    let bytes = f
        .store
        .get(&f.sink.location(&file.path).unwrap())
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    let reader = ParquetRecordBatchReaderBuilder::try_new(bytes).unwrap();
    let ids: Vec<Option<&String>> = reader
        .schema()
        .fields()
        .iter()
        .map(|f| f.metadata().get("PARQUET:field_id"))
        .collect();
    assert_eq!(ids, [Some(&"1".to_owned()), Some(&"2".to_owned())]);
    let t = table(&f).await;
    assert_eq!(t["schemas"][0]["fields"][0]["id"], 1);
    assert_eq!(t["schemas"][0]["fields"][1]["name"], "name");
    assert_eq!(t["last-column-id"], 2);
}

/// The columns Iceberg has no exact type for, at their edges, with a null.
fn narrow_schema(u32_type: DataType) -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("u8", DataType::UInt8, true),
        Field::new("u16", DataType::UInt16, true),
        Field::new("u32", u32_type, true),
        Field::new("u64", DataType::UInt64, true),
        Field::new("d64", DataType::Decimal64(18, 2), true),
    ]))
}

fn narrow_batch() -> RecordBatch {
    use arrow_array::{Decimal64Array, UInt8Array, UInt16Array, UInt32Array, UInt64Array};
    RecordBatch::try_new(
        narrow_schema(DataType::UInt32),
        vec![
            Arc::new(UInt8Array::from(vec![Some(0), Some(u8::MAX), None])),
            Arc::new(UInt16Array::from(vec![Some(0), Some(u16::MAX), None])),
            Arc::new(UInt32Array::from(vec![Some(0), Some(u32::MAX), Some(7)])),
            Arc::new(UInt64Array::from(vec![Some(0), Some(u64::MAX), None])),
            Arc::new(
                Decimal64Array::from(vec![Some(-999_999_999_999_999_999), Some(12), None])
                    .with_precision_and_scale(18, 2)
                    .unwrap(),
            ),
        ],
    )
    .unwrap()
}

#[tokio::test]
async fn second_and_millisecond_times_widen_to_microseconds_with_a_checked_multiply() {
    use arrow_array::cast::AsArray;
    use arrow_array::types::{Time64MicrosecondType, TimestampMicrosecondType};
    use arrow_schema::TimeUnit;
    let dir = tempfile::tempdir().unwrap();
    let store: Arc<dyn ObjectStore> =
        Arc::new(object_store::local::LocalFileSystem::new_with_prefix(dir.path()).unwrap());
    let sink = ParquetSink::new(
        Arc::clone(&store),
        Path::from("lake/times"),
        &dir.path().join("lake/times").to_string_lossy(),
        WriterOptions::default(),
    );
    let schema = time_schema();
    let g = generation("r1");
    let mut w = sink
        .open(&stream(), &g, &attempt("a", 1), Arc::clone(&schema))
        .await
        .unwrap();
    w.write(&time_batch(
        &schema,
        vec![Some(-62_135_596_800), Some(1_700_000_000), None],
    ))
    .await
    .unwrap();
    let marker = w.prepare().await.unwrap();
    let m = manifest(
        &sink,
        plan(&g, LoadMode::Replace, Expected::Replaces(None), None),
        &[marker],
    )
    .await;
    assert_eq!(sink.commit(&m).await.unwrap(), CommitOutcome::Applied);
    let files = sink.visible_files().await.unwrap();
    let bytes = store
        .get(&sink.location(&files[0].path).unwrap())
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    let b = ParquetRecordBatchReaderBuilder::try_new(bytes)
        .unwrap()
        .build()
        .unwrap()
        .next()
        .unwrap()
        .unwrap();
    let types: Vec<DataType> = b
        .schema()
        .fields()
        .iter()
        .map(|f| f.data_type().clone())
        .collect();
    assert_eq!(
        types,
        [
            DataType::Timestamp(TimeUnit::Microsecond, None),
            DataType::Timestamp(TimeUnit::Microsecond, Some("+02:00".into())),
            DataType::Time64(TimeUnit::Microsecond),
            DataType::Time64(TimeUnit::Microsecond),
        ]
    );
    let ts = |i: usize| {
        b.column(i)
            .as_primitive::<TimestampMicrosecondType>()
            .iter()
            .collect::<Vec<_>>()
    };
    assert_eq!(
        ts(0),
        [
            Some(-62_135_596_800_000_000),
            Some(1_700_000_000_000_000),
            None
        ]
    );
    assert_eq!(ts(1), [Some(-1_000), Some(1_700_000_000_123_000), None]);
    let times = |i: usize| {
        b.column(i)
            .as_primitive::<Time64MicrosecondType>()
            .iter()
            .collect::<Vec<_>>()
    };
    assert_eq!(times(2), [Some(0), Some(86_399_000_000), None]);
    assert_eq!(times(3), [Some(1_000), Some(86_399_999_000), None]);
}

#[tokio::test]
async fn a_second_beyond_the_microsecond_range_fails_the_write() {
    let dir = tempfile::tempdir().unwrap();
    let store: Arc<dyn ObjectStore> =
        Arc::new(object_store::local::LocalFileSystem::new_with_prefix(dir.path()).unwrap());
    let sink = ParquetSink::new(
        Arc::clone(&store),
        Path::from("lake/times"),
        &dir.path().join("lake/times").to_string_lossy(),
        WriterOptions::default(),
    );
    let schema = time_schema();
    // A second the microsecond type cannot hold fails the write, never
    // wraps and never turns into a null.
    let mut w = sink
        .open(
            &stream(),
            &generation("r2"),
            &attempt("b", 1),
            Arc::clone(&schema),
        )
        .await
        .unwrap();
    let e = w
        .write(&time_batch(
            &schema,
            vec![Some(i64::MAX / 1_000), Some(0), None],
        ))
        .await
        .unwrap_err();
    assert!(
        e.to_string()
            .contains("column s: Timestamp(s) does not widen to Timestamp(µs)"),
        "{e}"
    );
    w.abort().await;
}

/// The four time columns of the widening tests: seconds, milliseconds with
/// a zone, and the two `Time32` units.
fn time_schema() -> arrow_schema::SchemaRef {
    use arrow_schema::{Field, Schema, TimeUnit};
    Arc::new(Schema::new(vec![
        Field::new("s", DataType::Timestamp(TimeUnit::Second, None), true),
        Field::new(
            "ms_tz",
            DataType::Timestamp(TimeUnit::Millisecond, Some("+02:00".into())),
            true,
        ),
        Field::new("t_s", DataType::Time32(TimeUnit::Second), true),
        Field::new("t_ms", DataType::Time32(TimeUnit::Millisecond), true),
    ]))
}

/// A batch of [`time_schema`] with `s` as its seconds.
fn time_batch(schema: &arrow_schema::SchemaRef, s: Vec<Option<i64>>) -> RecordBatch {
    use arrow_array::{
        Time32MillisecondArray, Time32SecondArray, TimestampMillisecondArray, TimestampSecondArray,
    };
    RecordBatch::try_new(
        Arc::clone(schema),
        vec![
            Arc::new(TimestampSecondArray::from(s)),
            Arc::new(
                TimestampMillisecondArray::from(vec![Some(-1), Some(1_700_000_000_123), None])
                    .with_timezone("+02:00"),
            ),
            Arc::new(Time32SecondArray::from(vec![Some(0), Some(86_399), None])),
            Arc::new(Time32MillisecondArray::from(vec![
                Some(1),
                Some(86_399_999),
                None,
            ])),
        ],
    )
    .unwrap()
}

#[tokio::test]
async fn unsigned_and_small_decimal_columns_widen_without_loss() {
    use arrow_array::cast::AsArray;
    use arrow_array::types::{Decimal128Type, Int32Type, Int64Type};
    let dir = tempfile::tempdir().unwrap();
    let store: Arc<dyn ObjectStore> =
        Arc::new(object_store::local::LocalFileSystem::new_with_prefix(dir.path()).unwrap());
    let sink = ParquetSink::new(
        Arc::clone(&store),
        Path::from("lake/orders"),
        &dir.path().join("lake/orders").to_string_lossy(),
        WriterOptions::default(),
    );
    let g = generation("r1");
    let mut w = sink
        .open(
            &stream(),
            &g,
            &attempt("a", 1),
            narrow_schema(DataType::UInt32),
        )
        .await
        .unwrap();
    w.write(&narrow_batch()).await.unwrap();
    let marker = w.prepare().await.unwrap();
    let m = manifest(
        &sink,
        plan(&g, LoadMode::Replace, Expected::Replaces(None), None),
        &[marker],
    )
    .await;
    assert_eq!(sink.commit(&m).await.unwrap(), CommitOutcome::Applied);

    // The files hold the wider types and every value.
    let files = sink.visible_files().await.unwrap();
    let bytes = store
        .get(&sink.location(&files[0].path).unwrap())
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    let b = ParquetRecordBatchReaderBuilder::try_new(bytes)
        .unwrap()
        .build()
        .unwrap()
        .next()
        .unwrap()
        .unwrap();
    let types: Vec<DataType> = b
        .schema()
        .fields()
        .iter()
        .map(|f| f.data_type().clone())
        .collect();
    assert_eq!(
        types,
        [
            DataType::Int32,
            DataType::Int32,
            DataType::Int64,
            DataType::Decimal128(20, 0),
            DataType::Decimal128(18, 2),
        ]
    );
    let ints = |i: usize| {
        b.column(i)
            .as_primitive::<Int32Type>()
            .iter()
            .collect::<Vec<_>>()
    };
    assert_eq!(ints(0), [Some(0), Some(255), None]);
    assert_eq!(ints(1), [Some(0), Some(65_535), None]);
    let longs: Vec<_> = b.column(2).as_primitive::<Int64Type>().iter().collect();
    assert_eq!(longs, [Some(0), Some(i64::from(u32::MAX)), Some(7)]);
    let dec = |i: usize| {
        b.column(i)
            .as_primitive::<Decimal128Type>()
            .iter()
            .collect::<Vec<_>>()
    };
    assert_eq!(dec(3), [Some(0), Some(i128::from(u64::MAX)), None]);
    assert_eq!(dec(4), [Some(-999_999_999_999_999_999), Some(12), None]);

    // The table's schema names the wider Iceberg types and, as each
    // field's doc, the source type widened.
    let got = current_fields(&dir.path().join("lake/orders"));
    let want = [
        ("int", "UInt8"),
        ("int", "UInt16"),
        ("long", "UInt32"),
        ("decimal(20, 0)", "UInt64"),
        ("decimal(18, 2)", "Decimal64(18, 2)"),
    ];
    for ((t, doc), (wt, wsrc)) in got.iter().zip(want) {
        assert_eq!(t, wt);
        assert_eq!(doc, &format!("dexaflow: arrow_type={wsrc}"));
    }

    a_retype_under_the_same_widened_type_is_refused(&sink).await;

    // Two independent readers read the widened table.
    readers_see_u32(&dir.path().join("lake/orders"));
}

/// `b` with its third column as Int64, the other columns unchanged.
fn arrow_select_cast(b: &RecordBatch, to: SchemaRef) -> RecordBatch {
    let mut cols = b.columns().to_vec();
    let u32s = cols[2]
        .as_any()
        .downcast_ref::<arrow_array::UInt32Array>()
        .unwrap();
    cols[2] = Arc::new(Int64Array::from_iter(u32s.iter().map(|v| v.map(i64::from))));
    RecordBatch::try_new(to, cols).unwrap()
}

/// The Iceberg type and doc of each field of the current schema of the
/// table at `table`.
fn current_fields(table: &std::path::Path) -> Vec<(String, String)> {
    let meta_dir = table.join("metadata");
    let newest = std::fs::read_dir(&meta_dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|n| n.ends_with(".metadata.json"))
        .max_by_key(|n| {
            n.trim_start_matches('v')
                .split('.')
                .next()
                .unwrap()
                .parse::<u32>()
                .unwrap()
        })
        .unwrap();
    let meta: serde_json::Value =
        serde_json::from_slice(&std::fs::read(meta_dir.join(newest)).unwrap()).unwrap();
    let fields = meta["schemas"].as_array().unwrap().last().unwrap()["fields"].clone();
    fields
        .as_array()
        .unwrap()
        .iter()
        .map(|f| {
            (
                f["type"].as_str().unwrap().to_owned(),
                f["doc"].as_str().unwrap().to_owned(),
            )
        })
        .collect()
}

async fn a_retype_under_the_same_widened_type_is_refused(sink: &ParquetSink) {
    // A source column that changes type under the same widened type is
    // still a retype (ADR 0128 item 7): UInt32 and Int64 are both long,
    // and the commit refuses it as it refuses any other column change.
    let g2 = generation("r2");
    let mut w = sink
        .open(
            &stream(),
            &g2,
            &attempt("a", 1),
            narrow_schema(DataType::Int64),
        )
        .await
        .unwrap();
    let b2 = arrow_select_cast(&narrow_batch(), narrow_schema(DataType::Int64));
    w.write(&b2).await.unwrap();
    let marker = w.prepare().await.unwrap();
    let head = sink.read_cursor().await.unwrap().unwrap();
    let m = manifest(
        sink,
        plan(
            &g2,
            LoadMode::Replace,
            Expected::Replaces(Some(head.commit_id)),
            None,
        ),
        &[marker],
    )
    .await;
    let e = sink.commit(&m).await.unwrap_err();
    assert!(
        matches!(&e, Error::SchemaMismatch(w) if w.contains("other columns")),
        "{e}"
    );
}

/// Two independent Iceberg readers read the widened `u32` column of the table at
/// `table`, when `DEXAFLOW_ICEBERG_READERS` names their interpreter.
fn readers_see_u32(table: &std::path::Path) {
    let Ok(python) = std::env::var("DEXAFLOW_ICEBERG_READERS") else {
        return;
    };
    let script =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../scripts/iceberg_readers.py");
    let out = std::process::Command::new(python)
        .arg("-I")
        .arg(script)
        .arg(table)
        .arg("u32")
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let v: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    let want = serde_json::json!([0, 7, u32::MAX]);
    assert_eq!(v["duckdb"], want, "{v}");
    assert_eq!(v["pyiceberg"]["ids"], want, "{v}");
    assert_eq!(v["pyiceberg"]["pruned_below"], 0, "lower bounds");
    assert_eq!(v["pyiceberg"]["pruned_above"], 0, "upper bounds");
}

#[tokio::test]
async fn a_plan_reads_the_published_columns_and_asks_whether_a_schema_fits() {
    let f = fixture(WriterOptions::default());
    // Nothing published: no columns, and any schema the sink writes fits.
    assert_eq!(f.sink.published_columns().await.unwrap(), None);
    f.sink.accepts(&schema()).await.unwrap();

    let g = generation("r1");
    let marker = stage(&f.sink, &g, &attempt("a", 1), &[batch(0..3)]).await;
    let m = manifest(
        &f.sink,
        plan(&g, LoadMode::Replace, Expected::Replaces(None), None),
        &[marker],
    )
    .await;
    f.sink.commit(&m).await.unwrap();

    assert_eq!(
        f.sink.published_columns().await.unwrap(),
        Some(vec!["id".to_owned(), "name".to_owned()])
    );
    f.sink.accepts(&schema()).await.unwrap();

    let refused = |fields: Vec<Field>| {
        let sink = &f.sink;
        async move {
            match sink.accepts(&Schema::new(fields)).await {
                Err(Error::SchemaMismatch(m)) => m,
                other => panic!("{other:?}"),
            }
        }
    };
    let id = || Field::new("id", DataType::Int64, false);
    let name = || Field::new("name", DataType::Utf8, true);
    // A new column fits, nullable or not: the table takes it as an
    // optional column of its next schema.
    for nullable in [true, false] {
        f.sink
            .accepts(&Schema::new(vec![
                id(),
                name(),
                Field::new("extra", DataType::Int32, nullable),
            ]))
            .await
            .unwrap();
    }
    let m = refused(vec![id()]).await;
    assert!(m.contains("(no longer there: name)"), "{m}");
    let m = refused(vec![id(), Field::new("name", DataType::Int64, true)]).await;
    assert!(m.contains("(of another type: name)"), "{m}");
    // Files match the table by name, so another order fits too.
    f.sink
        .accepts(&Schema::new(vec![name(), id()]))
        .await
        .unwrap();
}

#[test]
fn an_unreferenced_age_above_the_profiles_default_is_reported_as_raised() {
    let day = Duration::from_hours(24);
    let at = |days: Option<u32>| {
        let mut c = dexaflow_sink_parquet::CatalogConfig::new(
            "https://dbc-1.cloud.databricks.com/api/2.1/unity-catalog/iceberg-rest",
            vec!["sales".into()],
            "orders",
        );
        c.auth = dexaflow_sink_parquet::CatalogAuth::Token("t0k".into());
        c.maintenance = dexaflow_sink_parquet::Maintenance::Catalog;
        c.unreferenced_after = days.map(|d| day * d);
        ParquetSink::new(
            Arc::new(object_store::memory::InMemory::new()),
            Path::from("t"),
            "memory:///t",
            WriterOptions::default(),
        )
        .with_catalog(c)
        .unwrap()
        .unreferenced_age_raised()
    };
    assert_eq!(at(Some(8)), Some((8 * day, 7 * day)));
    let removing = |days: Option<u32>| {
        let mut c = dexaflow_sink_parquet::CatalogConfig::new(
            "http://127.0.0.1:9/catalog",
            vec!["sales".into()],
            "orders",
        );
        c.unreferenced_after = days.map(|d| day * d);
        ParquetSink::new(
            Arc::new(object_store::memory::InMemory::new()),
            Path::from("t"),
            "memory:///t",
            WriterOptions::default(),
        )
        .with_catalog(c)
        .unwrap()
    };
    let long = dexaflow_engine_core::Cursor("x".repeat(4097));
    let short = dexaflow_engine_core::Cursor("x".repeat(4096));
    assert!(matches!(
        removing(Some(3)).check_cursor(Some(&long)),
        Err(Error::Invalid(e)) if e.contains("longer than 4096 bytes")
    ));
    removing(Some(3)).check_cursor(Some(&short)).unwrap();
    removing(Some(3)).check_cursor(None).unwrap();
    removing(None).check_cursor(Some(&long)).unwrap();
    for not_raised in [Some(7), Some(1), None] {
        assert_eq!(at(not_raised), None, "{not_raised:?}");
    }
}
