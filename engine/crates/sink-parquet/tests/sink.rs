//! The Parquet sink against an in memory store and a local directory: what
//! a reader that follows the log sees after every protocol path.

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
    let sink = ParquetSink::new(Arc::clone(&store), Path::from("lake/orders"), options);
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
    }
}

async fn manifest(sink: &ParquetSink, p: CommitPlan, markers: &[String]) -> Manifest {
    let mut read = Vec::new();
    for m in markers {
        read.push(sink.read_marker(m).await.unwrap());
    }
    Manifest::build(p, read).unwrap()
}

/// Every id a reader that follows the log sees, sorted.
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
        assert_eq!(crc32c::crc32c(&bytes), file.crc32c, "{}", file.path);
        let mut rows = 0;
        for b in ParquetRecordBatchReaderBuilder::try_new(bytes)
            .unwrap()
            .build()
            .unwrap()
        {
            let b = b.unwrap();
            rows += b.num_rows() as u64;
            let col = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            ids.extend(col.values().iter().copied());
        }
        assert_eq!(rows, file.rows, "{}", file.path);
    }
    ids.sort_unstable();
    ids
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
    assert_eq!(names(&f.store, "lake/orders/_dexaflow/log").await.len(), 1);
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
    assert_eq!(names(&f.store, "lake/orders/_dexaflow/log").await.len(), 1);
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
    let mut m2 = Manifest::build(
        plan(&g, LoadMode::Append, Expected::Cursor(None), None),
        vec![],
    )
    .unwrap();
    m2.format = 9;
    assert!(matches!(f.sink.commit(&m2).await, Err(Error::Invalid(_))));
}

#[tokio::test]
async fn the_first_manifest_of_a_generation_is_the_one_that_publishes() {
    // A commit wrote its manifest and died before the log entry; the data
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
    let visible = f.sink.visible_files().await.unwrap();
    assert_eq!(visible, m1.files);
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
        "_dexaflow/log/00000000000000000000.json",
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
        sink: ParquetSink::new(Arc::clone(&store), Path::from("orders"), small_files()),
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
async fn a_malformed_log_entry_is_refused() {
    let f = fixture(WriterOptions::default());
    let g = generation("r1");
    let m = manifest(
        &f.sink,
        plan(&g, LoadMode::Append, Expected::Cursor(None), None),
        &[],
    )
    .await;
    f.sink.commit(&m).await.unwrap();
    let entry = Path::from("lake/orders/_dexaflow/log/00000000000000000000.json");
    let good: serde_json::Value =
        serde_json::from_slice(&f.store.get(&entry).await.unwrap().bytes().await.unwrap()).unwrap();
    for (field, value) in [
        ("seq", serde_json::json!(7)),
        ("format", serde_json::json!(2)),
    ] {
        let mut bad = good.clone();
        bad[field] = value;
        f.store
            .put(&entry, serde_json::to_vec(&bad).unwrap().into())
            .await
            .unwrap();
        assert!(
            matches!(f.sink.read_cursor().await, Err(Error::Invalid(e)) if e.contains("malformed")),
            "{field}"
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
}

impl dexaflow_engine_core::StepObserver for Rival {
    fn reached(&self, step: dexaflow_engine_core::Step) {
        if step != dexaflow_engine_core::Step::ManifestWritten {
            return;
        }
        if let Some(m) = self.manifest.lock().unwrap().take() {
            let r = futures::executor::block_on(self.sink.commit(&m));
            assert_eq!(r.unwrap(), CommitOutcome::Applied);
        }
    }
}

async fn race(rival_generation: &Generation) -> (Fixture, Result<CommitOutcome, Error>) {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let plain = ParquetSink::new(
        Arc::clone(&store),
        Path::from("lake/orders"),
        WriterOptions::default(),
    );
    let g = generation("r1");
    let mine_loc = stage(&plain, &g, &attempt("a", 1), &[batch(0..10)]).await;
    let mine = manifest(
        &plain,
        plan(&g, LoadMode::Append, Expected::Cursor(None), Some("10")),
        &[mine_loc],
    )
    .await;
    let rival_loc = stage(&plain, rival_generation, &attempt("a", 7), &[batch(0..10)]).await;
    let rival = manifest(
        &plain,
        plan(
            rival_generation,
            LoadMode::Append,
            Expected::Cursor(None),
            Some("10"),
        ),
        &[rival_loc],
    )
    .await;
    let observer = Arc::new(Rival {
        sink: ParquetSink::new(
            Arc::clone(&store),
            Path::from("lake/orders"),
            WriterOptions::default(),
        ),
        manifest: std::sync::Mutex::new(Some(rival)),
    });
    let racing = ParquetSink::new(
        Arc::clone(&store),
        Path::from("lake/orders"),
        WriterOptions::default(),
    )
    .with_observer(observer);
    let r = racing.commit(&mine).await;
    (Fixture { store, sink: plain }, r)
}

#[tokio::test]
async fn losing_the_log_race_to_another_generation_is_a_conflict() {
    let (f, r) = race(&generation("r2")).await;
    assert!(matches!(r, Err(Error::Conflict)), "{r:?}");
    assert_eq!(names(&f.store, "lake/orders/_dexaflow/log").await.len(), 1);
    assert_eq!(visible_ids(&f).await, (0..10).collect::<Vec<_>>());
}

#[tokio::test]
async fn losing_the_log_race_to_the_same_generation_is_already_applied() {
    let (f, r) = race(&generation("r1")).await;
    assert_eq!(r.unwrap(), CommitOutcome::AlreadyApplied);
    assert_eq!(names(&f.store, "lake/orders/_dexaflow/log").await.len(), 1);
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
    let sink = ParquetSink::new(Arc::new(InMemory::new()), Path::from("x"), small_files())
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
    let sink = ParquetSink::new(Arc::clone(&store), Path::from("lake/orders"), options)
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
    // Past it, its data goes; the visible generation and every record stay.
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
        2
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
        ParquetSink::new(Arc::clone(&store), Path::from("lake/orders"), small_files())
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
async fn an_unlogged_manifest_reads_only_the_entries_written_after_it() {
    let dir = tempfile::tempdir().unwrap();
    let store: Arc<dyn ObjectStore> =
        Arc::new(object_store::local::LocalFileSystem::new_with_prefix(dir.path()).unwrap());
    let f = Fixture {
        sink: ParquetSink::new(
            Arc::clone(&store),
            Path::from("orders"),
            WriterOptions::default(),
        ),
        store,
    };
    let g0 = generation("r0");
    let m0 = manifest(
        &f.sink,
        plan(&g0, LoadMode::Append, Expected::Cursor(None), None),
        &[],
    )
    .await;
    f.sink.commit(&m0).await.unwrap();
    // Entry 0 is an hour old and unreadable: a walk that reaches it fails.
    let entry = dir
        .path()
        .join("orders/_dexaflow/log/00000000000000000000.json");
    std::fs::write(&entry, b"{").unwrap();
    let file = std::fs::File::options().write(true).open(&entry).unwrap();
    file.set_modified(SystemTime::now() - Duration::from_secs(3600))
        .unwrap();
    drop(file);
    let g1 = generation("r1");
    let m1 = manifest(
        &f.sink,
        plan(&g1, LoadMode::Append, Expected::Cursor(None), None),
        &[],
    )
    .await;
    let mpath = Path::from(format!("orders/_dexaflow/manifests/{}.json", m1.commit_id));
    f.store
        .put(&mpath, serde_json::to_vec(&m1).unwrap().into())
        .await
        .unwrap();
    assert_eq!(
        f.sink.status(&m1.commit_id).await.unwrap(),
        CommitStatus::Absent
    );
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
