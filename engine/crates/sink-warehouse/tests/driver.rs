//! The warehouse sink driver against an in memory warehouse that keeps the
//! rules of the trait: a statement id names one statement for good, and a
//! publish checks its precondition, moves the head and appends to the log
//! at once.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::unused_async_trait_impl,
    clippy::assert_is_empty,
    reason = "tests"
)]

use std::collections::BTreeMap;
use std::path::Path as FsPath;
use std::sync::{Arc, Mutex};

use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use dexaflow_engine_commit::{DataTask, run_data_task};
use dexaflow_engine_core::{
    Attempt, Capture, CommitId, CommitOutcome, CommitPlan, CommitStatus, Cursor, Error, Expected,
    Generation, LoadMode, Manifest, NoObserver, Sink, SinkHead, StreamRef,
};
use dexaflow_sink_parquet::{ParquetStaging, WriterOptions};
use dexaflow_sink_warehouse::{
    Column, MAX_PUBLISH_RUNS, Publish, PublishOutcome, TableName, Tables, Warehouse, WarehouseSink,
};
use object_store::local::LocalFileSystem;
use object_store::path::Path;

#[derive(Debug, Clone, PartialEq, Eq)]
struct Name(String);

impl TableName for Name {
    fn table(&self) -> &str {
        &self.0
    }
    fn key(&self) -> String {
        format!("lake.{}", self.0)
    }
    fn sibling(&self, table: &str) -> Result<Self, Error> {
        Ok(Self(table.to_owned()))
    }
}

#[derive(Debug, Default)]
struct State {
    /// Every statement id asked, in order.
    ids: Vec<String>,
    /// What each statement id answered, for good.
    publishes: BTreeMap<String, Result<PublishOutcome, String>>,
    loads: BTreeMap<String, Result<u64, String>>,
    head: Option<SinkHead>,
    log: Vec<CommitId>,
    /// Rows the next load reads.
    load_rows: u64,
    /// Publishes still to fail as if a concurrent transaction won.
    aborts: u32,
    /// Loads still to fail with a transient error.
    load_failures: u32,
    /// Publishes still to commit and then lose their reply.
    lost_replies: u32,
    /// Columns the warehouse refuses.
    refused: Vec<String>,
    /// The target's columns, `None` before it exists.
    target: Option<Vec<Column>>,
    /// What `load_types` answers for `Int64`.
    int64_loads: &'static [&'static str],
    published: Vec<Publish<Name>>,
    dropped: Vec<String>,
}

#[derive(Debug, Clone, Default)]
struct Mem(Arc<Mutex<State>>);

impl Mem {
    fn st(&self) -> std::sync::MutexGuard<'_, State> {
        self.0.lock().unwrap()
    }
}

impl Warehouse for Mem {
    type Table = Name;
    type LayoutSpec = ();
    type Layout = ();

    fn statement_id(
        &self,
        kind: &str,
        commit_id: &CommitId,
        (try_number, epoch): (u32, u64),
        run: u32,
    ) -> Result<String, Error> {
        Ok(format!(
            "{kind}-{}-{try_number}-{epoch}-{run}",
            &commit_id.to_string()[..8]
        ))
    }

    fn check_column(&self, name: &str) -> Result<(), Error> {
        if self.st().refused.iter().any(|r| r == name) {
            return Err(Error::Invalid(format!("{name} is refused")));
        }
        Ok(())
    }

    fn resolve_layout(&self, (): &(), _: &str) -> Result<(), Error> {
        Ok(())
    }

    async fn head(&self, _: &Tables<Name>) -> Result<Option<SinkHead>, Error> {
        Ok(self.st().head.clone())
    }

    async fn committed(&self, _: &Tables<Name>, commit_id: &CommitId) -> Result<bool, Error> {
        Ok(self.st().log.contains(commit_id))
    }

    async fn load(&self, id: &str, uris: &[String], _: &Name) -> Result<u64, Error> {
        let mut st = self.st();
        st.ids.push(id.to_owned());
        assert!(!uris.is_empty());
        if let Some(done) = st.loads.get(id) {
            return done.clone().map_err(|e| Error::Store(e.into()));
        }
        let result = if st.load_failures > 0 {
            st.load_failures -= 1;
            Err("load failed".to_owned())
        } else {
            Ok(st.load_rows)
        };
        st.loads.insert(id.to_owned(), result.clone());
        result.map_err(|e| Error::Store(e.into()))
    }

    async fn prepare(&self, _: &Tables<Name>, _: Option<&Name>, (): &()) -> Result<(), Error> {
        Ok(())
    }

    async fn publish(&self, id: &str, p: &Publish<Name>) -> Result<PublishOutcome, Error> {
        let mut st = self.st();
        st.ids.push(id.to_owned());
        let result = if let Some(done) = st.publishes.get(id) {
            done.clone()
        } else if st.aborts > 0 {
            st.aborts -= 1;
            Err("a concurrent transaction won".to_owned())
        } else if st.log.contains(&p.commit_id) {
            Ok(PublishOutcome::AlreadyApplied)
        } else if !p.expected.holds(st.head.as_ref()) {
            return Err(Error::Conflict);
        } else {
            st.head = Some(SinkHead {
                commit_id: p.commit_id.clone(),
                cursor: p.cursor_to.clone(),
                identity: Some(p.identity.clone()),
            });
            st.log.push(p.commit_id.clone());
            st.published.push(p.clone());
            Ok(PublishOutcome::Applied)
        };
        st.publishes
            .entry(id.to_owned())
            .or_insert_with(|| result.clone());
        if st.lost_replies > 0 {
            st.lost_replies -= 1;
            return Err(Error::Store("the reply was lost".into()));
        }
        result.map_err(|e| Error::Store(e.into()))
    }

    async fn columns(&self, _: &Name) -> Result<Option<Vec<Column>>, Error> {
        Ok(self.st().target.clone())
    }

    fn load_types(&self, arrow: &DataType) -> &'static [&'static str] {
        if arrow == &DataType::Int64 {
            self.st().int64_loads
        } else {
            &[]
        }
    }

    fn statement_cost(&self, id: &str) -> Vec<(&'static str, u64)> {
        vec![("cost", u64::try_from(id.len()).unwrap())]
    }

    async fn drop_table(&self, table: &Name) -> Result<(), Error> {
        self.st().dropped.push(table.key());
        Ok(())
    }
}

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

struct Fixture {
    _dir: tempfile::TempDir,
    bucket: std::path::PathBuf,
    mem: Mem,
}

impl Fixture {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let bucket = dir.path().join("bucket");
        std::fs::create_dir_all(&bucket).unwrap();
        Self {
            _dir: dir,
            bucket,
            mem: Mem::default(),
        }
    }

    fn sink(&self) -> WarehouseSink<Mem> {
        let store = Arc::new(LocalFileSystem::new_with_prefix(&self.bucket).unwrap());
        let staging = ParquetStaging::new(
            store,
            Path::from("staging"),
            self.bucket.join("staging").to_str().unwrap(),
            WriterOptions::default(),
        );
        WarehouseSink::new(self.mem.clone(), staging, Name("orders".into()))
            .unwrap()
            .with_commit_attempt(2, 7)
    }

    fn files(&self) -> usize {
        fn walk(dir: &FsPath) -> usize {
            std::fs::read_dir(dir).map_or(0, |entries| {
                entries
                    .map(|e| e.unwrap().path())
                    .map(|p| if p.is_dir() { walk(&p) } else { 1 })
                    .sum()
            })
        }
        walk(&self.bucket.join("staging"))
    }
}

async fn stage(sink: &WarehouseSink<Mem>, g: &Generation, ids: &[i64]) -> String {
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

async fn manifest(sink: &WarehouseSink<Mem>, g: &Generation, markers: &[String]) -> Manifest {
    let mut read = Vec::new();
    for m in markers {
        read.push(sink.read_marker(m).await.unwrap());
    }
    Manifest::build(
        CommitPlan {
            stream: stream(),
            generation: g.clone(),
            mode: LoadMode::Append,
            expected: Expected::Cursor(None),
            cursor_to: Some(Cursor("9".into())),
            cursor_column: Some("id".into()),
            capture: Capture::Cursor,
            unique_key: Vec::new(),
        },
        read,
    )
    .unwrap()
}

#[tokio::test]
async fn a_commit_loads_publishes_records_its_cost_and_cleans_up() {
    let f = Fixture::new();
    let sink = f.sink();
    assert_eq!(sink.commit_attempt(), (2, 7));
    let text = format!("{sink:?}");
    assert!(
        text.contains("WarehouseSink") && text.contains("orders") && text.contains("(2, 7)"),
        "{text}"
    );
    assert_eq!(sink.read_cursor().await.unwrap(), None);

    let g = generation("r1");
    sink.check_publish(&g).await.unwrap();
    let marker = stage(&sink, &g, &[1, 2, 3]).await;
    let m = manifest(&sink, &g, &[marker]).await;
    f.mem.st().load_rows = 3;
    assert_eq!(sink.commit(&m).await.unwrap(), CommitOutcome::Applied);

    let prefix = &m.commit_id.to_string()[..8];
    let publish = format!("publish-{prefix}-2-7-0");
    assert_eq!(
        f.mem.st().ids,
        [format!("load-{prefix}-2-7-0"), publish.clone()]
    );
    assert_eq!(
        sink.commit_attributes(),
        [("cost", u64::try_from(publish.len()).unwrap())]
    );
    {
        let st = f.mem.st();
        let p = &st.published[0];
        assert_eq!(p.columns, ["id"]);
        assert_eq!(p.rows, 3);
        assert_eq!(p.stream, "t/d/orders");
        assert_eq!(
            p.stage.as_ref().unwrap().0,
            format!("_dexaflow_orders_stage_{}", m.commit_id)
        );
    }
    let head = sink.read_cursor().await.unwrap().unwrap();
    assert_eq!(
        (head.commit_id.clone(), head.cursor),
        (m.commit_id.clone(), Some(Cursor("9".into())))
    );
    assert_eq!(
        sink.status(&m.commit_id).await.unwrap(),
        CommitStatus::Applied
    );
    assert_eq!(
        sink.commit(&m).await.unwrap(),
        CommitOutcome::AlreadyApplied
    );

    let staged = f.files();
    assert!(staged >= 2, "{staged}");
    assert_eq!(
        sink.cleanup(&g, &m.commit_id).await.unwrap(),
        u64::try_from(staged).unwrap()
    );
    assert_eq!(f.files(), 0);
    assert_eq!(
        f.mem.st().dropped,
        [format!("lake._dexaflow_orders_stage_{}", m.commit_id)]
    );
}

#[tokio::test]
async fn cleanup_before_the_publish_deletes_nothing() {
    let f = Fixture::new();
    let sink = f.sink();
    let g = generation("r1");
    stage(&sink, &g, &[1]).await;
    let id = CommitId::of(&stream(), &g);
    assert_eq!(sink.status(&id).await.unwrap(), CommitStatus::Absent);
    assert!(matches!(
        sink.cleanup(&g, &id).await,
        Err(Error::Invalid(_))
    ));
    assert!(f.files() > 0);
    assert!(f.mem.st().dropped.is_empty());
}

#[tokio::test]
async fn abort_discards_the_attempt_staging() {
    let f = Fixture::new();
    let sink = f.sink();
    let g = generation("r1");
    stage(&sink, &g, &[1]).await;
    assert!(f.files() > 0);
    sink.abort(&g, &Attempt::new("orders.data", 1, 1).unwrap())
        .await
        .unwrap();
    assert_eq!(f.files(), 0);
}

#[tokio::test]
async fn a_load_that_reads_other_rows_or_a_refused_column_fails() {
    let f = Fixture::new();
    let sink = f.sink();
    let g = generation("r1");
    let marker = stage(&sink, &g, &[1, 2]).await;
    let m = manifest(&sink, &g, &[marker]).await;
    f.mem.st().load_rows = 1;
    assert!(matches!(sink.commit(&m).await, Err(Error::Invalid(e)) if e.contains("1 rows")));
    f.mem.st().loads.clear();
    f.mem.st().load_rows = 2;
    f.mem.st().refused = vec!["id".into()];
    assert!(matches!(sink.commit(&m).await, Err(Error::Invalid(e)) if e.contains("id is refused")));
    assert!(f.mem.st().log.is_empty());
}

#[tokio::test]
async fn a_manifest_that_does_not_match_its_generation_is_refused() {
    let f = Fixture::new();
    let sink = f.sink();
    let g = generation("r1");
    let marker = stage(&sink, &g, &[1]).await;
    let good = manifest(&sink, &g, &[marker]).await;
    let mut format = good.clone();
    format.format += 1;
    let mut id = good.clone();
    id.commit_id = CommitId::of(&stream(), &generation("r2"));
    for m in [format, id] {
        assert!(matches!(sink.commit(&m).await, Err(Error::Invalid(_))));
    }
    assert!(f.mem.st().ids.is_empty());
    f.mem.st().load_rows = 1;
    assert_eq!(sink.commit(&good).await.unwrap(), CommitOutcome::Applied);
}

#[tokio::test]
async fn lost_and_failed_statements_are_asked_again_then_rerun() {
    let f = Fixture::new();
    let sink = f.sink();
    let g = generation("r1");
    let marker = stage(&sink, &g, &[1]).await;
    let m = manifest(&sink, &g, &[marker]).await;
    {
        let mut st = f.mem.st();
        st.load_rows = 1;
        st.load_failures = 1;
        st.aborts = 1;
        st.lost_replies = 1;
    }
    assert_eq!(sink.commit(&m).await.unwrap(), CommitOutcome::Applied);
    let prefix = &m.commit_id.to_string()[..8];
    let id = |kind: &str, run: u32| format!("{kind}-{prefix}-2-7-{run}");
    assert_eq!(
        f.mem.st().ids,
        [
            id("load", 0),
            id("load", 0),
            id("load", 1),
            id("publish", 0),
            id("publish", 0),
            id("publish", 1),
        ]
    );
    assert_eq!(f.mem.st().log.len(), 1);
}

#[tokio::test]
async fn a_publish_whose_reply_was_lost_is_found_in_the_log() {
    let f = Fixture::new();
    let sink = f.sink();
    let g = generation("r1");
    let marker = stage(&sink, &g, &[1]).await;
    let m = manifest(&sink, &g, &[marker]).await;
    {
        let mut st = f.mem.st();
        st.load_rows = 1;
        st.lost_replies = 2;
    }
    assert_eq!(
        sink.commit(&m).await.unwrap(),
        CommitOutcome::AlreadyApplied
    );
    assert_eq!(f.mem.st().log.len(), 1);
}

#[tokio::test]
async fn too_many_failed_runs_fail_the_attempt_for_a_retry() {
    let f = Fixture::new();
    let sink = f.sink();
    let g = generation("r1");
    let marker = stage(&sink, &g, &[1]).await;
    let m = manifest(&sink, &g, &[marker]).await;
    f.mem.st().load_rows = 1;
    f.mem.st().aborts = MAX_PUBLISH_RUNS;
    assert!(sink.commit(&m).await.unwrap_err().is_retryable());
    assert!(f.mem.st().log.is_empty());
    f.mem.st().loads.clear();
    f.mem.st().load_failures = MAX_PUBLISH_RUNS;
    assert!(sink.commit(&m).await.unwrap_err().is_retryable());
}

#[tokio::test]
async fn a_moved_head_is_a_conflict_and_loads_nothing() {
    let f = Fixture::new();
    let sink = f.sink();
    f.mem.st().head = Some(SinkHead {
        commit_id: CommitId::parse(&"a".repeat(64)).unwrap(),
        cursor: Some(Cursor("5".into())),
        identity: None,
    });
    let g = generation("r1");
    let marker = stage(&sink, &g, &[1]).await;
    let m = manifest(&sink, &g, &[marker]).await;
    assert!(matches!(sink.commit(&m).await, Err(Error::Conflict)));
    assert!(f.mem.st().ids.is_empty());
}

#[tokio::test]
async fn maintenance_sweeps_once_per_interval() {
    let f = Fixture::new();
    let sink = f.sink();
    assert_eq!(sink.maintain().await.unwrap(), Some(0));
    assert_eq!(sink.maintain().await.unwrap(), None);
}

#[test]
fn a_column_the_staging_cannot_write_is_refused() {
    let f = Fixture::new();
    let sink = f.sink();
    sink.check_writable(&schema()).unwrap();
    let nested = Schema::new(vec![Field::new(
        "tags",
        DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))),
        true,
    )]);
    assert!(
        matches!(sink.check_writable(&nested), Err(Error::SchemaMismatch(m)) if m.contains("tags"))
    );
}

fn col(name: &str, kind: &str) -> Column {
    Column {
        name: name.into(),
        kind: kind.into(),
    }
}

#[tokio::test]
async fn the_published_columns_are_the_target_columns() {
    let f = Fixture::new();
    let sink = f.sink();
    assert_eq!(sink.published_columns().await.unwrap(), None);
    f.mem.st().target = Some(vec![col("id", "INT64"), col("note", "STRING")]);
    assert_eq!(
        sink.published_columns().await.unwrap(),
        Some(vec!["id".to_owned(), "note".to_owned()])
    );
}

#[tokio::test]
async fn a_schema_the_target_cannot_take_is_refused_at_plan_time() {
    let f = Fixture::new();
    let sink = f.sink();
    let stream_schema = Schema::new(vec![
        Field::new("note", DataType::Utf8, true),
        Field::new("id", DataType::Int64, false),
    ]);
    // No target yet: anything goes.
    sink.accepts(&stream_schema).await.unwrap();

    let refused = |target: Vec<Column>, loads: &'static [&'static str]| {
        let mem = f.mem.clone();
        let sink = &sink;
        let schema = &stream_schema;
        async move {
            mem.st().target = Some(target);
            mem.st().int64_loads = loads;
            match sink.accepts(schema).await {
                Ok(()) => None,
                Err(Error::SchemaMismatch(m)) => Some(m),
                Err(e) => panic!("{e}"),
            }
        }
    };
    // Same names in another order, with types the warehouse does not name.
    assert_eq!(
        refused(vec![col("id", "X"), col("note", "Y")], &[]).await,
        None
    );
    // A type it names, and the table holds.
    assert_eq!(
        refused(
            vec![col("id", "BIGINT"), col("note", "Y")],
            &["INT", "BIGINT"]
        )
        .await,
        None
    );
    let head = "lake.orders has other columns (";
    let tail = "); the sink does not evolve a table schema yet";
    assert_eq!(
        refused(
            vec![col("id", "STRING"), col("note", "Y")],
            &["INT", "BIGINT"]
        )
        .await,
        Some(format!(
            "{head}id is INT or BIGINT in the stream and STRING in the table{tail}"
        ))
    );
    assert_eq!(
        refused(vec![col("id", "X")], &[]).await,
        Some(format!("{head}the stream adds note{tail}"))
    );
    assert_eq!(
        refused(
            vec![col("id", "X"), col("note", "Y"), col("extra", "Z")],
            &[]
        )
        .await,
        Some(format!("{head}the table also has extra{tail}"))
    );
    assert_eq!(
        refused(vec![col("id", "STRING"), col("other", "Z")], &["BIGINT"]).await,
        Some(format!(
            "{head}id is BIGINT in the stream and STRING in the table; the stream adds note; the table also has other{tail}"
        ))
    );
}
