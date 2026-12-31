//! A warehouse in local files with BigQuery's rules for jobs and
//! transactions, for the protocol tests and the kill injection suite: a job
//! id names one job for good (a repeated id returns what the job did, a
//! failed id stays failed), and a publish is all or nothing under a lock.
//! Tables hold the `id` column of the staged files only.

#![allow(
    dead_code,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    unreachable_pub,
    clippy::type_complexity,
    clippy::unused_async_trait_impl,
    clippy::cast_possible_truncation,
    clippy::map_entry,
    reason = "test support shared by several test binaries"
)]

use std::collections::BTreeMap;
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::time::Duration;

use arrow_array::Int64Array;
use dexaflow_engine_core::{CommitId, Cursor, Error, Expected, LoadMode, SinkHead};
use dexaflow_sink_bigquery::{
    HeadWrite, JobCost, Layout, Publish, PublishOutcome, StoredHead, TableId, Tables, Warehouse,
};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use serde::{Deserialize, Serialize};

#[derive(Debug, Default, Clone, Serialize, Deserialize)]
pub struct Db {
    /// Rows (the `id` column) by table key.
    pub tables: BTreeMap<String, Vec<i64>>,
    /// Head rows by head table key.
    pub heads: BTreeMap<String, Vec<(Option<String>, Option<String>)>>,
    /// The identity column of each head row, as JSON.
    #[serde(default)]
    pub identities: BTreeMap<String, String>,
    /// Commit ids by log table key, in publish order, with their cursors.
    pub logs: BTreeMap<String, Vec<(String, Option<String>)>>,
    /// Every job by id.
    pub jobs: BTreeMap<String, Job>,
    /// Publishes still to fail as if a concurrent transaction won.
    pub concurrent_aborts: u32,
    /// Loads still to fail with a transient error.
    pub load_failures: u32,
    /// Publishes still to run and commit, and then lose their reply in
    /// transit.
    pub lost_publish_replies: u32,
    /// The column names of each loaded stage, from its files.
    #[serde(default)]
    pub stage_columns: BTreeMap<String, Vec<String>>,
    /// The layout each target was created with, as `(partition field and
    /// unit, clustering)`; a target missing here has none.
    #[serde(default)]
    pub layouts: BTreeMap<String, LayoutRecord>,
    /// The column names of each target, from the stage it was created
    /// from.
    #[serde(default)]
    pub target_columns: BTreeMap<String, Vec<String>>,
    /// Stream head rows by table key: (head, version, epoch).
    #[serde(default)]
    pub stream_heads: BTreeMap<String, (String, u64, u64)>,
    /// Every stream head row ever written, by table key, in order.
    #[serde(default)]
    pub stream_head_writes: BTreeMap<String, Vec<(String, u64)>>,
    /// Stream head writes still to fail as if a concurrent transaction won;
    /// the winner's row, if any, is stored when one fails.
    #[serde(default)]
    pub stream_head_aborts: u32,
    #[serde(default)]
    pub stream_head_abort_winner: Option<(String, u64, u64)>,
    /// Stream head writes still to fail with a transient service error.
    #[serde(default)]
    pub stream_head_failures: u32,
    /// Stream head writes still to commit and then lose their reply.
    #[serde(default)]
    pub lost_stream_head_replies: u32,
    /// Asks for a stream head job that exists still to fail in transit.
    #[serde(default)]
    pub stream_head_lookup_failures: u32,
    /// The `_seq` and `_op` of each staged row, by stage key, when the
    /// files carry them (log changes).
    #[serde(default)]
    pub stage_changes: BTreeMap<String, Vec<(Option<i64>, Option<String>)>>,
    /// The `_seq` each merged target row holds, by target key and id.
    #[serde(default)]
    pub merged: BTreeMap<String, BTreeMap<i64, Option<i64>>>,
    /// The partition column each merge publish was bounded by, in order.
    #[serde(default)]
    pub prunes: Vec<Option<String>>,
}

/// The bytes and slot time every publish job of the fake reports.
pub const BYTES_BILLED: u64 = 10 << 20;
pub const SLOT_MS: u64 = 42;

/// A target's partition (field, unit) and clustering columns.
pub type LayoutRecord = (Option<(String, String)>, Vec<String>);

fn record(layout: &Layout) -> LayoutRecord {
    (
        layout
            .partition
            .as_ref()
            .map(|p| (p.field.clone(), p.granularity.name().to_owned())),
        layout.cluster.clone(),
    )
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum Job {
    Loaded(u64),
    Published(bool),
    Failed { transient: bool, message: String },
}

/// The warehouse, rooted at a directory that outlives the process.
#[derive(Debug, Clone)]
pub struct FileWarehouse {
    root: PathBuf,
    /// Where a stream head write freezes (`before` or `after` the row is
    /// written, outside the lock), printing `<tag> HALT`, for the kill
    /// cases.
    freeze: Option<(String, String)>,
}

impl FileWarehouse {
    pub fn new(root: &Path) -> Self {
        std::fs::create_dir_all(root).unwrap();
        Self {
            root: root.to_path_buf(),
            freeze: None,
        }
    }

    /// The same warehouse, freezing every stream head write at `at`.
    pub fn freezing(mut self, at: Option<String>, tag: &str) -> Self {
        self.freeze = at.map(|a| (a, tag.to_owned()));
        self
    }

    fn halt_at(&self, at: &str) {
        let Some((freeze, tag)) = &self.freeze else {
            return;
        };
        if freeze != at {
            return;
        }
        let mut out = std::io::stdout().lock();
        let _ = writeln!(out, "{tag} HALT {at}");
        let _ = out.flush();
        drop(out);
        loop {
            std::thread::park();
        }
    }

    fn db_path(&self) -> PathBuf {
        self.root.join("db.json")
    }

    pub fn read(&self) -> Db {
        match std::fs::read(self.db_path()) {
            Ok(b) => serde_json::from_slice(&b).unwrap(),
            Err(_) => Db::default(),
        }
    }

    /// Runs `f` on the database under the lock and keeps its changes.
    pub fn with<T>(&self, f: impl FnOnce(&mut Db) -> T) -> T {
        let lock = self.root.join("lock");
        loop {
            match std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&lock)
            {
                Ok(_) => break,
                Err(_) => std::thread::sleep(Duration::from_millis(2)),
            }
        }
        // Released on every way out, a panic of `f` included, so a failed
        // assertion fails its test instead of stalling every other user.
        let _unlock = Unlock(lock);
        let mut db = self.read();
        let out = f(&mut db);
        let tmp = self.root.join(format!("db.{}.tmp", std::process::id()));
        std::fs::write(&tmp, serde_json::to_vec(&db).unwrap()).unwrap();
        std::fs::rename(&tmp, self.db_path()).unwrap();
        out
    }

    pub fn ids(&self, table: &TableId) -> Vec<i64> {
        let mut v = self
            .read()
            .tables
            .get(&table.key())
            .cloned()
            .unwrap_or_default();
        v.sort_unstable();
        v
    }

    pub fn cursors(&self, tables: &Tables) -> Vec<Option<String>> {
        self.read()
            .logs
            .get(&tables.log.key())
            .map_or_else(Vec::new, |l| l.iter().map(|(_, c)| c.clone()).collect())
    }

    pub fn has_table(&self, table: &TableId) -> bool {
        self.read().tables.contains_key(&table.key())
    }
}

/// The ids in column 0 of the file at `uri` and its column names, from
/// one read: a racing process may sweep the file right after.
fn read_ids(uri: &str) -> (Vec<i64>, Vec<String>) {
    ids_in(bytes_of(uri))
}

fn ids_in(bytes: bytes::Bytes) -> (Vec<i64>, Vec<String>) {
    let mut ids = Vec::new();
    let builder = ParquetRecordBatchReaderBuilder::try_new(bytes).unwrap();
    let columns = builder
        .schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect();
    for b in builder.build().unwrap() {
        let b = b.unwrap();
        let col = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        ids.extend(col.values().iter().copied());
    }
    (ids, columns)
}

/// The `_seq` and `_op` of each row, or `None` where the file has no such
/// column.
fn read_changes(bytes: bytes::Bytes) -> Vec<(Option<i64>, Option<String>)> {
    use arrow_array::{Array as _, StringArray};
    let builder = ParquetRecordBatchReaderBuilder::try_new(bytes).unwrap();
    let mut out = Vec::new();
    for b in builder.build().unwrap() {
        let b = b.unwrap();
        let seq = b
            .column_by_name("_seq")
            .map(|c| c.as_any().downcast_ref::<Int64Array>().unwrap().clone());
        let op = b
            .column_by_name("_op")
            .map(|c| c.as_any().downcast_ref::<StringArray>().unwrap().clone());
        for i in 0..b.num_rows() {
            out.push((
                seq.as_ref().map(|s| s.value(i)),
                op.as_ref()
                    .filter(|o| !o.is_null(i))
                    .map(|o| o.value(i).to_owned()),
            ));
        }
    }
    out
}

/// What a merge publish does to the target's rows, BigQuery's way: a
/// batch upserts and refuses a key twice; log changes apply the highest
/// `_seq` per key over a row holding a lower one, and a winning delete
/// removes the row.
fn merge_into(
    merged: &mut BTreeMap<i64, Option<i64>>,
    staged: &[i64],
    changes: &[(Option<i64>, Option<String>)],
    log: bool,
) -> Result<(), String> {
    if !log {
        let mut seen = std::collections::BTreeSet::new();
        if let Some(dup) = staged.iter().find(|id| !seen.insert(**id)) {
            return Err(format!(
                "dexaflow-merge-duplicate-key: the stream holds a key twice in one run: {{\"id\":{dup}}}"
            ));
        }
        for id in staged {
            merged.insert(*id, None);
        }
        return Ok(());
    }
    let mut newest: BTreeMap<i64, (i64, String)> = BTreeMap::new();
    for (id, (seq, op)) in staged.iter().zip(changes) {
        let seq = seq.expect("a change has a _seq");
        let op = op.clone().expect("a change has an _op");
        if newest.get(id).is_none_or(|(s, _)| seq > *s) {
            newest.insert(*id, (seq, op));
        }
    }
    for (id, (seq, op)) in newest {
        match merged.get(&id) {
            Some(Some(held)) if *held >= seq => {}
            Some(_) if op == "delete" => {
                merged.remove(&id);
            }
            _ if op == "delete" => {}
            _ => {
                merged.insert(id, Some(seq));
            }
        }
    }
    Ok(())
}

/// The merge part of the fake's publish; an error is the job's message.
fn merge_publish(
    db: &mut Db,
    p: &Publish,
    m: &dexaflow_sink_bigquery::MergeBy,
    stage: &TableId,
    staged: &[i64],
    head_commit: Option<&str>,
) -> Result<(), String> {
    db.prunes.push(m.prune.as_ref().map(|p| p.field.clone()));
    let key = p.tables.target.key();
    if !db.merged.contains_key(&key) && head_commit.is_none() {
        // The first merge finds one row per key in the target.
        let found = db.tables.get(&key).cloned().unwrap_or_default();
        let mut seen = std::collections::BTreeSet::new();
        if let Some(dup) = found.iter().find(|id| !seen.insert(**id)) {
            return Err(format!(
                "dexaflow-merge-duplicate-key: {key} already holds a key twice: {dup}"
            ));
        }
        db.merged
            .insert(key.clone(), found.iter().map(|id| (*id, None)).collect());
    }
    let changes = db
        .stage_changes
        .get(&stage.key())
        .cloned()
        .unwrap_or_default();
    let mut merged = db.merged.get(&key).cloned().unwrap_or_default();
    merge_into(&mut merged, staged, &changes, m.changes)?;
    db.tables
        .insert(key.clone(), merged.keys().copied().collect());
    db.merged.insert(key, merged);
    Ok(())
}

fn bytes_of(uri: &str) -> bytes::Bytes {
    bytes::Bytes::from(std::fs::read(uri).unwrap_or_else(|e| panic!("{uri}: {e}")))
}

fn holds(expected: &Expected, head: &(Option<String>, Option<String>)) -> bool {
    match expected {
        Expected::Cursor(want) => head.1.as_ref() == want.as_ref().map(|c| &c.0),
        Expected::Replaces(want) => head.0.as_deref() == want.as_ref().map(CommitId::as_str),
    }
}

impl Warehouse for FileWarehouse {
    async fn head(&self, tables: &Tables) -> Result<Option<SinkHead>, Error> {
        let db = self.read();
        match db.heads.get(&tables.head.key()).map(Vec::as_slice) {
            None | Some([] | [(None, _)]) => Ok(None),
            Some([(Some(id), cursor)]) => Ok(Some(SinkHead {
                commit_id: CommitId::parse(id)?,
                cursor: cursor.clone().map(Cursor),
                identity: db
                    .identities
                    .get(&tables.head.key())
                    .map(|j| serde_json::from_str(j).expect("identity decodes")),
            })),
            Some(_) => Err(Error::Invalid("head holds more than one row".into())),
        }
    }

    async fn committed(&self, tables: &Tables, commit_id: &CommitId) -> Result<bool, Error> {
        Ok(self
            .read()
            .logs
            .get(&tables.log.key())
            .is_some_and(|l| l.iter().any(|(c, _)| c == commit_id.as_str())))
    }

    async fn load(&self, job_id: &str, uris: &[String], stage: &TableId) -> Result<u64, Error> {
        self.with(|db| {
            if let Some(job) = db.jobs.get(job_id) {
                return match job {
                    Job::Loaded(n) => Ok(*n),
                    Job::Failed {
                        transient: true,
                        message,
                    } => Err(Error::store(message.clone())),
                    Job::Failed { message, .. } => Err(Error::Invalid(message.clone())),
                    Job::Published(_) => panic!("job id {job_id} reused for a load"),
                };
            }
            if db.load_failures > 0 {
                db.load_failures -= 1;
                db.jobs.insert(
                    job_id.into(),
                    Job::Failed {
                        transient: true,
                        message: "backendError".into(),
                    },
                );
                return Err(Error::store("backendError"));
            }
            // A missing file fails the job for good, as a load of a deleted
            // Cloud Storage object does.
            if let Some(gone) = uris.iter().find(|u| !std::path::Path::new(u).exists()) {
                let message = format!("notFound: {gone}");
                db.jobs.insert(
                    job_id.into(),
                    Job::Failed {
                        transient: false,
                        message: message.clone(),
                    },
                );
                return Err(Error::Invalid(message));
            }
            let mut ids = Vec::new();
            let mut columns = None;
            let mut changes = Vec::new();
            for u in uris {
                let bytes = bytes_of(u);
                let (more, names) = ids_in(bytes.clone());
                ids.extend(more);
                columns.get_or_insert(names);
                changes.extend(read_changes(bytes));
            }
            let n = ids.len() as u64;
            db.tables.insert(stage.key(), ids);
            db.stage_changes.insert(stage.key(), changes);
            if let Some(names) = columns {
                db.stage_columns.insert(stage.key(), names);
            }
            db.jobs.insert(job_id.into(), Job::Loaded(n));
            Ok(n)
        })
    }

    async fn prepare(
        &self,
        tables: &Tables,
        stage: Option<&TableId>,
        layout: &Layout,
    ) -> Result<(), Error> {
        self.with(|db| {
            db.heads
                .entry(tables.head.key())
                .or_insert_with(|| vec![(None, None)]);
            db.logs.entry(tables.log.key()).or_default();
            let target = tables.target.key();
            if !db.tables.contains_key(&target) {
                if stage.is_none() {
                    return Err(Error::Invalid("no stage to create the target from".into()));
                }
                db.tables.insert(target.clone(), Vec::new());
                if let Some(cols) = stage
                    .and_then(|st| db.stage_columns.get(&st.key()))
                    .cloned()
                {
                    let cols = cols
                        .into_iter()
                        .filter(|c| !layout.omit.contains(c))
                        .collect();
                    db.target_columns.insert(target.clone(), cols);
                }
                if !layout.is_empty() {
                    db.layouts.insert(target, record(layout));
                }
                return Ok(());
            }
            let found = db.layouts.get(&target).cloned().unwrap_or_default();
            if !layout.is_empty() && found != record(layout) {
                return Err(Error::Invalid(format!(
                    "{target} is laid out as {found:?}; the stream asks for {:?}",
                    record(layout)
                )));
            }
            Ok(())
        })
    }

    async fn publish(&self, job_id: &str, p: &Publish) -> Result<PublishOutcome, Error> {
        // The publish inserts exactly the staged columns.
        if let Some(stage) = &p.stage {
            let staged = self.read().stage_columns.get(&stage.key()).cloned();
            assert_eq!(Some(p.columns.clone()), staged, "publish columns");
        }
        self.with(|db| {
            if let Some(job) = db.jobs.get(job_id) {
                return match job {
                    Job::Published(true) => Ok(PublishOutcome::Applied),
                    Job::Published(false) => Ok(PublishOutcome::AlreadyApplied),
                    Job::Failed {
                        transient: true,
                        message,
                    } => Err(Error::store(message.clone())),
                    Job::Failed { message, .. } if message == "conflict" => Err(Error::Conflict),
                    Job::Failed { message, .. } => Err(Error::Invalid(message.clone())),
                    Job::Loaded(_) => panic!("job id {job_id} reused for a publish"),
                };
            }
            if db.concurrent_aborts > 0 {
                db.concurrent_aborts -= 1;
                let message = "Transaction is aborted due to concurrent update".to_owned();
                db.jobs.insert(
                    job_id.into(),
                    Job::Failed {
                        transient: true,
                        message: message.clone(),
                    },
                );
                return Err(Error::store(message));
            }
            let log = db.logs.entry(p.tables.log.key()).or_default();
            if log.iter().any(|(c, _)| c == p.commit_id.as_str()) {
                db.jobs.insert(job_id.into(), Job::Published(false));
                return Ok(PublishOutcome::AlreadyApplied);
            }
            let head = db
                .heads
                .get(&p.tables.head.key())
                .cloned()
                .unwrap_or_default();
            if head.len() != 1 || !holds(&p.expected, &head[0]) {
                db.jobs.insert(
                    job_id.into(),
                    Job::Failed {
                        transient: false,
                        message: "conflict".into(),
                    },
                );
                return Err(Error::Conflict);
            }
            let staged = match &p.stage {
                // The files hold one column, `id`: the publish inserts
                // exactly the staged columns.
                Some(s) => db.tables.get(&s.key()).cloned().expect("stage loaded"),
                None => Vec::new(),
            };
            if let (Some(m), Some(stage)) = (&p.merge, &p.stage) {
                let head_commit = head[0].0.clone();
                if let Err(message) =
                    merge_publish(db, p, m, stage, &staged, head_commit.as_deref())
                {
                    db.jobs.insert(
                        job_id.into(),
                        Job::Failed {
                            transient: false,
                            message: message.clone(),
                        },
                    );
                    return Err(Error::Invalid(message));
                }
            }
            let target = db.tables.entry(p.tables.target.key()).or_default();
            if p.merge.is_none() {
                if p.mode == LoadMode::Replace {
                    target.clear();
                }
                target.extend(staged);
            }
            db.heads.insert(
                p.tables.head.key(),
                vec![(
                    Some(p.commit_id.to_string()),
                    p.cursor_to.as_ref().map(|c| c.0.clone()),
                )],
            );
            db.identities.insert(
                p.tables.head.key(),
                serde_json::to_string(&p.identity).expect("identity encodes"),
            );
            db.logs.entry(p.tables.log.key()).or_default().push((
                p.commit_id.to_string(),
                p.cursor_to.as_ref().map(|c| c.0.clone()),
            ));
            db.jobs.insert(job_id.into(), Job::Published(true));
            if db.lost_publish_replies > 0 {
                db.lost_publish_replies -= 1;
                return Err(Error::store("connection reset"));
            }
            Ok(PublishOutcome::Applied)
        })
    }

    fn job_cost(&self, job_id: &str) -> Option<JobCost> {
        matches!(self.read().jobs.get(job_id), Some(Job::Published(_))).then_some(JobCost {
            bytes_billed: BYTES_BILLED,
            slot_ms: SLOT_MS,
            merged_unpruned: false,
        })
    }

    async fn columns(&self, table: &TableId) -> Result<Option<Vec<String>>, Error> {
        let db = self.read();
        Ok(db.tables.contains_key(&table.key()).then(|| {
            db.target_columns
                .get(&table.key())
                .cloned()
                .unwrap_or_default()
        }))
    }

    async fn stream_head(&self, table: &TableId) -> Result<Option<StoredHead>, Error> {
        Ok(self
            .read()
            .stream_heads
            .get(&table.key())
            .map(|(head, version, epoch)| StoredHead {
                head: head.clone(),
                version: *version,
                epoch: *epoch,
            }))
    }

    async fn replace_stream_head(
        &self,
        job_id: &str,
        w: &HeadWrite,
    ) -> Result<PublishOutcome, Error> {
        self.halt_at("before");
        let result = self.with(|db| {
            if db.jobs.contains_key(job_id) && db.stream_head_lookup_failures > 0 {
                db.stream_head_lookup_failures -= 1;
                return Err(Error::store("connection reset"));
            }
            if let Some(job) = db.jobs.get(job_id) {
                return match job {
                    Job::Published(true) => Ok(PublishOutcome::Applied),
                    Job::Published(false) => Ok(PublishOutcome::AlreadyApplied),
                    Job::Failed {
                        transient: true,
                        message,
                    } => Err(Error::store(message.clone())),
                    Job::Failed { .. } => Err(Error::Conflict),
                    Job::Loaded(_) => panic!("job id {job_id} reused for a stream head"),
                };
            }
            let key = w.table.key();
            if db.stream_head_aborts > 0 {
                // The REST warehouse maps a lost race to a conflict.
                db.stream_head_aborts -= 1;
                if let Some(winner) = db.stream_head_abort_winner.take() {
                    db.stream_head_writes
                        .entry(key.clone())
                        .or_default()
                        .push((winner.0.clone(), winner.1));
                    db.stream_heads.insert(key.clone(), winner);
                }
                db.jobs.insert(
                    job_id.into(),
                    Job::Failed {
                        transient: false,
                        message: "Transaction is aborted due to concurrent update".into(),
                    },
                );
                return Err(Error::Conflict);
            }
            if db.stream_head_failures > 0 {
                db.stream_head_failures -= 1;
                let message = "backendError".to_owned();
                db.jobs.insert(
                    job_id.into(),
                    Job::Failed {
                        transient: true,
                        message: message.clone(),
                    },
                );
                return Err(Error::store(message));
            }
            let row = db.stream_heads.get(&key).cloned();
            if row
                .as_ref()
                .is_some_and(|(h, v, _)| *v == w.version && *h == w.head)
            {
                db.jobs.insert(job_id.into(), Job::Published(false));
                return Ok(PublishOutcome::AlreadyApplied);
            }
            let holds = match (&row, w.found) {
                (None, None) => true,
                (Some((_, v, e)), Some(f)) => *v == f && *e <= w.epoch,
                _ => false,
            };
            if !holds {
                db.jobs.insert(
                    job_id.into(),
                    Job::Failed {
                        transient: false,
                        message: "dexaflow-stream-head-conflict".into(),
                    },
                );
                return Err(Error::Conflict);
            }
            db.stream_heads
                .insert(key.clone(), (w.head.clone(), w.version, w.epoch));
            db.stream_head_writes
                .entry(key)
                .or_default()
                .push((w.head.clone(), w.version));
            db.jobs.insert(job_id.into(), Job::Published(true));
            if db.lost_stream_head_replies > 0 {
                db.lost_stream_head_replies -= 1;
                return Err(Error::store("connection reset"));
            }
            Ok(PublishOutcome::Applied)
        });
        if result.is_ok() {
            self.halt_at("after");
        }
        result
    }

    async fn drop_table(&self, table: &TableId) -> Result<(), Error> {
        self.with(|db| {
            db.tables.remove(&table.key());
            db.stream_heads.remove(&table.key());
        });
        Ok(())
    }
}

/// Removes the lock file when dropped.
struct Unlock(std::path::PathBuf);

impl Drop for Unlock {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}
