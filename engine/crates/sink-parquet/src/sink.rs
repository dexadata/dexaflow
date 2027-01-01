//! The Parquet sink: the publish of ADR 0127 as an Iceberg table, on any
//! object store that has a create only write.
//!
//! A publish writes the engine's manifest of the generation under
//! `_dexaflow/`, checks every file, writes the Iceberg manifests and the
//! manifest list of the new snapshot, and then creates metadata version
//! N + 1, where N is the version the precondition was checked against.
//! Only one writer can create a given version, so that write is the
//! compare and set of ADR 0127 item 6, and it is the one step that makes a
//! generation visible.
//!
//! # Retention and the publish window
//!
//! The sweep deletes data no kept snapshot names and staged data older
//! than the retention (at least 24 h); snapshots older than the retention
//! expire at the next publish. A commit, in turn, refuses to publish a file
//! or a manifest older than half the retention, and refuses to move the
//! pointer if more than a quarter of the retention passed since it verified
//! its files. So a file the sweep may delete is a file no commit can still
//! publish, whatever order the two run in, as long as a commit process is
//! not frozen for more than a quarter of the retention. And a commit that
//! already applied is still found among the kept snapshots for as long as
//! it could publish again.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use arrow_schema::SchemaRef;
use dexaflow_engine_core::{
    Attempt, CommitId, CommitOutcome, CommitStatus, Cursor, DoneMarker, Error, Expected, FORMAT,
    Generation, LoadMode, Manifest, NoObserver, Sink, SinkClass, SinkHead, Step, StepObserver,
    StreamRef,
};
use futures::{StreamExt, TryStreamExt};
use object_store::path::Path;
use object_store::{ObjectMeta, ObjectStore, ObjectStoreExt, PutMode, PutOptions};
use serde::Deserialize;

use crate::catalog::{CatalogConfig, Maintenance, RestPointer, TableLocation};
use crate::iceberg::avro::{self, DataFile, Entry, ManifestFile, Status};
use crate::iceberg::metadata::{
    CURSOR_INLINE_MAX, Publish, StoredCursor, TableMetadata, sha256_hex, snapshot_id,
};
use crate::iceberg::schema::TableSchema;
use crate::layout::Layout;
use crate::pointer::{Head, MetadataFiles, TablePointer};
use crate::writer::{ParquetWriter, WriterOptions, WriterParts};

/// How many times a commit re-reads the table after losing the race for a
/// metadata version before it gives up with a storage error the task may
/// retry.
const MAX_RACES: usize = 64;

/// Files checked at once when a commit verifies that every listed file is
/// there with its size.
const VERIFY_CONCURRENCY: usize = 16;

/// Manifests carried from snapshot to snapshot before an append merges
/// them into one, so a reader opens a bounded number of manifests.
pub(crate) const MERGE_AT: usize = 100;

/// The shortest retention a sink accepts.
pub const MIN_RETENTION: Duration = Duration::from_hours(24);

/// The retention of a sink that does not set one.
pub const DEFAULT_RETENTION: Duration = Duration::from_hours(7 * 24);

/// The shortest time between two sweeps of one table.
const MIN_SWEEP_INTERVAL: Duration = Duration::from_hours(1);

/// The longest time between two sweeps of one table.
const MAX_SWEEP_INTERVAL: Duration = Duration::from_hours(24);

/// The clock a sink compares store timestamps with.
pub type Clock = Arc<dyn Fn() -> SystemTime + Send + Sync>;

/// A data file of the current snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableFile {
    /// Location relative to the sink root.
    pub path: String,
    /// Rows in the file.
    pub rows: u64,
    /// Size in bytes.
    pub bytes: u64,
}

/// One manifest of a snapshot with the entries it lists, their sequence
/// numbers inherited where the manifest left them out.
struct Read {
    file: ManifestFile,
    entries: Vec<Entry>,
}

/// The Parquet sink of one stream, rooted at a prefix of an object store.
#[derive(Clone)]
pub struct ParquetSink {
    store: Arc<dyn ObjectStore>,
    pub(crate) layout: Layout,
    options: WriterOptions,
    observer: Arc<dyn StepObserver>,
    retention: Duration,
    clock: Clock,
    pointer: Arc<dyn TablePointer>,
    catalog: Option<Arc<RestPointer>>,
    endpoint_check: Arc<EndpointCheck>,
    /// The table schema the plan fixed for this generation's files: their
    /// field ids by name and the next ids for new columns.
    table: Option<TableSchema>,
}

/// Decides whether the storage endpoint a catalog vends keys for may take
/// them; the engine passes its rule for every endpoint a client is given.
pub type EndpointCheck = dyn Fn(&str) -> Result<(), Error> + Send + Sync;

fn millis(t: SystemTime) -> i64 {
    t.duration_since(SystemTime::UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
}

fn count(n: u64) -> Result<i32, Error> {
    i32::try_from(n).map_err(|_| Error::Invalid(format!("{n} files do not fit a manifest")))
}

fn rows(n: u64) -> Result<i64, Error> {
    i64::try_from(n).map_err(|_| Error::Invalid(format!("{n} rows do not fit a manifest")))
}

impl ParquetSink {
    /// A sink for the stream whose files live under `root` in `store`, with
    /// the [`DEFAULT_RETENTION`]. `location` is the URI table readers know
    /// `root` by (`s3://bucket/prefix`, or an absolute path on a local
    /// disk); every file the table names is written under it.
    #[must_use]
    pub fn new(
        store: Arc<dyn ObjectStore>,
        root: Path,
        location: &str,
        options: WriterOptions,
    ) -> Self {
        let layout = Layout::new(root, location);
        let pointer = Arc::new(MetadataFiles {
            store: Arc::clone(&store),
            layout: layout.clone(),
        });
        Self {
            store,
            layout,
            options,
            observer: Arc::new(NoObserver),
            retention: DEFAULT_RETENTION,
            clock: Arc::new(SystemTime::now),
            pointer,
            catalog: None,
            endpoint_check: Arc::new(|_| Ok(())),
            table: None,
        }
    }

    /// The sink with `check` deciding whether a storage endpoint a catalog
    /// vends keys for may take them, before any key is sent there. Without
    /// one, any `http` or `https` endpoint may.
    #[must_use]
    pub fn with_endpoint_check(self, check: Arc<EndpointCheck>) -> Self {
        Self {
            endpoint_check: check,
            ..self
        }
    }

    /// Checks that the store refuses a create only write of an object that
    /// exists, the one property every publish rests on: metadata version
    /// N + 1 is created only if absent, so a store that ignores
    /// `If-None-Match` lets two commits both publish and one of them is
    /// lost. Writes a probe object under `_dexaflow/probe/`, creates it a
    /// second time, and deletes it.
    ///
    /// # Errors
    ///
    /// [`Error::Invalid`] when the second create succeeds, naming the
    /// store; [`Error::Store`] when the backend fails.
    pub async fn check_create_only(&self, generation: &Generation) -> Result<(), Error> {
        let tag = self
            .now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos());
        let rel = Layout::probe(generation, tag);
        // The first create stands whatever it answers: a probe object
        // already there makes the second one the test all the same.
        self.create(&rel, b"1".to_vec()).await?;
        let honoured = !self.create(&rel, b"2".to_vec()).await?;
        self.delete_all(vec![self.layout.abs(&rel)?]).await?;
        if honoured {
            Ok(())
        } else {
            Err(Error::Invalid(format!(
                "the store at {} accepted a second create only write of the same \
                 object: it ignores If-None-Match, so two commits could both \
                 publish and one would be lost; use a store with conditional \
                 writes (see the sink's list of stores known to work)",
                self.layout.location()
            )))
        }
    }

    /// Publishes through the Iceberg REST catalog of `config` instead of
    /// the create only metadata file (ADR 0127, amendment of 2026-12-30).
    /// The catalog becomes the only pointer: the sink writes no metadata
    /// file and no version hint, and reads the head from the catalog.
    ///
    /// # Errors
    ///
    /// [`Error::Invalid`] when the configuration names no table or its
    /// root certificates do not parse.
    pub fn with_catalog(mut self, config: CatalogConfig) -> Result<Self, Error> {
        let rest = Arc::new(RestPointer::new(
            config,
            self.layout.location(),
            self.layout.store_url(),
        )?);
        self.pointer = Arc::clone(&rest) as Arc<dyn TablePointer>;
        self.catalog = Some(rest);
        Ok(self)
    }

    /// The sink at the table's place in the catalog, for the tasks after
    /// the plan: under the location the catalog recorded when it chose it,
    /// and with the store signed by the keys it vends when the connection
    /// asks for them. Any other sink is returned as it is.
    ///
    /// # Errors
    ///
    /// [`Error::Invalid`] when the catalog has no such table (the plan
    /// creates it) or put it outside the sink connection's store with no
    /// vended keys, [`Error::Store`] when it cannot be reached.
    pub async fn at_catalog_table(self) -> Result<Self, Error> {
        let Some(rest) = self.catalog.clone() else {
            return Ok(self);
        };
        let vended = rest.config().vended_credentials;
        if rest.config().location == TableLocation::Sink && !vended {
            return Ok(self);
        }
        let location = rest.table_location().await?;
        let (store, root) = if vended {
            crate::vended::s3_store(Arc::clone(&rest), &location, &*self.endpoint_check).await?
        } else {
            let rel = self
                .layout
                .store_url()
                .and_then(|base| location.strip_prefix(&base).map(str::to_owned))
                .ok_or_else(|| {
                    Error::Invalid(format!(
                        "the catalog put the table at {location}, outside the sink connection's store"
                    ))
                })?;
            let root = Path::parse(&rel).map_err(|e| Error::Invalid(format!("{location}: {e}")))?;
            (Arc::clone(&self.store), root)
        };
        // The pointer is the catalog already, from with_catalog.
        Ok(Self {
            store,
            layout: Layout::new(root, &location),
            ..self
        })
    }

    /// Checks at plan, before any data task runs, that this sink can keep
    /// `cursor`, the cursor a generation publishes. A cursor longer than
    /// the table properties take lives in the engine manifest, which no
    /// snapshot names, so a catalog that removes such files would take the
    /// table's cursor with it.
    ///
    /// # Errors
    ///
    /// [`Error::Invalid`] for a long cursor on such a catalog.
    pub fn check_cursor(&self, cursor: Option<&Cursor>) -> Result<(), Error> {
        if self.unreferenced_after().is_some()
            && matches!(cursor.map(StoredCursor::of), Some(StoredCursor::Digest(_)))
        {
            return Err(Error::Invalid(format!(
                "the cursor is longer than {CURSOR_INLINE_MAX} bytes, and this catalog removes \
                 the files no snapshot names, where a longer cursor is kept; use a shorter \
                 cursor column"
            )));
        }
        Ok(())
    }

    /// The age past which the catalog removes a file no snapshot names, and
    /// its profile's default, when the connection set an age above that
    /// default: a table configured so is safe, a mistyped age is not.
    #[must_use]
    pub fn unreferenced_age_raised(&self) -> Option<(Duration, Duration)> {
        let c = self.catalog.as_ref()?.config();
        let default = c.profile.profile().removes_unreferenced_after?;
        c.unreferenced_after
            .filter(|set| *set > default)
            .map(|set| (set, default))
    }

    /// Proves the catalog's commit path before any data is written: the
    /// configuration answers, the commit endpoint is listed when the
    /// catalog lists endpoints, and, for a table that exists, a commit
    /// with the requirements and no updates succeeds. Without a catalog
    /// there is nothing to prove here.
    ///
    /// # Errors
    ///
    /// [`Error::Invalid`] when the catalog refuses, [`Error::Store`] when it
    /// cannot be reached.
    pub async fn check_catalog(&self) -> Result<(), Error> {
        match &self.catalog {
            Some(c) => c.check().await,
            None => Ok(()),
        }
    }

    /// Creates the catalog table for files of `schema` when the catalog has
    /// none, and checks an existing one: the same columns and field ids,
    /// and the location the sink writes under. The plan calls it before
    /// any data task writes, since a catalog may refuse to create a table
    /// at a location that already holds files. Without a catalog the first
    /// publish creates the table, and this does nothing.
    ///
    /// # Errors
    ///
    /// [`Error::SchemaMismatch`] for a table with other columns,
    /// [`Error::Invalid`] for one elsewhere or a refused create,
    /// [`Error::Store`] when the catalog cannot be reached.
    pub async fn ensure_table(&self, schema: &SchemaRef) -> Result<(), Error> {
        self.ensure_catalog_table(schema).await
    }

    /// The table schema files of `schema` are written under, as JSON: the
    /// published table's field ids by name and the next ids for new
    /// columns, or ids by position for the first publish. The plan reads
    /// it once and hands it to every data task of the generation through
    /// [`ParquetSink::with_table_schema`], so a data task never reads the
    /// head, which may move before one of them retries.
    ///
    /// # Errors
    ///
    /// [`Error::SchemaMismatch`] when the table cannot take the columns,
    /// [`Error::Store`] when the head cannot be read.
    pub async fn table_schema(&self, schema: &arrow_schema::Schema) -> Result<String, Error> {
        let head = self.pointer.current().await?;
        Self::table_for(head.as_ref(), schema)?.0.to_json()
    }

    /// Writes files under `table`, the JSON [`ParquetSink::table_schema`]
    /// gave the plan. Without one the files take field ids by position.
    ///
    /// # Errors
    ///
    /// [`Error::Invalid`] when `table` does not decode.
    pub fn with_table_schema(mut self, table: Option<&str>) -> Result<Self, Error> {
        self.table = table.map(TableSchema::from_json).transpose()?;
        Ok(self)
    }

    async fn ensure_catalog_table(&self, schema: &SchemaRef) -> Result<(), Error> {
        let Some(c) = &self.catalog else {
            return Ok(());
        };
        let (table, _) = TableSchema::of(schema)?;
        c.ensure(&table).await.map(|_| ())
    }

    /// Whether the engine deletes files under the table that a published
    /// snapshot may name: not when the catalog owns maintenance.
    fn owns_table_files(&self) -> bool {
        self.catalog
            .as_ref()
            .is_none_or(|c| c.maintenance() == Maintenance::Engine)
    }

    /// Reports every step of the protocol to `observer`.
    #[must_use]
    pub fn with_observer(mut self, observer: Arc<dyn StepObserver>) -> Self {
        self.observer = observer;
        self
    }

    /// Sets how long unreferenced staged data and old snapshots are kept.
    /// Every sink of one root must use the same value.
    ///
    /// # Errors
    ///
    /// [`Error::Invalid`] when `retention` is shorter than [`MIN_RETENTION`].
    pub fn with_retention(mut self, retention: Duration) -> Result<Self, Error> {
        if retention < MIN_RETENTION {
            return Err(Error::Invalid(format!(
                "retention {retention:?} is shorter than the floor of {MIN_RETENTION:?}"
            )));
        }
        self.retention = retention;
        Ok(self)
    }

    /// Replaces the clock, for simulations and tests that move time.
    #[must_use]
    pub fn with_clock(mut self, clock: Clock) -> Self {
        self.clock = clock;
        self
    }

    fn now(&self) -> SystemTime {
        (self.clock)()
    }

    /// The oldest a file or a manifest may be for a commit to publish it:
    /// half the retention, or half the age past which the catalog removes
    /// a file no snapshot names when that is shorter, so the catalog never
    /// removes a file this commit is about to name.
    fn publish_window(&self) -> Duration {
        self.unreferenced_after()
            .map_or(self.retention, |after| after.min(self.retention))
            / 2
    }

    /// The age past which the catalog removes a file under the table that
    /// no snapshot names, when it does.
    fn unreferenced_after(&self) -> Option<Duration> {
        self.catalog
            .as_ref()
            .and_then(|c| c.config().unreferenced_after)
    }

    fn older_than(&self, at: SystemTime, age: Duration) -> bool {
        self.now().checked_sub(age).is_some_and(|limit| at < limit)
    }

    fn cutoff(&self) -> SystemTime {
        self.now()
            .checked_sub(self.retention)
            .unwrap_or(SystemTime::UNIX_EPOCH)
    }

    async fn get(&self, rel: &str) -> Result<Option<bytes::Bytes>, Error> {
        match self.store.get(&self.layout.abs(rel)?).await {
            Ok(r) => r.bytes().await.map(Some).map_err(Error::store),
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(e) => Err(Error::store(e)),
        }
    }

    async fn get_json<T: for<'de> Deserialize<'de>>(&self, rel: &str) -> Result<Option<T>, Error> {
        match self.get(rel).await? {
            Some(bytes) => serde_json::from_slice(&bytes)
                .map(Some)
                .map_err(|e| Error::Invalid(format!("{rel}: {e}"))),
            None => Ok(None),
        }
    }

    async fn get_uri(&self, uri: &str) -> Result<bytes::Bytes, Error> {
        let rel = self.layout.rel_of_uri(uri)?;
        self.get(&rel)
            .await?
            .ok_or_else(|| Error::Invalid(format!("{uri} is named by the table but missing")))
    }

    async fn head_object(&self, rel: &str) -> Result<Option<ObjectMeta>, Error> {
        match self.store.head(&self.layout.abs(rel)?).await {
            Ok(m) => Ok(Some(m)),
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(e) => Err(Error::store(e)),
        }
    }

    /// Creates `rel` with `body` only if nothing is there. `Ok(false)` when
    /// something already was.
    async fn create(&self, rel: &str, body: Vec<u8>) -> Result<bool, Error> {
        match self
            .store
            .put_opts(
                &self.layout.abs(rel)?,
                body.into(),
                PutOptions::from(PutMode::Create),
            )
            .await
        {
            Ok(_) => Ok(true),
            Err(object_store::Error::AlreadyExists { .. }) => Ok(false),
            Err(e) => Err(Error::store(e)),
        }
    }

    /// Writes the Avro file `rel`, or keeps the one another process of the
    /// same commit wrote first (it lists the same entries). Its length.
    async fn write_avro(&self, rel: &str, body: Vec<u8>) -> Result<i64, Error> {
        let len = body.len();
        let size = if self.create(rel, body).await? {
            len as u64
        } else {
            self.head_object(rel)
                .await?
                .ok_or_else(|| Error::store(format!("{rel} vanished")))?
                .size
        };
        i64::try_from(size).map_err(|_| Error::Invalid(format!("{rel} is too large")))
    }

    async fn verify_one(&self, f: &dexaflow_engine_core::StagedFile) -> Result<(), Error> {
        let meta = self
            .head_object(&f.path)
            .await?
            .ok_or_else(|| Error::Stale(format!("listed file {} is missing", f.path)))?;
        if meta.size != f.bytes {
            return Err(Error::Stale(format!(
                "listed file {} has {} bytes, its marker says {}",
                f.path, meta.size, f.bytes
            )));
        }
        if self.older_than(SystemTime::from(meta.last_modified), self.publish_window()) {
            return Err(Error::Stale(format!(
                "listed file {} is older than the publish window",
                f.path
            )));
        }
        Ok(())
    }

    /// Checks every listed file is there with its size and young enough to
    /// publish, a few at a time.
    pub(crate) async fn verify(
        &self,
        files: &[dexaflow_engine_core::StagedFile],
    ) -> Result<(), Error> {
        futures::stream::iter(files.iter().cloned())
            .map(|f| async move { self.verify_one(&f).await })
            .buffer_unordered(VERIFY_CONCURRENCY)
            .try_collect::<()>()
            .await
    }

    /// Writes the manifest of `m`, or reads the one already written for its
    /// commit id. The first manifest written for a generation is the one
    /// that publishes: a commit retried after a data task rerun publishes
    /// the earlier, equally complete, set of files, if it still can.
    async fn write_manifest(&self, m: &Manifest) -> Result<Manifest, Error> {
        let rel = Layout::manifest(&m.commit_id);
        let body = serde_json::to_vec(m).map_err(|e| Error::Invalid(e.to_string()))?;
        if self.create(&rel, body).await? {
            self.observer.reached(Step::ManifestWritten);
            return Ok(m.clone());
        }
        let meta = self
            .head_object(&rel)
            .await?
            .ok_or_else(|| Error::store(format!("manifest {rel} vanished")))?;
        let existing: Manifest = self
            .get_json(&rel)
            .await?
            .ok_or_else(|| Error::store(format!("manifest {rel} vanished")))?;
        if existing.commit_id != m.commit_id
            || existing.stream != m.stream
            || existing.generation != m.generation
            || existing.mode != m.mode
            || existing.expected != m.expected
            || existing.cursor_to != m.cursor_to
        {
            return Err(Error::Invalid(format!(
                "manifest {rel} records another plan for this commit id"
            )));
        }
        if self.older_than(SystemTime::from(meta.last_modified), self.publish_window()) {
            return Err(Error::Stale(format!(
                "manifest {rel} is older than the publish window"
            )));
        }
        self.observer.reached(Step::ManifestWritten);
        Ok(existing)
    }

    async fn read_list(&self, uri: &str) -> Result<Vec<ManifestFile>, Error> {
        avro::read_manifest_list(&self.get_uri(uri).await?)
    }

    async fn read_manifest(&self, file: ManifestFile) -> Result<Read, Error> {
        let mut entries = avro::read_manifest(&self.get_uri(&file.path).await?)?;
        for e in &mut entries {
            e.sequence = e.sequence.or(Some(file.sequence));
            e.file_sequence = e.file_sequence.or(Some(file.sequence));
        }
        Ok(Read { file, entries })
    }

    /// The manifests of the current snapshot that list live files.
    async fn live(&self, table: &TableMetadata) -> Result<Vec<Read>, Error> {
        let Some(snapshot) = table.current() else {
            return Ok(Vec::new());
        };
        let mut out = Vec::new();
        for f in self.read_list(&snapshot.manifest_list).await? {
            if f.has_live_files() {
                out.push(self.read_manifest(f).await?);
            }
        }
        Ok(out)
    }

    /// The data files a reader of the table sees, in manifest order.
    ///
    /// # Errors
    ///
    /// [`Error::Store`] when the backend fails; [`Error::Invalid`] when a
    /// record is malformed.
    pub async fn visible_files(&self) -> Result<Vec<TableFile>, Error> {
        let Some(head) = self.pointer.current().await? else {
            return Ok(Vec::new());
        };
        let mut files = Vec::new();
        for r in self.live(&head.metadata).await? {
            for e in r
                .entries
                .into_iter()
                .filter(|e| e.status != Status::Deleted)
            {
                files.push(TableFile {
                    path: self.layout.rel_of_uri(&e.file.path)?,
                    rows: e.file.records,
                    bytes: e.file.bytes,
                });
            }
        }
        Ok(files)
    }

    /// The URI of the current metadata file, for readers that open a table
    /// by its metadata file. `None` before the first publish.
    ///
    /// # Errors
    ///
    /// [`Error::Store`] when the backend fails; [`Error::Invalid`] when the
    /// metadata is malformed.
    pub async fn metadata_location(&self) -> Result<Option<String>, Error> {
        Ok(self.pointer.current().await?.map(|h| h.uri))
    }

    /// The location, in `store`, of a file listed by [`Self::visible_files`].
    ///
    /// # Errors
    ///
    /// [`Error::Invalid`] when `rel` is not a valid location.
    pub fn location(&self, rel: &str) -> Result<Path, Error> {
        self.layout.abs(rel)
    }

    /// The retention job of ADR 0127 item 9. Deletes every object under
    /// `data/`, `metadata/`, the engine manifests and the probes last modified before
    /// now less the retention, except what a kept snapshot names (its
    /// manifest list, manifests, live files and engine manifest), the files
    /// of every engine manifest written within the retention, and the
    /// current metadata file. Returns how many objects it deleted.
    ///
    /// What it keeps bounds the storage: the data and metadata of every
    /// snapshot younger than the retention, the data of every generation
    /// attempted within the retention, and staging younger than the
    /// retention. A file a replace removed goes once no kept snapshot names
    /// it. An engine manifest older than the retention can go: a commit
    /// refuses one older than the publish window anyway, and the current
    /// snapshot's, which holds a long cursor, is always kept.
    ///
    /// # Errors
    ///
    /// [`Error::Store`] when the backend fails.
    pub async fn sweep(&self) -> Result<u64, Error> {
        let cutoff = self.cutoff();
        let mut keep: HashSet<String> = HashSet::new();
        let head = self.pointer.current().await?;
        if !self.owns_table_files() {
            // The catalog's own maintenance removes replaced and orphan
            // files; the engine deletes nothing it may have published.
            return Ok(0);
        }
        if let Some(head) = head {
            // The head's file by its URI, whoever named it (this sink or a
            // catalog). A catalog's metadata log is the catalog's to trim,
            // so every file it still lists stays too; the sink's own log
            // names only files younger than the retention already.
            if let Ok(rel) = self.layout.rel_of_uri(&head.uri) {
                keep.insert(rel);
            }
            if self.catalog.is_some() {
                for e in &head.metadata.metadata_log {
                    if let Ok(rel) = self.layout.rel_of_uri(&e.metadata_file) {
                        keep.insert(rel);
                    }
                }
            }
            // Snapshots share manifests, so each is read once, and only
            // when it still names a live file.
            let mut to_read: HashMap<String, ManifestFile> = HashMap::new();
            // A snapshot past the retention is expired for the sweep even
            // before a publish drops it from the metadata.
            let expired = millis(cutoff);
            let current = head.metadata.current_snapshot_id;
            for snapshot in head
                .metadata
                .snapshots
                .iter()
                .filter(|s| Some(s.snapshot_id) == current || s.timestamp_ms >= expired)
            {
                keep.insert(self.layout.rel_of_uri(&snapshot.manifest_list)?);
                if let Some(id) = snapshot.commit_id() {
                    keep.insert(Layout::manifest(&CommitId::parse(id)?));
                }
                for f in self.read_list(&snapshot.manifest_list).await? {
                    let rel = self.layout.rel_of_uri(&f.path)?;
                    keep.insert(rel.clone());
                    if f.has_live_files() {
                        to_read.insert(rel, f);
                    }
                }
            }
            for f in to_read.into_values() {
                for e in self.read_manifest(f).await?.entries {
                    if e.status != Status::Deleted {
                        keep.insert(self.layout.rel_of_uri(&e.file.path)?);
                    }
                }
            }
        }
        keep.insert(Layout::version_hint());
        let manifests = self.layout.abs(&Layout::manifest_dir())?;
        let recent: Vec<String> = self
            .store
            .list(Some(&manifests))
            .map_err(Error::store)
            .try_filter_map(|meta| {
                let young = SystemTime::from(meta.last_modified) >= cutoff;
                let rel = self.layout.rel(&meta.location).filter(|_| young);
                async move { Ok(rel) }
            })
            .try_collect()
            .await?;
        for rel in recent {
            if let Some(m) = self.get_json::<Manifest>(&rel).await? {
                keep.extend(m.files.into_iter().map(|f| f.path));
            }
        }
        let mut doomed = Vec::new();
        for dir in [
            crate::layout::DATA.to_owned(),
            crate::layout::METADATA.to_owned(),
            Layout::manifest_dir(),
            Layout::probe_dir(),
        ] {
            let dir = self.layout.abs(&dir)?;
            let old: Vec<Path> = self
                .store
                .list(Some(&dir))
                .map_err(Error::store)
                .try_filter(|meta| {
                    let old = SystemTime::from(meta.last_modified) < cutoff;
                    let kept = self
                        .layout
                        .rel(&meta.location)
                        .is_none_or(|r| keep.contains(&r));
                    futures::future::ready(old && !kept)
                })
                .map_ok(|meta| meta.location)
                .try_collect()
                .await?;
            doomed.extend(old);
        }
        self.delete_all(doomed).await
    }

    /// How often [`ParquetSink::sweep_if_due`] runs the sweep: a 28th of
    /// the retention (6 h for the default week), never less than an hour
    /// or more than a day. A sweep lists the whole table, so a stream that
    /// commits every minute must not pay for one on every commit.
    #[must_use]
    pub fn sweep_interval(&self) -> Duration {
        (self.retention / 28).clamp(MIN_SWEEP_INTERVAL, MAX_SWEEP_INTERVAL)
    }

    /// Runs [`ParquetSink::sweep`] when none ran within
    /// [`ParquetSink::sweep_interval`], and returns what it deleted, or
    /// `None` when it is not due. The time of the last sweep is the
    /// modification time of one small object of the table, written before
    /// the sweep starts: two commits that race may both sweep, which is
    /// safe, and a sweep that fails waits for the next interval.
    ///
    /// # Errors
    ///
    /// [`Error::Store`] when the backend fails.
    pub async fn sweep_if_due(&self) -> Result<Option<u64>, Error> {
        let record = Layout::sweep_record();
        if let Some(meta) = self.head_object(&record).await?
            && !self.older_than(SystemTime::from(meta.last_modified), self.sweep_interval())
        {
            return Ok(None);
        }
        self.store
            .put(&self.layout.abs(&record)?, bytes::Bytes::new().into())
            .await
            .map_err(Error::store)?;
        self.sweep().await.map(Some)
    }

    pub(crate) async fn delete_all(&self, paths: Vec<Path>) -> Result<u64, Error> {
        let n = paths.len() as u64;
        let locations = futures::stream::iter(paths.into_iter().map(Ok)).boxed();
        self.store
            .delete_stream(locations)
            .try_for_each(|_| futures::future::ready(Ok(())))
            .await
            .or_else(|e| match e {
                object_store::Error::NotFound { .. } => Ok(()),
                e => Err(Error::store(e)),
            })?;
        Ok(n)
    }

    pub(crate) async fn list_under(&self, rel: &str) -> Result<Vec<Path>, Error> {
        let dir = self.layout.abs(rel)?;
        self.store
            .list(Some(&dir))
            .map_ok(|m| m.location)
            .map_err(Error::store)
            .try_collect()
            .await
    }

    /// Writes the manifest of the files `m` adds (or keeps the one a retry
    /// of the same commit wrote), as its manifest list entry with the
    /// sequence numbers still to fill in.
    async fn write_added(&self, m: &Manifest, table_schema: &str) -> Result<ManifestFile, Error> {
        let id = snapshot_id(&m.commit_id);
        let entries: Vec<Entry> = m
            .files
            .iter()
            .map(|f| Entry {
                status: Status::Added,
                snapshot_id: Some(id),
                sequence: None,
                file_sequence: None,
                file: DataFile {
                    path: self.layout.uri(&f.path),
                    records: f.rows,
                    bytes: f.bytes,
                    columns: f.columns.clone(),
                },
            })
            .collect();
        let rel = Layout::added_manifest(&m.commit_id);
        let uri = self.layout.uri(&rel);
        let length = self
            .write_avro(&rel, avro::write_manifest(table_schema, &entries)?)
            .await?;
        Ok(ManifestFile {
            path: uri,
            length,
            sequence: 0,
            min_sequence: 0,
            added_snapshot_id: id,
            added_files: count(entries.len() as u64)?,
            existing_files: 0,
            deleted_files: 0,
            added_rows: rows(m.rows)?,
            existing_rows: 0,
            deleted_rows: 0,
        })
    }

    /// The table metadata that publishes `m` on top of `head`.
    fn next_metadata(
        &self,
        head: Option<&Head>,
        schema: &TableSchema,
        m: &Manifest,
        manifest_list: String,
        list: &[ManifestFile],
        (deleted_files, deleted_rows): (u64, u64),
    ) -> Result<TableMetadata, Error> {
        let now = millis(self.now());
        let base = match head {
            Some(h) => h.metadata.clone().with_schema(schema)?,
            None => TableMetadata::new(self.layout.location(), schema.clone(), now),
        };
        let sum = |f: fn(&ManifestFile) -> i64| -> u64 {
            list.iter().map(|m| u64::try_from(f(m)).unwrap_or(0)).sum()
        };
        Ok(base.publish(
            head.map(|h| h.uri.as_str()),
            &Publish {
                commit_id: m.commit_id.clone(),
                cursor: m.cursor_to.clone(),
                identity: m.identity(),
                mode: m.mode,
                manifest_list,
                now_ms: now,
                expire_before_ms: millis(self.cutoff()),
                added_files: m.files.len() as u64,
                added_rows: m.rows,
                deleted_files,
                deleted_rows,
                total_files: sum(|f| i64::from(f.added_files) + i64::from(f.existing_files)),
                total_rows: sum(|f| f.added_rows + f.existing_rows),
            },
        ))
    }

    /// The table schema files of `arrow` are written under, and `arrow`
    /// with its field ids: the table's ids by name and the next ones for
    /// new columns, or ids by position for the first publish.
    ///
    /// # Errors
    ///
    /// [`Error::SchemaMismatch`] when the table cannot take the columns.
    fn table_for(
        head: Option<&Head>,
        arrow: &arrow_schema::Schema,
    ) -> Result<(TableSchema, SchemaRef), Error> {
        let (file, stamped) = TableSchema::of(arrow)?;
        match head.and_then(|h| Some((h, h.metadata.schema()?))) {
            Some((h, current)) => {
                let table = current
                    .extend(&file, h.metadata.next_schema_id())
                    .map_err(|_| {
                        Error::SchemaMismatch(format!(
                            "the table has other columns ({}); the sink only adds nullable columns",
                            current.difference(&file)
                        ))
                    })?;
                let stamped = table.stamp(arrow)?;
                Ok((table, stamped))
            }
            None => Ok((file, stamped)),
        }
    }

    /// Fails unless the table at `head` can take files of `schema`: the
    /// same columns, or the same with new optional columns appended.
    fn check_schema(head: Option<&Head>, schema: &TableSchema) -> Result<(), Error> {
        match head.and_then(|h| h.metadata.schema()) {
            Some(current) if !current.same_columns(schema) && !current.evolves_to(schema) => {
                let difference = match current.difference(schema) {
                    d if d.is_empty() => "the same columns in another order".to_owned(),
                    d => d,
                };
                Err(Error::SchemaMismatch(format!(
                    "the table has other columns ({difference}); the sink only adds nullable columns"
                )))
            }
            _ => Ok(()),
        }
    }

    /// The long cursor the commit `id` stored, read back from its engine
    /// manifest and checked against the digest the table recorded.
    async fn long_cursor(&self, id: &CommitId, digest: &str) -> Result<Cursor, Error> {
        let rel = Layout::manifest(id);
        let m: Manifest = self.get_json(&rel).await?.ok_or_else(|| {
            Error::Invalid(if self.unreferenced_after().is_some() {
                format!(
                    "manifest {rel} holds the cursor of the table and is missing: this catalog \
                     removes files no snapshot names, so reset the stream's cursor (a new sink \
                     table or a replace) and use a cursor of at most {CURSOR_INLINE_MAX} bytes"
                )
            } else {
                format!("manifest {rel} holds the cursor of the table and is missing")
            })
        })?;
        match m.cursor_to {
            Some(c) if sha256_hex(c.0.as_bytes()) == digest => Ok(c),
            _ => Err(Error::Invalid(format!(
                "manifest {rel} does not hold the cursor the table recorded"
            ))),
        }
    }

    /// [`Self::decide`], and when the commit is already applied, the head
    /// announced again: the commit that published it may have died before
    /// it did.
    async fn decided(
        &self,
        head: Option<&Head>,
        m: &Manifest,
    ) -> Result<Option<CommitOutcome>, Error> {
        let outcome = Self::decide(head, m)?;
        if let (Some(CommitOutcome::AlreadyApplied), Some(h)) = (&outcome, head) {
            self.pointer.announce(h).await;
        }
        Ok(outcome)
    }

    /// What the precondition and the replay check see in `head`.
    fn decide(head: Option<&Head>, m: &Manifest) -> Result<Option<CommitOutcome>, Error> {
        let table = head.map(|h| &h.metadata);
        if table.is_some_and(|t| t.made_by(&m.commit_id)) {
            return Ok(Some(CommitOutcome::AlreadyApplied));
        }
        // A long cursor is compared by its digest, the way it is recorded.
        let holds = match &m.expected {
            Expected::Cursor(want) => {
                table.and_then(TableMetadata::stored_cursor) == want.as_ref().map(StoredCursor::of)
            }
            Expected::Replaces(want) => {
                table.map(TableMetadata::commit).transpose()?.flatten() == *want
            }
        };
        if !holds {
            return Err(Error::Conflict);
        }
        Ok(None)
    }

    /// The manifest list entries of the snapshot `m` makes on top of
    /// `head` at data `sequence`, writing the Avro files they need. Returns them with the
    /// files and rows the publish removed.
    async fn snapshot_manifests(
        &self,
        head: Option<&Head>,
        sequence: i64,
        m: &Manifest,
        added: &ManifestFile,
        table_schema: &str,
    ) -> Result<(Vec<ManifestFile>, u64, u64), Error> {
        let on = head.map_or(0, |h| h.version);
        let id = snapshot_id(&m.commit_id);
        let mut list = vec![ManifestFile {
            sequence,
            min_sequence: sequence,
            ..added.clone()
        }];
        let live = match head {
            Some(h) => self.live(&h.metadata).await?,
            None => Vec::new(),
        };
        let mut deleted = (0u64, 0u64);
        if m.mode == LoadMode::Replace {
            let gone: Vec<Entry> = live
                .into_iter()
                .flat_map(|r| r.entries)
                .filter(|e| e.status != Status::Deleted)
                .map(|e| Entry {
                    status: Status::Deleted,
                    snapshot_id: Some(id),
                    ..e
                })
                .collect();
            if !gone.is_empty() {
                let rel = Layout::deleted_manifest(&m.commit_id, on);
                let uri = self.layout.uri(&rel);
                deleted = (gone.len() as u64, gone.iter().map(|e| e.file.records).sum());
                let length = self
                    .write_avro(&rel, avro::write_manifest(table_schema, &gone)?)
                    .await?;
                list.push(ManifestFile {
                    path: uri,
                    length,
                    sequence,
                    min_sequence: gone
                        .iter()
                        .filter_map(|e| e.sequence)
                        .min()
                        .unwrap_or(sequence),
                    added_snapshot_id: id,
                    added_files: 0,
                    existing_files: 0,
                    deleted_files: count(deleted.0)?,
                    added_rows: 0,
                    existing_rows: 0,
                    deleted_rows: rows(deleted.1)?,
                });
            }
        } else if live.len() >= MERGE_AT {
            let kept: Vec<Entry> = live
                .into_iter()
                .flat_map(|r| r.entries)
                .filter(|e| e.status != Status::Deleted)
                .map(|e| Entry {
                    status: Status::Existing,
                    ..e
                })
                .collect();
            let rel = Layout::merged_manifest(&m.commit_id, on);
            let uri = self.layout.uri(&rel);
            let length = self
                .write_avro(&rel, avro::write_manifest(table_schema, &kept)?)
                .await?;
            list.push(ManifestFile {
                path: uri,
                length,
                sequence,
                min_sequence: kept
                    .iter()
                    .filter_map(|e| e.sequence)
                    .min()
                    .unwrap_or(sequence),
                added_snapshot_id: id,
                added_files: 0,
                existing_files: count(kept.len() as u64)?,
                deleted_files: 0,
                added_rows: 0,
                existing_rows: rows(kept.iter().map(|e| e.file.records).sum())?,
                deleted_rows: 0,
            });
        } else {
            list.extend(live.into_iter().map(|r| r.file));
        }
        Ok((list, deleted.0, deleted.1))
    }
}

impl ParquetSink {
    /// The writer of one data task attempt, under the table schema its plan
    /// fixed, or with ids by position when it fixed none.
    fn writer(
        &self,
        stream: &StreamRef,
        generation: &Generation,
        attempt: &Attempt,
        schema: SchemaRef,
    ) -> Result<ParquetWriter, Error> {
        // The files take the ids the plan fixed, so every data task of a
        // generation stamps the same ones; the commit refuses files whose
        // ids the table no longer has.
        let table = match &self.table {
            Some(t) => {
                let (file, _) = TableSchema::of(&schema)?;
                let takes = t
                    .extend(&file, t.schema_id.saturating_add(1))
                    .is_ok_and(|e| e.same_columns(t));
                if !takes {
                    return Err(Error::SchemaMismatch(format!(
                        "the data task writes other columns than its plan fixed ({})",
                        t.difference(&file)
                    )));
                }
                (t.clone(), t.stamp(&schema)?)
            }
            None => TableSchema::of(&schema)?,
        };
        ParquetWriter::new(
            WriterParts {
                store: Arc::clone(&self.store),
                layout: self.layout.clone(),
                options: self.options.clone(),
                observer: Arc::clone(&self.observer),
            },
            stream,
            generation,
            attempt,
            schema,
            table,
        )
    }
}

impl Sink for ParquetSink {
    type Writer = ParquetWriter;

    fn class(&self, _mode: LoadMode) -> SinkClass {
        SinkClass::Idempotent
    }

    /// Answers with the Iceberg type table of the engine's schema mapping.
    fn check_writable(&self, schema: &arrow_schema::Schema) -> Result<(), Error> {
        let bad = crate::iceberg::schema::unwritable_columns(schema);
        if bad.is_empty() {
            Ok(())
        } else {
            Err(Error::SchemaMismatch(format!(
                "the sink cannot write {} of the stream's columns: {}",
                bad.len(),
                bad.join("; ")
            )))
        }
    }

    /// See [`ParquetSink::check_create_only`]. A sink that publishes
    /// through a catalog writes no metadata file: the catalog's commit is
    /// the compare and set, and [`ParquetSink::check_catalog`] proves it,
    /// so the store gets no probe and needs no conditional writes.
    async fn check_publish(&self, generation: &Generation) -> Result<(), Error> {
        if self.catalog.is_some() {
            return Ok(());
        }
        self.check_create_only(generation).await
    }

    fn open(
        &self,
        stream: &StreamRef,
        generation: &Generation,
        attempt: &Attempt,
        schema: SchemaRef,
    ) -> impl std::future::Future<Output = Result<ParquetWriter, Error>> + Send {
        std::future::ready(self.writer(stream, generation, attempt, schema))
    }

    async fn read_marker(&self, location: &str) -> Result<DoneMarker, Error> {
        let (key, task, segment) = Layout::parse_marker(location)?;
        let m: DoneMarker = self
            .get_json(location)
            .await?
            .ok_or_else(|| Error::Invalid(format!("marker {location} does not exist")))?;
        if m.generation.key() != key
            || m.attempt.task_id() != task
            || m.attempt.segment() != segment
        {
            return Err(Error::Invalid(format!(
                "marker {location} describes another attempt"
            )));
        }
        let dir = Layout::attempt_dir(&m.generation, &m.attempt);
        if let Some(f) = m.files.iter().find(|f| !Layout::is_part_of(&dir, &f.path)) {
            return Err(Error::Invalid(format!(
                "marker {location} lists {} outside its attempt",
                f.path
            )));
        }
        Ok(m)
    }

    async fn read_cursor(&self) -> Result<Option<SinkHead>, Error> {
        match self.pointer.current().await? {
            Some(h) => {
                // Every run plans from here, so a hint a killed commit left
                // behind is repaired at the latest by the next run.
                self.pointer.announce(&h).await;
                let Some(commit_id) = h.metadata.commit()? else {
                    return Ok(None);
                };
                let cursor = match h.metadata.stored_cursor() {
                    None => None,
                    Some(StoredCursor::Inline(c)) => Some(c),
                    Some(StoredCursor::Digest(d)) => Some(self.long_cursor(&commit_id, &d).await?),
                };
                Ok(Some(SinkHead {
                    commit_id,
                    cursor,
                    identity: h.metadata.identity()?,
                }))
            }
            None => Ok(None),
        }
    }

    async fn commit(&self, manifest: &Manifest) -> Result<CommitOutcome, Error> {
        if manifest.format != FORMAT
            || manifest.commit_id != CommitId::of(&manifest.stream, &manifest.generation)
        {
            return Err(Error::Invalid(
                "manifest commit id does not match its generation".into(),
            ));
        }
        if manifest.mode == LoadMode::Merge {
            // A merge needs the delete files of a later slice (ADR 0127
            // amendment of 2026-12-31); the plan refuses it before this.
            return Err(Error::Invalid(
                "the Parquet sink does not merge yet; use append or replace".into(),
            ));
        }
        let mut head = self.pointer.current().await?;
        if let Some(outcome) = self.decided(head.as_ref(), manifest).await? {
            return Ok(outcome);
        }
        // The plan refused it already; a commit of an older plan may not.
        self.check_cursor(manifest.cursor_to.as_ref())?;
        // The engine manifest goes first, so the sweep sees what this commit
        // is about to publish; the files are checked after it.
        let published = self.write_manifest(manifest).await?;
        self.verify(&published.files).await?;
        let verified_at = self.now();
        // A generation whose data tasks wrote no marker at all carries no
        // schema; it can only publish into a table that has one.
        let schema = if manifest.table_schema.is_empty() {
            head.as_ref()
                .and_then(|h| h.metadata.schema().cloned())
                .ok_or_else(|| {
                    Error::Invalid(
                        "the first publish of a table needs the schema of its data tasks".into(),
                    )
                })?
        } else {
            TableSchema::from_json(&manifest.table_schema)?
        };
        Self::check_schema(head.as_ref(), &schema)?;
        let table_schema = schema.to_json()?;
        let id = snapshot_id(&published.commit_id);
        let added = self.write_added(&published, &table_schema).await?;
        for _ in 0..MAX_RACES {
            if self.older_than(verified_at, self.publish_window() / 2) {
                return Err(Error::Stale(
                    "too long passed since the files were verified".into(),
                ));
            }
            let sequence = head.as_ref().map_or(0, |h| h.metadata.last_sequence_number) + 1;
            let (list, deleted_files, deleted_rows) = self
                .snapshot_manifests(head.as_ref(), sequence, &published, &added, &table_schema)
                .await?;
            let on = head.as_ref().map_or(0, |h| h.version);
            let list_rel = Layout::manifest_list(&published.commit_id, on);
            let list_uri = self.layout.uri(&list_rel);
            let parent = head.as_ref().and_then(|h| h.metadata.current_snapshot_id);
            self.write_avro(
                &list_rel,
                avro::write_manifest_list(id, parent, sequence, &list)?,
            )
            .await?;
            let next = self.next_metadata(
                head.as_ref(),
                &schema,
                &published,
                list_uri,
                &list,
                (deleted_files, deleted_rows),
            )?;
            self.observer.reached(Step::SnapshotWritten);
            if let Some(new) = self.pointer.swap(head.as_ref(), &next).await? {
                self.observer.reached(Step::Published);
                self.pointer.announce(&new).await;
                return Ok(CommitOutcome::Applied);
            }
            // Lost the race for this version: read the winner's table.
            head = self.pointer.current().await?;
            if let Some(outcome) = self.decided(head.as_ref(), &published).await? {
                return Ok(outcome);
            }
            Self::check_schema(head.as_ref(), &schema)?;
        }
        Err(Error::store(format!(
            "lost the race for the table metadata {MAX_RACES} times in a row"
        )))
    }

    async fn status(&self, commit_id: &CommitId) -> Result<CommitStatus, Error> {
        match self.pointer.current().await? {
            Some(h) if h.metadata.made_by(commit_id) => {
                // A retried commit task stops here, so this is where the
                // hint its killed attempt never wrote gets written.
                self.pointer.announce(&h).await;
                Ok(CommitStatus::Applied)
            }
            _ => Ok(CommitStatus::Absent),
        }
    }

    async fn abort(&self, generation: &Generation, attempt: &Attempt) -> Result<(), Error> {
        let paths = self
            .list_under(&Layout::attempt_dir(generation, attempt))
            .await?;
        self.delete_all(paths).await.map(|_| ())
    }

    async fn maintain(&self) -> Result<Option<u64>, Error> {
        self.sweep_if_due().await
    }

    async fn published_columns(&self) -> Result<Option<Vec<String>>, Error> {
        Ok(self.pointer.current().await?.and_then(|head| {
            head.metadata
                .schema()
                .map(|s| s.fields.iter().map(|c| c.name.clone()).collect())
        }))
    }

    async fn accepts(&self, schema: &arrow_schema::Schema) -> Result<(), Error> {
        let head = self.pointer.current().await?;
        let (table, _) = Self::table_for(head.as_ref(), schema)?;
        Self::check_schema(head.as_ref(), &table)
    }

    async fn cleanup(&self, generation: &Generation, commit_id: &CommitId) -> Result<u64, Error> {
        if self.status(commit_id).await? != CommitStatus::Applied {
            return Err(Error::Invalid(format!(
                "commit {commit_id} is not published"
            )));
        }
        let m: Manifest = self
            .get_json(&Layout::manifest(commit_id))
            .await?
            .ok_or_else(|| Error::store(format!("manifest of {commit_id} vanished")))?;
        if m.generation != *generation {
            return Err(Error::Invalid(format!(
                "commit {commit_id} belongs to another generation"
            )));
        }
        let keep: HashSet<String> = m.files.into_iter().map(|f| f.path).collect();
        let paths: Vec<Path> = self
            .list_under(&Layout::generation_dir(generation))
            .await?
            .into_iter()
            .filter(|p| self.layout.rel(p).is_some_and(|r| !keep.contains(&r)))
            .collect();
        self.delete_all(paths).await
    }
}
