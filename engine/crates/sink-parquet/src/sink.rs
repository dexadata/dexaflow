//! The Parquet sink: the publish of ADR 0127 on any object store that has a
//! create only write.
//!
//! A publish is two writes. The manifest of the generation is created at a
//! name derived from its commit id; it changes nothing a reader sees. Then
//! entry N + 1 of the log is created, where N is the entry the precondition
//! was checked against. Only one writer can create a given entry, so the
//! log append is the compare and set of ADR 0127 item 6, and it is the one
//! step that makes a generation visible.
//!
//! # Retention and the publish window
//!
//! The sweep deletes staged data older than the retention (at least 24 h)
//! that no reader can need. A commit, in turn, refuses to publish a file or
//! a manifest older than half the retention, and refuses to append to the
//! log if more than a quarter of the retention passed since it verified its
//! files. So a file the sweep may delete is a file no commit can still
//! publish, whatever order the two run in, as long as a commit process is
//! not frozen for more than a quarter of the retention.

use std::collections::HashSet;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use arrow_schema::SchemaRef;
use dexaflow_engine_core::{
    Attempt, CommitId, CommitOutcome, CommitStatus, DoneMarker, Error, FORMAT, Generation,
    LoadMode, Manifest, NoObserver, Sink, SinkClass, SinkHead, StagedFile, Step, StepObserver,
    StreamRef,
};
use futures::{StreamExt, TryStreamExt};
use object_store::path::Path;
use object_store::{ObjectMeta, ObjectStore, ObjectStoreExt, PutMode, PutOptions};
use serde::{Deserialize, Serialize};

use crate::layout::Layout;
use crate::writer::{ParquetWriter, WriterOptions, WriterParts};

/// How many times a commit re-reads the log after losing the race for an
/// entry before it gives up with a storage error the task may retry.
const MAX_RACES: usize = 64;

/// Files checked at once when a commit verifies that every listed file is
/// there with its size.
const VERIFY_CONCURRENCY: usize = 16;

/// The shortest retention a sink accepts.
pub const MIN_RETENTION: Duration = Duration::from_hours(24);

/// The retention of a sink that does not set one.
pub const DEFAULT_RETENTION: Duration = Duration::from_hours(7 * 24);

/// How far apart two timestamps of the same store may be and still be
/// compared as ordered: a log entry is created after its manifest, but a
/// store with several front ends may stamp them a little out of order.
const STORE_SKEW: Duration = Duration::from_mins(5);

/// One entry of the log: one published generation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct LogEntry {
    format: u32,
    seq: u64,
    commit_id: CommitId,
    manifest: String,
    mode: LoadMode,
    cursor: Option<dexaflow_engine_core::Cursor>,
}

/// A log entry as listed: its sequence number and when the store wrote it.
#[derive(Debug, Clone, Copy)]
struct Listed {
    seq: u64,
    at: SystemTime,
}

/// The clock a sink compares store timestamps with.
pub type Clock = Arc<dyn Fn() -> SystemTime + Send + Sync>;

/// The Parquet sink of one stream, rooted at a prefix of an object store.
pub struct ParquetSink {
    store: Arc<dyn ObjectStore>,
    layout: Layout,
    options: WriterOptions,
    observer: Arc<dyn StepObserver>,
    retention: Duration,
    clock: Clock,
}

impl ParquetSink {
    /// A sink for the stream whose files live under `root` in `store`, with
    /// the [`DEFAULT_RETENTION`].
    #[must_use]
    pub fn new(store: Arc<dyn ObjectStore>, root: Path, options: WriterOptions) -> Self {
        Self {
            store,
            layout: Layout::new(root),
            options,
            observer: Arc::new(NoObserver),
            retention: DEFAULT_RETENTION,
            clock: Arc::new(SystemTime::now),
        }
    }

    /// Reports every step of the protocol to `observer`.
    #[must_use]
    pub fn with_observer(mut self, observer: Arc<dyn StepObserver>) -> Self {
        self.observer = observer;
        self
    }

    /// Sets how long unreferenced staged data is kept. Every sink of one
    /// root must use the same value.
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

    /// The oldest a file or a manifest may be for a commit to publish it.
    fn publish_window(&self) -> Duration {
        self.retention / 2
    }

    fn older_than(&self, at: SystemTime, age: Duration) -> bool {
        self.now().checked_sub(age).is_some_and(|limit| at < limit)
    }

    async fn get_json<T: for<'de> Deserialize<'de>>(&self, rel: &str) -> Result<Option<T>, Error> {
        match self.store.get(&self.layout.abs(rel)?).await {
            Ok(r) => {
                let bytes = r.bytes().await.map_err(Error::store)?;
                serde_json::from_slice(&bytes)
                    .map(Some)
                    .map_err(|e| Error::Invalid(format!("{rel}: {e}")))
            }
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(e) => Err(Error::store(e)),
        }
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

    /// The log, ascending by sequence number.
    async fn log(&self) -> Result<Vec<Listed>, Error> {
        let dir = self.layout.abs(&Layout::log_dir())?;
        let mut entries: Vec<Listed> = self
            .store
            .list(Some(&dir))
            .map_err(Error::store)
            .try_filter_map(|meta| {
                let listed = self
                    .layout
                    .rel(&meta.location)
                    .and_then(|r| Layout::log_seq(&r))
                    .map(|seq| Listed {
                        seq,
                        at: SystemTime::from(meta.last_modified),
                    });
                async move { Ok(listed) }
            })
            .try_collect()
            .await?;
        entries.sort_unstable_by_key(|e| e.seq);
        Ok(entries)
    }

    async fn entry(&self, seq: u64) -> Result<LogEntry, Error> {
        let e: LogEntry = self
            .get_json(&Layout::log_entry(seq))
            .await?
            .ok_or_else(|| Error::store(format!("log entry {seq} vanished")))?;
        if e.format != FORMAT || e.seq != seq {
            return Err(Error::Invalid(format!("log entry {seq} is malformed")));
        }
        Ok(e)
    }

    async fn head(&self, log: &[Listed]) -> Result<Option<LogEntry>, Error> {
        match log.last() {
            Some(l) => self.entry(l.seq).await.map(Some),
            None => Ok(None),
        }
    }

    /// Whether an entry of `log` records `id`, reading newest first and only
    /// the entries the store wrote after `since` (the manifest of `id`, which
    /// is always written before its entry), less the store's skew. A retry
    /// finds its own entry at the top; a manifest that never got an entry
    /// costs the entries written since it, not the whole log.
    async fn logged_since(
        &self,
        id: &CommitId,
        log: &[Listed],
        since: SystemTime,
    ) -> Result<bool, Error> {
        let floor = since
            .checked_sub(STORE_SKEW)
            .unwrap_or(SystemTime::UNIX_EPOCH);
        for l in log.iter().rev().take_while(|l| l.at >= floor) {
            if self.entry(l.seq).await?.commit_id == *id {
                return Ok(true);
            }
        }
        Ok(false)
    }

    async fn verify_one(&self, f: &StagedFile) -> Result<(), Error> {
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
    async fn verify(&self, files: &[StagedFile]) -> Result<(), Error> {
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

    /// The visible publishes, newest first: every append back to the newest
    /// replace, and that replace.
    async fn visible_manifests(&self, log: &[Listed]) -> Result<Vec<Manifest>, Error> {
        let mut manifests = Vec::new();
        for l in log.iter().rev() {
            let e = self.entry(l.seq).await?;
            let m: Manifest = self.get_json(&e.manifest).await?.ok_or_else(|| {
                Error::Invalid(format!(
                    "manifest {} of entry {} is missing",
                    e.manifest, l.seq
                ))
            })?;
            manifests.push(m);
            if e.mode == LoadMode::Replace {
                break;
            }
        }
        Ok(manifests)
    }

    /// The files a reader that follows the log sees, oldest publish first:
    /// every append back to the newest replace, and that replace.
    ///
    /// # Errors
    ///
    /// [`Error::Store`] when the backend fails; [`Error::Invalid`] when a
    /// record is malformed.
    pub async fn visible_files(&self) -> Result<Vec<StagedFile>, Error> {
        let log = self.log().await?;
        let manifests = self.visible_manifests(&log).await?;
        Ok(manifests.into_iter().rev().flat_map(|m| m.files).collect())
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
    /// `data/` last modified before now less the retention, except the
    /// files of the visible publishes and the files of every manifest, logged
    /// or not, written within the retention. Returns how many objects it
    /// deleted.
    ///
    /// What it keeps bounds the storage: the visible data, the data of every
    /// generation published or attempted within the retention, and staging
    /// younger than the retention. Replaced data older than that is
    /// reclaimed. Manifests and log entries are kept (one small object each
    /// per commit) so a late commit of an old generation still finds its
    /// record.
    ///
    /// A manifest older than the retention that never got a log entry can
    /// never publish (a commit refuses a manifest older than half the
    /// retention), so its files go as well.
    ///
    /// # Errors
    ///
    /// [`Error::Store`] when the backend fails.
    pub async fn sweep(&self) -> Result<u64, Error> {
        let cutoff = self
            .now()
            .checked_sub(self.retention)
            .unwrap_or(SystemTime::UNIX_EPOCH);
        let mut keep: HashSet<String> = HashSet::new();
        let log = self.log().await?;
        for m in self.visible_manifests(&log).await? {
            keep.extend(m.files.into_iter().map(|f| f.path));
        }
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
        let dir = self.layout.abs(crate::layout::DATA)?;
        let doomed: Vec<Path> = self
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
        self.delete_all(doomed).await
    }

    async fn delete_all(&self, paths: Vec<Path>) -> Result<u64, Error> {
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

    async fn list_under(&self, rel: &str) -> Result<Vec<Path>, Error> {
        let dir = self.layout.abs(rel)?;
        self.store
            .list(Some(&dir))
            .map_ok(|m| m.location)
            .map_err(Error::store)
            .try_collect()
            .await
    }

    /// Whether `id` is published: its manifest exists and an entry written
    /// after it records it.
    async fn applied(&self, id: &CommitId, log: &[Listed]) -> Result<bool, Error> {
        match self.head_object(&Layout::manifest(id)).await? {
            Some(meta) => {
                self.logged_since(id, log, SystemTime::from(meta.last_modified))
                    .await
            }
            None => Ok(false),
        }
    }
}

impl Sink for ParquetSink {
    type Writer = ParquetWriter;

    fn class(&self, _mode: LoadMode) -> SinkClass {
        SinkClass::Idempotent
    }

    fn open(
        &self,
        stream: &StreamRef,
        generation: &Generation,
        attempt: &Attempt,
        schema: SchemaRef,
    ) -> impl std::future::Future<Output = Result<ParquetWriter, Error>> + Send {
        std::future::ready(ParquetWriter::new(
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
        ))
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
        let log = self.log().await?;
        Ok(self.head(&log).await?.map(|e| SinkHead {
            commit_id: e.commit_id,
            cursor: e.cursor,
        }))
    }

    async fn commit(&self, manifest: &Manifest) -> Result<CommitOutcome, Error> {
        if manifest.format != FORMAT
            || manifest.commit_id != CommitId::of(&manifest.stream, &manifest.generation)
        {
            return Err(Error::Invalid(
                "manifest commit id does not match its generation".into(),
            ));
        }
        // The log is listed before the manifest is looked up: an entry that
        // records this id is always written after its manifest.
        let mut log = self.log().await?;
        if self.applied(&manifest.commit_id, &log).await? {
            return Ok(CommitOutcome::AlreadyApplied);
        }
        let mut head = self.head(&log).await?;
        let as_head = |h: &Option<LogEntry>| {
            h.as_ref().map(|e| SinkHead {
                commit_id: e.commit_id.clone(),
                cursor: e.cursor.clone(),
            })
        };
        if !manifest.expected.holds(as_head(&head).as_ref()) {
            return Err(Error::Conflict);
        }
        // The manifest goes first, so the sweep sees what this commit is
        // about to publish; the files are checked after it.
        let published = self.write_manifest(manifest).await?;
        self.verify(&published.files).await?;
        let verified_at = self.now();
        let manifest_rel = Layout::manifest(&published.commit_id);
        for _ in 0..MAX_RACES {
            if self.older_than(verified_at, self.publish_window() / 2) {
                return Err(Error::Stale(
                    "too long passed since the files were verified".into(),
                ));
            }
            let seq = head.as_ref().map_or(0, |e| e.seq + 1);
            let entry = LogEntry {
                format: FORMAT,
                seq,
                commit_id: published.commit_id.clone(),
                manifest: manifest_rel.clone(),
                mode: published.mode,
                cursor: published.cursor_to.clone(),
            };
            let body = serde_json::to_vec(&entry).map_err(|e| Error::Invalid(e.to_string()))?;
            if self.create(&Layout::log_entry(seq), body).await? {
                self.observer.reached(Step::Published);
                return Ok(CommitOutcome::Applied);
            }
            // Lost the race for this entry. Only entries after the last one
            // checked can hold this commit id.
            let checked = log.len();
            log = self.log().await?;
            let fresh = log.get(checked..).unwrap_or_default();
            if self
                .logged_since(&published.commit_id, fresh, SystemTime::UNIX_EPOCH)
                .await?
            {
                return Ok(CommitOutcome::AlreadyApplied);
            }
            head = self.head(&log).await?;
            if !published.expected.holds(as_head(&head).as_ref()) {
                return Err(Error::Conflict);
            }
        }
        Err(Error::store(format!(
            "lost the race for the log {MAX_RACES} times in a row"
        )))
    }

    async fn status(&self, commit_id: &CommitId) -> Result<CommitStatus, Error> {
        let log = self.log().await?;
        Ok(if self.applied(commit_id, &log).await? {
            CommitStatus::Applied
        } else {
            CommitStatus::Absent
        })
    }

    async fn abort(&self, generation: &Generation, attempt: &Attempt) -> Result<(), Error> {
        let paths = self
            .list_under(&Layout::attempt_dir(generation, attempt))
            .await?;
        self.delete_all(paths).await.map(|_| ())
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
