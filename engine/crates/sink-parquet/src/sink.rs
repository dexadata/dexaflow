//! The Parquet sink: the publish of ADR 0127 on any object store that has a
//! create only write.
//!
//! A publish is two writes. The manifest of the generation is created at a
//! name derived from its commit id; it changes nothing a reader sees. Then
//! entry N + 1 of the log is created, where N is the entry the precondition
//! was checked against. Only one writer can create a given entry, so the
//! log append is the compare and set of ADR 0127 item 6, and it is the one
//! step that makes a generation visible.

use std::collections::HashSet;
use std::sync::Arc;
use std::time::SystemTime;

use arrow_schema::SchemaRef;
use dexaflow_engine_core::{
    Attempt, CommitId, CommitOutcome, CommitStatus, DoneMarker, Error, FORMAT, Generation,
    LoadMode, Manifest, NoObserver, Sink, SinkClass, SinkHead, StagedFile, Step, StepObserver,
    StreamRef,
};
use futures::{StreamExt, TryStreamExt};
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, PutMode, PutOptions};
use serde::{Deserialize, Serialize};

use crate::layout::Layout;
use crate::writer::{ParquetWriter, WriterOptions, WriterParts};

/// How many times a commit re-reads the log after losing the race for an
/// entry before it gives up with a storage error the task may retry.
const MAX_RACES: usize = 64;

/// Files checked at once when a commit verifies that every listed file is
/// there with its size.
const VERIFY_CONCURRENCY: usize = 16;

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

/// The Parquet sink of one stream, rooted at a prefix of an object store.
pub struct ParquetSink {
    store: Arc<dyn ObjectStore>,
    layout: Layout,
    options: WriterOptions,
    observer: Arc<dyn StepObserver>,
}

impl ParquetSink {
    /// A sink for the stream whose files live under `root` in `store`.
    #[must_use]
    pub fn new(store: Arc<dyn ObjectStore>, root: Path, options: WriterOptions) -> Self {
        Self {
            store,
            layout: Layout::new(root),
            options,
            observer: Arc::new(NoObserver),
        }
    }

    /// Reports every step of the protocol to `observer`.
    #[must_use]
    pub fn with_observer(mut self, observer: Arc<dyn StepObserver>) -> Self {
        self.observer = observer;
        self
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

    /// The sequence numbers of the log, ascending.
    async fn log_seqs(&self) -> Result<Vec<u64>, Error> {
        let dir = self.layout.abs(&Layout::log_dir())?;
        let mut seqs: Vec<u64> = self
            .store
            .list(Some(&dir))
            .map_err(Error::store)
            .try_filter_map(|meta| {
                let seq = self
                    .layout
                    .rel(&meta.location)
                    .and_then(|r| Layout::log_seq(&r));
                async move { Ok(seq) }
            })
            .try_collect()
            .await?;
        seqs.sort_unstable();
        Ok(seqs)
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

    async fn head(&self, seqs: &[u64]) -> Result<Option<LogEntry>, Error> {
        match seqs.last() {
            Some(&s) => self.entry(s).await.map(Some),
            None => Ok(None),
        }
    }

    /// Whether any entry in `seqs` records `id`, newest first: a retry
    /// finds its own entry at the top.
    async fn logged(&self, id: &CommitId, seqs: &[u64]) -> Result<bool, Error> {
        for &s in seqs.iter().rev() {
            if self.entry(s).await?.commit_id == *id {
                return Ok(true);
            }
        }
        Ok(false)
    }

    async fn verify_one(&self, f: &StagedFile) -> Result<(), Error> {
        let meta = self
            .store
            .head(&self.layout.abs(&f.path)?)
            .await
            .map_err(|e| match e {
                object_store::Error::NotFound { .. } => {
                    Error::Invalid(format!("listed file {} is missing", f.path))
                }
                e => Error::store(e),
            })?;
        if meta.size == f.bytes {
            Ok(())
        } else {
            Err(Error::Invalid(format!(
                "listed file {} has {} bytes, its marker says {}",
                f.path, meta.size, f.bytes
            )))
        }
    }

    /// Checks every listed file is there with its size, a few at a time.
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
    /// the earlier, equally complete, set of files.
    async fn write_manifest(&self, m: &Manifest) -> Result<Manifest, Error> {
        let rel = Layout::manifest(&m.commit_id);
        let body = serde_json::to_vec(m).map_err(|e| Error::Invalid(e.to_string()))?;
        if self.create(&rel, body).await? {
            self.observer.reached(Step::ManifestWritten);
            return Ok(m.clone());
        }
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
        if existing != *m {
            self.verify(&existing.files).await?;
        }
        self.observer.reached(Step::ManifestWritten);
        Ok(existing)
    }

    /// The files a reader that follows the log sees, oldest publish first:
    /// every append back to the newest replace, and that replace.
    ///
    /// # Errors
    ///
    /// [`Error::Store`] when the backend fails; [`Error::Invalid`] when a
    /// record is malformed.
    pub async fn visible_files(&self) -> Result<Vec<StagedFile>, Error> {
        let seqs = self.log_seqs().await?;
        let mut manifests = Vec::new();
        for &s in seqs.iter().rev() {
            let e = self.entry(s).await?;
            let m: Manifest = self.get_json(&e.manifest).await?.ok_or_else(|| {
                Error::Invalid(format!("manifest {} of entry {s} is missing", e.manifest))
            })?;
            manifests.push(m);
            if e.mode == LoadMode::Replace {
                break;
            }
        }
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

    /// The retention job of ADR 0127 item 9: deletes every staged object
    /// last modified before `cutoff` that no published manifest lists.
    /// Returns how many objects it deleted.
    ///
    /// # Errors
    ///
    /// [`Error::Store`] when the backend fails.
    pub async fn sweep(&self, cutoff: SystemTime) -> Result<u64, Error> {
        let mut referenced = HashSet::new();
        for s in self.log_seqs().await? {
            let e = self.entry(s).await?;
            if let Some(m) = self.get_json::<Manifest>(&e.manifest).await? {
                referenced.extend(m.files.into_iter().map(|f| f.path));
            }
        }
        let dir = self.layout.abs(crate::layout::DATA)?;
        let doomed: Vec<Path> = self
            .store
            .list(Some(&dir))
            .map_err(Error::store)
            .try_filter(|meta| {
                let old = SystemTime::from(meta.last_modified) < cutoff;
                let keep = self
                    .layout
                    .rel(&meta.location)
                    .is_none_or(|r| referenced.contains(&r));
                futures::future::ready(old && !keep)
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
        let seqs = self.log_seqs().await?;
        Ok(self.head(&seqs).await?.map(|e| SinkHead {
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
        let mut seqs = self.log_seqs().await?;
        let manifest_rel = Layout::manifest(&manifest.commit_id);
        let seen_manifest = self.get_json::<Manifest>(&manifest_rel).await?.is_some();
        if seen_manifest && self.logged(&manifest.commit_id, &seqs).await? {
            return Ok(CommitOutcome::AlreadyApplied);
        }
        let mut head = self.head(&seqs).await?;
        let as_head = |h: &Option<LogEntry>| {
            h.as_ref().map(|e| SinkHead {
                commit_id: e.commit_id.clone(),
                cursor: e.cursor.clone(),
            })
        };
        if !manifest.expected.holds(as_head(&head).as_ref()) {
            return Err(Error::Conflict);
        }
        self.verify(&manifest.files).await?;
        let published = self.write_manifest(manifest).await?;
        for _ in 0..MAX_RACES {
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
            let checked = seqs.len();
            seqs = self.log_seqs().await?;
            let fresh = seqs.get(checked..).unwrap_or_default();
            if self.logged(&published.commit_id, fresh).await? {
                return Ok(CommitOutcome::AlreadyApplied);
            }
            head = self.head(&seqs).await?;
            if !published.expected.holds(as_head(&head).as_ref()) {
                return Err(Error::Conflict);
            }
        }
        Err(Error::store(format!(
            "lost the race for the log {MAX_RACES} times in a row"
        )))
    }

    async fn status(&self, commit_id: &CommitId) -> Result<CommitStatus, Error> {
        if self
            .get_json::<Manifest>(&Layout::manifest(commit_id))
            .await?
            .is_none()
        {
            return Ok(CommitStatus::Absent);
        }
        let seqs = self.log_seqs().await?;
        Ok(if self.logged(commit_id, &seqs).await? {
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
