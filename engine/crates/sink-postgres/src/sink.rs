//! The Postgres sink: the [`Sink`] contract over stage tables and one
//! publish transaction.

use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use arrow_array::RecordBatch;
use arrow_schema::{Schema, SchemaRef};
use bytes::{Bytes, BytesMut};
use dexaflow_engine_core::{
    Attempt, Capture, CommitId, CommitOutcome, CommitStatus, Cursor, DoneMarker, Error, FORMAT,
    Generation, LoadMode, Manifest, NoObserver, Sink, SinkClass, SinkHead, StagedFile,
    StagedWriter, Step, StepObserver, StreamIdentity, StreamRef, schema_fingerprint,
};
use dexaflow_source_postgres::{TableRef, Tls};
use futures_util::SinkExt as _;
use serde::{Deserialize, Serialize};
use tokio_postgres::{Client, Config, CopyInSink};

use crate::copy::{self, HEADER, TRAILER};
use crate::names::Tables;
use crate::sql;

/// How many times one commit task attempt runs the publish transaction
/// when the server failed for a reason that may pass (a lost connection, a
/// serialization failure). Before each new run the log says whether the
/// last one committed.
pub const MAX_PUBLISH_RUNS: u32 = 4;

/// How many bytes of `COPY` data a writer buffers before it sends them
/// (1 MiB).
const SEND_AT: usize = 1_048_576;

/// The shortest retention a sink accepts, as for the Parquet sink.
pub const MIN_RETENTION: Duration = Duration::from_hours(24);

/// How long a stage no commit published is kept, unless the connection
/// sets another retention: the Parquet sink's default.
pub const DEFAULT_RETENTION: Duration = Duration::from_hours(7 * 24);

/// The Postgres sink of one stream.
pub struct PostgresSink {
    config: Config,
    tls: Tls,
    tables: Tables,
    retention: Duration,
    observer: Arc<dyn StepObserver>,
}

impl std::fmt::Debug for PostgresSink {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PostgresSink")
            .field("target", &self.tables.target.sql())
            .field("tls", &self.tls)
            .finish_non_exhaustive()
    }
}

/// What a stage marker's `table_schema` holds: the stage's column names
/// and their definitions, so the commit creates the target like it.
#[derive(Debug, Serialize, Deserialize)]
struct StageSchema {
    columns: Vec<String>,
}

/// How the sink maps a driver error: what may pass is a store error the
/// task retries; what the server refused for the request itself is
/// invalid.
pub(crate) fn pg(e: &tokio_postgres::Error) -> Error {
    let Some(db) = e.as_db_error() else {
        return Error::store(format!("postgres: {e}"));
    };
    let code = db.code().code();
    let text = format!("postgres: {} (SQLSTATE {code})", db.message());
    if transient(code) {
        Error::store(text)
    } else {
        Error::Invalid(text)
    }
}

/// Whether a SQLSTATE names a failure that may pass: connection,
/// resources, operator intervention, system errors, serialization and lock
/// timeouts, and a read only server (a standby right after a failover).
/// Everything else is the request's.
fn transient(code: &str) -> bool {
    ["08", "40", "53", "57", "58"]
        .iter()
        .any(|class| code.starts_with(class))
        || ["55P03", "25006"].contains(&code)
}

/// Whether a SQLSTATE is what the loser of a race on the catalog gets from
/// `CREATE ... IF NOT EXISTS`: a unique violation on a catalog index, or the
/// object it was about to create.
fn catalog_race(code: &str) -> bool {
    ["23505", "42710", "42P07"].contains(&code)
}

impl PostgresSink {
    /// A sink that publishes into `target`, connecting with `config` and
    /// `tls`.
    ///
    /// # Errors
    ///
    /// [`Error::Invalid`] when a name cannot be used.
    pub fn new(config: Config, tls: Tls, target: TableRef) -> Result<Self, Error> {
        Ok(Self {
            config,
            tls,
            tables: Tables::of(target)?,
            retention: DEFAULT_RETENTION,
            observer: Arc::new(NoObserver),
        })
    }

    /// Sets how long a stage no commit published is kept before
    /// maintenance drops it.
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

    /// Keeps the stage tables in `schema`, which must exist, instead of the
    /// target's.
    ///
    /// # Errors
    ///
    /// [`Error::Invalid`] for a name Postgres would not keep as written.
    pub fn with_stage_schema(mut self, schema: &str) -> Result<Self, Error> {
        self.tables = self.tables.with_stage_schema(schema)?;
        Ok(self)
    }

    /// Reports every step of the protocol to `observer`.
    #[must_use]
    pub fn with_observer(mut self, observer: Arc<dyn StepObserver>) -> Self {
        self.observer = observer;
        self
    }

    /// How long a stage no commit published is kept.
    #[must_use]
    pub fn retention(&self) -> Duration {
        self.retention
    }

    /// The tables this sink writes.
    #[must_use]
    pub fn tables(&self) -> &Tables {
        &self.tables
    }

    async fn connect(&self) -> Result<Client, Error> {
        connect(&self.config, &self.tls).await
    }

    async fn exists(&self, c: &Client, t: &TableRef) -> Result<bool, Error> {
        c.query_one(sql::EXISTS, &[&t.schema, &t.name])
            .await
            .map(|r| r.get(0))
            .map_err(|e| pg(&e))
    }

    /// Creates the head, log and marker tables when missing.
    async fn prepare(&self, c: &Client) -> Result<(), Error> {
        create(c, &sql::prepare_tables(&self.tables)).await
    }

    async fn committed_on(&self, c: &Client, id: &CommitId) -> Result<bool, Error> {
        if !self.exists(c, &self.tables.log).await? {
            return Ok(false);
        }
        let n: i64 = c
            .query_one(
                &format!(
                    "SELECT count(*) FROM {} WHERE commit_id = $1",
                    self.tables.log.sql()
                ),
                &[&id.as_str()],
            )
            .await
            .map_err(|e| pg(&e))?
            .get(0);
        Ok(n > 0)
    }

    async fn committed(&self, id: &CommitId) -> Result<bool, Error> {
        let c = self.connect().await?;
        self.committed_on(&c, id).await
    }

    /// The stages the manifest lists, each checked to be a stage of this
    /// sink, to exist and not to be empty when its marker counted rows.
    /// Their rows are counted once, inside the publish transaction
    /// ([`recount`]).
    async fn verify(&self, c: &Client, manifest: &Manifest) -> Result<Vec<TableRef>, Error> {
        let mut stages = Vec::with_capacity(manifest.files.len());
        for f in &manifest.files {
            let stage = self.tables.stage_named(&f.path);
            crate::names::check_ident(&stage.name)?;
            if !self.tables.is_stage(&stage.name) {
                return Err(Error::Invalid(format!(
                    "{} is not a stage of this sink",
                    stage.name
                )));
            }
            if !self.exists(c, &stage).await? {
                return Err(Error::Stale(format!("stage {} is gone", stage.sql())));
            }
            // A crash or a failover empties an unlogged table whole, so one
            // row tells it before the target is created; the exact count
            // runs once, inside the publish transaction.
            let any: bool = c
                .query_one(
                    &format!("SELECT EXISTS (SELECT 1 FROM {})", stage.sql()),
                    &[],
                )
                .await
                .map_err(|e| pg(&e))?
                .get(0);
            if !any {
                short(&stage, 0, f.rows)?;
            }
            stages.push(stage);
        }
        Ok(stages)
    }

    /// Creates the target like the first stage when it is missing, and for
    /// a merge its unique index on the key; refuses a merge target found
    /// without one, since `ON CONFLICT` needs it. Answers whether the target
    /// exists after it: a replace with nothing staged leaves a missing one
    /// missing.
    async fn prepare_target(
        &self,
        c: &Client,
        stages: &[TableRef],
        manifest: &Manifest,
    ) -> Result<bool, Error> {
        let t = &self.tables;
        let created = if self.exists(c, &t.target).await? {
            false
        } else if let Some(first) = stages.first() {
            create(c, &sql::create_target(t, first)).await?;
            if changes(manifest) {
                c.batch_execute(&sql::drop_stage_only(t))
                    .await
                    .map_err(|e| pg(&e))?;
            }
            true
        } else {
            return Ok(false);
        };
        if manifest.mode == LoadMode::Merge {
            if created {
                create(c, &sql::create_key_index(t, &manifest.unique_key)).await?;
            }
            let has: bool = c
                .query_one(
                    sql::HAS_KEY_INDEX,
                    &[&t.target.schema, &t.target.name, &manifest.unique_key],
                )
                .await
                .map_err(|e| pg(&e))?
                .get(0);
            if !has {
                return Err(Error::Invalid(format!(
                    "{} has no unique index on exactly ({}); a merge needs one: create it, or let the sink create the table",
                    t.target.sql(),
                    manifest.unique_key.join(", ")
                )));
            }
        }
        Ok(true)
    }

    /// One run of the publish transaction.
    async fn publish(
        &self,
        c: &mut Client,
        manifest: &Manifest,
        stages: &[TableRef],
        columns: &[String],
        present: bool,
    ) -> Result<CommitOutcome, Error> {
        let t = &self.tables;
        let tx = c.transaction().await.map_err(|e| pg(&e))?;
        let head = tx
            .query_one(
                &format!("SELECT commit_id, cursor FROM {} FOR UPDATE", t.head.sql()),
                &[],
            )
            .await
            .map_err(|e| pg(&e))?;
        let done: i64 = tx
            .query_one(
                &format!("SELECT count(*) FROM {} WHERE commit_id = $1", t.log.sql()),
                &[&manifest.commit_id.as_str()],
            )
            .await
            .map_err(|e| pg(&e))?
            .get(0);
        if done > 0 {
            tx.rollback().await.map_err(|e| pg(&e))?;
            return Ok(CommitOutcome::AlreadyApplied);
        }
        let found = head_of(head.get(0), head.get(1), None)?;
        if !manifest.expected.holds(found.as_ref()) {
            tx.rollback().await.map_err(|e| pg(&e))?;
            return Err(Error::Conflict);
        }
        // Counted again inside the transaction: the read holds a lock on
        // each stage until the commit, so no drop can take one between
        // this count and the publish, and a stage the server lost since the
        // first count (an unlogged table after a crash or a failover) is
        // stale, never a short publish.
        if let Err(e) = recount(&tx, stages, &manifest.files).await {
            tx.rollback().await.map_err(|e| pg(&e))?;
            return Err(e);
        }
        let key = (manifest.mode == LoadMode::Merge).then_some(manifest.unique_key.as_slice());
        if let Some(key) = key.filter(|_| !stages.is_empty())
            && let Err(e) = check_keys(&tx, manifest, stages, key).await
        {
            tx.rollback().await.map_err(|e| pg(&e))?;
            return Err(e);
        }
        match key.filter(|_| changes(manifest) && !stages.is_empty()) {
            Some(key) => {
                if let Err(e) = merge_changes(&tx, t, stages, columns, key).await {
                    tx.rollback().await.map_err(|e| pg(&e))?;
                    return Err(e);
                }
            }
            None => {
                for statement in sql::publish_rows(
                    t,
                    stages,
                    columns,
                    manifest.mode == LoadMode::Replace && present,
                    key,
                ) {
                    tx.batch_execute(&statement).await.map_err(|e| pg(&e))?;
                }
            }
        }
        let cursor = manifest.cursor_to.as_ref().map(|c| c.0.clone());
        let identity = serde_json::to_string(&manifest.identity())
            .map_err(|e| Error::Invalid(format!("identity: {e}")))?;
        tx.execute(
            &format!(
                "UPDATE {} SET commit_id = $1, cursor = $2, identity = $3, published_at = now()",
                t.head.sql()
            ),
            &[&manifest.commit_id.as_str(), &cursor, &identity],
        )
        .await
        .map_err(|e| pg(&e))?;
        let rows = i64::try_from(manifest.rows)
            .map_err(|_| Error::Invalid("more rows than a bigint counts".into()))?;
        tx.execute(
            &format!(
                "INSERT INTO {} (commit_id, stream, generation, cursor, row_count, published_at) \
                 VALUES ($1, $2, $3, $4, $5, now())",
                t.log.sql()
            ),
            &[
                &manifest.commit_id.as_str(),
                &format!(
                    "{}/{}/{}",
                    manifest.stream.tenant(),
                    manifest.stream.dag(),
                    manifest.stream.stream()
                ),
                &manifest.generation.key(),
                &cursor,
                &rows,
            ],
        )
        .await
        .map_err(|e| pg(&e))?;
        tx.commit().await.map_err(|e| pg(&e))?;
        Ok(CommitOutcome::Applied)
    }

    async fn columns_of(&self, c: &Client, t: &TableRef) -> Result<Vec<String>, Error> {
        Ok(c.query(sql::COLUMNS, &[&t.schema, &t.name])
            .await
            .map_err(|e| pg(&e))?
            .iter()
            .map(|r| r.get(0))
            .collect())
    }

    /// Drops the stages of the marker rows `filter` selects and deletes
    /// the rows; returns how many stages it dropped.
    async fn drop_stages(
        &self,
        c: &Client,
        filter: &str,
        params: &[&(dyn tokio_postgres::types::ToSql + Sync)],
    ) -> Result<u64, Error> {
        if !self.exists(c, &self.tables.marker).await? {
            return Ok(0);
        }
        let rows = c
            .query(
                &format!(
                    "SELECT location, stage FROM {} WHERE {filter}",
                    self.tables.marker.sql()
                ),
                params,
            )
            .await
            .map_err(|e| pg(&e))?;
        let mut n = 0;
        for r in rows {
            let location: String = r.get(0);
            let stage = self.tables.stage_named(&r.get::<_, String>(1));
            // A row naming anything but a stage of this sink is dropped
            // alone, never the table it names.
            if self.tables.is_stage(&stage.name) {
                c.batch_execute(&format!("DROP TABLE IF EXISTS {}", stage.sql()))
                    .await
                    .map_err(|e| pg(&e))?;
            }
            c.execute(
                &format!(
                    "DELETE FROM {} WHERE location = $1",
                    self.tables.marker.sql()
                ),
                &[&location],
            )
            .await
            .map_err(|e| pg(&e))?;
            n += 1;
        }
        Ok(n)
    }

    /// Takes the advisory lock of `generation` shared on `c`'s session,
    /// for as long as the session lasts: a commit holds it, so maintenance
    /// never drops the stages of a generation whose commit is running.
    async fn hold_generation(&self, c: &Client, generation: &Generation) -> Result<(), Error> {
        c.execute(
            "SELECT pg_advisory_lock_shared($1)",
            &[&self.tables.lock_key(generation)],
        )
        .await
        .map(|_| ())
        .map_err(|e| pg(&e))
    }
}

/// Refuses a merge whose staged rows hold a null key, or a key twice in a
/// batch (changes repeat a key by design: the last one wins).
async fn check_keys(
    tx: &tokio_postgres::Transaction<'_>,
    manifest: &Manifest,
    stages: &[TableRef],
    key: &[String],
) -> Result<(), Error> {
    let mut checks = vec![(sql::null_key(stages, key), "a null in its key")];
    if !changes(manifest) {
        checks.push((sql::duplicate_key(stages, key), "a key twice"));
    }
    for (query, what) in checks {
        if let Some(row) = tx.query_opt(&query, &[]).await.map_err(|e| pg(&e))? {
            let sample: String = row.get(0);
            return Err(Error::Invalid(format!(
                "the stream's rows hold {what} ({}: {sample}); a merge needs one row per key",
                key.join(", ")
            )));
        }
    }
    Ok(())
}

/// Merges the staged log changes into the target inside `tx`; refuses a
/// commit that keeps a value unchanged no one holds.
async fn merge_changes(
    tx: &tokio_postgres::Transaction<'_>,
    t: &Tables,
    stages: &[TableRef],
    columns: &[String],
    key: &[String],
) -> Result<(), Error> {
    let m = sql::change_merge(t, stages, columns, key);
    tx.batch_execute(&m.fold).await.map_err(|e| pg(&e))?;
    if let Some(query) = &m.unknown
        && let Some(row) = tx.query_opt(query, &[]).await.map_err(|e| pg(&e))?
    {
        let sample: String = row.get(0);
        return Err(Error::Invalid(format!(
            "a change of key ({}: {sample}) leaves a column unchanged that neither \
             an earlier change of the commit nor {} holds; the source must log the \
             whole row (REPLICA IDENTITY FULL) or the table must start from a snapshot",
            key.join(", "),
            t.target.sql()
        )));
    }
    for statement in &m.apply {
        tx.batch_execute(statement).await.map_err(|e| pg(&e))?;
    }
    Ok(())
}

/// Whether the manifest merges log changes (rather than rows of a batch).
fn changes(manifest: &Manifest) -> bool {
    manifest.mode == LoadMode::Merge && manifest.capture == Capture::Log
}

/// Counts each stage again in `tx`, which then holds a lock on it.
async fn recount(
    tx: &tokio_postgres::Transaction<'_>,
    stages: &[TableRef],
    files: &[StagedFile],
) -> Result<(), Error> {
    for (stage, f) in stages.iter().zip(files) {
        let n: i64 = match tx
            .query_one(&format!("SELECT count(*) FROM {}", stage.sql()), &[])
            .await
        {
            Ok(row) => row.get(0),
            Err(e) if e.code().is_some_and(|c| c.code() == "42P01") => {
                return Err(Error::Stale(format!("stage {} is gone", stage.sql())));
            }
            Err(e) => return Err(pg(&e)),
        };
        short(stage, n, f.rows)?;
    }
    Ok(())
}

/// Refuses a stage that holds other than the rows its marker counted: the
/// server lost them (an unlogged table is emptied by a crash or a
/// failover), so the plan runs again.
fn short(stage: &TableRef, n: i64, rows: u64) -> Result<(), Error> {
    if u64::try_from(n).ok() == Some(rows) {
        return Ok(());
    }
    Err(Error::Stale(format!(
        "stage {} holds {n} rows; its marker lists {rows}: the server lost them, as a crash or a failover does to an unlogged table",
        stage.sql()
    )))
}

/// A session on the server `config` names.
pub(crate) async fn connect(config: &Config, tls: &Tls) -> Result<Client, Error> {
    dexaflow_source_postgres::connect(config, tls)
        .await
        .map_err(|e| match e {
            dexaflow_source_postgres::Error::Postgres(p) => pg(&p),
            dexaflow_source_postgres::Error::InvalidRequest(m) => Error::Invalid(m),
            other => Error::store(other.to_string()),
        })
}

/// Runs `CREATE ... IF NOT EXISTS` statements. Two sessions creating one
/// table at once race on the catalog, and the loser fails with a unique
/// violation instead of finding the table; the statements run again then,
/// and find it.
pub(crate) async fn create(c: &Client, text: &str) -> Result<(), Error> {
    let mut last = None;
    for _ in 0..3 {
        match c.batch_execute(text).await {
            Ok(()) => return Ok(()),
            Err(e) if e.code().is_some_and(|code| catalog_race(code.code())) => {
                last = Some(e);
            }
            Err(e) => return Err(pg(&e)),
        }
    }
    Err(last.map_or_else(|| Error::store("create never ran"), |e| pg(&e)))
}

/// The head as the protocol reads it: `None` before the first publish.
fn head_of(
    commit: Option<String>,
    cursor: Option<String>,
    identity: Option<String>,
) -> Result<Option<SinkHead>, Error> {
    let Some(commit) = commit else {
        return Ok(None);
    };
    let identity = identity
        .map(|i| serde_json::from_str::<StreamIdentity>(&i))
        .transpose()
        .map_err(|e| Error::Invalid(format!("the head's identity: {e}")))?;
    Ok(Some(SinkHead {
        commit_id: CommitId::parse(&commit)?,
        cursor: cursor.map(Cursor),
        identity,
    }))
}

/// The writer of one data task attempt: a binary `COPY` into its stage.
pub struct PostgresWriter {
    client: Client,
    copy: Pin<Box<CopyInSink<Bytes>>>,
    buf: BytesMut,
    schema: SchemaRef,
    rows: u64,
    bytes: u64,
    crc: u32,
    stage: TableRef,
    marker_table: TableRef,
    location: String,
    marker: DoneMarker,
}

impl std::fmt::Debug for PostgresWriter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PostgresWriter")
            .field("stage", &self.stage.sql())
            .field("rows", &self.rows)
            .finish_non_exhaustive()
    }
}

impl PostgresWriter {
    async fn send(&mut self) -> Result<(), Error> {
        if self.buf.is_empty() {
            return Ok(());
        }
        let chunk = self.buf.split().freeze();
        self.crc = crc32c::crc32c_append(self.crc, &chunk);
        self.bytes += chunk.len() as u64;
        self.copy.as_mut().send(chunk).await.map_err(|e| pg(&e))
    }
}

impl StagedWriter for PostgresWriter {
    async fn write(&mut self, batch: &RecordBatch) -> Result<(), Error> {
        if batch.schema().fields() != self.schema.fields() {
            return Err(Error::SchemaMismatch(
                "the batch's columns are not the plan's".into(),
            ));
        }
        copy::encode(batch, &mut self.buf)?;
        self.rows += batch.num_rows() as u64;
        if self.buf.len() >= SEND_AT {
            self.send().await?;
        }
        Ok(())
    }

    async fn prepare(mut self) -> Result<String, Error> {
        self.buf.extend_from_slice(TRAILER);
        self.send().await?;
        let copied = self.copy.as_mut().finish().await.map_err(|e| pg(&e))?;
        if copied != self.rows {
            return Err(Error::Invalid(format!(
                "COPY wrote {copied} rows into {}; the writer sent {}",
                self.stage.sql(),
                self.rows
            )));
        }
        self.marker.files = vec![StagedFile {
            path: self.stage.name.clone(),
            rows: self.rows,
            bytes: self.bytes,
            crc32c: self.crc,
            columns: Vec::new(),
        }];
        let text = serde_json::to_string(&self.marker)
            .map_err(|e| Error::Invalid(format!("marker: {e}")))?;
        self.client
            .execute(
                &format!(
                    "UPDATE {} SET marker = $2 WHERE location = $1",
                    self.marker_table.sql()
                ),
                &[&self.location, &text],
            )
            .await
            .map_err(|e| pg(&e))?;
        Ok(self.location)
    }

    async fn abort(self) {
        drop(self.copy);
        let _ = self
            .client
            .batch_execute(&format!("DROP TABLE IF EXISTS {}", self.stage.sql()))
            .await;
        let _ = self
            .client
            .execute(
                &format!(
                    "DELETE FROM {} WHERE location = $1",
                    self.marker_table.sql()
                ),
                &[&self.location],
            )
            .await;
    }
}

impl Sink for PostgresSink {
    type Writer = PostgresWriter;

    fn class(&self, _mode: LoadMode) -> SinkClass {
        SinkClass::Transactional
    }

    fn check_writable(&self, schema: &Schema) -> Result<(), Error> {
        crate::types::check_writable(schema)
    }

    /// A Postgres transaction is the atomic publish: there is nothing in
    /// the server to check before a plan reads.
    fn check_publish(
        &self,
        _generation: &Generation,
    ) -> impl Future<Output = Result<(), Error>> + Send {
        std::future::ready(Ok(()))
    }

    async fn open(
        &self,
        stream: &StreamRef,
        generation: &Generation,
        attempt: &Attempt,
        schema: SchemaRef,
    ) -> Result<PostgresWriter, Error> {
        let defs = sql::column_defs(&schema)?;
        let client = self.connect().await?;
        self.prepare(&client).await?;
        let stage = self.tables.stage(generation, attempt);
        let location = self.tables.location(&stage);
        client
            .batch_execute(&sql::create_stage(&stage, &defs))
            .await
            .map_err(|e| pg(&e))?;
        // The row exists before any data, so a sweep finds the stage of an
        // attempt that died before its marker.
        client
            .execute(
                &format!(
                    "INSERT INTO {} (location, generation, stage, marker) VALUES ($1, $2, $3, NULL) \
                     ON CONFLICT (location) DO UPDATE SET marker = NULL, written_at = now()",
                    self.tables.marker.sql()
                ),
                &[&location, &generation.key(), &stage.name],
            )
            .await
            .map_err(|e| pg(&e))?;
        let copy = client
            .copy_in::<_, Bytes>(&sql::copy_into(&stage))
            .await
            .map_err(|e| pg(&e))?;
        let columns = schema.fields().iter().map(|f| f.name().clone()).collect();
        let table_schema = serde_json::to_string(&StageSchema { columns })
            .map_err(|e| Error::Invalid(format!("stage schema: {e}")))?;
        let mut buf = BytesMut::with_capacity(SEND_AT + (SEND_AT >> 2));
        buf.extend_from_slice(HEADER);
        Ok(PostgresWriter {
            client,
            copy: Box::pin(copy),
            buf,
            marker: DoneMarker {
                format: FORMAT,
                stream: stream.clone(),
                generation: generation.clone(),
                attempt: attempt.clone(),
                schema: schema_fingerprint(&schema),
                table_schema,
                files: Vec::new(),
            },
            schema,
            rows: 0,
            bytes: 0,
            crc: 0,
            stage,
            marker_table: self.tables.marker.clone(),
            location,
        })
    }

    async fn read_marker(&self, location: &str) -> Result<DoneMarker, Error> {
        if !location.starts_with(&format!(
            "postgres:{}.{}/",
            self.tables.marker.schema, self.tables.marker.name
        )) {
            return Err(Error::Invalid(format!(
                "{location} is not a marker of this sink"
            )));
        }
        let c = self.connect().await?;
        let row = c
            .query_opt(
                &format!(
                    "SELECT marker FROM {} WHERE location = $1",
                    self.tables.marker.sql()
                ),
                &[&location],
            )
            .await
            .map_err(|e| pg(&e))?;
        let text: Option<String> = row.and_then(|r| r.get(0));
        let text = text.ok_or_else(|| {
            Error::Stale(format!(
                "the marker {location} is gone or was never finished"
            ))
        })?;
        serde_json::from_str(&text).map_err(|e| Error::Invalid(format!("marker {location}: {e}")))
    }

    async fn read_cursor(&self) -> Result<Option<SinkHead>, Error> {
        let c = self.connect().await?;
        if !self.exists(&c, &self.tables.head).await? {
            return Ok(None);
        }
        let row = c
            .query_one(
                &format!(
                    "SELECT commit_id, cursor, identity FROM {}",
                    self.tables.head.sql()
                ),
                &[],
            )
            .await
            .map_err(|e| pg(&e))?;
        head_of(row.get(0), row.get(1), row.get(2))
    }

    async fn commit(&self, manifest: &Manifest) -> Result<CommitOutcome, Error> {
        if manifest.format != FORMAT
            || manifest.commit_id != CommitId::of(&manifest.stream, &manifest.generation)
        {
            return Err(Error::Invalid(
                "manifest commit id does not match its generation".into(),
            ));
        }
        let mut c = self.connect().await?;
        self.prepare(&c).await?;
        self.hold_generation(&c, &manifest.generation).await?;
        if self.committed_on(&c, &manifest.commit_id).await? {
            return Ok(CommitOutcome::AlreadyApplied);
        }
        // A racing attempt of the same commit may have published (the head
        // moved past this one's precondition) and cleaned up the stages
        // meanwhile; the log says whether that is what happened.
        let checked = async {
            let head = self.read_cursor().await?;
            if !manifest.expected.holds(head.as_ref()) {
                return Err(Error::Conflict);
            }
            self.verify(&c, manifest).await
        };
        let stages = match checked.await {
            Ok(s) => s,
            Err(e) => {
                return if self.committed_on(&c, &manifest.commit_id).await? {
                    Ok(CommitOutcome::AlreadyApplied)
                } else {
                    Err(e)
                };
            }
        };
        let columns = if manifest.table_schema.is_empty() {
            Vec::new()
        } else {
            serde_json::from_str::<StageSchema>(&manifest.table_schema)
                .map_err(|e| Error::Invalid(format!("stage schema: {e}")))?
                .columns
        };
        let present = self.prepare_target(&c, &stages, manifest).await?;
        self.observer.reached(Step::SnapshotWritten);
        let mut last = None;
        for _ in 0..MAX_PUBLISH_RUNS {
            match self
                .publish(&mut c, manifest, &stages, &columns, present)
                .await
            {
                Err(Error::Store(e)) => {
                    // The log is the truth: a run whose reply was lost after
                    // its commit shows up there.
                    c = self.connect().await?;
                    self.hold_generation(&c, &manifest.generation).await?;
                    if self.committed_on(&c, &manifest.commit_id).await? {
                        return Ok(CommitOutcome::AlreadyApplied);
                    }
                    last = Some(e);
                }
                Ok(CommitOutcome::Applied) => {
                    self.observer.reached(Step::Published);
                    return Ok(CommitOutcome::Applied);
                }
                other => return other,
            }
        }
        Err(Error::Store(
            last.unwrap_or_else(|| "publish never ran".into()),
        ))
    }

    async fn status(&self, commit_id: &CommitId) -> Result<CommitStatus, Error> {
        Ok(if self.committed(commit_id).await? {
            CommitStatus::Applied
        } else {
            CommitStatus::Absent
        })
    }

    async fn abort(&self, generation: &Generation, attempt: &Attempt) -> Result<(), Error> {
        let c = self.connect().await?;
        let stage = self.tables.stage(generation, attempt);
        self.drop_stages(&c, "location = $1", &[&self.tables.location(&stage)])
            .await?;
        c.batch_execute(&format!("DROP TABLE IF EXISTS {}", stage.sql()))
            .await
            .map_err(|e| pg(&e))
    }

    async fn maintain(&self) -> Result<Option<u64>, Error> {
        // Stages no publish took, from runs that never committed, go once
        // past the retention, as the Parquet staging's do. A generation
        // whose commit is running holds its lock shared; its stages stay.
        let c = self.connect().await?;
        if !self.exists(&c, &self.tables.marker).await? {
            return Ok(Some(0));
        }
        let secs = self.retention.as_secs_f64();
        let old = "written_at < now() - make_interval(secs => $1)";
        let generations = c
            .query(
                &format!(
                    "SELECT DISTINCT generation FROM {} WHERE {old}",
                    self.tables.marker.sql()
                ),
                &[&secs],
            )
            .await
            .map_err(|e| pg(&e))?;
        let mut n = 0;
        for row in generations {
            let generation: String = row.get(0);
            let key = self.tables.lock_key_of(&generation);
            let alone: bool = c
                .query_one("SELECT pg_try_advisory_lock($1)", &[&key])
                .await
                .map_err(|e| pg(&e))?
                .get(0);
            if !alone {
                continue;
            }
            let dropped = self
                .drop_stages(
                    &c,
                    &format!("generation = $1 AND {}", old.replace("$1", "$2")),
                    &[&generation, &secs],
                )
                .await;
            c.execute("SELECT pg_advisory_unlock($1)", &[&key])
                .await
                .map_err(|e| pg(&e))?;
            n += dropped?;
        }
        Ok(Some(n))
    }

    async fn published_columns(&self) -> Result<Option<Vec<String>>, Error> {
        let c = self.connect().await?;
        if !self.exists(&c, &self.tables.target).await? {
            return Ok(None);
        }
        Ok(Some(self.columns_of(&c, &self.tables.target).await?))
    }

    async fn accepts(&self, schema: &Schema) -> Result<(), Error> {
        let c = self.connect().await?;
        let t = &self.tables.target;
        if !self.exists(&c, t).await? {
            return Ok(());
        }
        let found: Vec<(String, String)> = c
            .query(sql::TYPED_COLUMNS, &[&t.schema, &t.name])
            .await
            .map_err(|e| pg(&e))?
            .iter()
            .map(|r| (r.get(0), r.get(1)))
            .collect();
        // A merge target of a log capture keeps none of the change columns
        // only the stage needs.
        let want: Vec<&str> = schema
            .fields()
            .iter()
            .map(|f| f.name().as_str())
            .filter(|w| !sql::STAGE_ONLY.contains(w) || found.iter().any(|(f, _)| f == w))
            .collect();
        let missing: Vec<&str> = want
            .iter()
            .copied()
            .filter(|w| !found.iter().any(|(f, _)| f == w))
            .collect();
        let extra: Vec<&str> = found
            .iter()
            .map(|(f, _)| f.as_str())
            .filter(|f| !want.contains(f))
            .collect();
        let mut retyped = Vec::new();
        for field in schema.fields() {
            let Some((_, to)) = found.iter().find(|(f, _)| f == field.name()) else {
                continue;
            };
            let from = crate::types::canonical(
                &crate::types::column_type(field.data_type()).map_err(Error::SchemaMismatch)?,
            );
            if !crate::types::lossless(&from, to) {
                retyped.push(format!(
                    "{} is {to} and the stream writes {from}",
                    field.name()
                ));
            }
        }
        if missing.is_empty() && extra.is_empty() && retyped.is_empty() {
            return Ok(());
        }
        let mut parts = Vec::new();
        if !missing.is_empty() {
            parts.push(format!("the stream adds {}", missing.join(", ")));
        }
        if !extra.is_empty() {
            parts.push(format!("the table also has {}", extra.join(", ")));
        }
        if !retyped.is_empty() {
            parts.push(format!(
                "{}, which loses or changes values",
                retyped.join("; ")
            ));
        }
        Err(Error::SchemaMismatch(format!(
            "{} does not take the stream's rows ({}); the sink does not evolve a table schema yet",
            t.sql(),
            parts.join("; ")
        )))
    }

    async fn cleanup(&self, generation: &Generation, commit_id: &CommitId) -> Result<u64, Error> {
        let c = self.connect().await?;
        if !self.committed_on(&c, commit_id).await? {
            return Err(Error::Invalid(format!(
                "commit {commit_id} is not published"
            )));
        }
        // The target holds a copy of every row: no stage is needed.
        self.drop_stages(&c, "generation = $1", &[&generation.key()])
            .await
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, reason = "tests")]

    use super::*;

    #[test]
    fn the_retention_is_a_week_by_default_and_a_day_at_least() {
        assert_eq!(DEFAULT_RETENTION.as_secs(), 604_800);
        assert_eq!(MIN_RETENTION.as_secs(), 86_400);
        let sink = PostgresSink::new(
            "host=localhost".parse().unwrap(),
            Tls::disabled(),
            TableRef::new("s", "t"),
        )
        .unwrap();
        assert_eq!(sink.retention(), DEFAULT_RETENTION);
        let day = sink.with_retention(MIN_RETENTION).unwrap();
        assert_eq!(day.retention(), MIN_RETENTION);
        assert!(day.with_retention(Duration::from_secs(86_399)).is_err());
    }

    #[test]
    fn only_failures_that_may_pass_are_transient() {
        for code in [
            "08006", "40001", "40P01", "53300", "57P01", "58030", "55P03", "25006",
        ] {
            assert!(transient(code), "{code}");
        }
        for code in ["23505", "42P01", "22003", "55000", "42501", "0A000"] {
            assert!(!transient(code), "{code}");
        }
    }

    #[test]
    fn only_a_lost_create_race_runs_again() {
        for code in ["23505", "42710", "42P07"] {
            assert!(catalog_race(code), "{code}");
        }
        for code in ["42501", "3F000", "40001", "23502"] {
            assert!(!catalog_race(code), "{code}");
        }
    }
}
