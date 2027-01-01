//! Iceberg table metadata (format version 2): the file whose create only
//! write publishes a snapshot.
//!
//! The commit id and the cursor of the latest publish are table
//! properties, and each snapshot's summary carries the commit id that made
//! it, so the sink finds both the precondition of the next publish and
//! whether a commit already applied in the one file it reads anyway.
//!
//! A cursor longer than [`CURSOR_INLINE_MAX`] bytes is recorded by its
//! SHA-256 only: every metadata file repeats the properties and every kept
//! snapshot's summary, so a large value would grow each one. The value
//! itself is in the engine manifest of the commit that stored it.

use std::collections::BTreeMap;

use dexaflow_engine_core::{CommitId, Cursor, Error, LoadMode, StreamIdentity};
use serde::{Deserialize, Serialize};

use super::schema::TableSchema;

/// Table property and summary key of the commit id.
pub(crate) const COMMIT_ID: &str = "dexaflow.commit-id";
/// Table property and summary key of the cursor.
pub(crate) const CURSOR: &str = "dexaflow.cursor";
/// Table property and summary key of the SHA-256 of a cursor too long to
/// record inline.
pub(crate) const CURSOR_SHA256: &str = "dexaflow.cursor-sha256";
/// Table property and summary key of the identity of the stream that
/// published, as JSON.
pub(crate) const IDENTITY: &str = "dexaflow.stream";
/// The longest cursor recorded inline, in bytes.
pub(crate) const CURSOR_INLINE_MAX: usize = 4096;

/// How the metadata records a cursor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum StoredCursor {
    /// The value itself.
    Inline(Cursor),
    /// The lowercase hex SHA-256 of the value.
    Digest(String),
}

impl StoredCursor {
    /// How `cursor` is recorded.
    pub(crate) fn of(cursor: &Cursor) -> Self {
        if cursor.0.len() <= CURSOR_INLINE_MAX {
            Self::Inline(cursor.clone())
        } else {
            Self::Digest(sha256_hex(cursor.0.as_bytes()))
        }
    }
}

/// The lowercase hex SHA-256 of `bytes`.
pub(crate) fn sha256_hex(bytes: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    Sha256::digest(bytes)
        .iter()
        .fold(String::with_capacity(64), |mut h, x| {
            use std::fmt::Write as _;
            let _ = write!(h, "{x:02x}");
            h
        })
}
/// Previous metadata files a metadata file names (the Iceberg default of
/// `write.metadata.previous-versions-max`).
const METADATA_LOG_MAX: usize = 100;

/// A snapshot: one published state of the table. Field names follow the
/// Iceberg specification.
#[allow(clippy::struct_field_names)]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub(crate) struct Snapshot {
    pub(crate) snapshot_id: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) parent_snapshot_id: Option<i64>,
    pub(crate) sequence_number: i64,
    pub(crate) timestamp_ms: i64,
    pub(crate) manifest_list: String,
    pub(crate) summary: BTreeMap<String, String>,
    pub(crate) schema_id: i32,
}

impl Snapshot {
    pub(crate) fn commit_id(&self) -> Option<&str> {
        self.summary.get(COMMIT_ID).map(String::as_str)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub(crate) struct LogEntry {
    pub(crate) snapshot_id: i64,
    pub(crate) timestamp_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub(crate) struct MetadataLogEntry {
    pub(crate) metadata_file: String,
    pub(crate) timestamp_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub(crate) struct Ref {
    pub(crate) snapshot_id: i64,
    #[serde(rename = "type")]
    pub(crate) kind: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub(crate) struct Spec {
    pub(crate) spec_id: i32,
    pub(crate) fields: Vec<serde_json::Value>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub(crate) struct SortOrder {
    pub(crate) order_id: i32,
    pub(crate) fields: Vec<serde_json::Value>,
}

/// The table metadata the sink writes and reads.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub(crate) struct TableMetadata {
    pub(crate) format_version: u8,
    pub(crate) table_uuid: String,
    pub(crate) location: String,
    pub(crate) last_sequence_number: i64,
    pub(crate) last_updated_ms: i64,
    pub(crate) last_column_id: i32,
    pub(crate) schemas: Vec<TableSchema>,
    pub(crate) current_schema_id: i32,
    pub(crate) partition_specs: Vec<Spec>,
    pub(crate) default_spec_id: i32,
    pub(crate) last_partition_id: i32,
    // A catalog may leave out what is empty.
    #[serde(default)]
    pub(crate) properties: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) current_snapshot_id: Option<i64>,
    // A catalog may leave out what is empty.
    #[serde(default)]
    pub(crate) snapshots: Vec<Snapshot>,
    // A catalog may leave out what is empty.
    #[serde(default)]
    pub(crate) snapshot_log: Vec<LogEntry>,
    // A catalog may leave out what is empty.
    #[serde(default)]
    pub(crate) metadata_log: Vec<MetadataLogEntry>,
    pub(crate) sort_orders: Vec<SortOrder>,
    pub(crate) default_sort_order_id: i32,
    // A catalog may leave out what is empty.
    #[serde(default)]
    pub(crate) refs: BTreeMap<String, Ref>,
}

/// What one publish adds to the table.
#[derive(Debug, Clone)]
pub(crate) struct Publish {
    pub(crate) commit_id: CommitId,
    pub(crate) cursor: Option<Cursor>,
    pub(crate) identity: StreamIdentity,
    pub(crate) mode: LoadMode,
    pub(crate) manifest_list: String,
    pub(crate) now_ms: i64,
    /// Snapshots older than this (by their timestamp) are expired, except
    /// the new current one.
    pub(crate) expire_before_ms: i64,
    pub(crate) added_files: u64,
    pub(crate) added_rows: u64,
    pub(crate) deleted_files: u64,
    pub(crate) deleted_rows: u64,
    pub(crate) total_files: u64,
    pub(crate) total_rows: u64,
}

/// The snapshot id of the publish of `id`: the first 63 bits of the commit
/// id, so every retry of a commit names the same snapshot.
pub(crate) fn snapshot_id(id: &CommitId) -> i64 {
    let hex = id.as_str().get(..16).unwrap_or("0");
    let v = u64::from_str_radix(hex, 16).unwrap_or(0) >> 1;
    i64::try_from(v).unwrap_or(i64::MAX).max(1)
}

/// The UUID of the table at `location`, derived from it so every process
/// that creates the table names the same one.
fn table_uuid(location: &str) -> String {
    use sha2::{Digest, Sha256};
    let d = Sha256::digest(location.as_bytes());
    let mut b = [0u8; 16];
    b.copy_from_slice(&d[..16]);
    // Version 8 is the RFC 9562 layout for a name hashed by other means
    // than the SHA-1 of version 5.
    uuid::Builder::from_custom_bytes(b).into_uuid().to_string()
}

impl TableMetadata {
    /// An empty table at `location` with `schema`.
    pub(crate) fn new(location: &str, schema: TableSchema, now_ms: i64) -> Self {
        Self {
            format_version: 2,
            table_uuid: table_uuid(location),
            location: location.to_owned(),
            last_sequence_number: 0,
            last_updated_ms: now_ms,
            last_column_id: schema.last_column_id(),
            current_schema_id: schema.schema_id,
            schemas: vec![schema],
            partition_specs: vec![Spec {
                spec_id: 0,
                fields: Vec::new(),
            }],
            default_spec_id: 0,
            last_partition_id: 999,
            properties: BTreeMap::new(),
            current_snapshot_id: None,
            snapshots: Vec::new(),
            snapshot_log: Vec::new(),
            metadata_log: Vec::new(),
            sort_orders: vec![SortOrder {
                order_id: 0,
                fields: Vec::new(),
            }],
            default_sort_order_id: 0,
            refs: BTreeMap::new(),
        }
    }

    pub(crate) fn parse(bytes: &[u8]) -> Result<Self, Error> {
        let m: Self = serde_json::from_slice(bytes)
            .map_err(|e| Error::Invalid(format!("table metadata: {e}")))?;
        if m.format_version != 2 {
            return Err(Error::Invalid(format!(
                "table metadata format version {} is not 2",
                m.format_version
            )));
        }
        Ok(m)
    }

    pub(crate) fn to_bytes(&self) -> Result<Vec<u8>, Error> {
        serde_json::to_vec(self).map_err(|e| Error::Invalid(e.to_string()))
    }

    /// The id a schema added to this table takes.
    pub(crate) fn next_schema_id(&self) -> i32 {
        self.schemas.iter().map(|s| s.schema_id).max().unwrap_or(-1) + 1
    }

    /// This table with `schema` current: added when it is new, with the
    /// last column id moved past its columns.
    ///
    /// # Errors
    ///
    /// [`Error::SchemaMismatch`] when the table holds another schema under
    /// that id: someone changed the table since the plan stamped the files.
    pub(crate) fn with_schema(mut self, schema: &TableSchema) -> Result<Self, Error> {
        match self
            .schemas
            .iter()
            .find(|s| s.schema_id == schema.schema_id)
        {
            Some(s) if !s.same_columns(schema) => {
                return Err(Error::SchemaMismatch(format!(
                    "the table took another schema {} since the files were written ({})",
                    schema.schema_id,
                    s.difference(schema)
                )));
            }
            Some(_) => {}
            None => self.schemas.push(schema.clone()),
        }
        self.current_schema_id = schema.schema_id;
        self.last_column_id = self.last_column_id.max(schema.last_column_id());
        Ok(self)
    }

    /// The schema stored under `id`.
    pub(crate) fn schema_by_id(&self, id: i32) -> Option<&TableSchema> {
        self.schemas.iter().find(|s| s.schema_id == id)
    }

    /// The schema readers use.
    pub(crate) fn schema(&self) -> Option<&TableSchema> {
        self.schemas
            .iter()
            .find(|s| s.schema_id == self.current_schema_id)
    }

    /// The current snapshot.
    pub(crate) fn current(&self) -> Option<&Snapshot> {
        let id = self.current_snapshot_id?;
        self.snapshots.iter().find(|s| s.snapshot_id == id)
    }

    /// The commit id of the latest publish, `None` before the first.
    pub(crate) fn commit(&self) -> Result<Option<CommitId>, Error> {
        self.properties
            .get(COMMIT_ID)
            .map(|id| CommitId::parse(id))
            .transpose()
    }

    /// The stream that published last, `None` before the first publish and
    /// for a table written before the identity was recorded.
    pub(crate) fn identity(&self) -> Result<Option<StreamIdentity>, Error> {
        self.properties
            .get(IDENTITY)
            .map(|v| {
                serde_json::from_str(v)
                    .map_err(|e| Error::Invalid(format!("table property {IDENTITY}: {e}")))
            })
            .transpose()
    }

    /// How the latest publish recorded its cursor, `None` without one.
    pub(crate) fn stored_cursor(&self) -> Option<StoredCursor> {
        self.properties
            .get(CURSOR)
            .map(|c| StoredCursor::Inline(Cursor(c.clone())))
            .or_else(|| {
                self.properties
                    .get(CURSOR_SHA256)
                    .map(|d| StoredCursor::Digest(d.clone()))
            })
    }

    /// Whether a kept snapshot was made by the commit `id`.
    pub(crate) fn made_by(&self, id: &CommitId) -> bool {
        self.snapshots
            .iter()
            .any(|s| s.commit_id() == Some(id.as_str()))
    }

    /// The metadata after `p`, with `previous` the location of this
    /// metadata file (`None` for a table not written yet).
    pub(crate) fn publish(&self, previous: Option<&str>, p: &Publish) -> Self {
        let mut next = self.clone();
        let id = snapshot_id(&p.commit_id);
        let parent = self.current_snapshot_id;
        let ts = p.now_ms.max(self.last_updated_ms);
        next.last_sequence_number = self.last_sequence_number + 1;
        next.last_updated_ms = ts;
        let mut summary = BTreeMap::new();
        let operation = match p.mode {
            // The sink's commit refuses a merge before it gets here.
            LoadMode::Append | LoadMode::Merge => "append",
            LoadMode::Replace => "overwrite",
        };
        summary.insert("operation".to_owned(), operation.to_owned());
        summary.insert(COMMIT_ID.to_owned(), p.commit_id.as_str().to_owned());
        for (k, v) in [
            ("added-data-files", p.added_files),
            ("added-records", p.added_rows),
            ("deleted-data-files", p.deleted_files),
            ("deleted-records", p.deleted_rows),
            ("total-data-files", p.total_files),
            ("total-records", p.total_rows),
        ] {
            summary.insert(k.to_owned(), v.to_string());
        }
        next.properties
            .insert(COMMIT_ID.to_owned(), p.commit_id.as_str().to_owned());
        // Serializing names and an enum cannot fail.
        let identity = serde_json::to_string(&p.identity).unwrap_or_default();
        summary.insert(IDENTITY.to_owned(), identity.clone());
        next.properties.insert(IDENTITY.to_owned(), identity);
        next.properties.remove(CURSOR);
        next.properties.remove(CURSOR_SHA256);
        let recorded = match p.cursor.as_ref().map(StoredCursor::of) {
            Some(StoredCursor::Inline(c)) => Some((CURSOR, c.0)),
            Some(StoredCursor::Digest(d)) => Some((CURSOR_SHA256, d)),
            None => None,
        };
        if let Some((key, value)) = recorded {
            summary.insert(key.to_owned(), value.clone());
            next.properties.insert(key.to_owned(), value);
        }
        next.snapshots.push(Snapshot {
            snapshot_id: id,
            parent_snapshot_id: parent,
            sequence_number: next.last_sequence_number,
            timestamp_ms: ts,
            manifest_list: p.manifest_list.clone(),
            summary,
            schema_id: self.current_schema_id,
        });
        next.snapshots
            .retain(|s| s.snapshot_id == id || s.timestamp_ms >= p.expire_before_ms);
        next.snapshot_log.push(LogEntry {
            snapshot_id: id,
            timestamp_ms: ts,
        });
        let kept: std::collections::HashSet<i64> =
            next.snapshots.iter().map(|s| s.snapshot_id).collect();
        next.snapshot_log.retain(|e| kept.contains(&e.snapshot_id));
        if let Some(prev) = previous {
            next.metadata_log.push(MetadataLogEntry {
                metadata_file: prev.to_owned(),
                timestamp_ms: self.last_updated_ms,
            });
            // The sweep deletes metadata files older than the retention,
            // so the log names only those it keeps. An entry's time is when
            // its file was built, never after the store wrote it.
            next.metadata_log
                .retain(|e| e.timestamp_ms >= p.expire_before_ms);
            let extra = next.metadata_log.len().saturating_sub(METADATA_LOG_MAX);
            next.metadata_log.drain(..extra);
        }
        next.current_snapshot_id = Some(id);
        next.refs.insert(
            "main".to_owned(),
            Ref {
                snapshot_id: id,
                kind: "branch".to_owned(),
            },
        );
        next
    }
}

#[cfg(test)]
mod tests {
    use arrow_schema::{DataType, Field, Schema};
    use dexaflow_engine_core::{CommitId, Cursor, Generation, LoadMode, StreamRef};

    use super::{
        COMMIT_ID, CURSOR, CURSOR_INLINE_MAX, CURSOR_SHA256, IDENTITY, Publish, StoredCursor,
        TableMetadata, sha256_hex, snapshot_id, table_uuid,
    };
    use crate::iceberg::schema::TableSchema;

    fn id(run: &str) -> CommitId {
        let s = StreamRef::new("t", "d", "s").unwrap_or_else(|e| unreachable!("{e}"));
        CommitId::of(
            &s,
            &Generation {
                run_id: run.into(),
                plan_try: 1,
                plan_epoch: 1,
            },
        )
    }

    /// Each publish records who made it, in the table properties and the
    /// snapshot summary; a table from before has none, and a property that
    /// does not decode is refused rather than read as none.
    #[test]
    fn a_publish_records_the_stream_identity() {
        let t = table();
        assert_eq!(t.identity().ok(), Some(None));
        let p = publish("r1", 10, 0, Some("c1"));
        let t1 = t.publish(None, &p);
        assert_eq!(t1.identity().ok(), Some(Some(p.identity.clone())));
        let json = t1.properties.get(IDENTITY).cloned();
        assert!(
            json.as_deref()
                .is_some_and(|j| j.contains("\"cursor_column\":\"at\"")),
            "{json:?}"
        );
        assert_eq!(
            t1.current().and_then(|s| s.summary.get(IDENTITY)),
            json.as_ref()
        );
        let mut bad = t1;
        bad.properties.insert(IDENTITY.into(), "nope".into());
        assert!(matches!(
            bad.identity(),
            Err(dexaflow_engine_core::Error::Invalid(_))
        ));
    }

    #[test]
    fn a_table_without_schemas_gives_the_first_id() {
        let mut t = table();
        assert_eq!(t.next_schema_id(), 1);
        t.schemas.clear();
        assert_eq!(t.next_schema_id(), 0);
    }

    #[test]
    fn a_schema_is_added_once_and_never_over_another_under_its_id() {
        let t = table();
        let base = t.schema().cloned().unwrap_or_else(|| unreachable!());
        let file = |name: &str| {
            TableSchema::of(&Schema::new(vec![
                Field::new("a", DataType::Int64, false),
                Field::new(name, DataType::Utf8, true),
            ]))
            .unwrap_or_else(|e| unreachable!("{e}"))
            .0
        };
        let ours = base
            .extend(&file("b"), t.next_schema_id())
            .unwrap_or_else(|e| unreachable!("{e}"));
        let next = t
            .clone()
            .with_schema(&ours)
            .unwrap_or_else(|e| unreachable!("{e}"));
        assert_eq!(
            (
                next.schemas.len(),
                next.current_schema_id,
                next.last_column_id
            ),
            (2, 1, 2)
        );
        let again = next
            .clone()
            .with_schema(&ours)
            .unwrap_or_else(|e| unreachable!("{e}"));
        assert_eq!(again.schemas.len(), 2);
        let theirs = base
            .extend(&file("c"), t.next_schema_id())
            .unwrap_or_else(|e| unreachable!("{e}"));
        assert!(next.with_schema(&theirs).is_err());
    }

    fn table() -> TableMetadata {
        let s = TableSchema::of(&Schema::new(vec![Field::new("a", DataType::Int64, false)]))
            .unwrap_or_else(|e| unreachable!("{e}"))
            .0;
        TableMetadata::new("s3://b/t", s, 0)
    }

    fn publish(run: &str, now: i64, expire: i64, cursor: Option<&str>) -> Publish {
        Publish {
            commit_id: id(run),
            cursor: cursor.map(|c| Cursor(c.into())),
            identity: dexaflow_engine_core::StreamIdentity {
                stream: dexaflow_engine_core::StreamRef::new("t", "d", "s")
                    .unwrap_or_else(|e| unreachable!("{e}")),
                mode: LoadMode::Append,
                cursor_column: cursor.map(|_| "at".to_owned()),
                capture: dexaflow_engine_core::Capture::Cursor,
                unique_key: Vec::new(),
            },
            mode: LoadMode::Append,
            manifest_list: format!("s3://b/t/metadata/{run}.avro"),
            now_ms: now,
            expire_before_ms: expire,
            added_files: 1,
            added_rows: 2,
            deleted_files: 0,
            deleted_rows: 0,
            total_files: 3,
            total_rows: 4,
        }
    }

    #[test]
    fn a_new_table_is_empty_and_valid_v2() {
        let t = table();
        assert_eq!(t.current(), None);
        assert_eq!(t.commit().ok(), Some(None));
        assert_eq!(t.stored_cursor(), None);
        assert_eq!(t.last_column_id, 1);
        assert!(t.schema().is_some());
        let bytes = t.to_bytes().unwrap_or_default();
        let text = String::from_utf8_lossy(&bytes);
        for k in [
            "\"format-version\":2",
            "\"table-uuid\":",
            "\"last-partition-id\":999",
            "\"partition-specs\":[{\"spec-id\":0,\"fields\":[]}]",
        ] {
            assert!(text.contains(k), "{k} in {text}");
        }
        assert!(!text.contains("current-snapshot-id"));
        assert_eq!(TableMetadata::parse(&bytes).ok(), Some(t));
    }

    #[test]
    fn publishes_chain_snapshots_and_record_commit_and_cursor() {
        let t0 = table();
        let t1 = t0.publish(None, &publish("r1", 2000, 0, Some("c1")));
        let s1 = t1.current().cloned().unwrap_or_else(|| unreachable!());
        assert_eq!(s1.snapshot_id, snapshot_id(&id("r1")));
        assert_eq!(s1.parent_snapshot_id, None);
        assert_eq!(s1.sequence_number, 1);
        assert_eq!(
            s1.summary.get("operation").map(String::as_str),
            Some("append")
        );
        assert_eq!(
            s1.summary.get("total-records").map(String::as_str),
            Some("4")
        );
        assert_eq!(s1.summary.get(CURSOR).map(String::as_str), Some("c1"));
        assert_eq!(
            (t1.commit().ok().flatten(), t1.stored_cursor()),
            (
                Some(id("r1")),
                Some(StoredCursor::Inline(Cursor("c1".into())))
            )
        );
        assert!(t1.made_by(&id("r1")) && !t1.made_by(&id("r2")));
        assert_eq!(t1.metadata_log.len(), 0);
        assert_eq!(
            t1.refs.get("main").map(|r| r.snapshot_id),
            Some(s1.snapshot_id)
        );
        let mut p = publish("r2", 1500, 0, None);
        p.mode = LoadMode::Replace;
        let t2 = t1.publish(Some("v1"), &p);
        let s2 = t2.current().cloned().unwrap_or_else(|| unreachable!());
        assert_eq!(s2.parent_snapshot_id, Some(s1.snapshot_id));
        assert_eq!(s2.sequence_number, 2);
        assert_eq!(s2.timestamp_ms, 2000, "time never goes back");
        assert_eq!(
            s2.summary.get("operation").map(String::as_str),
            Some("overwrite")
        );
        assert!(
            !t2.properties.contains_key(CURSOR),
            "a publish without cursor clears it"
        );
        assert_eq!(
            t2.properties.get(COMMIT_ID).map(String::as_str),
            Some(id("r2").as_str())
        );
        assert_eq!(t2.metadata_log.len(), 1);
        assert_eq!(t2.metadata_log[0].metadata_file, "v1");
        assert_eq!(t2.metadata_log[0].timestamp_ms, 2000);
        assert_eq!(t2.snapshots.len(), 2);
        assert_eq!(t2.snapshot_log.len(), 2);
    }

    #[test]
    fn expiry_drops_old_snapshots_but_never_the_new_current_one() {
        let mut t = table();
        for (i, now) in [10_i64, 20, 30, 40].into_iter().enumerate() {
            t = t.publish(Some("v"), &publish(&format!("r{i}"), now, 25, None));
        }
        let kept: Vec<i64> = t.snapshots.iter().map(|s| s.timestamp_ms).collect();
        assert_eq!(kept, [30, 40]);
        assert_eq!(t.snapshot_log.len(), 2);
        assert!(!t.made_by(&id("r0")) && t.made_by(&id("r3")));
        let late = t.publish(Some("v"), &publish("r9", 50, 1_000, None));
        assert_eq!(
            late.snapshots.len(),
            1,
            "the current snapshot survives any expiry"
        );
        assert_eq!(late.snapshot_log.len(), 1);
        let edge = t.publish(Some("v"), &publish("r8", 50, 30, None));
        assert_eq!(
            edge.snapshots.len(),
            3,
            "a snapshot exactly at the limit is kept"
        );
    }

    #[test]
    fn a_long_cursor_is_recorded_by_its_digest_and_a_short_one_inline() {
        let at_limit = "x".repeat(CURSOR_INLINE_MAX);
        let long = "x".repeat(CURSOR_INLINE_MAX + 1);
        assert_eq!(
            StoredCursor::of(&Cursor(at_limit.clone())),
            StoredCursor::Inline(Cursor(at_limit))
        );
        let digest = sha256_hex(long.as_bytes());
        assert_eq!(digest.len(), 64);
        assert_eq!(
            sha256_hex(b"abc"),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
        let t = table().publish(None, &publish("r1", 1000, 0, Some(&long)));
        assert_eq!(
            t.stored_cursor(),
            Some(StoredCursor::Digest(digest.clone()))
        );
        assert!(!t.properties.contains_key(CURSOR));
        assert_eq!(
            t.current().and_then(|s| s.summary.get(CURSOR_SHA256)),
            Some(&digest)
        );
        // A short cursor afterwards clears the digest, and no cursor clears
        // both.
        let t = t.publish(Some("v1"), &publish("r2", 2000, 0, Some("c")));
        assert_eq!(
            t.stored_cursor(),
            Some(StoredCursor::Inline(Cursor("c".into())))
        );
        assert!(!t.properties.contains_key(CURSOR_SHA256));
        let t = t.publish(Some("v2"), &publish("r3", 2000, 0, Some(&long)));
        assert!(!t.properties.contains_key(CURSOR));
        let t = t.publish(Some("v3"), &publish("r4", 3000, 0, None));
        assert_eq!(t.stored_cursor(), None);
    }

    #[test]
    fn the_metadata_log_is_capped() {
        let mut t = table();
        for i in 0..105 {
            t = t.publish(
                Some(&format!("v{i}")),
                &publish(&format!("r{i}"), i, 0, None),
            );
        }
        assert_eq!(t.metadata_log.len(), 100);
        assert_eq!(t.metadata_log[0].metadata_file, "v5");
    }

    #[test]
    fn the_metadata_log_forgets_files_older_than_the_retention() {
        let mut t = table();
        for i in 0..5 {
            t = t.publish(
                Some(&format!("v{i}")),
                &publish(&format!("r{i}"), 1000 * (i + 1), 0, None),
            );
        }
        // Each entry carries the time its file was built: v0 at 0, v1 at
        // 1000, and so on.
        assert_eq!(t.metadata_log.len(), 5);
        // Built at 3000 or later: v3 exactly at the limit is kept.
        let t = t.publish(Some("v5"), &publish("r5", 6000, 3000, None));
        let files: Vec<_> = t
            .metadata_log
            .iter()
            .map(|e| (e.metadata_file.as_str(), e.timestamp_ms))
            .collect();
        assert_eq!(files, [("v3", 3000), ("v4", 4000), ("v5", 5000)]);
    }

    #[test]
    fn snapshot_ids_are_positive_and_stable() {
        for run in ["a", "b", "c"] {
            let a = snapshot_id(&id(run));
            assert!(a > 0);
            assert_eq!(a, snapshot_id(&id(run)));
        }
        assert_ne!(snapshot_id(&id("a")), snapshot_id(&id("b")));
        let all_ones = CommitId::parse(&"f".repeat(64)).unwrap_or_else(|e| unreachable!("{e}"));
        assert_eq!(snapshot_id(&all_ones), i64::MAX);
        let zero = CommitId::parse(&"0".repeat(64)).unwrap_or_else(|e| unreachable!("{e}"));
        assert_eq!(snapshot_id(&zero), 1);
    }

    #[test]
    fn table_uuids_are_version_8_and_derived_from_the_location() {
        let u = table_uuid("s3://b/t");
        assert_eq!(u.len(), 36);
        assert_eq!(u, table_uuid("s3://b/t"));
        assert_ne!(u, table_uuid("s3://b/u"));
        assert_eq!(u.as_bytes()[14], b'8');
        assert!(matches!(u.as_bytes()[19], b'8' | b'9' | b'a' | b'b'));
        assert_eq!(u.matches('-').count(), 4);
    }

    #[test]
    fn other_format_versions_and_garbage_are_refused() {
        let mut t = table();
        t.format_version = 1;
        assert!(TableMetadata::parse(&t.to_bytes().unwrap_or_default()).is_err());
        assert!(TableMetadata::parse(b"{}").is_err());
        let mut bad = table();
        bad.properties.insert(COMMIT_ID.into(), "nope".into());
        assert!(bad.commit().is_err());
    }
}
