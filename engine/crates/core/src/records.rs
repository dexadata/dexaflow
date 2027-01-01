//! The records the commit protocol writes: the done marker of a data task
//! attempt and the manifest of a generation (ADR 0127 items 3, 4 and 6).

use std::collections::BTreeSet;
use std::fmt;

use arrow_schema::Schema;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::{Attempt, CommitId, Error, Generation, StreamRef, ids::hex};

/// The format version of markers and manifests this build writes and reads.
pub const FORMAT: u32 = 1;

/// What a file holds about one column, for readers that prune files.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ColumnStats {
    /// The column, as the sink numbers it.
    pub id: i32,
    /// Bytes the column takes in the file.
    pub bytes: u64,
    /// Values, nulls included.
    pub values: u64,
    /// Nulls, when the file records them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub nulls: Option<u64>,
    /// A value no row of the file is below, in the sink's own encoding.
    #[serde(default, skip_serializing_if = "Option::is_none", with = "hex_bytes")]
    pub lower: Option<Vec<u8>>,
    /// A value no row of the file is above, in the sink's own encoding.
    #[serde(default, skip_serializing_if = "Option::is_none", with = "hex_bytes")]
    pub upper: Option<Vec<u8>>,
}

mod hex_bytes {
    use serde::{Deserialize, Deserializer, Serializer, de::Error as _};

    #[allow(clippy::ref_option)] // the signature serde's `with` expects
    pub(super) fn serialize<S: Serializer>(v: &Option<Vec<u8>>, s: S) -> Result<S::Ok, S::Error> {
        match v {
            Some(b) => s.serialize_str(&crate::ids::hex(b)),
            None => s.serialize_none(),
        }
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(
        d: D,
    ) -> Result<Option<Vec<u8>>, D::Error> {
        let Some(text) = Option::<String>::deserialize(d)? else {
            return Ok(None);
        };
        if text.len() % 2 != 0 {
            return Err(D::Error::custom("odd hex length"));
        }
        (0..text.len())
            .step_by(2)
            .map(|i| {
                text.get(i..i + 2)
                    .and_then(|pair| u8::from_str_radix(pair, 16).ok())
                    .ok_or_else(|| D::Error::custom("not hex"))
            })
            .collect::<Result<Vec<u8>, _>>()
            .map(Some)
    }
}

/// One file a data task attempt finished.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct StagedFile {
    /// Path relative to the sink root.
    pub path: String,
    /// Rows in the file.
    pub rows: u64,
    /// Size in bytes.
    pub bytes: u64,
    /// CRC32C of the file's bytes, as the writer sent them.
    pub crc32c: u32,
    /// Per column statistics, when the sink records them.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub columns: Vec<ColumnStats>,
}

/// The last act of a data task attempt: the files it finished, with their
/// row counts and checksums. A file no marker lists is never read.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DoneMarker {
    /// Always [`FORMAT`].
    pub format: u32,
    /// The stream.
    pub stream: StreamRef,
    /// The generation the attempt wrote for.
    pub generation: Generation,
    /// The attempt.
    pub attempt: Attempt,
    /// Fingerprint of the Arrow schema every file was written with.
    pub schema: String,
    /// The schema as the sink describes it to its readers, opaque to the
    /// engine. Equal for every attempt with the same fingerprint.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub table_schema: String,
    /// The files, in the order they were finished.
    pub files: Vec<StagedFile>,
}

/// How a commit changes what a reader sees (ADR 0127 item 11).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LoadMode {
    /// The generation's files replace everything published before.
    Replace,
    /// The generation's files are added to what was published before.
    Append,
    /// The generation's rows are merged into what was published before by
    /// the stream's unique key (ADR 0127 amendment of 2026-12-31): a key
    /// the target holds is updated, a new one inserted, and with log
    /// capture a key whose last change is a delete is removed. Only a
    /// transactional sink offers it.
    Merge,
}

impl LoadMode {
    /// The name a stream gives it.
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::Replace => "replace",
            Self::Append => "append",
            Self::Merge => "merge",
        }
    }
}

/// Whether a list is empty, which is not written.
#[allow(
    clippy::ptr_arg,
    reason = "serde calls it with a reference to the field"
)]
fn no_key(key: &Vec<String>) -> bool {
    key.is_empty()
}

/// A position in the source, opaque to the engine. A source writes and
/// compares it; the engine only stores it and checks equality.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Cursor(pub String);

/// What the sink must hold for a publish to apply (ADR 0127 item 6).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Expected {
    /// An incremental load: the sink's stored cursor equals this one
    /// (`None`: nothing was published yet).
    Cursor(Option<Cursor>),
    /// A full refresh: the last published commit is this one (`None`:
    /// nothing was published yet).
    Replaces(Option<CommitId>),
}

/// What the sink stores about its latest publish: the truth the plan task
/// reads (ADR 0127 item 8).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SinkHead {
    /// The commit that published last.
    pub commit_id: CommitId,
    /// The cursor it stored, if the load was incremental.
    pub cursor: Option<Cursor>,
    /// The stream that published it; `None` for a head written before
    /// sinks recorded one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub identity: Option<StreamIdentity>,
}

/// How a stream reads its source.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Capture {
    /// Scheduled loads that query the source, with or without a cursor
    /// column.
    #[default]
    Cursor,
    /// A continuous read of the source's transaction log. The head's
    /// cursor is a [`crate::TableHead`].
    Log,
}

impl Capture {
    /// Whether this is the default, which is not written.
    #[allow(
        clippy::trivially_copy_pass_by_ref,
        reason = "serde calls it with a reference"
    )]
    fn is_cursor(&self) -> bool {
        *self == Self::Cursor
    }
}

/// Who a sink head belongs to: the stream, its mode and its cursor column.
/// A cursor means something only for the stream, mode and column that
/// stored it, so a plan never starts from the head of another.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StreamIdentity {
    /// The stream.
    pub stream: StreamRef,
    /// Replace or append.
    pub mode: LoadMode,
    /// The cursor column of an incremental stream.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor_column: Option<String>,
    /// How the stream reads its source. An identity stored without it is
    /// a scheduled stream.
    #[serde(default, skip_serializing_if = "Capture::is_cursor")]
    pub capture: Capture,
    /// The columns a merge matches rows by, in order; empty for the other
    /// modes. A stream whose key changes is another stream.
    #[serde(default, skip_serializing_if = "no_key")]
    pub unique_key: Vec<String>,
}

impl fmt::Display for StreamIdentity {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mode = self.mode.name();
        write!(
            f,
            "stream {} of DAG {} (tenant {}), mode {mode}",
            self.stream.stream(),
            self.stream.dag(),
            self.stream.tenant()
        )?;
        match (&self.cursor_column, self.capture) {
            (_, Capture::Log) => f.write_str(", log capture"),
            (Some(c), Capture::Cursor) => write!(f, ", cursor column {c}"),
            (None, Capture::Cursor) => f.write_str(", no cursor"),
        }?;
        if self.unique_key.is_empty() {
            Ok(())
        } else {
            write!(f, ", unique key {}", self.unique_key.join(", "))
        }
    }
}

impl SinkHead {
    /// Checks that `want` may plan from this head.
    ///
    /// A head that records an identity must record exactly `want`, except
    /// that a full refresh of the same stream may follow any mode: it
    /// replaces everything and stores no cursor, so it reads nothing from
    /// the head. A head written before identities were recorded is taken
    /// when what it implies agrees: a stored cursor means an incremental
    /// stream, none means a full refresh.
    ///
    /// # Errors
    ///
    /// [`Error::Invalid`] naming both identities, without planning from the
    /// cursor: a stream that changed mode or cursor column, or another
    /// stream writing to the same place, would load rows twice or never.
    pub fn check_identity(&self, want: &StreamIdentity) -> Result<(), Error> {
        let found = match &self.identity {
            Some(id) if id == want => return Ok(()),
            Some(id)
                if id.stream == want.stream
                    && id.capture == Capture::Cursor
                    && want.capture == Capture::Cursor
                    && want.mode == LoadMode::Replace
                    && want.cursor_column.is_none() =>
            {
                return Ok(());
            }
            Some(id) => id.to_string(),
            None if want.capture == Capture::Cursor
                && self.cursor.is_some() == want.cursor_column.is_some() =>
            {
                return Ok(());
            }
            None if self.cursor.is_some() => "a stream with a cursor".to_owned(),
            None => "a full refresh with no cursor".to_owned(),
        };
        Err(Error::Invalid(format!(
            "the sink here was last published by {found}, and this is {want}; \
             a cursor means something only to the stream, mode and cursor column \
             that stored it, so write this stream to a new sink path"
        )))
    }
}

impl Expected {
    /// Whether a sink whose latest publish is `head` satisfies this
    /// precondition.
    #[must_use]
    pub fn holds(&self, head: Option<&SinkHead>) -> bool {
        match self {
            Self::Cursor(want) => head.and_then(|h| h.cursor.as_ref()) == want.as_ref(),
            Self::Replaces(want) => head.map(|h| &h.commit_id) == want.as_ref(),
        }
    }
}

/// The record of one generation's publish: exactly the files of the done
/// markers the commit task was given, sorted by path.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Manifest {
    /// Always [`FORMAT`].
    pub format: u32,
    /// The commit id, derived from `stream` and `generation`.
    pub commit_id: CommitId,
    /// The stream.
    pub stream: StreamRef,
    /// The generation.
    pub generation: Generation,
    /// Replace or append.
    pub mode: LoadMode,
    /// The precondition of the publish.
    pub expected: Expected,
    /// The cursor stored with the publish (the plan's bound).
    pub cursor_to: Option<Cursor>,
    /// The cursor column of an incremental stream, recorded with the head.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor_column: Option<String>,
    /// How the stream reads its source, recorded with the head.
    #[serde(default, skip_serializing_if = "Capture::is_cursor")]
    pub capture: Capture,
    /// The unique key of a merge, recorded with the head.
    #[serde(default, skip_serializing_if = "no_key")]
    pub unique_key: Vec<String>,
    /// Fingerprint of the schema of every file.
    pub schema: String,
    /// The sink's description of that schema, from the markers.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub table_schema: String,
    /// Total rows.
    pub rows: u64,
    /// The attempts whose markers were used, as `task_id` and `try.epoch`,
    /// sorted by task id.
    pub attempts: Vec<(String, String)>,
    /// The files, sorted by path.
    pub files: Vec<StagedFile>,
}

/// What a commit task publishes, before the markers are read.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommitPlan {
    /// The stream.
    pub stream: StreamRef,
    /// The generation.
    pub generation: Generation,
    /// Replace or append.
    pub mode: LoadMode,
    /// The precondition.
    pub expected: Expected,
    /// The cursor to store.
    pub cursor_to: Option<Cursor>,
    /// The cursor column of an incremental stream.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor_column: Option<String>,
    /// How the stream reads its source.
    #[serde(default, skip_serializing_if = "Capture::is_cursor")]
    pub capture: Capture,
    /// The unique key of a merge; empty for the other modes.
    #[serde(default, skip_serializing_if = "no_key")]
    pub unique_key: Vec<String>,
}

impl Manifest {
    /// The identity the sink records with this publish.
    #[must_use]
    pub fn identity(&self) -> StreamIdentity {
        StreamIdentity {
            stream: self.stream.clone(),
            mode: self.mode,
            cursor_column: self.cursor_column.clone(),
            capture: self.capture,
            unique_key: self.unique_key.clone(),
        }
    }

    /// Builds the manifest of `plan` from the done markers of its data tasks.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Invalid`] when a marker belongs to another stream or
    /// generation, has an unknown format, two markers come from the same
    /// task, two files share a path, the schemas differ, or the row count
    /// overflows.
    pub fn build(plan: CommitPlan, markers: Vec<DoneMarker>) -> Result<Self, Error> {
        let mut tasks = BTreeSet::new();
        let mut schema: Option<String> = None;
        let mut table_schema = String::new();
        let mut attempts = Vec::with_capacity(markers.len());
        let mut files = Vec::new();
        let mut rows: u64 = 0;
        for m in markers {
            if m.format != FORMAT {
                return Err(Error::Invalid(format!(
                    "marker format {} is unknown",
                    m.format
                )));
            }
            if m.stream != plan.stream || m.generation != plan.generation {
                return Err(Error::Invalid(format!(
                    "marker of task {} belongs to another stream or generation",
                    m.attempt.task_id()
                )));
            }
            if !tasks.insert(m.attempt.task_id().to_owned()) {
                return Err(Error::Invalid(format!(
                    "two markers for task {}",
                    m.attempt.task_id()
                )));
            }
            match &schema {
                None => {
                    schema = Some(m.schema.clone());
                    table_schema.clone_from(&m.table_schema);
                }
                Some(s) if *s == m.schema && table_schema == m.table_schema => {}
                Some(_) => {
                    return Err(Error::Invalid(format!(
                        "task {} wrote another schema than the others",
                        m.attempt.task_id()
                    )));
                }
            }
            for f in &m.files {
                rows = rows
                    .checked_add(f.rows)
                    .ok_or_else(|| Error::Invalid("row count overflows".to_owned()))?;
            }
            attempts.push((m.attempt.task_id().to_owned(), m.attempt.segment()));
            files.extend(m.files);
        }
        attempts.sort();
        files.sort_by(|a, b| a.path.cmp(&b.path));
        if let Some(w) = files.windows(2).find(|w| w[0].path == w[1].path) {
            return Err(Error::Invalid(format!(
                "file {} is listed twice",
                w[0].path
            )));
        }
        Ok(Self {
            format: FORMAT,
            commit_id: CommitId::of(&plan.stream, &plan.generation),
            stream: plan.stream,
            generation: plan.generation,
            mode: plan.mode,
            expected: plan.expected,
            cursor_to: plan.cursor_to,
            cursor_column: plan.cursor_column,
            capture: plan.capture,
            unique_key: plan.unique_key.clone(),
            schema: schema.unwrap_or_default(),
            table_schema,
            rows,
            attempts,
            files,
        })
    }
}

/// A stable fingerprint of an Arrow schema: field names, types and
/// nullability, in order. Metadata is left out, since its order is not
/// stable across processes.
#[must_use]
pub fn schema_fingerprint(schema: &Schema) -> String {
    let mut h = Sha256::new();
    for f in schema.fields() {
        let line = format!(
            "{}\u{0}{:?}\u{0}{}\n",
            f.name(),
            f.data_type(),
            f.is_nullable()
        );
        h.update(line.as_bytes());
    }
    hex(&h.finalize()[..16])
}

#[cfg(test)]
mod tests {
    use arrow_schema::{DataType, Field, Schema};

    use super::{
        Capture, ColumnStats, CommitPlan, Cursor, DoneMarker, Expected, FORMAT, LoadMode, Manifest,
        SinkHead, StagedFile, StreamIdentity, schema_fingerprint,
    };
    use crate::{Attempt, CommitId, Error, Generation, StreamRef};

    fn stream() -> StreamRef {
        StreamRef::new("t", "d", "s").unwrap_or_else(|e| unreachable!("{e}"))
    }

    fn generation() -> Generation {
        Generation {
            run_id: "r".into(),
            plan_try: 1,
            plan_epoch: 1,
        }
    }

    fn plan() -> CommitPlan {
        CommitPlan {
            stream: stream(),
            generation: generation(),
            mode: LoadMode::Append,
            expected: Expected::Cursor(None),
            cursor_to: Some(Cursor("10".into())),
            cursor_column: None,
            capture: crate::Capture::Cursor,
            unique_key: Vec::new(),
        }
    }

    fn file(path: &str, rows: u64) -> StagedFile {
        StagedFile {
            path: path.into(),
            rows,
            bytes: 1,
            crc32c: 0,
            columns: Vec::new(),
        }
    }

    fn marker(task: &str, files: Vec<StagedFile>) -> DoneMarker {
        DoneMarker {
            format: FORMAT,
            stream: stream(),
            generation: generation(),
            attempt: Attempt::new(task, 2, 5).unwrap_or_else(|e| unreachable!("{e}")),
            schema: "fp".into(),
            table_schema: String::new(),
            files,
        }
    }

    fn invalid(r: Result<Manifest, Error>) -> String {
        match r {
            Err(Error::Invalid(m)) => m,
            other => unreachable!("expected Invalid, got {other:?}"),
        }
    }

    #[test]
    fn manifest_holds_exactly_the_marked_files_sorted() {
        let m = Manifest::build(
            plan(),
            vec![
                marker("b", vec![file("data/b/2", 3), file("data/b/1", 4)]),
                marker("a", vec![file("data/a/1", 5)]),
            ],
        )
        .unwrap_or_else(|e| unreachable!("{e}"));
        let paths: Vec<_> = m.files.iter().map(|f| f.path.as_str()).collect();
        assert_eq!(paths, ["data/a/1", "data/b/1", "data/b/2"]);
        assert_eq!(m.rows, 12);
        assert_eq!(m.commit_id, CommitId::of(&stream(), &generation()));
        assert_eq!(
            m.attempts,
            [("a".into(), "2.5".into()), ("b".into(), "2.5".into())]
        );
        assert_eq!(m.schema, "fp");
        assert_eq!(m.format, FORMAT);
    }

    #[test]
    fn manifest_is_the_same_whatever_the_marker_order() {
        let a = marker("a", vec![file("data/a/1", 1)]);
        let b = marker("b", vec![file("data/b/1", 1)]);
        let one = Manifest::build(plan(), vec![a.clone(), b.clone()]);
        let two = Manifest::build(plan(), vec![b, a]);
        assert_eq!(one.ok(), two.ok());
    }

    #[test]
    fn manifest_with_no_markers_is_empty() {
        let m = Manifest::build(plan(), vec![]).unwrap_or_else(|e| unreachable!("{e}"));
        assert_eq!(m.files.len(), 0);
        assert_eq!(m.rows, 0);
    }

    #[test]
    fn manifest_refuses_a_foreign_marker() {
        let mut other_gen = marker("a", vec![]);
        other_gen.generation.plan_epoch = 2;
        assert!(invalid(Manifest::build(plan(), vec![other_gen])).contains("another stream"));
        let mut other_stream = marker("a", vec![]);
        other_stream.stream = StreamRef::new("t", "d", "x").unwrap_or_else(|e| unreachable!("{e}"));
        assert!(invalid(Manifest::build(plan(), vec![other_stream])).contains("another stream"));
    }

    #[test]
    fn manifest_refuses_two_markers_of_one_task() {
        let msg = invalid(Manifest::build(
            plan(),
            vec![
                marker("a", vec![file("x", 1)]),
                marker("a", vec![file("y", 1)]),
            ],
        ));
        assert!(msg.contains("two markers"), "{msg}");
    }

    #[test]
    fn manifest_refuses_a_file_listed_twice() {
        let msg = invalid(Manifest::build(
            plan(),
            vec![
                marker("a", vec![file("x", 1)]),
                marker("b", vec![file("x", 1)]),
            ],
        ));
        assert!(msg.contains("listed twice"), "{msg}");
    }

    #[test]
    fn manifest_refuses_mixed_schemas_and_unknown_formats() {
        let mut b = marker("b", vec![]);
        b.schema = "other".into();
        assert!(invalid(Manifest::build(plan(), vec![marker("a", vec![]), b])).contains("schema"));
        let mut c = marker("c", vec![]);
        c.format = FORMAT + 1;
        assert!(invalid(Manifest::build(plan(), vec![c])).contains("format"));
    }

    #[test]
    fn manifest_refuses_a_row_count_overflow() {
        let msg = invalid(Manifest::build(
            plan(),
            vec![marker("a", vec![file("x", u64::MAX), file("y", 1)])],
        ));
        assert!(msg.contains("overflows"), "{msg}");
    }

    fn identity(mode: LoadMode, cursor_column: Option<&str>) -> StreamIdentity {
        StreamIdentity {
            stream: stream(),
            mode,
            cursor_column: cursor_column.map(str::to_owned),
            capture: Capture::Cursor,
            unique_key: Vec::new(),
        }
    }

    fn log_identity() -> StreamIdentity {
        StreamIdentity {
            capture: Capture::Log,
            unique_key: Vec::new(),
            ..identity(LoadMode::Append, None)
        }
    }

    /// A head written by a log capture stream is read only by that stream,
    /// and a log capture stream starts only from a head it wrote.
    #[test]
    fn a_log_capture_head_and_a_scheduled_stream_never_mix() {
        let log_head = head_of(Some(r#"{"log_head":1}"#), Some(log_identity()));
        assert!(log_head.check_identity(&log_identity()).is_ok());
        let scheduled = identity(LoadMode::Append, Some("id"));
        let err = log_head
            .check_identity(&scheduled)
            .map_or_else(|e| e.to_string(), |()| String::new());
        assert!(err.contains("log capture"), "{err}");

        for head in [
            head_of(Some("5"), Some(scheduled)),
            // Heads written before sinks recorded an identity belong to
            // scheduled streams, whatever they hold.
            head_of(Some("5"), None),
            head_of(None, None),
        ] {
            let err = head
                .check_identity(&log_identity())
                .map_or_else(|e| e.to_string(), |()| String::new());
            assert!(err.contains("log capture"), "{head:?}: {err}");
        }
    }

    /// A full refresh may follow any mode of a scheduled stream, but it
    /// does not take over the sink of a log capture stream.
    #[test]
    fn a_full_refresh_does_not_replace_a_log_capture_head() {
        let log_head = head_of(Some(r#"{"log_head":1}"#), Some(log_identity()));
        assert!(
            log_head
                .check_identity(&identity(LoadMode::Replace, None))
                .is_err()
        );
    }

    /// An identity stored before the field existed is a scheduled stream,
    /// and a scheduled identity is stored as before.
    #[test]
    fn an_identity_without_capture_reads_as_a_scheduled_stream() {
        let scheduled = identity(LoadMode::Append, Some("id"));
        let text = serde_json::to_string(&scheduled).unwrap_or_default();
        assert!(!text.contains("capture"), "{text}");
        let back: Option<StreamIdentity> = serde_json::from_str(&text).ok();
        assert_eq!(back, Some(scheduled));
        let text = serde_json::to_string(&log_identity()).unwrap_or_default();
        assert!(text.contains(r#""capture":"log""#), "{text}");
    }

    fn head_of(cursor: Option<&str>, identity: Option<StreamIdentity>) -> SinkHead {
        SinkHead {
            commit_id: CommitId::of(&stream(), &generation()),
            cursor: cursor.map(|c| Cursor(c.into())),
            identity,
        }
    }

    /// A head plans only the stream, mode and cursor column that wrote it;
    /// the refusal names both sides.
    #[test]
    #[allow(
        clippy::unwrap_used,
        reason = "a test fails on the first unexpected result"
    )]
    fn a_head_plans_only_the_identity_that_wrote_it() {
        let append = identity(LoadMode::Append, Some("id"));
        let head = head_of(Some("5"), Some(append.clone()));
        assert!(head.check_identity(&append).is_ok());
        let other_stream = StreamIdentity {
            stream: StreamRef::new("t", "other_dag", "orders").unwrap(),
            ..append.clone()
        };
        // A full refresh of the same stream replaces everything and reads
        // no cursor, so it may follow any mode; another stream's may not.
        assert!(
            head.check_identity(&identity(LoadMode::Replace, None))
                .is_ok()
        );
        let other_refresh = StreamIdentity {
            mode: LoadMode::Replace,
            cursor_column: None,
            ..other_stream.clone()
        };
        for (want, names) in [
            (identity(LoadMode::Append, Some("n")), "cursor column n"),
            (identity(LoadMode::Append, None), "mode append, no cursor"),
            (other_stream, "DAG other_dag"),
            (other_refresh, "DAG other_dag"),
        ] {
            let err = head.check_identity(&want).unwrap_err().to_string();
            assert!(err.contains(names), "{err}");
            assert!(err.contains("cursor column id"), "{err}");
            assert!(err.contains("new sink path"), "{err}");
        }
        let replace = identity(LoadMode::Replace, None);
        let err = head_of(None, Some(replace.clone()))
            .check_identity(&append)
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("mode replace, no cursor") && err.contains("mode append"),
            "{err}"
        );
    }

    /// A head from before identities is taken when its cursor agrees with
    /// the stream: a cursor for an incremental stream, none for a full
    /// refresh.
    #[test]
    #[allow(
        clippy::unwrap_used,
        reason = "a test fails on the first unexpected result"
    )]
    fn a_head_without_identity_is_taken_when_its_cursor_agrees() {
        let append = identity(LoadMode::Append, Some("id"));
        let replace = identity(LoadMode::Replace, None);
        assert!(head_of(Some("5"), None).check_identity(&append).is_ok());
        assert!(head_of(None, None).check_identity(&replace).is_ok());
        let err = head_of(None, None)
            .check_identity(&append)
            .unwrap_err()
            .to_string();
        assert!(err.contains("a full refresh with no cursor"), "{err}");
        let err = head_of(Some("5"), None)
            .check_identity(&replace)
            .unwrap_err()
            .to_string();
        assert!(err.contains("a stream with a cursor"), "{err}");
        assert!(matches!(
            head_of(None, None).check_identity(&append),
            Err(Error::Invalid(_))
        ));
    }

    #[test]
    #[allow(
        clippy::unwrap_used,
        reason = "a test fails on the first unexpected result"
    )]
    fn a_head_round_trips_its_identity_and_reads_without_one() {
        let head = head_of(Some("5"), Some(identity(LoadMode::Append, Some("id"))));
        let json = serde_json::to_string(&head).unwrap();
        assert_eq!(serde_json::from_str::<SinkHead>(&json).unwrap(), head);
        let old = head_of(None, None);
        let json = serde_json::to_string(&old).unwrap();
        assert!(!json.contains("identity"), "{json}");
        assert_eq!(serde_json::from_str::<SinkHead>(&json).unwrap(), old);
    }

    #[test]
    fn expected_cursor_compares_the_stored_cursor() {
        let id = CommitId::of(&stream(), &generation());
        let head = SinkHead {
            commit_id: id.clone(),
            cursor: Some(Cursor("5".into())),
            identity: None,
        };
        assert!(Expected::Cursor(None).holds(None));
        assert!(!Expected::Cursor(None).holds(Some(&head)));
        assert!(Expected::Cursor(Some(Cursor("5".into()))).holds(Some(&head)));
        assert!(!Expected::Cursor(Some(Cursor("4".into()))).holds(Some(&head)));
        assert!(!Expected::Cursor(Some(Cursor("5".into()))).holds(None));
    }

    #[test]
    fn expected_replaces_compares_the_last_commit() {
        let id = CommitId::of(&stream(), &generation());
        let head = SinkHead {
            commit_id: id.clone(),
            cursor: None,
            identity: None,
        };
        assert!(Expected::Replaces(None).holds(None));
        assert!(!Expected::Replaces(None).holds(Some(&head)));
        assert!(Expected::Replaces(Some(id)).holds(Some(&head)));
        let other = CommitId::parse(&"0".repeat(64)).unwrap_or_else(|e| unreachable!("{e}"));
        assert!(!Expected::Replaces(Some(other.clone())).holds(Some(&head)));
        assert!(!Expected::Replaces(Some(other)).holds(None));
    }

    #[test]
    fn schema_fingerprint_sees_names_types_and_nullability_only() {
        let base = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
        let fp = schema_fingerprint(&base);
        assert_eq!(fp.len(), 32);
        assert_eq!(fp, schema_fingerprint(&base));
        let mut meta = std::collections::HashMap::new();
        meta.insert("k".to_owned(), "v".to_owned());
        let with_meta = base.clone().with_metadata(meta);
        assert_eq!(fp, schema_fingerprint(&with_meta));
        for other in [
            Schema::new(vec![Field::new("id2", DataType::Int64, false)]),
            Schema::new(vec![Field::new("id", DataType::Int32, false)]),
            Schema::new(vec![Field::new("id", DataType::Int64, true)]),
            Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("x", DataType::Utf8, true),
            ]),
        ] {
            assert_ne!(fp, schema_fingerprint(&other));
        }
    }

    #[test]
    fn column_stats_round_trip_with_bounds_as_hex() {
        let mut f = file("x", 3);
        f.columns = vec![
            ColumnStats {
                id: 1,
                bytes: 10,
                values: 3,
                nulls: Some(1),
                lower: Some(vec![0x00, 0xab]),
                upper: Some(vec![0xff]),
            },
            ColumnStats {
                id: 2,
                bytes: 4,
                values: 3,
                nulls: None,
                lower: None,
                upper: None,
            },
        ];
        let text = serde_json::to_string(&f).unwrap_or_else(|e| unreachable!("{e}"));
        assert!(text.contains("\"lower\":\"00ab\""), "{text}");
        assert!(text.contains("\"upper\":\"ff\""), "{text}");
        assert!(
            !text.contains(":null"),
            "absent values are left out: {text}"
        );
        let back: StagedFile = serde_json::from_str(&text).unwrap_or_else(|e| unreachable!("{e}"));
        assert_eq!(back, f);
    }

    #[test]
    fn a_file_without_columns_reads_back_empty() {
        let text = r#"{"path":"x","rows":1,"bytes":1,"crc32c":0}"#;
        let back: StagedFile = serde_json::from_str(text).unwrap_or_else(|e| unreachable!("{e}"));
        assert_eq!(back.columns, Vec::new());
        assert!(
            !serde_json::to_string(&back)
                .unwrap_or_else(|e| unreachable!("{e}"))
                .contains("columns")
        );
    }

    #[test]
    fn malformed_bounds_are_refused() {
        for bad in ["\"0\"", "\"zz\"", "\"0g\""] {
            let text = format!(r#"{{"id":1,"bytes":1,"values":1,"lower":{bad}}}"#);
            assert!(serde_json::from_str::<ColumnStats>(&text).is_err(), "{bad}");
        }
    }

    #[test]
    fn markers_must_agree_on_the_table_schema() {
        let mut a = marker("a", vec![file("x", 1)]);
        let mut b = marker("b", vec![file("y", 1)]);
        a.table_schema = "s1".into();
        b.table_schema = "s1".into();
        let m = Manifest::build(plan(), vec![a.clone(), b.clone()])
            .unwrap_or_else(|e| unreachable!("{e}"));
        assert_eq!(m.table_schema, "s1");
        b.table_schema = "s2".into();
        assert!(matches!(
            Manifest::build(plan(), vec![a, b]),
            Err(Error::Invalid(_))
        ));
    }

    #[test]
    fn manifest_round_trips_through_json() {
        let m = Manifest::build(plan(), vec![marker("a", vec![file("x", 1)])])
            .unwrap_or_else(|e| unreachable!("{e}"));
        let json = serde_json::to_vec(&m).unwrap_or_default();
        let back: Manifest = serde_json::from_slice(&json).unwrap_or_else(|e| unreachable!("{e}"));
        assert_eq!(back, m);
    }

    /// The key of a merge is part of who published: a stream whose key
    /// changed is another stream, and the key is written only for merge.
    #[test]
    fn a_merge_identity_names_its_key_and_another_key_is_another_stream()
    -> Result<(), Box<dyn std::error::Error>> {
        let merge = StreamIdentity {
            mode: LoadMode::Merge,
            unique_key: vec!["tenant".into(), "id".into()],
            ..identity(LoadMode::Merge, Some("at"))
        };
        let text = serde_json::to_string(&merge)?;
        assert!(text.contains(r#""mode":"merge""#), "{text}");
        assert!(text.contains(r#""unique_key":["tenant","id"]"#), "{text}");
        let back: StreamIdentity = serde_json::from_str(&text)?;
        assert_eq!(back, merge);
        assert!(
            merge.to_string().ends_with(", unique key tenant, id"),
            "{merge}"
        );
        let plain = serde_json::to_string(&identity(LoadMode::Append, Some("at")))?;
        assert!(!plain.contains("unique_key"), "{plain}");

        let head = head_of(Some("5"), Some(merge.clone()));
        head.check_identity(&merge)?;
        let rekeyed = StreamIdentity {
            unique_key: vec!["id".into()],
            ..merge.clone()
        };
        let err = head.check_identity(&rekeyed).err().map(|e| e.to_string());
        assert!(
            err.as_deref()
                .is_some_and(|e| e.contains("unique key tenant, id")),
            "{err:?}"
        );
        assert_eq!(
            [LoadMode::Replace, LoadMode::Append, LoadMode::Merge].map(LoadMode::name),
            ["replace", "append", "merge"]
        );
        Ok(())
    }
}
