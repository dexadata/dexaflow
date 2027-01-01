//! The heads of a log capture stream: what is stored, in the same atomic
//! step as the data, about how far the source's log was applied.
//!
//! One source log feeds many tables and a sink is one table, so no single
//! publish covers them all. Each table's sink keeps a [`TableHead`] in its
//! cursor, where the publish precondition of ADR 0127 item 6 advances it
//! exactly once. The stream keeps one [`StreamHead`] in a
//! [`StreamHeadStore`], written last: the position every table has
//! reached. A reader resumes the log at the stream head, and a table skips
//! a transaction at or below the later of the two heads, so a stop between
//! the table publishes and the stream head write loses and repeats nothing.
//!
//! Each table is exactly once. Tables are not consistent with each other
//! at an instant; `complete_to_micros` is the time up to which all are.
//!
//! The stream head is rewritten on every publish, so its size is bounded:
//! a table costs its qualified name plus 3 bytes, and a head over
//! [`LOG_HEAD_MAX_BYTES`] is refused.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;

use serde::{Deserialize, Serialize};

use crate::{Cursor, Error, HeadColumn};

/// The version of both records.
const VERSION: u32 = 1;

/// The largest stream head a publish may store, in bytes of its JSON form.
pub const LOG_HEAD_MAX_BYTES: usize = 1024 * 1024;

/// The size past which the reader that publishes a stream head logs a
/// warning with the table count: the head is rewritten on every publish.
pub const LOG_HEAD_WARN_BYTES: usize = 65_536;

/// How a source orders two of its own log positions. A position is opaque
/// to the engine: only the source that wrote it can compare it.
pub trait PositionOrder {
    /// Compares two positions of this source.
    ///
    /// # Errors
    ///
    /// [`Error::Invalid`] when either text is not a position of this
    /// source. The caller stops: it never treats an unreadable position as
    /// older or newer.
    fn compare(&self, a: &str, b: &str) -> Result<Ordering, Error>;
}

/// `position` unless it is behind `from`.
fn forward(from: &str, position: &str, order: &impl PositionOrder) -> Result<String, Error> {
    if order.compare(position, from)? == Ordering::Less {
        return Err(Error::Invalid(format!(
            "log position {position} is behind the published position {from}"
        )));
    }
    Ok(position.to_owned())
}

/// How far the initial load of one table went.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Snapshot {
    /// Not started.
    #[default]
    Pending,
    /// Some chunks are published.
    Running {
        /// Chunks published so far.
        chunks_done: u32,
        /// The key the next chunk starts after, as the source wrote it.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        next_key: Option<String>,
    },
    /// Every chunk is published; the table follows the log only. See
    /// [`TableHead::whole_at`] for when the table holds every row.
    Done,
    /// The load was stopped on request before its end: the table follows
    /// the log only and does not hold every row.
    Stopped,
}

/// The head of one captured table, stored as its sink's cursor.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TableHead {
    /// Always the record version; its presence tells a table head from
    /// the cursor of a scheduled stream.
    #[serde(rename = "log_head")]
    version: u32,
    /// The commit position of the last transaction published to this
    /// table. Every change of the table at or below it is in the sink.
    pub position: String,
    /// The version of the table's schema the published rows have.
    pub schema_version: u32,
    /// The source columns the sink's table has, in its order. Empty in a
    /// head written before they were recorded.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub columns: Vec<HeadColumn>,
    /// The table's initial load.
    #[serde(default)]
    pub snapshot: Snapshot,
    /// The `_seq` of the next change row of this table. It moves with the
    /// publish that wrote the rows, so the sequence has no gap and no
    /// repeat across attempts.
    #[serde(default)]
    pub next_seq: i64,
    /// Set when the initial load ends: the log position its last chunk was
    /// read before. Chunks are read while the log moves, so until the
    /// stream head reaches this position a row of the load may be newer
    /// than a change published after it. From there on, the table replayed
    /// by `_seq` is the source table at the stream head.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub whole_at: Option<String>,
    /// The number of the last request to load the table again, or to stop
    /// its load, that this head took; zero when there was none. A request
    /// with a higher number is new.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub load_request: u32,
    /// The `_seq` of the first row of the last load started on request.
    /// A row of the table whose last change is below it was not seen by
    /// that load: once the stream head is past [`TableHead::whole_at`],
    /// such a row is no longer in the source.
    ///
    /// Only a capture from the log sets it. A sink that merges removes
    /// such rows by their `_seq`, which means a scan of the whole
    /// target where the target cannot be searched by `_seq`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub loaded_from_seq: Option<i64>,
    /// Set when the source emptied the table (`TRUNCATE`) and the stream
    /// keeps the rows the sink had: the position of that transaction.
    /// From there the table is not the source table, until it is loaded
    /// again.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub truncated_at: Option<String>,
}

/// Why a table of a stream is held: its changes are no longer applied,
/// while the other tables go on. The source is told positions past a held
/// table, so its changes from [`Hold::at`] on are gone from the log and
/// only a new load brings the table back.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Hold {
    /// The position the table holds everything up to.
    pub at: String,
    /// Why, in words an operator reads.
    pub reason: String,
    /// The table's [`TableHead::load_request`] when it was held. A table
    /// whose head took a later request is held no more.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub request: u32,
}

#[expect(
    clippy::trivially_copy_pass_by_ref,
    reason = "the signature serde calls"
)]
fn is_zero(n: &u32) -> bool {
    *n == 0
}

impl TableHead {
    /// The head of a table nothing was published to yet, with the log to
    /// be read from `position`.
    #[must_use]
    pub fn first(position: &str) -> Self {
        Self {
            version: VERSION,
            position: position.to_owned(),
            schema_version: 1,
            columns: Vec::new(),
            snapshot: Snapshot::Pending,
            next_seq: 0,
            whole_at: None,
            load_request: 0,
            loaded_from_seq: None,
            truncated_at: None,
        }
    }

    /// Reads a head from the cursor a sink stored.
    ///
    /// # Errors
    ///
    /// [`Error::Invalid`] when the cursor is not a table head of this
    /// version, as the cursor of a scheduled stream is not.
    pub fn decode(cursor: &Cursor) -> Result<Self, Error> {
        let head: Self = serde_json::from_str(&cursor.0)
            .map_err(|e| Error::Invalid(format!("the stored cursor is not a log head: {e}")))?;
        check_version("log head", head.version)?;
        Ok(head)
    }

    /// The cursor a publish stores this head in.
    ///
    /// # Errors
    ///
    /// [`Error::Invalid`] when the head cannot be written as JSON.
    pub fn encode(&self) -> Result<Cursor, Error> {
        serde_json::to_string(self)
            .map(Cursor)
            .map_err(|e| Error::Invalid(format!("log head: {e}")))
    }

    /// Whether the changes a transaction that committed at `commit` made
    /// to this table are already in the sink: the transaction is at or
    /// below this head, or at or below the stream head.
    ///
    /// # Errors
    ///
    /// [`Error::Invalid`] when the source cannot order the positions.
    pub fn covers(
        &self,
        commit: &str,
        stream: &StreamHead,
        order: &impl PositionOrder,
    ) -> Result<bool, Error> {
        Ok(order.compare(commit, &self.position)? != Ordering::Greater
            || order.compare(commit, &stream.position)? != Ordering::Greater)
    }

    /// The head after a publish of `rows` change rows up to `position`.
    /// The position may stay, for a publish that carries only snapshot
    /// chunks.
    ///
    /// # Errors
    ///
    /// [`Error::Invalid`] when `position` is behind the head or cannot be
    /// ordered: a head never moves backwards.
    pub fn advance(
        &self,
        position: &str,
        rows: u64,
        order: &impl PositionOrder,
    ) -> Result<Self, Error> {
        let next_seq = i64::try_from(rows)
            .ok()
            .and_then(|r| self.next_seq.checked_add(r))
            .ok_or_else(|| Error::Invalid("the change sequence overflows".to_owned()))?;
        Ok(Self {
            position: forward(&self.position, position, order)?,
            next_seq,
            ..self.clone()
        })
    }
}

/// The head of a log capture stream: where every table has reached.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StreamHead {
    /// Always the record version.
    #[serde(rename = "stream_head")]
    version: u32,
    /// The commit position every table has reached: the lowest, never the
    /// highest. A reader resumes the log here, and the source is told a
    /// position is consumed only after it is stored here.
    pub position: String,
    /// The epoch of the attempt that stored it. An attempt with an older
    /// epoch can no longer advance the stream.
    pub epoch: u64,
    /// The source's commit time, in microseconds since the Unix epoch, up
    /// to which every table is complete.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub complete_to_micros: Option<i64>,
    /// The captured tables, by the source's qualified name.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub tables: BTreeSet<String>,
    /// The held tables, by name. The position and the watermark of this
    /// head say nothing about them.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub held: BTreeMap<String, Hold>,
}

impl StreamHead {
    /// The head a stream's first attempt stores: nothing published yet,
    /// the log to be read from `position`.
    #[must_use]
    pub fn first(epoch: u64, position: &str) -> Self {
        Self {
            version: VERSION,
            position: position.to_owned(),
            epoch,
            complete_to_micros: None,
            tables: BTreeSet::new(),
            held: BTreeMap::new(),
        }
    }

    /// Reads a head from its stored text.
    ///
    /// # Errors
    ///
    /// [`Error::Invalid`] when the text is not a stream head of this
    /// version.
    pub fn decode(text: &str) -> Result<Self, Error> {
        let head: Self = serde_json::from_str(text)
            .map_err(|e| Error::Invalid(format!("not a stream head: {e}")))?;
        check_version("stream head", head.version)?;
        Ok(head)
    }

    /// The text a store keeps.
    ///
    /// # Errors
    ///
    /// [`Error::Invalid`] when the head is over [`LOG_HEAD_MAX_BYTES`],
    /// naming the table count: the stream is to be split.
    pub fn encode(&self) -> Result<String, Error> {
        let text =
            serde_json::to_string(self).map_err(|e| Error::Invalid(format!("stream head: {e}")))?;
        if text.len() > LOG_HEAD_MAX_BYTES {
            return Err(Error::Invalid(format!(
                "the stream head of {} tables takes {} bytes, over the limit of \
                 {LOG_HEAD_MAX_BYTES}; split the tables across streams",
                self.tables.len(),
                text.len()
            )));
        }
        Ok(text)
    }

    /// The head after the attempt of `epoch` brings every table to
    /// `position`. The position may stay, for a write that carries only a
    /// newer watermark.
    ///
    /// # Errors
    ///
    /// [`Error::NotLive`] when a newer attempt already stored a head;
    /// [`Error::Invalid`] when `position` is behind the head or cannot be
    /// ordered: a head never moves backwards.
    pub fn advance(
        &self,
        epoch: u64,
        position: &str,
        order: &impl PositionOrder,
    ) -> Result<Self, Error> {
        if epoch < self.epoch {
            return Err(Error::NotLive);
        }
        Ok(Self {
            position: forward(&self.position, position, order)?,
            epoch,
            ..self.clone()
        })
    }
}

fn check_version(what: &str, found: u32) -> Result<(), Error> {
    if found == VERSION {
        Ok(())
    } else {
        Err(Error::Invalid(format!(
            "the stored {what} has version {found}, and this engine reads version {VERSION}"
        )))
    }
}

/// Which stored stream head a replace expects to find. Opaque: only the
/// store that returned it reads it.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct HeadVersion(pub String);

/// Where a stream head lives: beside the data, never in the control plane
/// and never in the source. A sink family implements it over its own
/// store, with one conditional write.
pub trait StreamHeadStore: Send + Sync {
    /// The stored head and its version, or `None` before the first write.
    ///
    /// # Errors
    ///
    /// [`Error::Store`] when the backend fails; [`Error::Invalid`] when
    /// what is stored is not a stream head.
    fn read(&self)
    -> impl Future<Output = Result<Option<(StreamHead, HeadVersion)>, Error>> + Send;

    /// Stores `next` if the stored head is still the one of `found`
    /// (`None`: no head yet), and returns the new version.
    ///
    /// # Errors
    ///
    /// [`Error::Conflict`] when another attempt stored a head first;
    /// [`Error::Store`] when the backend fails.
    fn replace(
        &self,
        found: Option<&HeadVersion>,
        next: &StreamHead,
    ) -> impl Future<Output = Result<HeadVersion, Error>> + Send;
}

#[cfg(test)]
mod tests {
    use std::cmp::Ordering;

    use super::{PositionOrder, Snapshot, StreamHead, TableHead};
    use crate::{Cursor, Error};

    /// Positions are decimal numbers in these tests.
    struct Numbers;

    impl PositionOrder for Numbers {
        fn compare(&self, a: &str, b: &str) -> Result<Ordering, Error> {
            let n = |s: &str| {
                s.parse::<u64>()
                    .map_err(|_| Error::Invalid(format!("position {s}")))
            };
            Ok(n(a)?.cmp(&n(b)?))
        }
    }

    fn stream(epoch: u64, position: &str) -> StreamHead {
        StreamHead::first(epoch, position)
    }

    #[test]
    fn a_table_head_survives_the_cursor_it_travels_in() -> Result<(), Error> {
        let h = TableHead {
            snapshot: Snapshot::Running {
                chunks_done: 4,
                next_key: Some("[41]".to_owned()),
            },
            schema_version: 2,
            ..TableHead::first("100")
        };
        assert_eq!(TableHead::decode(&h.encode()?)?, h);
        Ok(())
    }

    #[test]
    fn a_table_head_stores_a_load_request_only_when_it_took_one() -> Result<(), Error> {
        let plain = TableHead::first("100");
        let text = plain.encode()?.0;
        assert!(!text.contains("load_request"), "{text}");
        assert!(!text.contains("loaded_from_seq") && !text.contains("whole_at"));
        let asked = TableHead {
            snapshot: Snapshot::Stopped,
            load_request: 3,
            loaded_from_seq: Some(17),
            whole_at: Some("120".to_owned()),
            ..plain
        };
        let text = asked.encode()?.0;
        assert!(text.contains(r#""load_request":3"#), "{text}");
        assert!(text.contains(r#""snapshot":"stopped""#), "{text}");
        assert_eq!(TableHead::decode(&asked.encode()?)?, asked);
        Ok(())
    }

    #[test]
    fn a_stream_head_survives_its_stored_text() -> Result<(), Error> {
        let mut h = stream(3, "100");
        h.complete_to_micros = Some(1_798_670_000_000_000);
        h.tables.insert("public.t".to_owned());
        assert_eq!(StreamHead::decode(&h.encode()?)?, h);
        Ok(())
    }

    #[test]
    fn a_cursor_of_a_scheduled_stream_is_not_a_log_head() {
        for text in ["2026-12-30T00:00:00Z", "42", "{}", r#"{"log_head":2}"#] {
            let got = TableHead::decode(&Cursor(text.to_owned()));
            assert!(matches!(got, Err(Error::Invalid(_))), "{text}: {got:?}");
            let got = StreamHead::decode(text);
            assert!(matches!(got, Err(Error::Invalid(_))), "{text}: {got:?}");
        }
        // One kind of head is not the other.
        let table = TableHead::first("1")
            .encode()
            .map_or_else(|_| String::new(), |c| c.0);
        assert!(StreamHead::decode(&table).is_err());
    }

    /// A table skips a transaction at or below the later of its own head
    /// and the stream head: a table that published before a crash is ahead
    /// of the stream, and a table with no changes is covered by the stream.
    #[test]
    fn a_table_skips_what_it_or_the_stream_already_holds() -> Result<(), Error> {
        let ahead = TableHead::first("150");
        let behind = TableHead::first("20");
        let s = stream(1, "100");
        for (table, commit, covered) in [
            (&ahead, "100", true),
            (&ahead, "150", true),
            (&ahead, "151", false),
            (&behind, "20", true),
            (&behind, "100", true),
            (&behind, "101", false),
        ] {
            assert_eq!(
                table.covers(commit, &s, &Numbers)?,
                covered,
                "table at {} commit {commit}",
                table.position
            );
        }
        Ok(())
    }

    #[test]
    fn a_position_the_source_cannot_order_is_an_error_not_a_skip() {
        let got = TableHead::first("100").covers("0/16B3748", &stream(1, "100"), &Numbers);
        assert!(matches!(got, Err(Error::Invalid(_))), "{got:?}");
    }

    #[test]
    fn an_older_attempt_cannot_advance_the_stream_head() {
        let got = stream(5, "100").advance(4, "200", &Numbers);
        assert!(matches!(got, Err(Error::NotLive)), "{got:?}");
    }

    #[test]
    fn neither_head_moves_backwards() {
        let got = stream(5, "100").advance(5, "99", &Numbers);
        assert!(matches!(got, Err(Error::Invalid(_))), "{got:?}");
        let got = TableHead::first("100").advance("99", 1, &Numbers);
        assert!(matches!(got, Err(Error::Invalid(_))), "{got:?}");
    }

    #[test]
    fn advancing_keeps_the_rest_and_takes_the_newer_epoch() -> Result<(), Error> {
        let mut h = stream(5, "100");
        h.tables.insert("public.t".to_owned());
        h.complete_to_micros = Some(7);
        let next = h.advance(6, "250", &Numbers)?;
        assert_eq!((next.position.as_str(), next.epoch), ("250", 6));
        assert_eq!(next.tables, h.tables);
        assert_eq!(next.complete_to_micros, Some(7));
        // A publish that carries only a newer watermark keeps the position.
        assert_eq!(next.advance(6, "250", &Numbers)?.position, "250");

        let table = TableHead {
            schema_version: 3,
            snapshot: Snapshot::Done,
            ..TableHead::first("100")
        };
        let moved = table
            .advance("250", 40, &Numbers)?
            .advance("250", 2, &Numbers)?;
        assert_eq!((moved.position.as_str(), moved.next_seq), ("250", 42));
        assert_eq!((moved.schema_version, moved.snapshot), (3, Snapshot::Done));
        Ok(())
    }

    /// A head of another version is refused by its version, not read as
    /// if it were this one.
    #[test]
    fn a_head_of_another_version_is_refused() -> Result<(), Error> {
        let table = TableHead::first("1").encode()?.0;
        let newer = table.replace(r#""log_head":1"#, r#""log_head":2"#);
        assert_ne!(table, newer);
        let got = TableHead::decode(&Cursor(newer));
        assert!(
            matches!(&got, Err(Error::Invalid(m)) if m.contains("version 2")),
            "{got:?}"
        );
        let stream = stream(1, "1").encode()?;
        let newer = stream.replace(r#""stream_head":1"#, r#""stream_head":2"#);
        assert_ne!(stream, newer);
        let got = StreamHead::decode(&newer);
        assert!(
            matches!(&got, Err(Error::Invalid(m)) if m.contains("version 2")),
            "{got:?}"
        );
        Ok(())
    }

    /// The bound is the largest size that is stored.
    #[test]
    fn a_stream_head_of_exactly_the_bound_is_stored() -> Result<(), Error> {
        let mut h = stream(1, "100");
        h.tables.insert("t".to_owned());
        let base = h.encode()?.len();
        // One more table costs its name, two quotes and a comma.
        let name = "x".repeat(super::LOG_HEAD_MAX_BYTES - base - 3);
        h.tables.insert(name);
        assert_eq!(h.encode()?.len(), super::LOG_HEAD_MAX_BYTES);
        h.tables.insert("u".to_owned());
        assert!(h.encode().is_err());
        Ok(())
    }

    #[test]
    fn a_stream_head_over_the_size_bound_is_refused() {
        let mut h = stream(1, "100");
        for i in 0..2_000 {
            h.tables.insert(format!("public.table_{i:06}"));
        }
        assert!(h.encode().is_ok(), "2,000 tables fit");
        for i in 2_000..60_000 {
            h.tables.insert(format!("public.table_{i:06}"));
        }
        let got = h.encode();
        assert!(
            matches!(&got, Err(Error::Invalid(m)) if m.contains("60000 tables")),
            "{got:?}"
        );
    }
}
