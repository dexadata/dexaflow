//! The head of a log capture stream: what a sink stores, in the same
//! atomic step as the data, about how far the source's log was applied.
//!
//! It travels as the stream's [`Cursor`], so the publish precondition of
//! ADR 0127 item 6 (the stored cursor equals the one the reader started
//! from) is what makes a position advance exactly once.
//!
//! A sink rewrites the head on every publish, so its size is bounded: a
//! table costs its qualified name plus about 60 bytes (130 with snapshot
//! progress), and a head over [`LOG_HEAD_MAX_BYTES`] is refused. That is
//! room for about 10,000 tables in one stream.

use std::cmp::Ordering;
use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::{Cursor, Error};

/// The version of the record, stored as `log_head`.
const VERSION: u32 = 1;

/// The largest head a publish may store, in bytes of its JSON form.
pub const LOG_HEAD_MAX_BYTES: usize = 1024 * 1024;

/// The size past which the reader that publishes a head logs a warning
/// with the table count: the head is rewritten on every publish.
pub const LOG_HEAD_WARN_BYTES: usize = 64 * 1024;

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
    /// Every chunk is published; the table follows the log only.
    Done,
}

/// What the head records for one captured table.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableState {
    /// The version of the table's schema the published rows have.
    pub schema_version: u32,
    /// The table's initial load.
    #[serde(default)]
    pub snapshot: Snapshot,
}

/// The head of a log capture stream.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LogHead {
    /// Always the record version; its presence tells a log head from the
    /// cursor of a scheduled stream.
    #[serde(rename = "log_head")]
    version: u32,
    /// The commit position of the last transaction published. Every
    /// transaction at or below it is in the sink, whole.
    pub position: String,
    /// The epoch of the attempt that published. An attempt with an older
    /// epoch can no longer publish.
    pub epoch: u64,
    /// The source's commit time, in microseconds since the Unix epoch, up
    /// to which the sink is complete.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub complete_to_micros: Option<i64>,
    /// Per table state, by the source's qualified table name.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub tables: BTreeMap<String, TableState>,
}

impl LogHead {
    /// The head a stream's first attempt starts from: nothing published
    /// yet, the log to be read from `position`.
    #[must_use]
    pub fn first(epoch: u64, position: &str) -> Self {
        Self {
            version: VERSION,
            position: position.to_owned(),
            epoch,
            complete_to_micros: None,
            tables: BTreeMap::new(),
        }
    }

    /// Reads a head from the cursor a sink stored.
    ///
    /// # Errors
    ///
    /// [`Error::Invalid`] when the cursor is not a log head of this
    /// version, as the cursor of a scheduled stream is not.
    pub fn decode(cursor: &Cursor) -> Result<Self, Error> {
        let head: Self = serde_json::from_str(&cursor.0)
            .map_err(|e| Error::Invalid(format!("the stored cursor is not a log head: {e}")))?;
        if head.version == VERSION {
            Ok(head)
        } else {
            Err(Error::Invalid(format!(
                "the stored log head has version {}, and this engine reads version {VERSION}",
                head.version
            )))
        }
    }

    /// The cursor a publish stores this head in.
    ///
    /// # Errors
    ///
    /// [`Error::Invalid`] when the head is over [`LOG_HEAD_MAX_BYTES`],
    /// naming the table count: the stream is to be split.
    pub fn encode(&self) -> Result<Cursor, Error> {
        let text =
            serde_json::to_string(self).map_err(|e| Error::Invalid(format!("log head: {e}")))?;
        if text.len() > LOG_HEAD_MAX_BYTES {
            return Err(Error::Invalid(format!(
                "the log head of {} tables takes {} bytes, over the limit of \
                 {LOG_HEAD_MAX_BYTES}; split the tables across streams",
                self.tables.len(),
                text.len()
            )));
        }
        Ok(Cursor(text))
    }

    /// Whether a transaction that committed at `commit` is already in the
    /// sink. A reader that resumes skips such a transaction whole.
    ///
    /// # Errors
    ///
    /// [`Error::Invalid`] when the source cannot order the two positions.
    pub fn covers(&self, commit: &str, order: &impl PositionOrder) -> Result<bool, Error> {
        Ok(order.compare(commit, &self.position)? != Ordering::Greater)
    }

    /// The head after the attempt of `epoch` publishes up to `position`.
    /// The position may stay where it is, for a publish that carries only
    /// snapshot chunks or a newer watermark.
    ///
    /// # Errors
    ///
    /// [`Error::NotLive`] when a newer attempt already published;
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
        if order.compare(position, &self.position)? == Ordering::Less {
            return Err(Error::Invalid(format!(
                "log position {position} is behind the published position {}",
                self.position
            )));
        }
        Ok(Self {
            position: position.to_owned(),
            epoch,
            ..self.clone()
        })
    }
}

#[cfg(test)]
mod tests {
    use std::cmp::Ordering;

    use super::{LOG_HEAD_MAX_BYTES, PositionOrder, Snapshot, StreamHead, TableHead};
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
        let table = TableHead::first("1").encode().map(|c| c.0).unwrap_or_default();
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
        let got = TableHead::first("100").advance("99", &Numbers);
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
        let moved = table.advance("250", &Numbers)?;
        assert_eq!(moved.position, "250");
        assert_eq!((moved.schema_version, moved.snapshot), (3, Snapshot::Done));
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
        assert!(LOG_HEAD_MAX_BYTES >= 1024 * 1024);
    }
}
