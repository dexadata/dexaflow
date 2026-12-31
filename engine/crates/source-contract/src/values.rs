//! The values a plan records.

use std::time::Duration;

use dexaflow_engine_core::Cursor;
use serde::{Deserialize, Serialize};

/// What a new plan does when the source schema differs from the previous
/// plan's (ADR 0128 item 7).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OnSchemaChange {
    /// Any difference fails the plan.
    #[default]
    Fail,
    /// New columns are read too; any other difference fails.
    AddColumns,
    /// New columns are left out; any other difference fails.
    IgnoreNew,
}

/// A cursor value, in the unit of its column.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "type", content = "value")]
pub enum CursorValue {
    /// An integer column.
    Integer(i64),
    /// A time without a zone, in microseconds since 1970-01-01 as written.
    Timestamp(i64),
    /// An instant, in microseconds since 1970-01-01 UTC.
    TimestampTz(i64),
    /// A time without a zone, in 100 nanosecond ticks since 1970-01-01 as
    /// written, for a source whose times are finer than microseconds. An
    /// `i64` of ticks covers the years 0001 to 9999. The column's values
    /// may be truncated to microseconds; the cursor never is, or a row
    /// between the highest value and the next microsecond would fall
    /// below a bound rounded one way or above it the other.
    TimestampTicks(i64),
    /// An instant, in 100 nanosecond ticks since 1970-01-01 UTC.
    TimestampTzTicks(i64),
}

impl CursorValue {
    /// Whether both values are of the same kind, so comparing them means
    /// something: a stored bound of another kind says the stream's source
    /// changed under its sink.
    #[must_use]
    pub fn same_kind(self, other: Self) -> bool {
        std::mem::discriminant(&self) == std::mem::discriminant(&other)
    }

    /// The value as the sink stores it: a small JSON object naming the kind,
    /// so a value read back is never compared with one of another column
    /// type.
    #[must_use]
    pub fn to_cursor(self) -> Cursor {
        // Serializing a tagged enum of integers cannot fail.
        Cursor(serde_json::to_string(&self).unwrap_or_default())
    }

    /// The value a sink stored with [`CursorValue::to_cursor`].
    ///
    /// # Errors
    ///
    /// Why the stored text is not a cursor value, as when a stream's source
    /// changed under its sink.
    pub fn from_cursor(cursor: &Cursor) -> Result<Self, String> {
        serde_json::from_str(&cursor.0).map_err(|e| {
            format!(
                "the sink's cursor {:?} is not a cursor of this source: {e}",
                cursor.0
            )
        })
    }
}

/// How a stream reads.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "mode")]
pub enum Mode {
    /// Everything, every run.
    FullRefresh,
    /// What lies past the previous bound (ADR 0128 item 3).
    Incremental {
        /// Cursor column, or the source's own cursor (an object's last
        /// modified time).
        cursor: String,
        /// The longest a source write may stay invisible after its cursor
        /// value was taken: an open transaction, an upload in progress.
        safety_lag: Duration,
        /// The bound the previous run committed, if any.
        previous_bound: Option<CursorValue>,
    },
}

/// A cursor window: exclusive at the bottom, inclusive at the top.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Window {
    /// Cursor column.
    pub column: String,
    /// Strictly above this value, or everything when `None`.
    pub lower_exclusive: Option<CursorValue>,
    /// At or below this value. This is the bound the stream commits.
    pub upper_inclusive: CursorValue,
}

/// Limits of one connection (ADR 0128 items 2 and 4).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConnectionLimits {
    /// Most connections a data task opens: the slots of the connection's
    /// pool it takes.
    pub max_connections: usize,
    /// Longest a snapshot may pin the source.
    pub max_snapshot_age: Duration,
    /// Bytes per second one connection is assumed to read, for estimates.
    pub read_bytes_per_second: u64,
    /// Size of one split a plan aims at.
    pub target_split_bytes: u64,
}

impl Default for ConnectionLimits {
    fn default() -> Self {
        Self {
            max_connections: 4,
            max_snapshot_age: Duration::from_mins(30),
            read_bytes_per_second: 32 << 20,
            target_split_bytes: 1 << 30,
        }
    }
}

/// When a batch is closed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct BatchLimits {
    /// Most rows in one batch.
    pub rows: usize,
    /// Input bytes after which a batch is closed. A single row larger than
    /// this still makes one batch of one row.
    pub bytes: usize,
}

impl Default for BatchLimits {
    fn default() -> Self {
        Self {
            rows: 65_536,
            bytes: 16 << 20,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cursor_values_round_trip_through_the_sink_text() {
        for v in [
            CursorValue::Integer(-3),
            CursorValue::Timestamp(i64::MAX),
            CursorValue::TimestampTz(i64::MIN),
            CursorValue::TimestampTicks(-1),
            CursorValue::TimestampTzTicks(17_000_000_000_000_001),
        ] {
            assert_eq!(CursorValue::from_cursor(&v.to_cursor()).unwrap(), v);
        }
        assert_eq!(
            CursorValue::Integer(7).to_cursor(),
            Cursor(r#"{"type":"integer","value":7}"#.into())
        );
        assert_eq!(
            CursorValue::TimestampTicks(7).to_cursor(),
            Cursor(r#"{"type":"timestamp_ticks","value":7}"#.into())
        );
        assert!(CursorValue::TimestampTicks(1).same_kind(CursorValue::TimestampTicks(9)));
        assert!(!CursorValue::TimestampTicks(1).same_kind(CursorValue::Timestamp(1)));
        // A kind a newer engine stored, read by this one, is an error that
        // says so, never a value of another kind.
        let e = CursorValue::from_cursor(&Cursor(r#"{"type":"timestamp_picos","value":7}"#.into()))
            .unwrap_err();
        assert!(
            e.contains("not a cursor of this source") && e.contains("unknown variant"),
            "{e}"
        );
        let e = CursorValue::from_cursor(&Cursor("7".into())).unwrap_err();
        assert!(e.contains("not a cursor of this source"), "{e}");
    }

    #[test]
    fn values_round_trip_through_json() {
        let mode = Mode::Incremental {
            cursor: "updated_at".into(),
            safety_lag: Duration::from_mins(5),
            previous_bound: Some(CursorValue::TimestampTz(5)),
        };
        let json = serde_json::to_string(&mode).unwrap();
        assert!(json.contains(r#""mode":"incremental""#), "{json}");
        assert!(
            json.contains(r#""type":"timestamp_tz","value":5"#),
            "{json}"
        );
        assert_eq!(serde_json::from_str::<Mode>(&json).unwrap(), mode);
        let w = Window {
            column: "c".into(),
            lower_exclusive: None,
            upper_inclusive: CursorValue::Integer(3),
        };
        let back: Window = serde_json::from_str(&serde_json::to_string(&w).unwrap()).unwrap();
        assert_eq!(back, w);
    }

    #[test]
    fn defaults_are_conservative() {
        let l = ConnectionLimits::default();
        assert_eq!(l.max_connections, 4);
        assert_eq!(l.max_snapshot_age, Duration::from_mins(30));
        assert_eq!(l.read_bytes_per_second, 32 << 20);
        assert_eq!(l.target_split_bytes, 1 << 30);
        assert_eq!(OnSchemaChange::default(), OnSchemaChange::Fail);
        let b = BatchLimits::default();
        assert_eq!((b.rows, b.bytes), (65_536, 16 << 20));
    }

    #[test]
    fn cursor_values_order_within_a_kind() {
        assert!(CursorValue::Integer(1) < CursorValue::Integer(2));
        assert!(CursorValue::TimestampTz(-1) < CursorValue::TimestampTz(0));
    }
}
