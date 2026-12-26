//! The values a plan records.

use std::time::Duration;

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

/// The view every data task and retry reads (ADR 0128 item 1).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ViewKind {
    /// One data task holds a snapshot and reads every split on connections
    /// that share it.
    SessionSnapshot,
    /// Reads select rows at or below an upper bound fixed by the plan; data
    /// tasks may run apart.
    BoundedWindow,
    /// Objects listed with their versions at plan time; a read of an object
    /// that changed since fails.
    ImmutableInput,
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

/// The size a plan expects.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Estimate {
    /// Bytes to read, as the source counts them.
    pub bytes: u64,
    /// Rows, by the source's statistics where it has them.
    pub rows: u64,
    /// Expected read time at the connection's assumed rate.
    pub seconds: u64,
}

/// CPU the source spent serving the reads, where it can be read (ADR 0128
/// item 5).
#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize, Deserialize)]
pub struct SourceCost {
    /// Server CPU seconds.
    pub cpu_seconds: f64,
    /// Statements or requests measured.
    pub statements: u64,
    /// Connections that could not be measured (no permission, or a source
    /// without a measure).
    pub unmeasured_connections: u64,
}

impl SourceCost {
    /// Adds another measurement.
    pub fn add(&mut self, other: &Self) {
        self.cpu_seconds += other.cpu_seconds;
        self.statements += other.statements;
        self.unmeasured_connections += other.unmeasured_connections;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
        let view = serde_json::to_string(&ViewKind::ImmutableInput).unwrap();
        assert_eq!(view, r#""immutable_input""#);
        let w = Window {
            column: "c".into(),
            lower_exclusive: None,
            upper_inclusive: CursorValue::Integer(3),
        };
        let back: Window = serde_json::from_str(&serde_json::to_string(&w).unwrap()).unwrap();
        assert_eq!(back, w);
    }

    #[test]
    fn costs_add_up() {
        let mut a = SourceCost {
            cpu_seconds: 1.0,
            statements: 2,
            unmeasured_connections: 0,
        };
        a.add(&SourceCost {
            cpu_seconds: 0.5,
            statements: 1,
            unmeasured_connections: 1,
        });
        assert_eq!(
            a,
            SourceCost {
                cpu_seconds: 1.5,
                statements: 3,
                unmeasured_connections: 1,
            }
        );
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
