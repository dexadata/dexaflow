//! What a stream asks for, and what a plan fixes for every read of it.

use std::time::Duration;

use std::collections::BTreeSet;

use dexaflow_engine_core::{Cursor, Estimate, NameFold, SourceCost, SourcePlan, ViewKind};
pub use dexaflow_source_contract::OnSchemaChange;
use serde::{Deserialize, Serialize};

use crate::table::{TableRef, quote_column};
use crate::types::{PlannedColumn, UnknownTypes};
use crate::{Error, Result};

const MICROS_PER_DAY: i64 = 86_400_000_000;

/// A cursor value, in the unit of its column.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "type", content = "value")]
pub enum CursorValue {
    /// A `TIMESTAMP` column, in microseconds since 1970-01-01 UTC. Stored
    /// under the tag the other sources give an instant, `timestamp_tz`.
    #[serde(rename = "timestamp_tz")]
    Timestamp(i64),
    /// A `DATE` column, in days since 1970-01-01.
    Date(i32),
}

impl CursorValue {
    /// The value as the sink stores it: a small JSON object naming the
    /// kind, so a value is never compared with one of another column type.
    #[must_use]
    pub fn to_cursor(self) -> Cursor {
        Cursor(serde_json::to_string(&self).unwrap_or_default())
    }

    /// The value a sink stored with [`CursorValue::to_cursor`].
    ///
    /// # Errors
    ///
    /// [`Error::InvalidRequest`] when the text is not a cursor of this
    /// source, as when a stream's source changed under its sink.
    pub fn from_cursor(cursor: &Cursor) -> Result<Self> {
        serde_json::from_str(&cursor.0).map_err(|e| {
            Error::InvalidRequest(format!(
                "the sink's cursor {:?} is not a BigQuery cursor: {e}",
                cursor.0
            ))
        })
    }

    /// The value as a BigQuery literal of its type.
    fn literal(self) -> String {
        match self {
            Self::Timestamp(us) => {
                let t = arrow_array::temporal_conversions::timestamp_us_to_datetime(us);
                t.map_or_else(
                    || format!("TIMESTAMP_MICROS({us})"),
                    |t| format!("TIMESTAMP '{}+00'", t.format("%Y-%m-%d %H:%M:%S%.6f")),
                )
            }
            Self::Date(days) => {
                let d = arrow_array::temporal_conversions::date32_to_datetime(days);
                d.map_or_else(
                    || format!("DATE_FROM_UNIX_DATE({days})"),
                    |d| format!("DATE '{}'", d.format("%Y-%m-%d")),
                )
            }
        }
    }
}

/// The kind of a cursor column.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CursorKind {
    /// `TIMESTAMP`.
    Timestamp,
    /// `DATE`.
    Date,
}

impl CursorKind {
    /// The bound a run at `snapshot_micros` with `lag` may read up to: the
    /// snapshot minus the lag for a timestamp, and for a date the last day
    /// that ended by then, so a day still being written is read whole by a
    /// later run.
    fn bound(self, snapshot_micros: i64, lag: Duration) -> CursorValue {
        let lag = i64::try_from(lag.as_micros()).unwrap_or(i64::MAX);
        let upto = snapshot_micros.saturating_sub(lag);
        match self {
            Self::Timestamp => CursorValue::Timestamp(upto),
            Self::Date => {
                let day = upto.div_euclid(MICROS_PER_DAY);
                CursorValue::Date(i32::try_from(day - 1).unwrap_or(i32::MIN))
            }
        }
    }

    /// The kind a stored value has.
    fn of(v: CursorValue) -> Self {
        match v {
            CursorValue::Timestamp(_) => Self::Timestamp,
            CursorValue::Date(_) => Self::Date,
        }
    }
}

/// How a stream reads.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "mode")]
pub enum Mode {
    /// Every row, every run.
    FullRefresh,
    /// Rows past the previous bound (ADR 0128 item 3).
    Incremental {
        /// Cursor column, a `TIMESTAMP` or a `DATE`.
        cursor: String,
        /// How long after a row's cursor value it may still be written.
        safety_lag: Duration,
        /// The bound the previous run committed, if any.
        previous_bound: Option<CursorValue>,
    },
}

/// A stream's request to plan a read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlanRequest {
    /// The table.
    pub table: TableRef,
    /// The columns to read, all when `None`.
    pub columns: Option<Vec<String>>,
    /// How the stream reads.
    pub mode: Mode,
    /// What a schema change does.
    pub on_schema_change: OnSchemaChange,
    /// The column names of the table the sink has published, in the
    /// sink's spelling (`name_fold`), when it has published one.
    pub previous_columns: Option<Vec<String>>,
    /// How the sink spells the names it stores.
    pub name_fold: NameFold,
    /// What a column of a type no sink writes does.
    pub unknown_types: UnknownTypes,
    /// Columns read as text whatever their type, for types the stream's
    /// sink cannot hold (ADR 0128 item 6, amendment of 2026-12-30).
    pub text_columns: BTreeSet<String>,
}

/// The rows an incremental plan reads.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Window {
    /// The cursor column.
    pub column: String,
    /// Rows above this, when a previous run committed one.
    pub lower_exclusive: Option<CursorValue>,
    /// Rows at or below this.
    pub upper_inclusive: CursorValue,
}

impl Window {
    /// The window as a row restriction.
    ///
    /// # Errors
    ///
    /// [`Error::InvalidRequest`] for a column name a restriction cannot
    /// carry.
    pub fn restriction(&self) -> Result<String> {
        let c = quote_column(&self.column)?;
        let upper = format!("{c} <= {}", self.upper_inclusive.literal());
        Ok(match self.lower_exclusive {
            Some(lo) => format!("{c} > {} AND {upper}", lo.literal()),
            None => upper,
        })
    }
}

/// The window an incremental request reads at `snapshot_micros`, or
/// `None` when nothing is past the previous bound yet.
///
/// # Errors
///
/// [`Error::InvalidRequest`] when the stored bound is of another kind than
/// the column.
pub(crate) fn window(
    column: &str,
    kind: CursorKind,
    lag: Duration,
    previous: Option<CursorValue>,
    snapshot_micros: i64,
) -> Result<Option<Window>> {
    if let Some(p) = previous
        && CursorKind::of(p) != kind
    {
        return Err(Error::InvalidRequest(format!(
            "the stored cursor {p:?} is not a {kind:?} like column {column}"
        )));
    }
    let upper = kind.bound(snapshot_micros, lag);
    if previous.is_some_and(|p| upper <= p) {
        return Ok(None);
    }
    Ok(Some(Window {
        column: column.to_owned(),
        lower_exclusive: previous,
        upper_inclusive: upper,
    }))
}

/// One unit of reading: a stream of the plan's read session.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Split {
    /// The stream's resource name.
    pub stream: String,
}

/// What a plan fixes for every read of one stream (ADR 0128 item 1): one
/// read session at one snapshot time, whose streams are the splits. Every
/// data task and every retry reads the same rows, so the view is a bounded
/// window and the splits may spread over data tasks.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Plan {
    /// The table.
    pub table: TableRef,
    /// The read session's resource name; empty when there is nothing to
    /// read.
    pub session: String,
    /// When the session expires, in microseconds since 1970-01-01 UTC.
    pub expires_micros: i64,
    /// The snapshot every stream reads, in microseconds since 1970-01-01
    /// UTC.
    pub snapshot_micros: i64,
    /// The session's Arrow schema, as the service serialized it.
    pub arrow_schema: Vec<u8>,
    /// The columns read.
    pub columns: Vec<PlannedColumn>,
    /// The window of an incremental read.
    pub window: Option<Window>,
    /// The streams.
    pub splits: Vec<Split>,
    /// Concurrent streams per data task.
    pub connections: usize,
    /// The service's estimate: `bytes` is what the read bills.
    pub estimate: Estimate,
}

impl Plan {
    /// The schema of every batch a read of the plan yields: the session's
    /// Arrow schema with the planned columns' types and their BigQuery
    /// type in the `dexaflow.source_type` metadata.
    ///
    /// # Errors
    ///
    /// [`Error::Decode`] when the plan's schema bytes are not an Arrow
    /// schema.
    pub fn output_schema(&self) -> Result<arrow_schema::SchemaRef> {
        if self.arrow_schema.is_empty() {
            return Ok(std::sync::Arc::new(arrow_schema::Schema::empty()));
        }
        let mut decoder = arrow_ipc::reader::StreamDecoder::new();
        let mut buf = arrow_buffer::Buffer::from(self.arrow_schema.clone());
        decoder
            .decode(&mut buf)
            .map_err(|e| Error::Decode(e.to_string()))?;
        let session = decoder
            .schema()
            .ok_or_else(|| Error::Decode("the plan's schema bytes hold no schema".to_owned()))?;
        Ok(crate::types::output_schema(&session, &self.columns))
    }

    /// A warning when the rows read over every stream differ from the
    /// service's estimate by more than a tenth and a thousand rows. The
    /// estimate is approximate, so a gap is worth a log line, not a
    /// failure.
    #[must_use]
    pub fn row_estimate_gap(&self, read: u64) -> Option<String> {
        let est = self.estimate.rows;
        let gap = est.abs_diff(read);
        (gap > 1000 && gap.saturating_mul(10) > est).then(|| {
            format!(
                "session {} read {read} rows, the service estimated {est}",
                self.session
            )
        })
    }
}

impl SourcePlan for Plan {
    type Split = Split;

    fn view(&self) -> ViewKind {
        ViewKind::BoundedWindow
    }

    fn splits(&self) -> &[Split] {
        &self.splits
    }

    fn max_data_tasks(&self) -> usize {
        self.splits.len().max(1)
    }

    fn connections(&self) -> usize {
        self.connections
    }

    fn estimate(&self) -> Estimate {
        self.estimate
    }

    fn planning_cost(&self) -> SourceCost {
        // BigQuery reports no server CPU for a session; the bill is the
        // bytes of the estimate.
        SourceCost {
            statements: 1,
            unmeasured_connections: 1,
            ..SourceCost::default()
        }
    }

    fn bound(&self) -> Option<Cursor> {
        // An empty session moves no bound: the next run reads the same
        // window again, wider.
        if self.splits.is_empty() {
            return None;
        }
        self.window.as_ref().map(|w| w.upper_inclusive.to_cursor())
    }
}

/// How plans size themselves.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    /// Most streams a session is asked for.
    pub max_streams: u32,
    /// Most streams one data task reads at once.
    pub max_connections: usize,
    /// The read rate estimates assume, in bytes per second.
    pub read_bytes_per_second: u64,
    /// A plan whose session expires sooner than this is not opened.
    pub min_session_left: Duration,
}

/// The largest `ReadRows` response the client accepts by default. The
/// service sends at most 128 MiB of rows per response; with the response's
/// own fields a little more.
pub const MAX_MESSAGE_BYTES: usize = 129 * 1024 * 1024;

/// The largest decoded response a read accepts by default, when the task
/// has no memory limit: four times the largest response, room for the
/// compression ratio of ZSTD on Arrow buffers.
pub const MAX_DECODED_BYTES: u64 = 4 * MAX_MESSAGE_BYTES as u64;

/// The smallest response accepted, as sent or decoded, however little
/// memory the task has: a smaller limit would refuse every response.
const MIN_RESPONSE_BYTES: u64 = 1024 * 1024;

/// Decoded responses a read holds at its peak: the one being decoded, its
/// columns turned into the planned schema, the batch the reader yields and
/// the one waiting for the writer (ADR 0126).
pub const DECODED_COPIES: u64 = 4;

/// The memory one data task's reads may hold, and how it is shared. The
/// service decides how many rows a response carries, and no field of the
/// API asks for smaller ones, so the bound is held here: a response larger
/// than `max_message_bytes` on the wire, or than `max_decoded_bytes` once
/// decoded, fails its read with a message, and at most `reads` streams are
/// read at once. A read then holds at most `max_message_bytes +
/// DECODED_COPIES * max_decoded_bytes`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReadMemory {
    /// Most streams read at once.
    pub reads: usize,
    /// The largest response accepted, as sent.
    pub max_message_bytes: usize,
    /// The largest response accepted, decoded.
    pub max_decoded_bytes: u64,
}

impl ReadMemory {
    /// The shares of `read_memory` bytes over at most `max_reads` reads, or
    /// the defaults with no limit. A read takes a full share while it fits:
    /// below that, one read takes all of it, a quarter for the response as
    /// sent and the rest for its decoded copies.
    #[must_use]
    pub fn fit(read_memory: Option<u64>, max_reads: usize) -> Self {
        let max_reads = max_reads.max(1);
        let Some(memory) = read_memory else {
            return Self {
                reads: max_reads,
                max_message_bytes: MAX_MESSAGE_BYTES,
                max_decoded_bytes: MAX_DECODED_BYTES,
            };
        };
        let full = MAX_MESSAGE_BYTES as u64 + DECODED_COPIES * MAX_DECODED_BYTES;
        if memory >= full {
            return Self {
                reads: usize::try_from(memory / full)
                    .unwrap_or(usize::MAX)
                    .min(max_reads),
                max_message_bytes: MAX_MESSAGE_BYTES,
                max_decoded_bytes: MAX_DECODED_BYTES,
            };
        }
        let message = (memory / 4).max(MIN_RESPONSE_BYTES);
        let decoded = (memory.saturating_sub(message) / DECODED_COPIES).max(MIN_RESPONSE_BYTES);
        Self {
            reads: 1,
            max_message_bytes: usize::try_from(message).unwrap_or(MAX_MESSAGE_BYTES),
            max_decoded_bytes: decoded,
        }
    }

    /// The most the reads hold at once, in bytes.
    #[must_use]
    pub fn peak_bytes(&self) -> u64 {
        self.reads as u64
            * (self.max_message_bytes as u64 + DECODED_COPIES * self.max_decoded_bytes)
    }
}

impl Default for ReadMemory {
    fn default() -> Self {
        Self::fit(None, Limits::default().max_connections)
    }
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            max_streams: 16,
            max_connections: 4,
            read_bytes_per_second: 100 * 1024 * 1024,
            min_session_left: Duration::from_mins(10),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SNAP: i64 = 1_798_684_200_000_000; // 2026-12-31 02:30:00 UTC

    #[test]
    fn a_timestamp_window_ends_at_the_snapshot_minus_the_lag() {
        let w = window(
            "ts",
            CursorKind::Timestamp,
            Duration::from_mins(5),
            None,
            SNAP,
        )
        .unwrap()
        .unwrap();
        assert_eq!(
            w.upper_inclusive,
            CursorValue::Timestamp(SNAP - 300_000_000)
        );
        assert_eq!(
            w.restriction().unwrap(),
            "`ts` <= TIMESTAMP '2026-12-31 02:25:00.000000+00'"
        );
    }

    #[test]
    fn the_next_window_starts_above_the_stored_bound() {
        let prev = CursorValue::Timestamp(SNAP - 3_600_000_000);
        let w = window(
            "ts",
            CursorKind::Timestamp,
            Duration::ZERO,
            Some(prev),
            SNAP,
        )
        .unwrap()
        .unwrap();
        assert_eq!(
            w.restriction().unwrap(),
            "`ts` > TIMESTAMP '2026-12-31 01:30:00.000000+00' AND `ts` <= TIMESTAMP '2026-12-31 02:30:00.000000+00'"
        );
    }

    #[test]
    fn a_bound_never_moves_backward() {
        let prev = CursorValue::Timestamp(SNAP);
        assert_eq!(
            window(
                "ts",
                CursorKind::Timestamp,
                Duration::from_secs(1),
                Some(prev),
                SNAP
            )
            .unwrap(),
            None
        );
        assert_eq!(
            window(
                "ts",
                CursorKind::Timestamp,
                Duration::ZERO,
                Some(prev),
                SNAP
            )
            .unwrap(),
            None
        );
    }

    #[test]
    fn a_date_window_reads_only_days_that_ended() {
        let w = window("d", CursorKind::Date, Duration::ZERO, None, SNAP)
            .unwrap()
            .unwrap();
        assert_eq!(w.restriction().unwrap(), "`d` <= DATE '2026-12-30'");
        // Thirty minutes of lag reach back over midnight: still the 30th.
        let w = window("d", CursorKind::Date, Duration::from_mins(30), None, SNAP)
            .unwrap()
            .unwrap();
        assert_eq!(w.restriction().unwrap(), "`d` <= DATE '2026-12-30'");
        // Three hours reach the 30th itself, which had not ended then.
        let w = window("d", CursorKind::Date, Duration::from_hours(3), None, SNAP)
            .unwrap()
            .unwrap();
        assert_eq!(w.restriction().unwrap(), "`d` <= DATE '2026-12-29'");
        // The same day again plans nothing.
        let again = window(
            "d",
            CursorKind::Date,
            Duration::ZERO,
            Some(w.upper_inclusive),
            SNAP - 3 * 3_600_000_000,
        );
        assert_eq!(again.unwrap(), None);
    }

    #[test]
    fn a_stored_cursor_of_another_kind_is_refused() {
        let err = window(
            "d",
            CursorKind::Date,
            Duration::ZERO,
            Some(CursorValue::Timestamp(1)),
            SNAP,
        );
        assert!(matches!(err, Err(Error::InvalidRequest(_))));
    }

    #[test]
    fn cursors_round_trip_and_foreign_ones_are_refused() {
        for v in [CursorValue::Timestamp(-5), CursorValue::Date(20_000)] {
            assert_eq!(CursorValue::from_cursor(&v.to_cursor()).unwrap(), v);
        }
        let pg = Cursor(r#"{"type":"integer","value":7}"#.to_owned());
        assert!(CursorValue::from_cursor(&pg).is_err());
    }

    #[test]
    fn an_empty_plan_stores_no_bound() {
        let mut plan = Plan {
            table: TableRef::new("p", "d", "t").unwrap(),
            session: String::new(),
            expires_micros: 0,
            snapshot_micros: SNAP,
            arrow_schema: Vec::new(),
            columns: Vec::new(),
            window: window("ts", CursorKind::Timestamp, Duration::ZERO, None, SNAP).unwrap(),
            splits: Vec::new(),
            connections: 1,
            estimate: Estimate::default(),
        };
        assert_eq!(plan.bound(), None);
        assert_eq!(plan.max_data_tasks(), 1);
        plan.splits.push(Split {
            stream: "s0".into(),
        });
        assert_eq!(plan.bound(), Some(CursorValue::Timestamp(SNAP).to_cursor()));
        assert_eq!(plan.view(), ViewKind::BoundedWindow);
        let cost = plan.planning_cost();
        assert_eq!((cost.statements, cost.unmeasured_connections), (1, 1));
    }

    #[test]
    fn a_response_of_128_mib_of_rows_fits_the_message_limit() {
        assert_eq!(MAX_MESSAGE_BYTES, (128 + 1) * 1024 * 1024);
    }

    #[test]
    fn a_large_gap_from_the_estimate_is_worth_a_warning() {
        let mut plan = Plan {
            table: TableRef::new("p", "d", "t").unwrap(),
            session: "s".into(),
            expires_micros: 0,
            snapshot_micros: 0,
            arrow_schema: Vec::new(),
            columns: Vec::new(),
            window: None,
            splits: Vec::new(),
            connections: 1,
            estimate: Estimate {
                bytes: 0,
                rows: 100_000,
                seconds: 0,
            },
        };
        assert_eq!(plan.row_estimate_gap(100_000), None);
        assert_eq!(plan.row_estimate_gap(90_001), None);
        assert_eq!(plan.row_estimate_gap(110_000), None);
        assert!(plan.row_estimate_gap(89_000).is_some());
        assert!(plan.row_estimate_gap(111_001).is_some());
        // Small tables: a thousand rows of slack.
        plan.estimate.rows = 10;
        assert_eq!(plan.row_estimate_gap(1010), None);
        assert!(plan.row_estimate_gap(1011).is_some());
    }

    #[test]
    fn read_memory_without_a_limit_takes_the_defaults() {
        let m = ReadMemory::fit(None, 4);
        assert_eq!(
            (m.reads, m.max_message_bytes, m.max_decoded_bytes),
            (4, MAX_MESSAGE_BYTES, MAX_DECODED_BYTES)
        );
        assert_eq!(ReadMemory::default(), m);
        assert_eq!(ReadMemory::fit(None, 0).reads, 1);
        assert_eq!(MAX_DECODED_BYTES, 516 * 1024 * 1024);
        assert_eq!(m.peak_bytes(), 4 * (129 + 4 * 516) * 1024 * 1024);
    }

    #[test]
    fn read_memory_shares_a_limit_and_never_holds_more() {
        const MIB: u64 = 1024 * 1024;
        // A 512 MiB pod's read memory: one stream, a quarter on the wire.
        let m = ReadMemory::fit(Some(217 * MIB), 4);
        assert_eq!(m.reads, 1);
        assert_eq!(m.max_message_bytes as u64, 217 * MIB / 4);
        assert_eq!(
            m.max_decoded_bytes,
            (217 * MIB - 217 * MIB / 4) / DECODED_COPIES
        );
        // Enough for every stream at full size.
        let full = MAX_MESSAGE_BYTES as u64 + DECODED_COPIES * MAX_DECODED_BYTES;
        let m = ReadMemory::fit(Some(4 * full), 4);
        assert_eq!(
            m,
            ReadMemory {
                reads: 4,
                ..ReadMemory::fit(None, 4)
            }
        );
        assert_eq!(ReadMemory::fit(Some(4 * full - 1), 4).reads, 3);
        assert_eq!(ReadMemory::fit(Some(64 * full), 4).reads, 4);
        for memory in [6 * MIB, 64 * MIB, 217 * MIB, full, 3 * full + 7, 1 << 40] {
            let m = ReadMemory::fit(Some(memory), 4);
            assert!((1..=4).contains(&m.reads), "{memory}: {m:?}");
            assert!(m.peak_bytes() <= memory, "{memory}: {m:?}");
        }
        // Under the floor a read still accepts a small response.
        let m = ReadMemory::fit(Some(MIB), 4);
        assert_eq!(
            (m.max_message_bytes as u64, m.max_decoded_bytes),
            (MIB, MIB)
        );
    }
}
