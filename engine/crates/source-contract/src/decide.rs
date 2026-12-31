//! The decisions every source makes the same way, as pure functions (ADR
//! 0128 items 1 to 4). O(1) each.

use std::time::Duration;

use dexaflow_engine_core::ViewKind;

use crate::values::CursorValue;

/// Connections that read splits: a session snapshot keeps one connection to
/// hold it, unless the limit is one, in which case that connection reads
/// too. Other views read on every connection.
#[must_use]
pub fn reader_connections(view: ViewKind, max_connections: usize) -> usize {
    match view {
        ViewKind::SessionSnapshot if max_connections >= 2 => max_connections - 1,
        _ => max_connections.max(1),
    }
}

/// Connections one data task opens for `splits` splits: the readers it can
/// use at once, plus the holder of a session snapshot when the holder does
/// not read itself.
#[must_use]
pub fn task_connections(view: ViewKind, max_connections: usize, splits: usize) -> usize {
    let readers = reader_connections(view, max_connections).min(splits.max(1));
    match view {
        ViewKind::SessionSnapshot if max_connections >= 2 => readers + 1,
        _ => readers,
    }
}

/// Seconds to read `bytes` at `rate` bytes per second per reader, rounded up.
#[must_use]
pub fn estimate_seconds(bytes: u64, rate: u64, readers: usize) -> u64 {
    let per_second = rate
        .max(1)
        .saturating_mul(u64::try_from(readers.max(1)).unwrap_or(u64::MAX));
    bytes.div_ceil(per_second)
}

/// The view of a stream on a source whose snapshot pins it (ADR 0128 items
/// 1 and 2). A full refresh needs the snapshot and fails, with the estimate
/// and the limit, when it cannot finish inside the age limit; an
/// incremental stream falls back to the bounded window.
///
/// # Errors
///
/// `(estimate, limit)` in seconds when a full refresh does not fit.
pub fn choose_view(
    incremental: bool,
    estimate_seconds: u64,
    max_age: Duration,
) -> Result<ViewKind, (u64, u64)> {
    let max = max_age.as_secs();
    if estimate_seconds <= max {
        Ok(ViewKind::SessionSnapshot)
    } else if incremental {
        Ok(ViewKind::BoundedWindow)
    } else {
        Err((estimate_seconds, max))
    }
}

/// How many splits: one per target size, at least one, never more than the
/// readers.
#[must_use]
pub fn split_count(bytes: u64, target: u64, readers: usize) -> usize {
    let wanted = usize::try_from(bytes.div_ceil(target.max(1))).unwrap_or(usize::MAX);
    wanted.clamp(1, readers.max(1))
}

/// The lower bound of a window: the previous bound minus the safety lag for
/// time cursors, so a write that became visible late is read on the next
/// run (ADR 0128 item 3). Integer cursors have no clock and reread nothing.
#[must_use]
pub fn lower_bound(previous: Option<CursorValue>, lag: Duration) -> Option<CursorValue> {
    let lag = i64::try_from(lag.as_micros()).unwrap_or(i64::MAX);
    previous.map(|p| match p {
        CursorValue::Integer(_) => p,
        CursorValue::Timestamp(v) => CursorValue::Timestamp(v.saturating_sub(lag)),
        CursorValue::TimestampTz(v) => CursorValue::TimestampTz(v.saturating_sub(lag)),
        CursorValue::TimestampTicks(v) => {
            CursorValue::TimestampTicks(v.saturating_sub(lag.saturating_mul(10)))
        }
        CursorValue::TimestampTzTicks(v) => {
            CursorValue::TimestampTzTicks(v.saturating_sub(lag.saturating_mul(10)))
        }
    })
}

/// Checks that the bound the previous run committed is of the kind this
/// plan reads, before the two are compared.
///
/// # Errors
///
/// Why they differ, as when the cursor column was retyped or the stream's
/// source changed under its sink.
pub fn check_previous(previous: Option<CursorValue>, current: CursorValue) -> Result<(), String> {
    match previous {
        Some(p) if !p.same_kind(current) => Err(format!(
            "the sink's cursor {p:?} is not of the kind this cursor column reads ({current:?}): \
             the cursor column or the stream's source changed"
        )),
        _ => Ok(()),
    }
}

/// The upper bound: the smaller of the highest cursor seen and the source
/// clock minus the lag (ADR 0128 item 3); `None` when the source has
/// nothing.
#[must_use]
pub fn upper_bound(
    max_seen: Option<CursorValue>,
    clock_minus_lag: Option<CursorValue>,
) -> Option<CursorValue> {
    match (max_seen, clock_minus_lag) {
        (Some(m), Some(c)) => Some(m.min(c)),
        (m, _) => m,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_snapshot_keeps_one_connection_to_hold_it() {
        assert_eq!(reader_connections(ViewKind::SessionSnapshot, 1), 1);
        assert_eq!(reader_connections(ViewKind::SessionSnapshot, 2), 1);
        assert_eq!(reader_connections(ViewKind::SessionSnapshot, 4), 3);
        assert_eq!(reader_connections(ViewKind::BoundedWindow, 4), 4);
        assert_eq!(reader_connections(ViewKind::Immutable, 0), 1);
    }

    #[test]
    fn a_task_takes_a_slot_per_connection_it_opens() {
        assert_eq!(task_connections(ViewKind::SessionSnapshot, 1, 5), 1);
        assert_eq!(task_connections(ViewKind::SessionSnapshot, 4, 2), 3);
        assert_eq!(task_connections(ViewKind::SessionSnapshot, 4, 9), 4);
        assert_eq!(task_connections(ViewKind::BoundedWindow, 4, 2), 2);
        assert_eq!(task_connections(ViewKind::Immutable, 4, 0), 1);
    }

    #[test]
    fn estimates_round_up_and_scale_with_readers() {
        assert_eq!(estimate_seconds(0, 10, 1), 0);
        assert_eq!(estimate_seconds(11, 10, 1), 2);
        assert_eq!(estimate_seconds(40, 10, 4), 1);
        assert_eq!(estimate_seconds(41, 10, 4), 2);
        assert_eq!(estimate_seconds(5, 0, 0), 5);
    }

    #[test]
    fn the_view_follows_the_snapshot_budget() {
        let max = Duration::from_secs(60);
        assert_eq!(choose_view(false, 60, max), Ok(ViewKind::SessionSnapshot));
        assert_eq!(choose_view(true, 61, max), Ok(ViewKind::BoundedWindow));
        assert_eq!(choose_view(false, 61, max), Err((61, 60)));
    }

    #[test]
    fn split_count_is_one_per_target_up_to_the_readers() {
        assert_eq!(split_count(0, 10, 4), 1);
        assert_eq!(split_count(10, 10, 4), 1);
        assert_eq!(split_count(11, 10, 4), 2);
        assert_eq!(split_count(1000, 10, 4), 4);
        assert_eq!(split_count(1000, 0, 0), 1);
    }

    #[test]
    fn a_previous_bound_of_another_kind_is_refused() {
        let now = CursorValue::TimestampTicks(5);
        assert!(check_previous(None, now).is_ok());
        assert!(check_previous(Some(CursorValue::TimestampTicks(1)), now).is_ok());
        let e = check_previous(Some(CursorValue::Timestamp(1)), now).unwrap_err();
        assert!(e.contains("changed"), "{e}");
    }

    #[test]
    fn windows_reread_the_lag_for_time_cursors_only() {
        let lag = Duration::from_micros(10);
        assert_eq!(lower_bound(None, lag), None);
        assert_eq!(
            lower_bound(Some(CursorValue::Integer(100)), lag),
            Some(CursorValue::Integer(100))
        );
        assert_eq!(
            lower_bound(Some(CursorValue::Timestamp(100)), lag),
            Some(CursorValue::Timestamp(90))
        );
        assert_eq!(
            lower_bound(Some(CursorValue::TimestampTz(100)), lag),
            Some(CursorValue::TimestampTz(90))
        );
        assert_eq!(
            lower_bound(Some(CursorValue::TimestampTicks(1000)), lag),
            Some(CursorValue::TimestampTicks(900))
        );
        assert_eq!(
            lower_bound(Some(CursorValue::TimestampTzTicks(1000)), lag),
            Some(CursorValue::TimestampTzTicks(900))
        );
        assert_eq!(
            lower_bound(Some(CursorValue::TimestampTz(i64::MIN)), lag),
            Some(CursorValue::TimestampTz(i64::MIN))
        );
        let a = Some(CursorValue::Integer(5));
        let b = Some(CursorValue::Integer(3));
        assert_eq!(upper_bound(a, b), b);
        assert_eq!(upper_bound(b, a), b);
        assert_eq!(upper_bound(a, None), a);
        assert_eq!(upper_bound(None, b), None);
    }
}
