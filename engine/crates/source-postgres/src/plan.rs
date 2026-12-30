//! The decisions of a plan, as pure functions of the source statistics
//! (ADR 0128 items 1 to 4 and 7). The I/O that gathers the statistics is in
//! `source.rs`; everything here is tested without a server.
//!
//! # Algorithms and cost
//!
//! - Split count: `ceil(bytes / target_split_bytes)`, clamped to the reader
//!   connections the view allows. O(1).
//! - Physical ranges: the heap's block count cut into equal block ranges,
//!   the last one open so rows appended after planning are still read.
//!   O(splits). Read by TID range scans, which need no index and read each
//!   block once.
//! - Key ranges, for relations without physical ranges: ranges of an
//!   indexed integer key between the smallest and largest key of the read
//!   (the window's, in a bounded window), cut where the planner statistics
//!   put an equal share of the rows (equal depth, so a gap in the keys or a
//!   crowded stretch does not unbalance them), and accepted only when each
//!   range holds at most twice its fair share. The share of a range is its
//!   most common values' frequencies plus the histogram buckets it covers,
//!   weighted by the rest. When the statistics see no row of the read (keys
//!   past the histogram, as new rows are until the next ANALYZE), the ranges
//!   have equal width. O(splits x log(keys) x (histogram + common values)),
//!   the last two bounded by the statistics target (100 by default).
//! - Anything the statistics cannot vouch for (nulls in the key, no index,
//!   no statistics, a sparse or skewed key) is one read, never a guess.

use std::time::Duration;

use crate::contract::{CursorValue, OnSchemaChange, PlannedColumn, PlannedSchema, Split, ViewKind};
use crate::error::SchemaChange;

/// Postgres 14 added TID range scans.
pub(crate) const TID_RANGE_SCAN_VERSION: u32 = 140_000;

/// A key range may hold at most this many times its fair share of rows.
const MAX_SKEW: f64 = 2.0;

/// A key domain wider than this many times the row count is sparse.
const MAX_SPARSITY: i128 = 4;

/// What the plan knows about the relation.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct RelationStats {
    /// `pg_class.relkind`.
    pub(crate) relkind: char,
    /// Heap blocks of the main fork.
    pub(crate) heap_blocks: u32,
    /// Rows by the planner statistics.
    pub(crate) rows: u64,
    /// `server_version_num`.
    pub(crate) server_version: u32,
}

impl RelationStats {
    /// Heap relations on a server with TID range scans have physical ranges.
    pub(crate) fn has_physical_ranges(&self) -> bool {
        matches!(self.relkind, 'r' | 'm') && self.server_version >= TID_RANGE_SCAN_VERSION
    }
}

/// What the plan knows about a split key.
#[derive(Debug, Clone, PartialEq, Default)]
pub(crate) struct KeyStats {
    /// A valid, non partial btree index leads with the key.
    pub(crate) indexed: bool,
    /// `pg_stats.null_frac`, `None` without statistics.
    pub(crate) null_frac: Option<f64>,
    /// Smallest and largest key of the read: of the window, in a bounded
    /// window.
    pub(crate) min_max: Option<(i64, i64)>,
    /// Rows of the read by the server's estimate, when it differs from the
    /// relation's (a window); `None` is the relation's.
    pub(crate) rows: Option<u64>,
    /// `pg_stats.histogram_bounds`.
    pub(crate) histogram: Vec<i64>,
    /// `pg_stats.most_common_vals` with their frequencies.
    pub(crate) common: Vec<(i64, f64)>,
}

/// Connections that read splits: a session snapshot keeps one connection to
/// hold the exported snapshot, unless the limit is one, in which case that
/// connection reads too.
pub(crate) fn reader_connections(view: ViewKind, max_connections: usize) -> usize {
    match view {
        ViewKind::SessionSnapshot if max_connections >= 2 => max_connections - 1,
        _ => max_connections.max(1),
    }
}

/// Connections one data task opens for `splits` splits: the readers it can
/// use at once, plus the holder of a session snapshot when the holder does
/// not read itself.
pub(crate) fn task_connections(view: ViewKind, max_connections: usize, splits: usize) -> usize {
    let readers = reader_connections(view, max_connections).min(splits.max(1));
    match view {
        ViewKind::SessionSnapshot if max_connections >= 2 => readers + 1,
        _ => readers,
    }
}

/// Seconds to read `bytes` at `rate` bytes per second per connection.
pub(crate) fn estimate_seconds(bytes: u64, rate: u64, readers: usize) -> u64 {
    let per_second = rate
        .max(1)
        .saturating_mul(u64::try_from(readers.max(1)).unwrap_or(u64::MAX));
    bytes.div_ceil(per_second)
}

/// The view of a stream (ADR 0128 items 1 and 2). A full refresh needs the
/// snapshot and fails when it cannot finish inside the age limit; an
/// incremental stream falls back to the bounded window.
pub(crate) fn choose_view(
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

/// How many splits: one per target size, never more than the readers.
pub(crate) fn split_count(bytes: u64, target: u64, readers: usize) -> usize {
    let wanted = usize::try_from(bytes.div_ceil(target.max(1))).unwrap_or(usize::MAX);
    wanted.clamp(1, readers.max(1))
}

/// Whether the splits may be block ranges. Only under one shared snapshot:
/// in a bounded window each split reads its own snapshot, and a row that an
/// update moves to another block between two of them would be read twice or
/// not at all. A key range holds a row whatever block it moves to, as long
/// as the update leaves the key alone.
pub(crate) fn block_ranges_allowed(stats: &RelationStats, view: ViewKind) -> bool {
    view == ViewKind::SessionSnapshot && stats.has_physical_ranges()
}

/// Whether a plan of `count` splits needs the statistics of a split key:
/// only when there is more than one split and block ranges are out.
pub(crate) fn needs_key_stats(stats: &RelationStats, view: ViewKind, count: usize) -> bool {
    count > 1 && !block_ranges_allowed(stats, view)
}

/// Splits and the reason, for the task log.
pub(crate) fn plan_splits(
    stats: &RelationStats,
    view: ViewKind,
    count: usize,
    key: Option<(&str, &KeyStats)>,
) -> (Vec<Split>, String) {
    if count <= 1 {
        return (vec![Split::Whole], "one split covers the relation".into());
    }
    if block_ranges_allowed(stats, view) {
        let blocks = block_splits(stats.heap_blocks, count);
        let reason = format!("{} block ranges of the heap", blocks.len());
        return (blocks, reason);
    }
    let Some((column, key_stats)) = key else {
        return (
            vec![Split::Whole],
            "one read: no block ranges under this view and no split key".into(),
        );
    };
    match key_splits(
        column,
        key_stats,
        count,
        key_stats.rows.unwrap_or(stats.rows),
    ) {
        Ok(splits) => {
            let reason = format!("{} ranges of key {column:?}", splits.len());
            (splits, reason)
        }
        Err(why) => (vec![Split::Whole], format!("one read: {why}")),
    }
}

/// Equal block ranges; the first starts at 0 and the last is open.
pub(crate) fn block_splits(blocks: u32, count: usize) -> Vec<Split> {
    let count = u32::try_from(count)
        .unwrap_or(u32::MAX)
        .clamp(1, blocks.max(1));
    if count == 1 {
        return vec![Split::Whole];
    }
    let step = blocks.div_ceil(count);
    (0..count)
        .map(|i| Split::Blocks {
            start: i * step,
            end: (i + 1 < count).then(|| (i + 1) * step),
        })
        .collect()
}

/// Ranges of an integer key, when the statistics vouch for them.
fn key_splits(column: &str, key: &KeyStats, count: usize, rows: u64) -> Result<Vec<Split>, String> {
    if !key.indexed {
        return Err(format!(
            "no valid btree index starts with {column:?}, each range would scan the relation"
        ));
    }
    let Some(null_frac) = key.null_frac else {
        return Err(format!("no planner statistics for {column:?}; run ANALYZE"));
    };
    if null_frac > 0.0 {
        return Err(format!("{column:?} has nulls"));
    }
    let Some((min, max)) = key.min_max else {
        return Err("the relation is empty".into());
    };
    if key.histogram.len() < 2 && key.common.is_empty() {
        return Err(format!("no histogram for {column:?}"));
    }
    let (min, end) = (i128::from(min), i128::from(max) + 1);
    let span = end - min;
    let count = i128::try_from(count).unwrap_or(i128::MAX).min(span).max(1);
    // The share of the read the statistics see; zero when every key of the
    // read is past them.
    let total = range_share(key, min, end);
    let bounds: Vec<i128> = if total > 0.0 {
        let mut b = vec![min];
        b.extend((1..count).map(|i| {
            let target = total * to_f64(i) / to_f64(count);
            first_key_reaching(key, min, end, target)
        }));
        b.push(end);
        b.dedup();
        b
    } else {
        // Nothing to weigh the keys by: equal widths, as long as the keys
        // are dense enough that each width holds rows.
        if span > MAX_SPARSITY * i128::from(rows.max(1)) {
            return Err(format!(
                "{column:?} is sparse ({span} keys for {rows} rows)"
            ));
        }
        (0..=count).map(|i| min + span * i / count).collect()
    };
    if bounds.len() < 3 {
        return Err(format!(
            "the statistics put every row of {column:?} in one range"
        ));
    }
    let fair = 1.0 / to_f64(count);
    // Shares of the read, not of the relation. A read the statistics do not
    // see has a zero share in every range, and so does each range.
    let seen = total.max(f64::EPSILON);
    for w in bounds.windows(2) {
        let share = range_share(key, w[0], w[1]) / seen;
        if share > MAX_SKEW * fair {
            return Err(format!(
                "{column:?} is skewed: a range of [{}, {}) holds {:.0}% of the rows",
                w[0],
                w[1],
                share * 100.0
            ));
        }
    }
    let last = bounds.len() - 2;
    Ok(bounds
        .windows(2)
        .enumerate()
        .map(|(i, w)| Split::KeyRange {
            column: column.to_string(),
            low: (i > 0).then(|| to_i64(w[0])),
            high: (i < last).then(|| to_i64(w[1])),
        })
        .collect())
}

/// The smallest key `k` in `[min, end]` whose range `[min, k)` holds at
/// least `target` of the rows. The share only grows with `k`, so a binary
/// search finds it, in at most 128 halvings of an `i128` range.
fn first_key_reaching(key: &KeyStats, min: i128, end: i128, target: f64) -> i128 {
    // A bound a hair under the target, so a share that float rounding puts
    // just below it still counts.
    let target = target - 1e-9;
    let (mut lo, mut hi) = (min, end);
    for _ in 0..i128::BITS {
        if lo >= hi {
            break;
        }
        let mid = lo + (hi - lo) / 2;
        if range_share(key, min, mid) >= target {
            hi = mid;
        } else {
            lo = mid + 1;
        }
    }
    lo
}

/// Estimated fraction of rows with a key in `[low, high)`.
fn range_share(key: &KeyStats, low: i128, high: i128) -> f64 {
    let inside = |v: i64| (low..high).contains(&i128::from(v));
    let common_total: f64 = key.common.iter().map(|(_, f)| f).sum();
    let common_inside: f64 = key
        .common
        .iter()
        .filter(|(v, _)| inside(*v))
        .map(|(_, f)| f)
        .sum();
    let buckets = key.histogram.len().saturating_sub(1);
    if buckets == 0 {
        return common_inside;
    }
    // Each bucket holds the same fraction of the other rows; count the part
    // of each bucket that overlaps the range, assuming the keys are spread
    // evenly inside a bucket. Buckets are [b_i, b_i+1), the last one closed.
    let mut covered = 0.0;
    for (i, b) in key.histogram.windows(2).enumerate() {
        let last = i + 1 == buckets;
        let (lo, hi) = (i128::from(b[0]), i128::from(b[1]) + i128::from(last));
        let overlap = (hi.min(high) - lo.max(low)).max(0);
        covered += to_f64(overlap) / to_f64((hi - lo).max(1));
    }
    common_inside + (1.0 - common_total) * covered / to_f64(i128::try_from(buckets).unwrap_or(1))
}

#[allow(clippy::cast_precision_loss)]
fn to_f64(v: i128) -> f64 {
    // Exact for the magnitudes of block and key counts in a plan; an
    // estimate needs no more.
    v as f64
}

fn to_i64(v: i128) -> i64 {
    let clamped = v.clamp(i128::from(i64::MIN), i128::from(i64::MAX));
    i64::try_from(clamped).unwrap_or_default()
}

/// The lower bound of a window, exclusive: the previous bound, for every
/// cursor kind (ADR 0128 item 3, amended 2026-12-30). The safety lag is
/// applied once, at the upper bound: a time cursor at or below the previous
/// bound was written by a transaction that began at least one lag before
/// that plan, so it was visible to it, and a reread would only repeat rows.
pub(crate) fn lower_bound(previous: Option<CursorValue>) -> Option<CursorValue> {
    previous
}

/// The upper bound: the smaller of the highest cursor seen and the source
/// clock minus the lag (ADR 0128 item 3); `None` when the source has no row.
pub(crate) fn upper_bound(
    max_seen: Option<CursorValue>,
    clock_minus_lag: Option<CursorValue>,
) -> Option<CursorValue> {
    match (max_seen, clock_minus_lag) {
        (Some(m), Some(c)) => Some(m.min(c)),
        (m, _) => m,
    }
}

/// The columns a new plan reads, given the previous plan's schema and the
/// policy (ADR 0128 item 7). Drops and type changes always fail.
pub(crate) fn reconcile_schema(
    previous: &PlannedSchema,
    current: &[PlannedColumn],
    policy: OnSchemaChange,
) -> Result<Vec<PlannedColumn>, SchemaChange> {
    for old in &previous.columns {
        let Some(new) = current.iter().find(|c| c.name == old.name) else {
            return Err(SchemaChange::Dropped(old.name.clone()));
        };
        if (new.source_oid, new.source_typmod) != (old.source_oid, old.source_typmod)
            || (new.type_oid, new.typmod) != (old.type_oid, old.typmod)
        {
            return Err(SchemaChange::Retyped {
                column: old.name.clone(),
                from: old.source_type.clone(),
                to: new.source_type.clone(),
            });
        }
    }
    let is_old = |c: &PlannedColumn| previous.columns.iter().any(|o| o.name == c.name);
    match policy {
        OnSchemaChange::Fail => match current.iter().find(|c| !is_old(c)) {
            Some(added) => Err(SchemaChange::Added(added.name.clone())),
            None => Ok(current.to_vec()),
        },
        OnSchemaChange::AddColumns => Ok(current.to_vec()),
        OnSchemaChange::IgnoreNew => Ok(current.iter().filter(|c| is_old(c)).cloned().collect()),
    }
}

/// The columns a new plan reads, given the column names of the published
/// table and the policy (ADR 0128 item 7), when no previous plan's schema
/// is known. A dropped column always fails; the read keeps the source's
/// column order.
pub(crate) fn reconcile_names(
    previous: &[String],
    current: &[PlannedColumn],
    policy: OnSchemaChange,
) -> Result<Vec<PlannedColumn>, SchemaChange> {
    if let Some(gone) = previous
        .iter()
        .find(|old| !current.iter().any(|c| &c.name == *old))
    {
        return Err(SchemaChange::Dropped(gone.clone()));
    }
    let is_old = |c: &PlannedColumn| previous.contains(&c.name);
    match policy {
        OnSchemaChange::Fail => match current.iter().find(|c| !is_old(c)) {
            Some(added) => Err(SchemaChange::Added(added.name.clone())),
            None => Ok(current.to_vec()),
        },
        OnSchemaChange::AddColumns => Ok(current.to_vec()),
        OnSchemaChange::IgnoreNew => Ok(current.iter().filter(|c| is_old(c)).cloned().collect()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::Decoder;

    fn heap(blocks: u32, version: u32) -> RelationStats {
        RelationStats {
            relkind: 'r',
            heap_blocks: blocks,
            rows: u64::from(blocks) * 100,
            server_version: version,
        }
    }

    #[test]
    fn a_snapshot_keeps_one_connection_to_hold_it() {
        assert_eq!(reader_connections(ViewKind::SessionSnapshot, 4), 3);
        assert_eq!(reader_connections(ViewKind::SessionSnapshot, 2), 1);
        assert_eq!(reader_connections(ViewKind::SessionSnapshot, 1), 1);
        assert_eq!(reader_connections(ViewKind::BoundedWindow, 4), 4);
        assert_eq!(reader_connections(ViewKind::BoundedWindow, 0), 1);
    }

    #[test]
    fn a_task_takes_a_slot_per_connection_it_opens() {
        assert_eq!(task_connections(ViewKind::SessionSnapshot, 4, 3), 4);
        assert_eq!(task_connections(ViewKind::SessionSnapshot, 4, 1), 2);
        assert_eq!(task_connections(ViewKind::SessionSnapshot, 4, 9), 4);
        assert_eq!(task_connections(ViewKind::SessionSnapshot, 1, 1), 1);
        assert_eq!(task_connections(ViewKind::BoundedWindow, 4, 2), 2);
        assert_eq!(task_connections(ViewKind::BoundedWindow, 4, 0), 1);
    }

    #[test]
    fn estimates_round_up_and_scale_with_readers() {
        assert_eq!(estimate_seconds(0, 10, 1), 0);
        assert_eq!(estimate_seconds(1, 10, 1), 1);
        assert_eq!(estimate_seconds(100, 10, 1), 10);
        assert_eq!(estimate_seconds(101, 10, 1), 11);
        assert_eq!(estimate_seconds(100, 10, 2), 5);
        assert_eq!(estimate_seconds(100, 0, 0), 100);
    }

    #[test]
    fn the_view_follows_the_snapshot_budget() {
        let age = Duration::from_secs(60);
        assert_eq!(choose_view(false, 60, age), Ok(ViewKind::SessionSnapshot));
        assert_eq!(choose_view(true, 60, age), Ok(ViewKind::SessionSnapshot));
        assert_eq!(choose_view(true, 61, age), Ok(ViewKind::BoundedWindow));
        assert_eq!(choose_view(false, 61, age), Err((61, 60)));
    }

    #[test]
    fn split_count_is_one_per_target_up_to_the_readers() {
        assert_eq!(split_count(0, 100, 4), 1);
        assert_eq!(split_count(100, 100, 4), 1);
        assert_eq!(split_count(101, 100, 4), 2);
        assert_eq!(split_count(1000, 100, 4), 4);
        assert_eq!(split_count(1000, 0, 4), 4);
        assert_eq!(split_count(1000, 100, 0), 1);
    }

    #[test]
    fn block_ranges_cover_the_heap_and_end_open() {
        assert_eq!(
            block_splits(10, 3),
            vec![
                Split::Blocks {
                    start: 0,
                    end: Some(4)
                },
                Split::Blocks {
                    start: 4,
                    end: Some(8)
                },
                Split::Blocks {
                    start: 8,
                    end: None
                },
            ]
        );
        assert_eq!(block_splits(2, 5).len(), 2, "never more ranges than blocks");
        assert_eq!(block_splits(0, 5), vec![Split::Whole]);
        assert_eq!(block_splits(9, 1), vec![Split::Whole]);
    }

    #[test]
    fn physical_ranges_need_a_heap_and_postgres_14() {
        let (s, why) = plan_splits(&heap(100, 160_000), ViewKind::SessionSnapshot, 4, None);
        assert_eq!(s.len(), 4);
        assert_eq!(why, "4 block ranges of the heap");
        let mut m = heap(100, 140_000);
        m.relkind = 'm';
        assert_eq!(
            plan_splits(&m, ViewKind::SessionSnapshot, 4, None).0.len(),
            4
        );
        let (s, why) = plan_splits(&heap(100, 130_000), ViewKind::SessionSnapshot, 4, None);
        assert_eq!(s, vec![Split::Whole]);
        assert!(why.contains("no block ranges"), "{why}");
        let mut v = heap(100, 160_000);
        v.relkind = 'v';
        assert_eq!(
            plan_splits(&v, ViewKind::SessionSnapshot, 4, None).0,
            vec![Split::Whole]
        );
        let (s, why) = plan_splits(&heap(100, 160_000), ViewKind::SessionSnapshot, 1, None);
        assert_eq!(s, vec![Split::Whole]);
        assert_eq!(why, "one split covers the relation");
    }

    #[test]
    fn a_bounded_window_never_splits_by_blocks() {
        let mut rel = heap(100, 160_000);
        rel.rows = 1_000_000;
        let w = ViewKind::BoundedWindow;
        assert!(block_ranges_allowed(&rel, ViewKind::SessionSnapshot));
        assert!(!block_ranges_allowed(&rel, w));
        assert!(needs_key_stats(&rel, w, 2));
        assert!(!needs_key_stats(&rel, w, 1));
        let (s, why) = plan_splits(&rel, w, 4, None);
        assert_eq!(s, vec![Split::Whole]);
        assert!(why.contains("no block ranges"), "{why}");
        let key = uniform_key(0, 1_000_000);
        let (s, why) = plan_splits(&rel, w, 4, Some(("id", &key)));
        assert!(
            s.iter().all(|s| matches!(s, Split::KeyRange { .. })),
            "{s:?}"
        );
        assert_eq!(s.len(), 4, "{why}");
    }

    fn uniform_key(min: i64, max: i64) -> KeyStats {
        let step = (max - min) / 100;
        KeyStats {
            indexed: true,
            null_frac: Some(0.0),
            min_max: Some((min, max)),
            histogram: (0..=100).map(|i| min + i * step).collect(),
            common: vec![],
            rows: None,
        }
    }

    fn view_stats(rows: u64) -> RelationStats {
        RelationStats {
            relkind: 'v',
            heap_blocks: 0,
            rows,
            server_version: 160_000,
        }
    }

    #[test]
    fn a_uniform_indexed_key_gets_equal_ranges_open_at_both_ends() {
        let key = uniform_key(1, 1_000_001);
        let (s, why) = plan_splits(
            &view_stats(1_000_000),
            ViewKind::SessionSnapshot,
            4,
            Some(("id", &key)),
        );
        assert_eq!(why, "4 ranges of key \"id\"");
        assert_eq!(
            s,
            vec![
                Split::KeyRange {
                    column: "id".into(),
                    low: None,
                    high: Some(250_001)
                },
                Split::KeyRange {
                    column: "id".into(),
                    low: Some(250_001),
                    high: Some(500_001)
                },
                Split::KeyRange {
                    column: "id".into(),
                    low: Some(500_001),
                    high: Some(750_001)
                },
                Split::KeyRange {
                    column: "id".into(),
                    low: Some(750_001),
                    high: None
                },
            ]
        );
    }

    #[test]
    fn a_tiny_key_domain_caps_the_ranges() {
        let key = KeyStats {
            indexed: true,
            null_frac: Some(0.0),
            min_max: Some((1, 2)),
            histogram: vec![],
            common: vec![(1, 0.5), (2, 0.5)],
            rows: None,
        };
        let (s, _) = plan_splits(
            &view_stats(2),
            ViewKind::SessionSnapshot,
            4,
            Some(("k", &key)),
        );
        assert_eq!(s.len(), 2);
    }

    #[test]
    fn keys_the_statistics_cannot_vouch_for_are_one_read() {
        let rel = view_stats(1_000_000);
        let good = uniform_key(1, 1_000_001);
        let cases: Vec<(KeyStats, &str)> = vec![
            (
                KeyStats {
                    indexed: false,
                    ..good.clone()
                },
                "no valid btree index",
            ),
            (
                KeyStats {
                    null_frac: None,
                    ..good.clone()
                },
                "run ANALYZE",
            ),
            (
                KeyStats {
                    null_frac: Some(0.01),
                    ..good.clone()
                },
                "has nulls",
            ),
            (
                KeyStats {
                    min_max: None,
                    ..good.clone()
                },
                "empty",
            ),
            (
                KeyStats {
                    // The statistics see none of these keys, and they are
                    // spread over more than 4 x the rows.
                    min_max: Some((2_000_000, 6_000_001)),
                    ..good.clone()
                },
                "sparse",
            ),
            (
                KeyStats {
                    histogram: vec![1],
                    ..good.clone()
                },
                "no histogram",
            ),
            (
                KeyStats {
                    // Half the rows are one value at the start.
                    common: vec![(5, 0.5)],
                    ..good.clone()
                },
                "skewed",
            ),
        ];
        for (key, want) in cases {
            let (s, why) = plan_splits(&rel, ViewKind::SessionSnapshot, 4, Some(("id", &key)));
            assert_eq!(s, vec![Split::Whole], "{want}");
            assert!(why.starts_with("one read: "), "{why}");
            assert!(why.contains(want), "{want}: {why}");
        }
        // Exactly 4x the rows is not sparse yet.
        let edge = KeyStats {
            min_max: Some((2_000_001, 6_000_000)),
            ..good.clone()
        };
        assert_eq!(
            plan_splits(&rel, ViewKind::SessionSnapshot, 4, Some(("id", &edge)))
                .0
                .len(),
            4
        );
    }

    #[test]
    fn key_statistics_are_read_only_when_they_decide() {
        assert!(needs_key_stats(
            &view_stats(10),
            ViewKind::SessionSnapshot,
            2
        ));
        assert!(!needs_key_stats(
            &view_stats(10),
            ViewKind::SessionSnapshot,
            1
        ));
        assert!(!needs_key_stats(
            &heap(10, 160_000),
            ViewKind::SessionSnapshot,
            2
        ));
        assert!(needs_key_stats(
            &heap(10, 130_000),
            ViewKind::SessionSnapshot,
            2
        ));
    }

    #[test]
    fn one_histogram_bucket_or_exactly_twice_the_share_is_enough() {
        let rel = view_stats(100);
        let one_bucket = KeyStats {
            indexed: true,
            null_frac: Some(0.0),
            min_max: Some((1, 100)),
            histogram: vec![1, 100],
            common: vec![],
            rows: None,
        };
        assert_eq!(
            plan_splits(&rel, ViewKind::SessionSnapshot, 2, Some(("k", &one_bucket)))
                .0
                .len(),
            2
        );
        // Every row in the first of two ranges is twice the fair share of
        // one half: the limit itself is allowed.
        let all_in_one = KeyStats {
            histogram: vec![],
            common: vec![(5, 1.0)],
            ..one_bucket
        };
        assert_eq!(
            plan_splits(&rel, ViewKind::SessionSnapshot, 2, Some(("k", &all_in_one)))
                .0
                .len(),
            2
        );
    }

    #[test]
    fn skew_tolerates_up_to_twice_the_fair_share() {
        let mut key = uniform_key(1, 1_000_001);
        // One common value holding 30% sits in the first range: with the
        // even rest it holds 0.3 + 0.7 / 4, under 2 x 25%.
        key.common = vec![(10, 0.3)];
        assert_eq!(
            plan_splits(
                &view_stats(1_000_000),
                ViewKind::SessionSnapshot,
                4,
                Some(("id", &key))
            )
            .0
            .len(),
            4
        );
        // 40% gets a range of its own and the rest share the others.
        key.common = vec![(10, 0.4)];
        assert_eq!(
            plan_splits(
                &view_stats(1_000_000),
                ViewKind::SessionSnapshot,
                4,
                Some(("id", &key))
            )
            .0
            .len(),
            4
        );
        // One value holding 60% is more than any range may hold.
        key.common = vec![(10, 0.6)];
        assert_eq!(
            plan_splits(
                &view_stats(1_000_000),
                ViewKind::SessionSnapshot,
                4,
                Some(("id", &key))
            )
            .0,
            vec![Split::Whole]
        );
    }

    fn highs(s: &[Split]) -> Vec<Option<i64>> {
        s.iter()
            .map(|s| match s {
                Split::KeyRange { high, .. } => *high,
                other => panic!("{other:?}"),
            })
            .collect()
    }

    #[test]
    fn a_gap_in_the_keys_and_rows_past_the_statistics_still_split_evenly() {
        // 100M keys from 1, analyzed, then 3M more above 200M that the
        // statistics have not seen yet: equal widths would put half of the
        // rows in the first of four ranges.
        let mut key = uniform_key(1, 100_000_001);
        key.min_max = Some((1, 203_000_000));
        let (s, why) = plan_splits(
            &view_stats(100_000_000),
            ViewKind::BoundedWindow,
            4,
            Some(("id", &key)),
        );
        assert_eq!(why, "4 ranges of key \"id\"");
        assert_eq!(
            highs(&s),
            vec![Some(25_000_001), Some(50_000_001), Some(75_000_001), None]
        );
    }

    #[test]
    fn a_crowded_stretch_of_keys_is_cut_where_the_rows_are() {
        let mut key = uniform_key(1, 10_001);
        key.min_max = Some((1, 1_000_001));
        let (s, _) = plan_splits(
            &view_stats(10_000),
            ViewKind::SessionSnapshot,
            4,
            Some(("id", &key)),
        );
        assert_eq!(highs(&s), vec![Some(2_501), Some(5_001), Some(7_501), None]);
    }

    #[test]
    fn a_window_past_the_statistics_gets_equal_widths_of_its_own_keys() {
        let mut key = uniform_key(1, 100_000_001);
        key.min_max = Some((200_000_001, 201_000_000));
        key.rows = Some(1_000_000);
        let (s, _) = plan_splits(
            &view_stats(100_000_000),
            ViewKind::BoundedWindow,
            4,
            Some(("id", &key)),
        );
        assert_eq!(
            highs(&s),
            vec![
                Some(200_250_001),
                Some(200_500_001),
                Some(200_750_001),
                None
            ]
        );
        // The window's own rows decide whether its keys are sparse, not the
        // relation's.
        key.min_max = Some((200_000_001, 210_000_000));
        let (s, why) = plan_splits(
            &view_stats(100_000_000),
            ViewKind::BoundedWindow,
            4,
            Some(("id", &key)),
        );
        assert_eq!(s, vec![Split::Whole]);
        assert!(why.contains("sparse"), "{why}");
    }

    #[test]
    fn skew_is_weighed_against_the_rows_of_the_read() {
        // The read holds the first half of the keys and a value holding 40%
        // of the relation: 40 of its 70%, more than twice a fair quarter.
        let mut key = uniform_key(1, 1_000_001);
        key.min_max = Some((1, 500_000));
        key.common = vec![(10, 0.4)];
        let (s, why) = plan_splits(
            &view_stats(1_000_000),
            ViewKind::BoundedWindow,
            4,
            Some(("id", &key)),
        );
        assert_eq!(s, vec![Split::Whole]);
        assert!(why.contains("skewed"), "{why}");
        // Without it, the half splits in four even ranges.
        key.common = vec![];
        assert_eq!(
            highs(
                &plan_splits(
                    &view_stats(1_000_000),
                    ViewKind::BoundedWindow,
                    4,
                    Some(("id", &key)),
                )
                .0
            ),
            vec![Some(125_001), Some(250_001), Some(375_001), None]
        );
    }

    #[test]
    fn one_value_holding_every_row_is_one_range() {
        let key = KeyStats {
            indexed: true,
            null_frac: Some(0.0),
            min_max: Some((5, 5)),
            histogram: vec![],
            common: vec![(5, 1.0)],
            rows: None,
        };
        let (s, why) = plan_splits(
            &view_stats(10),
            ViewKind::SessionSnapshot,
            4,
            Some(("k", &key)),
        );
        assert_eq!(s, vec![Split::Whole]);
        assert!(why.contains("one range"), "{why}");
    }

    #[test]
    fn range_share_weighs_buckets_and_common_values() {
        let key = KeyStats {
            histogram: vec![0, 10, 19],
            common: vec![(100, 0.2)],
            ..KeyStats::default()
        };
        // [0, 10) is the first bucket: half of the 80% the buckets hold.
        assert!((range_share(&key, 0, 10) - 0.4).abs() < 1e-9);
        assert!((range_share(&key, 0, 5) - 0.2).abs() < 1e-9);
        assert!((range_share(&key, 0, 101) - 1.0).abs() < 1e-9);
        assert!((range_share(&key, 50, 60)).abs() < 1e-9);
        // The last bucket is closed: its top bound holds rows too.
        assert!((range_share(&key, 19, 20) - 0.04).abs() < 1e-9);
        assert!((range_share(&key, 9, 10) - 0.04).abs() < 1e-9);
        let only_common = KeyStats {
            common: vec![(1, 0.25)],
            ..KeyStats::default()
        };
        assert!((range_share(&only_common, 0, 2) - 0.25).abs() < 1e-9);
        assert!((range_share(&only_common, 2, 3)).abs() < 1e-9);
    }

    #[test]
    fn no_key_or_a_failed_key_is_one_read() {
        let (s, why) = plan_splits(&view_stats(10), ViewKind::SessionSnapshot, 4, None);
        assert_eq!(s, vec![Split::Whole]);
        assert!(why.contains("no split key"));
    }

    #[test]
    fn integer_conversions_saturate() {
        assert_eq!(to_i64(i128::MAX), i64::MAX);
        assert_eq!(to_i64(i128::MIN), i64::MIN);
        assert_eq!(to_i64(-5), -5);
    }

    #[test]
    fn windows_start_at_the_previous_bound_and_hold_the_lag_at_the_top() {
        assert_eq!(lower_bound(None), None);
        for v in [
            CursorValue::Integer(10),
            CursorValue::Timestamp(100_000_000),
            CursorValue::TimestampTz(i64::MIN + 1),
        ] {
            assert_eq!(
                lower_bound(Some(v)),
                Some(v),
                "a time cursor rereads nothing"
            );
        }
        assert_eq!(upper_bound(None, Some(CursorValue::Integer(1))), None);
        assert_eq!(
            upper_bound(Some(CursorValue::Integer(5)), None),
            Some(CursorValue::Integer(5))
        );
        assert_eq!(
            upper_bound(
                Some(CursorValue::TimestampTz(50)),
                Some(CursorValue::TimestampTz(40))
            ),
            Some(CursorValue::TimestampTz(40))
        );
        assert_eq!(
            upper_bound(
                Some(CursorValue::TimestampTz(30)),
                Some(CursorValue::TimestampTz(40))
            ),
            Some(CursorValue::TimestampTz(30))
        );
    }

    fn column(name: &str, oid: u32, ty: &str) -> PlannedColumn {
        PlannedColumn {
            name: name.into(),
            source_type: ty.into(),
            source_oid: oid,
            source_typmod: -1,
            type_oid: oid,
            typmod: -1,
            cast: None,
            decoder: Decoder::Int64,
            as_text: false,
        }
    }

    #[test]
    fn schema_policies_by_column_name() {
        let prev = ["a".to_owned(), "b".to_owned()];
        let same = vec![column("a", 20, "bigint"), column("b", 25, "text")];
        let added = vec![
            column("a", 20, "bigint"),
            column("c", 23, "integer"),
            column("b", 25, "text"),
        ];
        for p in [
            OnSchemaChange::Fail,
            OnSchemaChange::AddColumns,
            OnSchemaChange::IgnoreNew,
        ] {
            assert_eq!(reconcile_names(&prev, &same, p), Ok(same.clone()));
            // A type is the sink's to compare: the same names pass here.
            let retyped = vec![column("a", 23, "integer"), column("b", 25, "text")];
            assert_eq!(reconcile_names(&prev, &retyped, p), Ok(retyped.clone()));
            assert_eq!(
                reconcile_names(
                    &prev,
                    &[column("c", 23, "integer"), column("a", 20, "bigint")],
                    p
                ),
                Err(SchemaChange::Dropped("b".into())),
                "a dropped column wins over an added one"
            );
        }
        assert_eq!(
            reconcile_names(&prev, &added, OnSchemaChange::Fail),
            Err(SchemaChange::Added("c".into()))
        );
        assert_eq!(
            reconcile_names(&prev, &added, OnSchemaChange::AddColumns),
            Ok(added.clone())
        );
        assert_eq!(
            reconcile_names(&prev, &added, OnSchemaChange::IgnoreNew),
            Ok(same)
        );
    }

    #[test]
    fn schema_policies() {
        let prev = PlannedSchema {
            columns: vec![column("a", 20, "bigint"), column("b", 25, "text")],
            rescue: false,
        };
        let same = vec![column("a", 20, "bigint"), column("b", 25, "text")];
        let added = vec![
            column("a", 20, "bigint"),
            column("c", 23, "integer"),
            column("b", 25, "text"),
        ];
        for p in [
            OnSchemaChange::Fail,
            OnSchemaChange::AddColumns,
            OnSchemaChange::IgnoreNew,
        ] {
            assert_eq!(reconcile_schema(&prev, &same, p), Ok(same.clone()));
            assert_eq!(
                reconcile_schema(&prev, &[column("a", 20, "bigint")], p),
                Err(SchemaChange::Dropped("b".into()))
            );
            assert_eq!(
                reconcile_schema(
                    &prev,
                    &[column("a", 23, "integer"), column("b", 25, "text")],
                    p
                ),
                Err(SchemaChange::Retyped {
                    column: "a".into(),
                    from: "bigint".into(),
                    to: "integer".into()
                })
            );
        }
        assert_eq!(
            reconcile_schema(&prev, &added, OnSchemaChange::Fail),
            Err(SchemaChange::Added("c".into()))
        );
        assert_eq!(
            reconcile_schema(&prev, &added, OnSchemaChange::AddColumns),
            Ok(added.clone())
        );
        assert_eq!(
            reconcile_schema(&prev, &added, OnSchemaChange::IgnoreNew),
            Ok(same.clone())
        );
        // A changed cast is a retype of the read value.
        let mut casted = same.clone();
        casted[1].typmod = 7;
        assert!(matches!(
            reconcile_schema(&prev, &casted, OnSchemaChange::AddColumns),
            Err(SchemaChange::Retyped { .. })
        ));
        let mut retyped_mod = same;
        retyped_mod[0].source_typmod = 9;
        assert!(matches!(
            reconcile_schema(&prev, &retyped_mod, OnSchemaChange::Fail),
            Err(SchemaChange::Retyped { .. })
        ));
    }
}
