//! The splits of a plan, as pure functions; the shared decisions are in
//! `dexaflow-source-contract`.
//!
//! # Splits
//!
//! A table with a clustered index on one integer key is stored in that
//! key's order, so ranges of the key are the table's physical ranges: each
//! range is one index range seek that reads its pages once. The plan cuts
//! equal width ranges of a key that is unique and not null (the clustered
//! primary key, or a single column unique index the stream names), or of
//! an incremental stream's integer cursor inside its window, between its
//! smallest and largest value, both read from the index in O(log n). For a
//! unique key a range of width `w` holds at most `w` rows; the plan accepts
//! the ranges only when the key's domain is at most twice the row count, so
//! no range holds more than twice its fair share of rows. The row count is
//! the catalog's (`sys.partitions`), which a wrong estimate makes cost
//! balance between the splits, never rows. The first and the last range
//! are open, so rows outside the bounds seen at planning are still read.
//! O(splits). This is the rule of the MySQL source, kept the same.
//!
//! Anything else (no such key, a nullable or non integer key, a sparse
//! key, a view, a heap) is one read.

use serde::{Deserialize, Serialize};

/// A key domain wider than this many times the row count is sparse.
const MAX_SPARSITY: i128 = 2;

/// One unit of reading.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "split")]
pub enum Split {
    /// The whole table.
    Whole,
    /// A range of a unique integer key: `low` inclusive, `high` exclusive,
    /// `None` open.
    KeyRange {
        /// Key column.
        column: String,
        /// Lowest key, or open.
        low: Option<i64>,
        /// Key after the highest, or open.
        high: Option<i64>,
    },
}

/// What the plan knows about a candidate split key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct KeyStats {
    /// Key column.
    pub(crate) column: String,
    /// Smallest and largest key; `None` on an empty table.
    pub(crate) min_max: Option<(i64, i64)>,
}

/// Splits and the reason, for the task log. `count` is the number of
/// splits wanted; `key` the unique, not null integer key, when there is
/// one; `rows` the estimated row count.
pub(crate) fn plan_splits(count: usize, key: Option<&KeyStats>, rows: u64) -> (Vec<Split>, String) {
    if count <= 1 {
        return (
            vec![Split::Whole],
            "one split is enough for the size".into(),
        );
    }
    let Some(key) = key else {
        return (
            vec![Split::Whole],
            "one read: no unique, not null integer key to cut ranges on".into(),
        );
    };
    match key_splits(key, count, rows) {
        Ok(splits) => {
            let n = splits.len();
            (splits, format!("{n} ranges of {:?}", key.column))
        }
        Err(reason) => (vec![Split::Whole], format!("one read: {reason}")),
    }
}

fn key_splits(key: &KeyStats, count: usize, rows: u64) -> Result<Vec<Split>, String> {
    let (min, max) = key
        .min_max
        .ok_or_else(|| format!("{:?} has no values", key.column))?;
    let domain = i128::from(max) - i128::from(min) + 1;
    let rows = i128::from(rows.max(1));
    if domain > MAX_SPARSITY * rows {
        return Err(format!(
            "{:?} is sparse: {domain} values for about {rows} rows",
            key.column
        ));
    }
    let count = i128::try_from(count).unwrap_or(i128::MAX).min(domain);
    if count <= 1 {
        return Ok(vec![Split::Whole]);
    }
    let width = domain / count;
    let mut splits = Vec::new();
    for i in 0..count {
        let low = (i > 0).then(|| to_i64(i128::from(min) + i * width));
        let high = (i < count - 1).then(|| to_i64(i128::from(min) + (i + 1) * width));
        splits.push(Split::KeyRange {
            column: key.column.clone(),
            low,
            high,
        });
    }
    Ok(splits)
}

fn to_i64(v: i128) -> i64 {
    i64::try_from(v).unwrap_or(if v.is_negative() { i64::MIN } else { i64::MAX })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(min: i64, max: i64) -> KeyStats {
        KeyStats {
            column: "id".into(),
            min_max: Some((min, max)),
        }
    }

    fn range(low: Option<i64>, high: Option<i64>) -> Split {
        Split::KeyRange {
            column: "id".into(),
            low,
            high,
        }
    }

    #[test]
    fn a_dense_key_gets_equal_ranges_open_at_both_ends() {
        let (s, reason) = plan_splits(4, Some(&key(1, 100)), 100);
        assert_eq!(
            s,
            vec![
                range(None, Some(26)),
                range(Some(26), Some(51)),
                range(Some(51), Some(76)),
                range(Some(76), None)
            ]
        );
        assert_eq!(reason, "4 ranges of \"id\"");
        // Twice the rows is still dense; one more value is sparse.
        assert_eq!(plan_splits(2, Some(&key(1, 200)), 100).0.len(), 2);
        let (s, reason) = plan_splits(2, Some(&key(1, 201)), 100);
        assert_eq!(s, vec![Split::Whole]);
        assert!(reason.contains("sparse"), "{reason}");
    }

    #[test]
    fn small_domains_cap_the_ranges() {
        let (s, _) = plan_splits(8, Some(&key(5, 7)), 3);
        assert_eq!(
            s,
            vec![
                range(None, Some(6)),
                range(Some(6), Some(7)),
                range(Some(7), None)
            ]
        );
        assert_eq!(plan_splits(8, Some(&key(5, 5)), 1).0, vec![Split::Whole]);
    }

    #[test]
    fn anything_the_key_cannot_vouch_for_is_one_read() {
        assert_eq!(
            plan_splits(1, Some(&key(1, 100)), 100).0,
            vec![Split::Whole]
        );
        let (s, reason) = plan_splits(4, None, 100);
        assert_eq!(s, vec![Split::Whole]);
        assert!(reason.contains("no unique"), "{reason}");
        let empty = KeyStats {
            column: "id".into(),
            min_max: None,
        };
        let (s, reason) = plan_splits(4, Some(&empty), 0);
        assert_eq!(s, vec![Split::Whole]);
        assert!(reason.contains("no values"), "{reason}");
    }

    #[test]
    fn extreme_keys_do_not_overflow() {
        let (s, _) = plan_splits(2, Some(&key(i64::MIN, i64::MAX)), u64::MAX);
        assert_eq!(s, vec![range(None, Some(0)), range(Some(0), None)]);
        assert_eq!(to_i64(i128::MAX), i64::MAX);
        assert_eq!(to_i64(i128::MIN), i64::MIN);
        assert_eq!(
            plan_splits(3, Some(&key(0, 2)), 0).0.len(),
            1,
            "zero rows counts as one"
        );
    }

    #[test]
    fn splits_round_trip_through_json() {
        for s in [Split::Whole, range(Some(1), None)] {
            let json = serde_json::to_string(&s).unwrap();
            assert_eq!(serde_json::from_str::<Split>(&json).unwrap(), s);
        }
        assert_eq!(
            serde_json::to_string(&Split::Whole).unwrap(),
            r#"{"split":"whole"}"#
        );
    }
}
