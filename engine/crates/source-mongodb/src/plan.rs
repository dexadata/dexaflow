//! The decisions of a plan that only MongoDB makes this way, as pure
//! functions; the shared ones are in `dexaflow-source-contract`.
//!
//! # The view
//!
//! Every read of a plan is a snapshot read at the cluster time the plan
//! fixed (`readConcern: snapshot` with `atClusterTime`). Unlike a session
//! snapshot of a relational database, that point in time is not held by a
//! connection: any connection of any data task reads it, so the splits
//! spread over separate data tasks and a retry reads the same documents.
//! The plan records it as a [`ViewKind::BoundedWindow`] whose bound is the
//! cluster time. The server keeps the history of a cluster time for
//! `minSnapshotHistoryWindowInSeconds` (300 by default) after it, so the
//! whole read must fit in that window: the plan compares its estimate with
//! the window less a headroom for pods to start (a minute, or a quarter of
//! a short window), capped by the snapshot budget. A full refresh that does
//! not fit fails at plan time, naming the setting, before a data task
//! starts. An incremental stream that does not fit reads its cursor window
//! with `readConcern: majority` instead, without a cluster time. Each
//! document is still delivered once per window:
//!
//! - `_id` never changes and the `_id` ranges do not overlap, so a read
//!   meets a document in one split only, whenever a write lands;
//! - the filter bounds the cursor above by the plan's bound, so a document
//!   written after the plan with a cursor past the bound is left to the
//!   next run, whose lower bound is this plan's bound; a document whose
//!   cursor moves inside the window while the read runs is read once,
//!   with the values its split sees;
//! - a document deleted during the read may be read or not, as with any
//!   read without one point in time, and a retry of a split reads the
//!   majority data of its own time, still one copy per `_id` because the
//!   sink replaces the attempt.
//!
//! # Splits
//!
//! Ranges of `_id`, which every collection indexes. MongoDB compares values
//! of one type only (type bracketing: `{_id: {$lt: 5}}` does not match a
//! string `_id`) and sorts types in a fixed order, so the plan cuts ranges
//! only when the smallest and the largest `_id` are of one type it can cut
//! (`ObjectId`, an integer, or a string under the simple collation); all
//! numeric types compare as one. The cut points are equal rank quantiles of
//! a random sample of `_id`s (`$sample`, which reads random documents
//! without a scan), so a crowded stretch of keys does not unbalance the
//! ranges. The first range is `$lt` its upper cut and the last is
//! `$not: {$lt: ...}` its lower cut, which also matches an `_id` of any
//! other type, so a document whose `_id` the sample missed is still read
//! exactly once. O(sample x log(sample)).

use std::time::Duration;

use bson::{Bson, Document, doc, oid::ObjectId};
use dexaflow_engine_core::ViewKind;
use serde::{Deserialize, Serialize};

/// A cut point of `_id` ranges.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "type", content = "value")]
pub enum IdBound {
    /// An `ObjectId`, as hex.
    ObjectId(String),
    /// An integer.
    Integer(i64),
    /// A string.
    String(String),
}

impl IdBound {
    /// The bound of an `_id` value, when its type is one the plan cuts.
    #[must_use]
    pub fn of(value: &Bson) -> Option<Self> {
        match value {
            Bson::ObjectId(o) => Some(Self::ObjectId(o.to_hex())),
            Bson::Int32(v) => Some(Self::Integer(i64::from(*v))),
            Bson::Int64(v) => Some(Self::Integer(*v)),
            Bson::String(s) => Some(Self::String(s.clone())),
            _ => None,
        }
    }

    fn same_type(&self, other: &Self) -> bool {
        std::mem::discriminant(self) == std::mem::discriminant(other)
    }

    /// The BSON value the query compares with.
    #[must_use]
    pub fn to_bson(&self) -> Bson {
        match self {
            // A bound is only ever made from a parsed ObjectId; a bad one
            // in a hand edited manifest compares as a string, which reads
            // nothing rather than everything.
            Self::ObjectId(hex) => {
                ObjectId::parse_str(hex).map_or_else(|_| Bson::String(hex.clone()), Bson::ObjectId)
            }
            Self::Integer(v) => Bson::Int64(*v),
            Self::String(s) => Bson::String(s.clone()),
        }
    }
}

/// One unit of reading.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "split")]
pub enum Split {
    /// The whole collection.
    Whole,
    /// A range of `_id`: `low` inclusive, `high` exclusive. The first range
    /// has no `low`; the last has no `high` and also takes every `_id` of
    /// another type.
    IdRange {
        /// Lowest `_id`, or open.
        low: Option<IdBound>,
        /// `_id` after the highest, or open.
        high: Option<IdBound>,
    },
}

impl Split {
    /// The filter on `_id` of the split.
    #[must_use]
    pub fn filter(&self) -> Document {
        match self {
            Self::Whole
            | Self::IdRange {
                low: None,
                high: None,
            } => Document::new(),
            Self::IdRange {
                low: None,
                high: Some(h),
            } => doc! { "_id": { "$lt": h.to_bson() } },
            Self::IdRange {
                low: Some(l),
                high: None,
            } => {
                doc! { "_id": { "$not": { "$lt": l.to_bson() } } }
            }
            Self::IdRange {
                low: Some(l),
                high: Some(h),
            } => {
                doc! { "_id": { "$gte": l.to_bson(), "$lt": h.to_bson() } }
            }
        }
    }
}

/// What the plan knows about `_id`.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct IdStats {
    /// Smallest and largest `_id`, `None` on an empty collection.
    pub min_max: Option<(Bson, Bson)>,
    /// A random sample of `_id`s.
    pub sample: Vec<Bson>,
    /// The collection's default collation, when it has one that is not
    /// `simple`.
    pub collation: Option<String>,
}

/// Splits and the reason, for the task log.
#[must_use]
pub fn plan_splits(count: usize, ids: &IdStats) -> (Vec<Split>, String) {
    if count <= 1 {
        return (
            vec![Split::Whole],
            "one split is enough for the size".into(),
        );
    }
    match id_splits(count, ids) {
        Ok(splits) => {
            let n = splits.len();
            (
                splits,
                format!("{n} ranges of _id from a sample of {}", ids.sample.len()),
            )
        }
        Err(reason) => (vec![Split::Whole], format!("one read: {reason}")),
    }
}

fn id_splits(count: usize, ids: &IdStats) -> Result<Vec<Split>, String> {
    let (min, max) = ids.min_max.as_ref().ok_or("the collection is empty")?;
    let (Some(lo), Some(hi)) = (IdBound::of(min), IdBound::of(max)) else {
        return Err(format!(
            "_id runs from a {} to a {}, and only ObjectId, integer and string _id are cut",
            type_name(min),
            type_name(max)
        ));
    };
    if !lo.same_type(&hi) {
        return Err(format!(
            "_id holds more than one type ({} to {})",
            type_name(min),
            type_name(max)
        ));
    }
    if let (IdBound::String(_), Some(c)) = (&lo, &ids.collation) {
        return Err(format!(
            "string _id under the collation {c:?}, whose order the plan does not compute"
        ));
    }
    let mut sample: Vec<IdBound> = ids
        .sample
        .iter()
        .filter_map(IdBound::of)
        .filter(|b| b.same_type(&lo) && *b > lo && *b <= hi)
        .collect();
    sample.sort();
    sample.dedup();
    let cuts = cut_points(&sample, count);
    if cuts.is_empty() {
        return Err("the sample has too few distinct _id values to cut".into());
    }
    let mut splits = Vec::with_capacity(cuts.len() + 1);
    let mut low = None;
    for cut in cuts {
        splits.push(Split::IdRange {
            low: low.take(),
            high: Some(cut.clone()),
        });
        low = Some(cut);
    }
    splits.push(Split::IdRange { low, high: None });
    Ok(splits)
}

/// `count - 1` equal rank cut points of a sorted, deduplicated sample, or
/// fewer when the sample has fewer distinct values.
fn cut_points(sorted: &[IdBound], count: usize) -> Vec<IdBound> {
    let n = sorted.len();
    let mut cuts: Vec<IdBound> = (1..count)
        .filter_map(|i| sorted.get(i * n / count).cloned())
        .collect();
    cuts.dedup();
    cuts
}

fn type_name(v: &Bson) -> &'static str {
    match v {
        Bson::ObjectId(_) => "objectId",
        Bson::Int32(_) => "int",
        Bson::Int64(_) => "long",
        Bson::Double(_) => "double",
        Bson::String(_) => "string",
        Bson::Document(_) => "object",
        Bson::Array(_) => "array",
        Bson::Binary(_) => "binData",
        Bson::DateTime(_) => "date",
        Bson::Decimal128(_) => "decimal",
        Bson::Boolean(_) => "bool",
        Bson::Null => "null",
        _ => "value of another type",
    }
}

/// How the reads of a plan see the collection.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReadAt {
    /// Every read at the plan's cluster time.
    ClusterTime,
    /// Every read at the majority committed data when it runs: an
    /// incremental read too long for one cluster time.
    Majority,
}

/// The view and how the reads see the collection (see the module docs).
///
/// # Errors
///
/// `(estimate, limit)` in seconds when a full refresh does not fit the
/// history the server keeps.
pub fn choose_read(
    incremental: bool,
    estimate_seconds: u64,
    limit: Duration,
) -> Result<(ViewKind, ReadAt), (u64, u64)> {
    if estimate_seconds <= limit.as_secs() {
        Ok((ViewKind::BoundedWindow, ReadAt::ClusterTime))
    } else if incremental {
        Ok((ViewKind::BoundedWindow, ReadAt::Majority))
    } else {
        Err((estimate_seconds, limit.as_secs()))
    }
}

/// The time the reads may take: the server's window less the headroom (see
/// [`history_headroom`]), capped by the snapshot budget.
#[must_use]
pub fn history_limit(server_window: Option<Duration>, budget: Duration) -> Duration {
    let window = server_window.unwrap_or(DEFAULT_HISTORY_WINDOW);
    window.saturating_sub(history_headroom(window)).min(budget)
}

/// The part of the server's window the reads leave unused: the plan's
/// estimate counts reading only, while a data task also waits for its pod
/// to start and a retry starts over. A minute, or a quarter of a short
/// window.
#[must_use]
pub fn history_headroom(window: Duration) -> Duration {
    HISTORY_HEADROOM.min(window / 4)
}

/// The most headroom a plan leaves in the history window.
pub const HISTORY_HEADROOM: Duration = Duration::from_mins(1);

/// `minSnapshotHistoryWindowInSeconds` by default, used when the user may
/// not read the parameter.
pub const DEFAULT_HISTORY_WINDOW: Duration = Duration::from_secs(300);

#[cfg(test)]
mod tests {
    use super::*;

    fn oid(n: u8) -> Bson {
        let mut b = [0_u8; 12];
        b[11] = n;
        Bson::ObjectId(ObjectId::from_bytes(b))
    }

    fn ints(r: std::ops::RangeInclusive<i64>) -> Vec<Bson> {
        r.map(Bson::Int64).collect()
    }

    fn stats(min: Bson, max: Bson, sample: Vec<Bson>) -> IdStats {
        IdStats {
            min_max: Some((min, max)),
            sample,
            collation: None,
        }
    }

    #[test]
    fn ranges_cut_at_equal_ranks_of_the_sample_and_stay_open_at_both_ends() {
        let s = stats(Bson::Int32(1), Bson::Int64(100), ints(1..=100));
        let (splits, reason) = plan_splits(4, &s);
        let b = |v| Some(IdBound::Integer(v));
        assert_eq!(
            splits,
            vec![
                Split::IdRange {
                    low: None,
                    high: b(26)
                },
                Split::IdRange {
                    low: b(26),
                    high: b(51)
                },
                Split::IdRange {
                    low: b(51),
                    high: b(76)
                },
                Split::IdRange {
                    low: b(76),
                    high: None
                },
            ]
        );
        assert_eq!(reason, "4 ranges of _id from a sample of 100");
    }

    #[test]
    fn a_crowded_stretch_does_not_unbalance_the_ranges() {
        // 90 keys between 1 and 90, 10 spread up to a million.
        let mut sample = ints(1..=90);
        sample.extend((1..=10).map(|i| Bson::Int64(i * 100_000)));
        let s = stats(Bson::Int64(1), Bson::Int64(1_000_000), sample);
        let (splits, _) = plan_splits(2, &s);
        assert_eq!(
            splits[0],
            Split::IdRange {
                low: None,
                high: Some(IdBound::Integer(51))
            }
        );
    }

    #[test]
    fn object_ids_and_strings_are_cut_too() {
        let s = stats(oid(1), oid(9), (1..=9).map(oid).collect());
        let (splits, _) = plan_splits(3, &s);
        assert_eq!(splits.len(), 3);
        assert_eq!(
            splits[1],
            Split::IdRange {
                low: Some(IdBound::ObjectId("000000000000000000000004".into())),
                high: Some(IdBound::ObjectId("000000000000000000000007".into())),
            }
        );
        let words: Vec<Bson> = ["a", "b", "c", "d"]
            .map(|w| Bson::String(w.into()))
            .to_vec();
        let s = stats(words[0].clone(), words[3].clone(), words.clone());
        assert_eq!(plan_splits(2, &s).0.len(), 2);
        let mut collated = s;
        collated.collation = Some("en".into());
        let (splits, reason) = plan_splits(2, &collated);
        assert_eq!(splits, vec![Split::Whole]);
        assert!(reason.contains("collation \"en\""), "{reason}");
    }

    #[test]
    fn anything_the_ids_cannot_vouch_for_is_one_read() {
        let one = |s: &IdStats| plan_splits(4, s);
        assert_eq!(
            plan_splits(1, &stats(oid(1), oid(9), vec![])).0,
            vec![Split::Whole]
        );
        let (s, r) = one(&IdStats::default());
        assert_eq!(s, vec![Split::Whole]);
        assert!(r.contains("empty"), "{r}");
        let (_, r) = one(&stats(Bson::Int32(1), Bson::String("z".into()), vec![]));
        assert!(r.contains("more than one type (int to string)"), "{r}");
        let (_, r) = one(&stats(Bson::Double(1.5), Bson::Double(2.5), vec![]));
        assert!(r.contains("from a double to a double"), "{r}");
        let (_, r) = one(&stats(Bson::Int32(1), Bson::Int32(9), vec![Bson::Int32(1)]));
        assert!(r.contains("too few distinct"), "{r}");
    }

    #[test]
    fn a_small_sample_gives_fewer_ranges_never_empty_ones() {
        let s = stats(Bson::Int64(0), Bson::Int64(10), ints(5..=6));
        let (splits, _) = plan_splits(8, &s);
        assert_eq!(splits.len(), 3);
        let s = stats(Bson::Int64(0), Bson::Int64(10), vec![Bson::Int64(5); 50]);
        assert_eq!(plan_splits(8, &s).0.len(), 2);
    }

    #[test]
    fn split_filters_cover_every_id_exactly_once() {
        let b = |v| Some(IdBound::Integer(v));
        assert_eq!(Split::Whole.filter(), doc! {});
        assert_eq!(
            Split::IdRange {
                low: None,
                high: b(5)
            }
            .filter(),
            doc! { "_id": { "$lt": 5_i64 } }
        );
        assert_eq!(
            Split::IdRange {
                low: b(5),
                high: b(9)
            }
            .filter(),
            doc! { "_id": { "$gte": 5_i64, "$lt": 9_i64 } }
        );
        assert_eq!(
            Split::IdRange {
                low: b(9),
                high: None
            }
            .filter(),
            doc! { "_id": { "$not": { "$lt": 9_i64 } } }
        );
        assert_eq!(
            Split::IdRange {
                low: None,
                high: None
            }
            .filter(),
            doc! {}
        );
        let o = IdBound::ObjectId("000000000000000000000004".into());
        assert_eq!(o.to_bson(), oid(4));
        assert_eq!(
            IdBound::ObjectId("zz".into()).to_bson(),
            Bson::String("zz".into())
        );
        assert_eq!(
            IdBound::String("k".into()).to_bson(),
            Bson::String("k".into())
        );
        assert_eq!(IdBound::of(&Bson::Double(1.0)), None);
    }

    #[test]
    fn a_refused_cut_names_the_types_of_the_ids() {
        for (v, name) in [
            (oid(1), "objectId"),
            (Bson::Int32(1), "int"),
            (Bson::Int64(1), "long"),
            (Bson::Double(1.0), "double"),
            (Bson::String("a".into()), "string"),
            (Bson::Document(Document::new()), "object"),
            (Bson::Array(Vec::new()), "array"),
            (
                Bson::Binary(bson::Binary {
                    subtype: bson::spec::BinarySubtype::Generic,
                    bytes: Vec::new(),
                }),
                "binData",
            ),
            (Bson::DateTime(bson::DateTime::from_millis(0)), "date"),
            (
                Bson::Decimal128(bson::Decimal128::from_bytes([0; 16])),
                "decimal",
            ),
            (Bson::Boolean(true), "bool"),
            (Bson::Null, "null"),
            (Bson::MaxKey, "value of another type"),
        ] {
            assert_eq!(type_name(&v), name, "{v:?}");
        }
    }

    #[test]
    fn the_read_fits_the_history_or_falls_back_for_incremental_streams() {
        let limit = Duration::from_secs(300);
        assert_eq!(
            choose_read(false, 300, limit),
            Ok((ViewKind::BoundedWindow, ReadAt::ClusterTime))
        );
        assert_eq!(
            choose_read(true, 301, limit),
            Ok((ViewKind::BoundedWindow, ReadAt::Majority))
        );
        assert_eq!(choose_read(false, 301, limit), Err((301, 300)));
        assert_eq!(
            history_limit(None, Duration::from_mins(30)),
            Duration::from_mins(4),
            "the default window less a minute"
        );
        assert_eq!(
            history_limit(Some(Duration::from_secs(8)), Duration::from_mins(30)),
            Duration::from_secs(6),
            "a short window keeps three quarters"
        );
        assert_eq!(
            history_limit(Some(Duration::from_mins(10)), Duration::from_mins(2)),
            Duration::from_mins(2),
            "the budget caps it"
        );
        assert_eq!(
            history_limit(Some(Duration::from_hours(1)), Duration::from_mins(30)),
            Duration::from_mins(30)
        );
    }

    #[test]
    fn splits_round_trip_through_json() {
        for s in [
            Split::Whole,
            Split::IdRange {
                low: Some(IdBound::String("a".into())),
                high: None,
            },
            Split::IdRange {
                low: None,
                high: Some(IdBound::ObjectId("ab".into())),
            },
        ] {
            let json = serde_json::to_string(&s).unwrap();
            assert_eq!(serde_json::from_str::<Split>(&json).unwrap(), s);
        }
        assert_eq!(
            serde_json::to_string(&Split::Whole).unwrap(),
            r#"{"split":"whole"}"#
        );
    }
}
