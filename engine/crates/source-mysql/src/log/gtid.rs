//! MySQL log positions: the executed GTID set after a commit.
//!
//! A log capture position for MySQL is the set of every transaction the
//! sink holds, in the canonical text MySQL prints for `@@gtid_executed`
//! (server UUIDs in lower case and sorted, untagged intervals first, tags
//! of MySQL 8.4 sorted after them, adjacent intervals joined). A binlog file
//! and offset do not survive a failover, a GTID set does, so it is the only
//! position this reader stores (hazard catalogue, Datastream lesson).
//!
//! Sets are ordered by inclusion. Along one binlog every commit adds a
//! transaction, so the positions a reader writes form a chain. Two sets
//! where each holds a transaction the other lacks (errant transactions on a
//! promoted replica, a reader pointed at another server) are not ordered,
//! and [`MySqlPositions::compare`] says so instead of guessing.

use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::fmt;

use dexaflow_engine_core::{Error as CoreError, PositionOrder};

/// The largest transaction number MySQL hands out (`2^63 - 1`).
const GNO_MAX: u64 = i64::MAX as u64;

/// A tag of MySQL 8.4: a letter or underscore, then up to 31 letters,
/// digits or underscores. MySQL compares tags in lower case.
fn valid_tag(tag: &str) -> bool {
    let mut chars = tag.chars();
    matches!(chars.next(), Some(c) if c.is_ascii_alphabetic() || c == '_')
        && tag.len() <= 32
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

/// One source of transactions: a server UUID and an optional tag.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Sid {
    /// The server UUID.
    pub uuid: [u8; 16],
    /// The tag, in lower case; `None` for untagged transactions.
    pub tag: Option<String>,
}

/// One transaction: where it comes from and its number.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Gtid {
    /// The transaction's source.
    pub sid: Sid,
    /// Its number, from 1.
    pub gno: u64,
}

impl fmt::Display for Gtid {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write_uuid(f, &self.sid.uuid)?;
        if let Some(tag) = &self.sid.tag {
            write!(f, ":{tag}")?;
        }
        write!(f, ":{}", self.gno)
    }
}

/// A set of transactions, as MySQL's `@@gtid_executed`.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct GtidSet {
    /// Per source, sorted disjoint ranges `[start, end)` that never touch.
    sets: BTreeMap<Sid, Vec<(u64, u64)>>,
}

/// Why a text is not a GTID set.
fn invalid(text: &str, why: &str) -> CoreError {
    CoreError::Invalid(format!("{text:?} is not a MySQL GTID set: {why}"))
}

fn parse_uuid(text: &str) -> Option<[u8; 16]> {
    let hex: String = text.chars().filter(|c| *c != '-').collect();
    let groups: Vec<usize> = text.split('-').map(str::len).collect();
    if groups != [8, 4, 4, 4, 12] {
        return None;
    }
    let mut out = [0_u8; 16];
    for (i, byte) in out.iter_mut().enumerate() {
        *byte = u8::from_str_radix(hex.get(2 * i..2 * i + 2)?, 16).ok()?;
    }
    Some(out)
}

fn write_uuid(f: &mut impl fmt::Write, uuid: &[u8; 16]) -> fmt::Result {
    for (i, b) in uuid.iter().enumerate() {
        if matches!(i, 4 | 6 | 8 | 10) {
            f.write_char('-')?;
        }
        write!(f, "{b:02x}")?;
    }
    Ok(())
}

fn parse_gno(text: &str, whole: &str) -> Result<u64, CoreError> {
    let gno: u64 = text
        .parse()
        .map_err(|_| invalid(whole, "a transaction number is not a positive integer"))?;
    if gno == 0 || gno > GNO_MAX {
        return Err(invalid(whole, "a transaction number is out of range"));
    }
    Ok(gno)
}

impl GtidSet {
    /// The empty set: a server that never committed a transaction.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Reads MySQL's text form, as `@@gtid_executed` prints it or as
    /// [`GtidSet::to_string`] wrote it. Whitespace and newlines between
    /// entries are ignored, UUIDs and tags in any case.
    ///
    /// # Errors
    ///
    /// [`CoreError::Invalid`] for anything else: a bad UUID, tag or
    /// interval, an interval that ends before it starts.
    pub fn parse(text: &str) -> Result<Self, CoreError> {
        let mut set = Self::new();
        for entry in text.split(',') {
            let entry: String = entry.chars().filter(|c| !c.is_whitespace()).collect();
            if entry.is_empty() {
                if text.trim().is_empty() {
                    continue;
                }
                return Err(invalid(text, "an empty entry between commas"));
            }
            let mut parts = entry.split(':');
            let uuid = parts
                .next()
                .and_then(parse_uuid)
                .ok_or_else(|| invalid(text, "an entry does not start with a server UUID"))?;
            let mut sid = Sid { uuid, tag: None };
            let mut intervals = 0_usize;
            for part in parts {
                if part.starts_with(|c: char| c.is_ascii_digit()) {
                    let (start, end) = if let Some((a, b)) = part.split_once('-') {
                        (parse_gno(a, text)?, parse_gno(b, text)?)
                    } else {
                        let g = parse_gno(part, text)?;
                        (g, g)
                    };
                    if end < start {
                        return Err(invalid(text, "an interval ends before it starts"));
                    }
                    set.insert_range(&sid, start, end + 1);
                    intervals += 1;
                } else if valid_tag(part) {
                    sid.tag = Some(part.to_ascii_lowercase());
                    intervals = 0;
                } else {
                    return Err(invalid(text, "a part is neither an interval nor a tag"));
                }
            }
            if intervals == 0 {
                return Err(invalid(text, "a server UUID or tag has no interval"));
            }
        }
        Ok(set)
    }

    /// Whether the set holds no transaction.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.sets.is_empty()
    }

    /// Whether the set holds `gtid`.
    #[must_use]
    pub fn contains(&self, gtid: &Gtid) -> bool {
        self.sets.get(&gtid.sid).is_some_and(|ranges| {
            ranges
                .iter()
                .any(|&(start, end)| start <= gtid.gno && gtid.gno < end)
        })
    }

    /// Adds one transaction; adding one the set holds changes nothing.
    pub fn add(&mut self, gtid: &Gtid) {
        self.insert_range(&gtid.sid, gtid.gno, gtid.gno + 1);
    }

    fn insert_range(&mut self, sid: &Sid, start: u64, end: u64) {
        let ranges = self.sets.entry(sid.clone()).or_default();
        ranges.push((start, end));
        ranges.sort_unstable();
        let mut joined: Vec<(u64, u64)> = Vec::with_capacity(ranges.len());
        for &(s, e) in ranges.iter() {
            match joined.last_mut() {
                Some(last) if s <= last.1 => last.1 = last.1.max(e),
                _ => joined.push((s, e)),
            }
        }
        *ranges = joined;
    }

    /// Whether every transaction of `self` is in `other`.
    #[must_use]
    pub fn is_subset(&self, other: &Self) -> bool {
        self.sets.iter().all(|(sid, mine)| {
            let Some(theirs) = other.sets.get(sid) else {
                return false;
            };
            mine.iter()
                .all(|&(s, e)| theirs.iter().any(|&(ts, te)| ts <= s && e <= te))
        })
    }

    /// The sources and their ranges, `[start, end)`, for the binlog dump
    /// request.
    pub fn ranges(&self) -> impl Iterator<Item = (&Sid, &[(u64, u64)])> {
        self.sets.iter().map(|(sid, r)| (sid, r.as_slice()))
    }
}

impl fmt::Display for GtidSet {
    /// The canonical text: what MySQL prints, without its newlines.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut previous_uuid: Option<[u8; 16]> = None;
        for (sid, ranges) in &self.sets {
            if previous_uuid != Some(sid.uuid) {
                if previous_uuid.is_some() {
                    f.write_str(",")?;
                }
                write_uuid(f, &sid.uuid)?;
                previous_uuid = Some(sid.uuid);
            }
            if let Some(tag) = &sid.tag {
                write!(f, ":{tag}")?;
            }
            for &(start, end) in ranges {
                if end - start == 1 {
                    write!(f, ":{start}")?;
                } else {
                    write!(f, ":{start}-{}", end - 1)?;
                }
            }
        }
        Ok(())
    }
}

/// How the MySQL reader orders its positions: by inclusion of GTID sets.
#[derive(Debug, Clone, Copy, Default)]
pub struct MySqlPositions;

impl PositionOrder for MySqlPositions {
    fn compare(&self, a: &str, b: &str) -> Result<Ordering, CoreError> {
        let (sa, sb) = (GtidSet::parse(a)?, GtidSet::parse(b)?);
        match (sa.is_subset(&sb), sb.is_subset(&sa)) {
            (true, true) => Ok(Ordering::Equal),
            (true, false) => Ok(Ordering::Less),
            (false, true) => Ok(Ordering::Greater),
            (false, false) => Err(CoreError::Invalid(format!(
                "MySQL positions {a} and {b} are not ordered: each holds a transaction the \
                 other lacks (errant transactions after a failover, or another server)"
            ))),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const A: &str = "b45cbe5d-04c4-11f2-8914-02fc00000001";
    const B: &str = "0e5ec4b6-04c5-11f2-9a3b-02fc00000002";

    fn set(text: &str) -> GtidSet {
        GtidSet::parse(text).unwrap()
    }

    #[test]
    fn the_text_mysql_prints_reads_back_the_same() {
        let text = format!("{A}:1-9:tagb:1:tagx:1");
        assert_eq!(set(&text).to_string(), text);
    }

    #[test]
    fn the_canonical_text_sorts_joins_and_lowercases() {
        let messy = format!("{}:TagX:1,\n{A}:5-9:1-4:11, {B}:3", A.to_uppercase());
        assert_eq!(set(&messy).to_string(), format!("{B}:3,{A}:1-9:11:tagx:1"));
    }

    #[test]
    fn the_empty_text_is_the_empty_set() {
        assert!(set("").is_empty());
        assert_eq!(set("  \n").to_string(), "");
        assert!(!set(&format!("{A}:1")).is_empty());
    }

    #[test]
    fn transaction_numbers_run_from_one_to_the_largest_signed() {
        assert!(set(&format!("{A}:9223372036854775807")).contains(&Gtid {
            sid: Sid {
                uuid: parse_uuid(A).unwrap(),
                tag: None
            },
            gno: GNO_MAX
        }));
        for bad in ["0", "9223372036854775808", "-1", "x"] {
            assert!(GtidSet::parse(&format!("{A}:{bad}")).is_err(), "{bad}");
        }
        assert!(parse_uuid("3E11FA47-71CA-11E1-9E33-C80AA9429562").is_some());
        assert!(parse_uuid("3e11fa4771ca11e19e33c80aa9429562").is_none());
        assert!(parse_uuid("3e11fa47-71ca-11e1-9e33-c80aa942956g").is_none());
    }

    #[test]
    fn malformed_sets_are_refused() {
        for bad in [
            "not-a-uuid:1".to_owned(),
            A.to_string(),
            format!("{A}:0"),
            format!("{A}:5-3"),
            format!("{A}:1-x"),
            format!("{A}:1,,{B}:1"),
            format!("{A}:9tag:1"),
            format!("{A}:tag"),
            format!("{A}:1:{}:1", "t".repeat(33)),
            format!("{A}:{}", u64::MAX),
        ] {
            assert!(GtidSet::parse(&bad).is_err(), "{bad} was read");
        }
    }

    #[test]
    fn adding_a_transaction_extends_or_joins_its_range() {
        let mut s = set(&format!("{A}:1-3:5"));
        let uuid = parse_uuid(A).unwrap();
        let g = Gtid {
            sid: Sid { uuid, tag: None },
            gno: 4,
        };
        assert!(!s.contains(&g));
        s.add(&g);
        assert!(s.contains(&g));
        assert_eq!(s.to_string(), format!("{A}:1-5"));
        s.add(&g);
        assert_eq!(s.to_string(), format!("{A}:1-5"));
        let tagged = Gtid {
            sid: Sid {
                uuid,
                tag: Some("t".into()),
            },
            gno: 4,
        };
        assert!(!s.contains(&tagged));
        s.add(&tagged);
        assert_eq!(s.to_string(), format!("{A}:1-5:t:4"));
        assert_eq!(tagged.to_string(), format!("{A}:t:4"));
    }

    #[test]
    fn positions_are_ordered_by_inclusion() {
        let o = MySqlPositions;
        let p1 = format!("{A}:1-5");
        let p2 = format!("{A}:1-6");
        let p3 = format!("{A}:1-6,{B}:1");
        assert_eq!(o.compare(&p1, &p2).unwrap(), Ordering::Less);
        assert_eq!(o.compare(&p3, &p2).unwrap(), Ordering::Greater);
        assert_eq!(
            o.compare(&p2, &format!("{A}:1-3:4-6")).unwrap(),
            Ordering::Equal
        );
        assert_eq!(o.compare("", &p1).unwrap(), Ordering::Less);
    }

    #[test]
    fn positions_with_errant_transactions_are_not_ordered() {
        // A promoted replica that committed B:1 on its own, and a primary
        // that went on to A:6: neither holds the other.
        let o = MySqlPositions;
        let err = o
            .compare(&format!("{A}:1-5,{B}:1"), &format!("{A}:1-6"))
            .unwrap_err();
        assert!(err.to_string().contains("not ordered"), "{err}");
        // A gap inside one source is not an order either.
        assert!(
            o.compare(&format!("{A}:1-3:5"), &format!("{A}:1-4"))
                .is_err()
        );
    }

    #[test]
    fn an_unreadable_position_is_an_error() {
        assert!(MySqlPositions.compare("mysql-bin.000001:4", "").is_err());
    }
}
