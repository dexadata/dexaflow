//! The pure decisions of a plan: which listed objects belong to the
//! dataset, which fall in the window, and how they are cut into splits.

use std::ops::Range;

use dexaflow_source_contract::CursorValue;
use serde::{Deserialize, Serialize};

use crate::error::{Error, Result};

/// The format of a dataset's files.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FileKind {
    /// Parquet.
    Parquet,
    /// CSV.
    Csv,
}

impl FileKind {
    /// The format of a file by its extension, if it is a data file.
    ///
    /// # Errors
    ///
    /// `InvalidRequest` for compressed CSV, which is not read yet.
    // The name is lowercased first, so the extension checks ignore case.
    #[allow(clippy::case_sensitive_file_extension_comparisons)]
    pub fn of(path: &str) -> Result<Option<Self>> {
        let name = path.rsplit('/').next().unwrap_or(path).to_ascii_lowercase();
        let compressed = [".gz", ".zst", ".bz2", ".xz", ".lz4", ".snappy", ".zip"];
        if let Some(c) = compressed.iter().find(|c| name.ends_with(*c)) {
            let stem = &name[..name.len() - c.len()];
            if stem.ends_with(".csv") || stem.ends_with(".tsv") {
                return Err(Error::InvalidRequest(format!(
                    "{path}: compressed CSV is not read yet; store it uncompressed or as Parquet"
                )));
            }
        }
        Ok(if name.ends_with(".parquet") || name.ends_with(".parq") {
            Some(Self::Parquet)
        } else if name.ends_with(".csv") || name.ends_with(".tsv") {
            Some(Self::Csv)
        } else {
            None
        })
    }
}

/// Whether a path under `prefix` is hidden: a segment after the prefix
/// starts with `_` or `.`, as `_SUCCESS`, `_delta_log/` or `.tmp` files of
/// writers do.
#[must_use]
pub fn hidden(prefix: &str, path: &str) -> bool {
    let rest = path.strip_prefix(prefix).unwrap_or(path);
    rest.split('/')
        .filter(|s| !s.is_empty())
        .any(|s| s.starts_with('_') || s.starts_with('.'))
}

/// Checks that a visible object is a file of the dataset's format: any other
/// file under the prefix fails the plan, because skipping it would drop
/// data silently.
///
/// # Errors
///
/// `InvalidRequest` naming the file.
pub fn check_kind(path: &str, want: FileKind) -> Result<()> {
    match FileKind::of(path)? {
        Some(k) if k == want => Ok(()),
        _ => Err(Error::InvalidRequest(format!(
            "{path} is not a {} file; move it out of the dataset or prefix its name with _",
            match want {
                FileKind::Parquet => "Parquet",
                FileKind::Csv => "CSV",
            }
        ))),
    }
}

/// Whether a last modified time falls in a window `(lower, upper]`.
#[must_use]
pub fn in_window(modified: i64, lower: Option<CursorValue>, upper: CursorValue) -> bool {
    let m = CursorValue::TimestampTz(modified);
    lower.is_none_or(|l| m > l) && m <= upper
}

/// A piece of one object a split reads: a whole CSV file, or a range of row
/// groups of a Parquet file.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Part {
    /// Index of the object in the plan.
    pub object: usize,
    /// Row groups, for Parquet.
    pub row_groups: Option<Range<usize>>,
    /// Bytes the part reads from the store.
    pub bytes: u64,
}

/// The unit of work a reader takes: parts read one after the other.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Split {
    /// Parts in read order.
    pub parts: Vec<Part>,
}

impl Split {
    /// Bytes the split reads.
    #[must_use]
    pub fn bytes(&self) -> u64 {
        self.parts.iter().map(|p| p.bytes).sum()
    }
}

/// Cuts the row groups of one Parquet file, given their sizes, into ranges of
/// at most `target` bytes each (a row group larger than `target` makes a
/// range of its own). O(row groups).
#[must_use]
pub fn row_group_ranges(sizes: &[u64], target: u64) -> Vec<(Range<usize>, u64)> {
    let mut out = Vec::new();
    let (mut start, mut acc) = (0, 0u64);
    for (i, s) in sizes.iter().enumerate() {
        if i > start && acc + s > target {
            out.push((start..i, acc));
            (start, acc) = (i, 0);
        }
        acc += s;
    }
    if start < sizes.len() {
        out.push((start..sizes.len(), acc));
    }
    out
}

/// Packs parts into splits of at most `target` bytes, in order (next fit):
/// small files share a split, so a dataset of many small files does not
/// become one task per file. O(parts).
#[must_use]
pub fn pack(parts: Vec<Part>, target: u64) -> Vec<Split> {
    let mut out: Vec<Split> = Vec::new();
    let mut acc = 0u64;
    for p in parts {
        match out.last_mut() {
            Some(s) if acc + p.bytes <= target => {
                acc += p.bytes;
                s.parts.push(p);
            }
            _ => {
                acc = p.bytes;
                out.push(Split { parts: vec![p] });
            }
        }
    }
    out
}

/// Rows per batch for a row group of `bytes` decoded bytes and `rows` rows,
/// so a batch stays near the byte limit: at least one, at most `max_rows`.
#[must_use]
pub fn rows_per_batch(bytes: u64, rows: u64, limit_bytes: usize, max_rows: usize) -> usize {
    if rows == 0 || bytes == 0 {
        return max_rows.max(1);
    }
    let per_row = bytes.div_ceil(rows).max(1);
    let fit = u64::try_from(limit_bytes).unwrap_or(u64::MAX) / per_row;
    usize::try_from(fit)
        .unwrap_or(usize::MAX)
        .clamp(1, max_rows.max(1))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn files_are_known_by_extension() {
        assert_eq!(
            FileKind::of("a/b.parquet").unwrap(),
            Some(FileKind::Parquet)
        );
        assert_eq!(FileKind::of("a/b.PARQ").unwrap(), Some(FileKind::Parquet));
        assert_eq!(FileKind::of("a/b.csv").unwrap(), Some(FileKind::Csv));
        assert_eq!(FileKind::of("b.tsv").unwrap(), Some(FileKind::Csv));
        assert_eq!(FileKind::of("a/b.json").unwrap(), None);
        assert_eq!(FileKind::of("a.csv/b").unwrap(), None);
        assert_eq!(FileKind::of("a/b.gz").unwrap(), None);
        for c in ["x.csv.gz", "x.CSV.ZST", "x.tsv.bz2", "x.csv.zip"] {
            assert!(FileKind::of(c).is_err(), "{c}");
        }
        assert!(check_kind("a.parquet", FileKind::Parquet).is_ok());
        let e = check_kind("a.csv", FileKind::Parquet)
            .unwrap_err()
            .to_string();
        assert!(e.contains("a.csv is not a Parquet file"), "{e}");
        let e = check_kind("a.txt", FileKind::Csv).unwrap_err().to_string();
        assert!(e.contains("not a CSV file"), "{e}");
    }

    #[test]
    fn writer_markers_are_hidden() {
        assert!(hidden("d/", "d/_SUCCESS"));
        assert!(hidden("d/", "d/.part-0.tmp"));
        assert!(hidden("d/", "d/_temporary/0/x.parquet"));
        assert!(hidden("d/", "d/y=1/.x.crc"));
        assert!(!hidden("d/", "d/y=1/x.parquet"));
        assert!(!hidden("_d/", "_d/x.parquet"));
        assert!(!hidden("", "d/x_y.parquet"));
    }

    #[test]
    fn windows_exclude_the_bottom_and_include_the_top() {
        let up = CursorValue::TimestampTz(10);
        assert!(in_window(10, None, up));
        assert!(!in_window(11, None, up));
        assert!(in_window(6, Some(CursorValue::TimestampTz(5)), up));
        assert!(!in_window(5, Some(CursorValue::TimestampTz(5)), up));
    }

    #[test]
    fn row_groups_are_cut_by_size() {
        assert_eq!(row_group_ranges(&[], 10), vec![]);
        assert_eq!(row_group_ranges(&[4, 4, 4], 10), vec![(0..2, 8), (2..3, 4)]);
        assert_eq!(row_group_ranges(&[5, 5], 10), vec![(0..2, 10)]);
        assert_eq!(row_group_ranges(&[20, 1], 10), vec![(0..1, 20), (1..2, 1)]);
        assert_eq!(row_group_ranges(&[1, 20], 10), vec![(0..1, 1), (1..2, 20)]);
    }

    #[test]
    fn small_parts_share_a_split() {
        let p = |object, bytes| Part {
            object,
            row_groups: None,
            bytes,
        };
        let s = pack(
            vec![p(0, 3), p(1, 3), p(2, 4), p(3, 2), p(4, 20), p(5, 1)],
            10,
        );
        let shape: Vec<Vec<usize>> = s
            .iter()
            .map(|s| s.parts.iter().map(|p| p.object).collect())
            .collect();
        assert_eq!(shape, vec![vec![0, 1, 2], vec![3], vec![4], vec![5]]);
        assert_eq!(s[0].bytes(), 10);
        assert_eq!(pack(vec![], 10), vec![]);
    }

    #[test]
    fn batches_stay_near_the_byte_limit() {
        assert_eq!(rows_per_batch(1000, 10, 500, 1000), 5);
        assert_eq!(rows_per_batch(1001, 10, 500, 1000), 4);
        assert_eq!(rows_per_batch(1000, 10, 50, 1000), 1);
        assert_eq!(rows_per_batch(1000, 10, 1 << 20, 64), 64);
        assert_eq!(rows_per_batch(0, 0, 10, 64), 64);
        assert_eq!(rows_per_batch(10, 0, 10, 0), 1);
    }
}
