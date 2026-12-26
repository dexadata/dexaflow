//! Per column statistics of a finished Parquet file, in the form an
//! Iceberg manifest records them (column sizes, value and null counts,
//! bounds in Iceberg's single value encoding).
//!
//! Bounds come from the row group statistics the writer computed, so they
//! cost no extra pass over the data. A bound the writer truncated is a
//! valid lower bound but not an upper one, so an inexact maximum is left
//! out. Decimal and fixed columns carry no bounds: their Parquet encoding
//! depends on the precision and an absent bound is always correct.

use dexaflow_engine_core::ColumnStats;
use parquet::data_type::AsBytes;
use parquet::file::metadata::ParquetMetaData;
use parquet::file::statistics::Statistics;

use super::schema::{Primitive, TableSchema};

/// A bound being folded over the row groups of a file.
#[derive(Debug, Clone, Copy, PartialEq, PartialOrd)]
enum Num {
    Bool(bool),
    I32(i32),
    I64(i64),
    F32(f32),
    F64(f64),
}

impl Num {
    fn encode(self) -> Vec<u8> {
        match self {
            Self::Bool(b) => vec![u8::from(b)],
            Self::I32(v) => v.to_le_bytes().to_vec(),
            Self::I64(v) => v.to_le_bytes().to_vec(),
            Self::F32(v) => v.to_le_bytes().to_vec(),
            Self::F64(v) => v.to_le_bytes().to_vec(),
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
enum Bound {
    Num(Num),
    Bytes(Vec<u8>),
}

impl Bound {
    fn encode(self) -> Vec<u8> {
        match self {
            Self::Num(n) => n.encode(),
            Self::Bytes(b) => b,
        }
    }

    /// The smaller (`low`) or larger of two bounds of the same column.
    fn pick(self, other: Self, low: bool) -> Self {
        let keep_self = match (&self, &other) {
            (Self::Num(a), Self::Num(b)) => (a <= b) == low,
            (Self::Bytes(a), Self::Bytes(b)) => (a <= b) == low,
            _ => true,
        };
        if keep_self { self } else { other }
    }
}

/// Lower and upper bound of one row group, or `None` for each side the
/// statistics cannot give exactly enough.
fn bounds(kind: Primitive, stats: &Statistics) -> (Option<Bound>, Option<Bound>) {
    fn num<T: Copy>(
        min: Option<&T>,
        max: Option<&T>,
        wrap: impl Fn(T) -> Num,
    ) -> (Option<Bound>, Option<Bound>) {
        (
            min.map(|v| Bound::Num(wrap(*v))),
            max.map(|v| Bound::Num(wrap(*v))),
        )
    }
    let (low, high) = match (kind, stats) {
        (Primitive::Boolean, Statistics::Boolean(s)) => num(s.min_opt(), s.max_opt(), Num::Bool),
        (Primitive::Int | Primitive::Date, Statistics::Int32(s)) => {
            num(s.min_opt(), s.max_opt(), Num::I32)
        }
        (
            Primitive::Long | Primitive::Time | Primitive::Timestamp | Primitive::Timestamptz,
            Statistics::Int64(s),
        ) => num(s.min_opt(), s.max_opt(), Num::I64),
        (Primitive::Float, Statistics::Float(s)) => num(s.min_opt(), s.max_opt(), Num::F32),
        (Primitive::Double, Statistics::Double(s)) => num(s.min_opt(), s.max_opt(), Num::F64),
        (Primitive::String | Primitive::Binary, Statistics::ByteArray(s)) => (
            s.min_opt().map(|v| Bound::Bytes(v.as_bytes().to_vec())),
            s.max_opt()
                .filter(|_| s.max_is_exact())
                .map(|v| Bound::Bytes(v.as_bytes().to_vec())),
        ),
        _ => (None, None),
    };
    let not_nan = |b: &Bound| match b {
        Bound::Num(Num::F32(v)) => !v.is_nan(),
        Bound::Num(Num::F64(v)) => !v.is_nan(),
        _ => true,
    };
    (low.filter(not_nan), high.filter(not_nan))
}

/// The statistics of every column of the file `meta` describes, numbered
/// by the field ids of `schema`.
pub(crate) fn of(meta: &ParquetMetaData, schema: &TableSchema) -> Vec<ColumnStats> {
    let groups = meta.row_groups();
    let columns = groups
        .first()
        .map_or(0, parquet::file::metadata::RowGroupMetaData::num_columns);
    (0..columns)
        .filter_map(|i| {
            let id = i32::try_from(i + 1).ok()?;
            let kind = schema.kind_of(id)?;
            let mut bytes: u64 = 0;
            let mut values: u64 = 0;
            let mut nulls = Some(0u64);
            // Each side stays known only while every row group knows it.
            let mut lower: Option<Option<Bound>> = None;
            let mut upper: Option<Option<Bound>> = None;
            for g in groups {
                let c = g.column(i);
                bytes = bytes.saturating_add(u64::try_from(c.compressed_size()).unwrap_or(0));
                values = values.saturating_add(u64::try_from(c.num_values()).unwrap_or(0));
                let (lo, hi) = if let Some(s) = c.statistics() {
                    nulls = nulls
                        .zip(s.null_count_opt())
                        .map(|(a, b)| a.saturating_add(b));
                    bounds(kind, s)
                } else {
                    nulls = None;
                    (None, None)
                };
                lower = Some(match lower {
                    None => lo,
                    Some(acc) => acc.zip(lo).map(|(a, b)| a.pick(b, true)),
                });
                upper = Some(match upper {
                    None => hi,
                    Some(acc) => acc.zip(hi).map(|(a, b)| a.pick(b, false)),
                });
            }
            Some(ColumnStats {
                id,
                bytes,
                values,
                nulls,
                lower: lower.flatten().map(Bound::encode),
                upper: upper.flatten().map(Bound::encode),
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{
        ArrayRef, BooleanArray, Date32Array, Decimal128Array, Float32Array, Float64Array,
        Int16Array, Int32Array, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray,
    };
    use arrow_schema::{Field, Schema};
    use parquet::arrow::ArrowWriter;
    use parquet::file::properties::{EnabledStatistics, WriterProperties};

    use super::{Bound, Num, bounds, of};
    use crate::iceberg::schema::Primitive;
    use crate::iceberg::schema::TableSchema;

    fn write(
        batches: &[RecordBatch],
        props: WriterProperties,
    ) -> parquet::file::metadata::ParquetMetaData {
        let schema = batches[0].schema();
        let (_, stamped) = TableSchema::of(&schema).unwrap_or_else(|e| unreachable!("{e}"));
        let mut w = ArrowWriter::try_new(Vec::new(), stamped.clone(), Some(props))
            .unwrap_or_else(|e| unreachable!("{e}"));
        for b in batches {
            let b = RecordBatch::try_new(stamped.clone(), b.columns().to_vec())
                .unwrap_or_else(|e| unreachable!("{e}"));
            w.write(&b).unwrap_or_else(|e| unreachable!("{e}"));
            w.flush().unwrap_or_else(|e| unreachable!("{e}"));
        }
        w.finish().unwrap_or_else(|e| unreachable!("{e}"))
    }

    fn batch(cols: Vec<(&str, ArrayRef)>) -> RecordBatch {
        let fields: Vec<Field> = cols
            .iter()
            .map(|(n, a)| Field::new(*n, a.data_type().clone(), true))
            .collect();
        RecordBatch::try_new(
            Arc::new(Schema::new(fields)),
            cols.into_iter().map(|(_, a)| a).collect(),
        )
        .unwrap_or_else(|e| unreachable!("{e}"))
    }

    #[test]
    #[allow(clippy::too_many_lines, reason = "one table of every type")]
    fn bounds_fold_over_row_groups_in_iceberg_encoding() {
        let first = batch(vec![
            (
                "b",
                Arc::new(BooleanArray::from(vec![Some(true), None])) as ArrayRef,
            ),
            ("i", Arc::new(Int16Array::from(vec![Some(5), Some(-3)]))),
            ("l", Arc::new(Int64Array::from(vec![10, 20]))),
            ("f", Arc::new(Float32Array::from(vec![1.5, 2.5]))),
            ("d", Arc::new(Float64Array::from(vec![f64::NAN, -1.0]))),
            ("dt", Arc::new(Date32Array::from(vec![100, 200]))),
            ("s", Arc::new(StringArray::from(vec![Some("m"), None]))),
            ("ts", Arc::new(TimestampMicrosecondArray::from(vec![7, 9]))),
            (
                "dec",
                Arc::new(
                    Decimal128Array::from(vec![1, 2])
                        .with_precision_and_scale(10, 2)
                        .unwrap_or_else(|e| unreachable!("{e}")),
                ),
            ),
        ]);
        let second = batch(vec![
            (
                "b",
                Arc::new(BooleanArray::from(vec![Some(false), Some(true)])) as ArrayRef,
            ),
            ("i", Arc::new(Int16Array::from(vec![Some(9), None]))),
            ("l", Arc::new(Int64Array::from(vec![-1, 4]))),
            ("f", Arc::new(Float32Array::from(vec![0.5, 9.0]))),
            ("d", Arc::new(Float64Array::from(vec![3.0, 2.0]))),
            ("dt", Arc::new(Date32Array::from(vec![50, 60]))),
            ("s", Arc::new(StringArray::from(vec![Some("a"), Some("z")]))),
            (
                "ts",
                Arc::new(TimestampMicrosecondArray::from(vec![1, 100])),
            ),
            (
                "dec",
                Arc::new(
                    Decimal128Array::from(vec![3, 4])
                        .with_precision_and_scale(10, 2)
                        .unwrap_or_else(|e| unreachable!("{e}")),
                ),
            ),
        ]);
        let schema = TableSchema::of(&first.schema())
            .unwrap_or_else(|e| unreachable!("{e}"))
            .0;
        let meta = write(&[first, second], WriterProperties::builder().build());
        assert_eq!(meta.num_row_groups(), 2);
        let stats = of(&meta, &schema);
        assert_eq!(stats.len(), 9);
        let lo = |i: usize| stats[i].lower.clone();
        let hi = |i: usize| stats[i].upper.clone();
        assert_eq!((lo(0), hi(0)), (Some(vec![0]), Some(vec![1])));
        assert_eq!(
            (lo(1), hi(1)),
            (
                Some((-3i32).to_le_bytes().to_vec()),
                Some(9i32.to_le_bytes().to_vec())
            )
        );
        assert_eq!(
            (lo(2), hi(2)),
            (
                Some((-1i64).to_le_bytes().to_vec()),
                Some(20i64.to_le_bytes().to_vec())
            )
        );
        assert_eq!(
            (lo(3), hi(3)),
            (
                Some(0.5f32.to_le_bytes().to_vec()),
                Some(9.0f32.to_le_bytes().to_vec())
            )
        );
        assert_eq!(
            (lo(4), hi(4)),
            (
                Some((-1.0f64).to_le_bytes().to_vec()),
                Some(3.0f64.to_le_bytes().to_vec())
            )
        );
        assert_eq!(
            (lo(5), hi(5)),
            (
                Some(50i32.to_le_bytes().to_vec()),
                Some(200i32.to_le_bytes().to_vec())
            )
        );
        assert_eq!((lo(6), hi(6)), (Some(b"a".to_vec()), Some(b"z".to_vec())));
        assert_eq!(
            (lo(7), hi(7)),
            (
                Some(1i64.to_le_bytes().to_vec()),
                Some(100i64.to_le_bytes().to_vec())
            )
        );
        assert_eq!((lo(8), hi(8)), (None, None), "decimal carries no bounds");
        let ids: Vec<i32> = stats.iter().map(|s| s.id).collect();
        assert_eq!(ids, (1..=9).collect::<Vec<i32>>());
        assert_eq!(stats[0].nulls, Some(1));
        assert_eq!(stats[1].nulls, Some(1));
        assert_eq!(stats[2].nulls, Some(0));
        assert!(stats.iter().all(|s| s.values == 4 && s.bytes > 0));
    }

    #[test]
    fn an_inexact_maximum_is_left_out_and_the_minimum_kept() {
        let long = "x".repeat(100);
        let b = batch(vec![(
            "s",
            Arc::new(StringArray::from(vec!["a", long.as_str()])) as ArrayRef,
        )]);
        let schema = TableSchema::of(&b.schema())
            .unwrap_or_else(|e| unreachable!("{e}"))
            .0;
        let props = WriterProperties::builder()
            .set_statistics_truncate_length(Some(8))
            .build();
        let stats = of(&write(&[b], props), &schema);
        assert_eq!(stats[0].lower, Some(b"a".to_vec()));
        assert_eq!(stats[0].upper, None);
    }

    #[test]
    fn a_row_group_without_statistics_unknows_bounds_and_nulls() {
        let b = batch(vec![(
            "i",
            Arc::new(Int32Array::from(vec![1, 2])) as ArrayRef,
        )]);
        let schema = TableSchema::of(&b.schema())
            .unwrap_or_else(|e| unreachable!("{e}"))
            .0;
        let props = WriterProperties::builder()
            .set_statistics_enabled(EnabledStatistics::None)
            .build();
        let stats = of(&write(&[b], props), &schema);
        assert_eq!(stats.len(), 1);
        assert_eq!(
            (
                stats[0].lower.clone(),
                stats[0].upper.clone(),
                stats[0].nulls
            ),
            (None, None, None)
        );
        assert_eq!(stats[0].values, 2);
    }

    #[test]
    fn a_column_the_schema_lacks_is_skipped() {
        let b = batch(vec![("i", Arc::new(Int32Array::from(vec![1])) as ArrayRef)]);
        let meta = write(&[b], WriterProperties::builder().build());
        let empty = TableSchema::of(&Schema::new(Vec::<Field>::new()))
            .unwrap_or_else(|e| unreachable!("{e}"))
            .0;
        assert_eq!(of(&meta, &empty).len(), 0);
    }

    #[test]
    fn a_nan_bound_is_left_out_on_its_side_only() {
        use parquet::file::statistics::Statistics;
        let f = Statistics::float(Some(f32::NAN), Some(2.0), None, Some(0), false);
        assert_eq!(
            bounds(Primitive::Float, &f),
            (None, Some(Bound::Num(Num::F32(2.0))))
        );
        let d = Statistics::double(Some(-1.0), Some(f64::NAN), None, Some(0), false);
        assert_eq!(
            bounds(Primitive::Double, &d),
            (Some(Bound::Num(Num::F64(-1.0))), None)
        );
        let i = Statistics::int32(Some(1), Some(3), None, Some(0), false);
        assert_eq!(
            bounds(Primitive::Float, &i),
            (None, None),
            "statistics of another physical type give no bound"
        );
    }

    #[test]
    fn pick_keeps_the_smaller_or_larger_side() {
        let a = Bound::Num(Num::I64(1));
        let b = Bound::Num(Num::I64(2));
        assert_eq!(a.clone().pick(b.clone(), true), a);
        assert_eq!(a.clone().pick(b.clone(), false), b);
        assert_eq!(b.clone().pick(a.clone(), true), a);
        assert_eq!(a.clone().pick(a.clone(), false), a);
        let x = Bound::Bytes(b"ab".to_vec());
        let y = Bound::Bytes(b"b".to_vec());
        assert_eq!(x.clone().pick(y.clone(), true), x);
        assert_eq!(x.clone().pick(y.clone(), false), y);
        assert_eq!(
            a.clone().pick(x.clone(), true),
            a,
            "mixed sides keep the first"
        );
    }
}
