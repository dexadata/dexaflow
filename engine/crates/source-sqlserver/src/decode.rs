//! TDS values into Arrow record batches.
//!
//! A [`RowDecoder`] takes the rows of one split as the driver decodes them
//! from the wire and appends each value to the builder of its column, by
//! the decoder the plan fixed. A batch is closed at the row or byte limit
//! of [`BatchLimits`]. O(1) per value, no allocation per value beyond the
//! driver's own.
//!
//! Times are counted the way TDS sends them and converted with integer
//! arithmetic: `date` and `datetime2` in days from 0001-01-01 and ticks of
//! the column's scale, `datetime` in days from 1900-01-01 and 1/300 s,
//! `smalldatetime` in days from 1900-01-01 and minutes, `datetimeoffset` as
//! its UTC `datetime2`. Ticks finer than a microsecond are truncated
//! (floor), never rounded.

use std::sync::Arc;

use arrow_array::builder::{
    ArrayBuilder, BinaryBuilder, BooleanBuilder, Date32Builder, Decimal128Builder,
    FixedSizeBinaryBuilder, Float32Builder, Float64Builder, Int16Builder, Int32Builder,
    Int64Builder, StringBuilder, Time64MicrosecondBuilder, TimestampMicrosecondBuilder,
    UInt8Builder,
};
use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::SchemaRef;
use dexaflow_source_contract::BatchLimits;
use tiberius::ColumnData;
use tiberius::time::{Date, DateTime, DateTime2, SmallDateTime, Time};

use crate::error::{Error, Result};
use crate::types::{Decoder, PlannedColumn, arrow_schema};

/// Days from 0001-01-01 to 1970-01-01.
const DAYS_0001_TO_1970: i64 = 719_162;
/// Days from 1900-01-01 to 1970-01-01.
const DAYS_1900_TO_1970: i64 = 25_567;
/// Microseconds in a day.
const MICROS_PER_DAY: i64 = 86_400_000_000;

/// Microseconds since midnight of a `time` of any scale, truncated.
#[must_use]
pub fn time_micros(t: Time) -> i64 {
    let ticks = i64::try_from(t.increments()).unwrap_or(i64::MAX);
    let scale = u32::from(t.scale());
    if scale <= 6 {
        ticks.saturating_mul(10_i64.pow(6 - scale))
    } else {
        // Scale 7, the only one past 6: 100 ns ticks.
        ticks.div_euclid(10)
    }
}

/// Days since 1970-01-01 of a `date`.
#[must_use]
pub fn date_days(d: Date) -> i64 {
    i64::from(d.days()) - DAYS_0001_TO_1970
}

/// Microseconds since 1970-01-01 of a `datetime2` (or the UTC part of a
/// `datetimeoffset`), truncated.
#[must_use]
pub fn datetime2_micros(dt: DateTime2) -> i64 {
    date_days(dt.date()) * MICROS_PER_DAY + time_micros(dt.time())
}

/// Microseconds since 1970-01-01 of a `datetime`, truncated from 1/300 s.
#[must_use]
pub fn datetime_micros(dt: DateTime) -> i64 {
    let days = i64::from(dt.days()) - DAYS_1900_TO_1970;
    let frac = i64::from(dt.seconds_fragments()) * 10_000 / 3;
    days * MICROS_PER_DAY + frac
}

/// Microseconds since 1970-01-01 of a `smalldatetime`.
#[must_use]
pub fn smalldatetime_micros(dt: SmallDateTime) -> i64 {
    let days = i64::from(dt.days()) - DAYS_1900_TO_1970;
    days * MICROS_PER_DAY + i64::from(dt.seconds_fragments()) * 60_000_000
}

enum Builder {
    Bool(BooleanBuilder),
    UInt8(UInt8Builder),
    Int16(Int16Builder),
    Int32(Int32Builder),
    Int64(Int64Builder),
    Float32(Float32Builder),
    Float64(Float64Builder),
    Decimal(Decimal128Builder, u8),
    Date(Date32Builder),
    Timestamp(TimestampMicrosecondBuilder),
    Time(Time64MicrosecondBuilder),
    Text(StringBuilder),
    Uuid(FixedSizeBinaryBuilder),
    Binary(BinaryBuilder),
}

impl Builder {
    fn new(decoder: Decoder) -> Self {
        match decoder {
            Decoder::Bool => Self::Bool(BooleanBuilder::new()),
            Decoder::UInt8 => Self::UInt8(UInt8Builder::new()),
            Decoder::Int16 => Self::Int16(Int16Builder::new()),
            Decoder::Int32 => Self::Int32(Int32Builder::new()),
            Decoder::Int64 => Self::Int64(Int64Builder::new()),
            Decoder::Float32 => Self::Float32(Float32Builder::new()),
            Decoder::Float64 => Self::Float64(Float64Builder::new()),
            Decoder::Decimal { precision, scale } => Self::Decimal(
                Decimal128Builder::new()
                    .with_precision_and_scale(precision, scale)
                    .unwrap_or_default(),
                u8::try_from(scale).unwrap_or(0),
            ),
            Decoder::Date => Self::Date(Date32Builder::new()),
            Decoder::DateTime => Self::Timestamp(TimestampMicrosecondBuilder::new()),
            Decoder::DateTimeOffset => {
                Self::Timestamp(TimestampMicrosecondBuilder::new().with_timezone("UTC"))
            }
            Decoder::Time => Self::Time(Time64MicrosecondBuilder::new()),
            Decoder::Text | Decoder::Json => Self::Text(StringBuilder::new()),
            Decoder::Uuid => Self::Uuid(FixedSizeBinaryBuilder::new(16)),
            Decoder::Binary => Self::Binary(BinaryBuilder::new()),
        }
    }

    fn finish(&mut self) -> ArrayRef {
        match self {
            Self::Bool(b) => Arc::new(b.finish()),
            Self::UInt8(b) => Arc::new(b.finish()),
            Self::Int16(b) => Arc::new(b.finish()),
            Self::Int32(b) => Arc::new(b.finish()),
            Self::Int64(b) => Arc::new(b.finish()),
            Self::Float32(b) => Arc::new(b.finish()),
            Self::Float64(b) => Arc::new(b.finish()),
            Self::Decimal(b, _) => Arc::new(b.finish()),
            Self::Date(b) => Arc::new(b.finish()),
            Self::Timestamp(b) => Arc::new(b.finish()),
            Self::Time(b) => Arc::new(b.finish()),
            Self::Text(b) => Arc::new(b.finish()),
            Self::Uuid(b) => Arc::new(b.finish()),
            Self::Binary(b) => Arc::new(b.finish()),
        }
    }

    fn len(&self) -> usize {
        match self {
            Self::Bool(b) => b.len(),
            Self::UInt8(b) => b.len(),
            Self::Int16(b) => b.len(),
            Self::Int32(b) => b.len(),
            Self::Int64(b) => b.len(),
            Self::Float32(b) => b.len(),
            Self::Float64(b) => b.len(),
            Self::Decimal(b, _) => b.len(),
            Self::Date(b) => b.len(),
            Self::Timestamp(b) => b.len(),
            Self::Time(b) => b.len(),
            Self::Text(b) => b.len(),
            Self::Uuid(b) => b.len(),
            Self::Binary(b) => b.len(),
        }
    }

    /// Appends one value; returns its size in bytes, or why it does not
    /// fit the column.
    fn push(&mut self, v: ColumnData<'_>) -> std::result::Result<usize, String> {
        let wrong = |v: &ColumnData<'_>| format!("the server sent {v:?} for this column");
        match (self, v) {
            (Self::Bool(b), ColumnData::Bit(v)) => {
                b.append_option(v);
                Ok(1)
            }
            (Self::UInt8(b), ColumnData::U8(v)) => {
                b.append_option(v);
                Ok(1)
            }
            (Self::Int16(b), ColumnData::I16(v)) => {
                b.append_option(v);
                Ok(2)
            }
            (Self::Int32(b), ColumnData::I32(v)) => {
                b.append_option(v);
                Ok(4)
            }
            (Self::Int64(b), ColumnData::I64(v)) => {
                b.append_option(v);
                Ok(8)
            }
            (Self::Float32(b), ColumnData::F32(v)) => {
                b.append_option(v);
                Ok(4)
            }
            (Self::Float64(b), ColumnData::F64(v)) => {
                b.append_option(v);
                Ok(8)
            }
            (Self::Decimal(b, scale), ColumnData::Numeric(v)) => {
                match v {
                    Some(n) if n.scale() != *scale => {
                        return Err(format!(
                            "a decimal of scale {} in a column of scale {scale}",
                            n.scale()
                        ));
                    }
                    Some(n) => b.append_value(n.value()),
                    None => b.append_null(),
                }
                Ok(16)
            }
            (Self::Date(b), ColumnData::Date(v)) => {
                match v {
                    Some(d) => b.append_value(
                        i32::try_from(date_days(d)).map_err(|_| "date out of range".to_owned())?,
                    ),
                    None => b.append_null(),
                }
                Ok(4)
            }
            (Self::Timestamp(b), ColumnData::DateTime2(v)) => {
                b.append_option(v.map(datetime2_micros));
                Ok(8)
            }
            (Self::Timestamp(b), ColumnData::DateTimeOffset(v)) => {
                b.append_option(v.map(|o| datetime2_micros(o.datetime2())));
                Ok(8)
            }
            (Self::Timestamp(b), ColumnData::DateTime(v)) => {
                b.append_option(v.map(datetime_micros));
                Ok(8)
            }
            (Self::Timestamp(b), ColumnData::SmallDateTime(v)) => {
                b.append_option(v.map(smalldatetime_micros));
                Ok(8)
            }
            (Self::Time(b), ColumnData::Time(v)) => {
                b.append_option(v.map(time_micros));
                Ok(8)
            }
            (Self::Text(b), ColumnData::String(v)) => {
                let n = v.as_ref().map_or(0, |s| s.len());
                b.append_option(v);
                Ok(n)
            }
            (Self::Text(b), ColumnData::Xml(v)) => {
                let s = v.map(|x| x.into_owned().into_string());
                let n = s.as_ref().map_or(0, String::len);
                b.append_option(s);
                Ok(n)
            }
            (Self::Uuid(b), ColumnData::Guid(v)) => {
                match v {
                    Some(g) => b
                        .append_value(g.as_bytes())
                        .map_err(|e| format!("uuid: {e}"))?,
                    None => b.append_null(),
                }
                Ok(16)
            }
            (Self::Binary(b), ColumnData::Binary(v)) => {
                let n = v.as_ref().map_or(0, |s| s.len());
                b.append_option(v);
                Ok(n)
            }
            (_, v) => Err(wrong(&v)),
        }
    }
}

/// Builds the batches of one split.
pub struct RowDecoder {
    schema: SchemaRef,
    columns: Vec<(String, bool)>,
    builders: Vec<Builder>,
    limits: BatchLimits,
    bytes: usize,
    rows: u64,
}

impl RowDecoder {
    /// A decoder of the plan's columns.
    #[must_use]
    pub fn new(columns: &[PlannedColumn], limits: BatchLimits) -> Self {
        Self {
            schema: arrow_schema(columns),
            columns: columns
                .iter()
                .map(|c| (c.name.clone(), c.nullable))
                .collect(),
            builders: columns.iter().map(|c| Builder::new(c.decoder)).collect(),
            limits,
            bytes: 0,
            rows: 0,
        }
    }

    /// The schema of every batch.
    #[must_use]
    pub fn schema(&self) -> SchemaRef {
        SchemaRef::clone(&self.schema)
    }

    /// Rows decoded so far, in every batch.
    #[must_use]
    pub fn rows(&self) -> u64 {
        self.rows
    }

    /// Appends one row. Returns whether the batch reached a limit.
    ///
    /// # Errors
    ///
    /// [`Error::Value`] for a value the column cannot hold, or a column
    /// count that is not the plan's.
    pub fn push(&mut self, row: tiberius::Row) -> Result<bool> {
        if row.len() != self.builders.len() {
            return Err(Error::Protocol(format!(
                "a row of {} values for {} columns",
                row.len(),
                self.builders.len()
            )));
        }
        for (i, value) in row.into_iter().enumerate() {
            let (name, nullable) = &self.columns[i];
            let is_null = is_null(&value);
            if is_null && !nullable {
                return Err(Error::Value {
                    column: name.clone(),
                    row: self.rows,
                    reason: "null in a column the plan read as NOT NULL".into(),
                });
            }
            let n = self.builders[i]
                .push(value)
                .map_err(|reason| Error::Value {
                    column: name.clone(),
                    row: self.rows,
                    reason,
                })?;
            self.bytes += n;
        }
        self.rows += 1;
        let len = self.builders.first().map_or(0, Builder::len);
        Ok(len >= self.limits.rows || self.bytes >= self.limits.bytes)
    }

    /// The batch of the rows pushed since the last one, `None` when there
    /// are none.
    ///
    /// # Errors
    ///
    /// When the arrays do not make a batch of the schema, which is a bug.
    pub fn finish(&mut self) -> Result<Option<RecordBatch>> {
        if self.builders.first().is_none_or(|b| b.len() == 0) {
            return Ok(None);
        }
        self.bytes = 0;
        let arrays: Vec<ArrayRef> = self.builders.iter_mut().map(Builder::finish).collect();
        RecordBatch::try_new(SchemaRef::clone(&self.schema), arrays)
            .map(Some)
            .map_err(|e| Error::Protocol(format!("batch: {e}")))
    }
}

fn is_null(v: &ColumnData<'_>) -> bool {
    match v {
        ColumnData::U8(x) => x.is_none(),
        ColumnData::I16(x) => x.is_none(),
        ColumnData::I32(x) => x.is_none(),
        ColumnData::I64(x) => x.is_none(),
        ColumnData::F32(x) => x.is_none(),
        ColumnData::F64(x) => x.is_none(),
        ColumnData::Bit(x) => x.is_none(),
        ColumnData::String(x) => x.is_none(),
        ColumnData::Guid(x) => x.is_none(),
        ColumnData::Binary(x) => x.is_none(),
        ColumnData::Numeric(x) => x.is_none(),
        ColumnData::Xml(x) => x.is_none(),
        ColumnData::DateTime(x) => x.is_none(),
        ColumnData::SmallDateTime(x) => x.is_none(),
        ColumnData::Time(x) => x.is_none(),
        ColumnData::Date(x) => x.is_none(),
        ColumnData::DateTime2(x) => x.is_none(),
        ColumnData::DateTimeOffset(x) => x.is_none(),
    }
}

#[cfg(test)]
mod tests {
    use std::borrow::Cow;

    use arrow_array::{Array, Decimal128Array, StringArray, TimestampMicrosecondArray};
    use tiberius::numeric::Numeric;
    use tiberius::time::DateTimeOffset;

    use super::*;
    use crate::types::ReadAs;

    fn planned(name: &str, decoder: Decoder, nullable: bool) -> PlannedColumn {
        PlannedColumn {
            name: name.into(),
            source_type: "t".into(),
            nullable,
            read: ReadAs::Column,
            cast: None,
            decoder,
            truncated: false,
        }
    }

    fn row(values: Vec<ColumnData<'static>>) -> tiberius::Row {
        let mut b = tiberius::Row::builder();
        for (i, v) in values.into_iter().enumerate() {
            b = b.column(format!("c{i}"), tiberius::ColumnType::Null, v);
        }
        b.build()
    }

    #[test]
    fn times_count_from_their_own_epochs() {
        assert_eq!(date_days(Date::new(719_162)), 0, "1970-01-01");
        assert_eq!(date_days(Date::new(0)), -719_162, "0001-01-01");
        assert_eq!(time_micros(Time::new(1, 0)), 1_000_000);
        assert_eq!(
            time_micros(Time::new(1_234_567, 7)),
            123_456,
            "truncated, not rounded"
        );
        assert_eq!(time_micros(Time::new(9, 7)), 0);
        assert_eq!(time_micros(Time::new(15, 1)), 1_500_000);
        // datetime counts 1/300 s: 1 tick is 3333.33 us, truncated.
        assert_eq!(datetime_micros(DateTime::new(25_567, 1)), 3_333);
        assert_eq!(datetime_micros(DateTime::new(25_567, 300)), 1_000_000);
        assert_eq!(
            datetime_micros(DateTime::new(0, 0)),
            -25_567 * MICROS_PER_DAY
        );
        assert_eq!(
            smalldatetime_micros(SmallDateTime::new(25_567, 61)),
            61 * 60_000_000
        );
        // 9999-12-31 23:59:59.9999999 stays on its day.
        let last = DateTime2::new(Date::new(3_652_058), Time::new(863_999_999_999, 7));
        assert_eq!(
            crate::sql::datetime_text(datetime2_micros(last)),
            "9999-12-31 23:59:59.999999"
        );
    }

    #[test]
    fn rows_become_batches_at_the_limits() {
        let cols = [
            planned("id", Decoder::Int32, false),
            planned("s", Decoder::Text, true),
        ];
        let mut d = RowDecoder::new(
            &cols,
            BatchLimits {
                rows: 2,
                bytes: 1 << 20,
            },
        );
        assert!(d.finish().unwrap().is_none());
        assert!(
            !d.push(row(vec![
                ColumnData::I32(Some(1)),
                ColumnData::String(None)
            ]))
            .unwrap()
        );
        assert!(
            d.push(row(vec![
                ColumnData::I32(Some(2)),
                ColumnData::String(Some(Cow::Borrowed("é")))
            ]))
            .unwrap()
        );
        let b = d.finish().unwrap().unwrap();
        assert_eq!(b.num_rows(), 2);
        let s = b.column(1).as_any().downcast_ref::<StringArray>().unwrap();
        assert!(s.is_null(0));
        assert_eq!(s.value(1), "é");
        assert_eq!(d.rows(), 2);
        assert!(d.finish().unwrap().is_none());

        let mut small = RowDecoder::new(
            &cols,
            BatchLimits {
                rows: 100,
                bytes: 3,
            },
        );
        assert!(
            small
                .push(row(vec![
                    ColumnData::I32(Some(1)),
                    ColumnData::String(Some(Cow::Borrowed("ab")))
                ]))
                .unwrap(),
            "4 + 2 bytes passes a 3 byte limit"
        );
    }

    #[test]
    fn values_land_in_their_arrow_types() {
        let cols = [
            planned(
                "d",
                Decoder::Decimal {
                    precision: 19,
                    scale: 4,
                },
                true,
            ),
            planned("o", Decoder::DateTimeOffset, true),
            planned("g", Decoder::Uuid, true),
        ];
        let mut d = RowDecoder::new(&cols, BatchLimits::default());
        let utc = DateTime2::new(Date::new(719_162), Time::new(10, 0));
        d.push(row(vec![
            ColumnData::Numeric(Some(Numeric::new_with_scale(123_456, 4))),
            ColumnData::DateTimeOffset(Some(DateTimeOffset::new(utc, 120))),
            ColumnData::Guid(Some(tiberius::Uuid::from_bytes([7; 16]))),
        ]))
        .unwrap();
        let b = d.finish().unwrap().unwrap();
        let dec = b
            .column(0)
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .unwrap();
        assert_eq!(dec.value_as_string(0), "12.3456");
        let ts = b
            .column(1)
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .unwrap();
        assert_eq!(ts.value(0), 10_000_000, "the UTC instant, offset dropped");
        assert_eq!(ts.timezone(), Some("UTC"));
        assert_eq!(
            b.column(2).data_type(),
            &arrow_schema::DataType::FixedSizeBinary(16)
        );
    }

    #[test]
    fn bad_values_name_column_and_row() {
        let cols = [
            planned("id", Decoder::Int32, false),
            planned(
                "d",
                Decoder::Decimal {
                    precision: 10,
                    scale: 2,
                },
                true,
            ),
        ];
        let mut d = RowDecoder::new(&cols, BatchLimits::default());
        let e = d
            .push(row(vec![ColumnData::I32(None), ColumnData::Numeric(None)]))
            .unwrap_err();
        assert!(
            matches!(&e, Error::Value { column, row: 0, reason } if column == "id" && reason.contains("NOT NULL")),
            "{e}"
        );
        let mut d = RowDecoder::new(&cols, BatchLimits::default());
        let e = d
            .push(row(vec![
                ColumnData::I32(Some(1)),
                ColumnData::Numeric(Some(Numeric::new_with_scale(1, 3))),
            ]))
            .unwrap_err();
        assert!(
            e.to_string().contains("scale 3 in a column of scale 2"),
            "{e}"
        );
        let mut d = RowDecoder::new(&cols, BatchLimits::default());
        let e = d
            .push(row(vec![
                ColumnData::I64(Some(1)),
                ColumnData::Numeric(None),
            ]))
            .unwrap_err();
        assert!(e.to_string().contains("the server sent I64"), "{e}");
        let mut d = RowDecoder::new(&cols, BatchLimits::default());
        assert!(matches!(
            d.push(row(vec![ColumnData::I32(Some(1))])),
            Err(Error::Protocol(_))
        ));
    }
}
