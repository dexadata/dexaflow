//! Arrow batches as the binary `COPY` format of Postgres: a header, then
//! per row a field count and per field its length (-1 for null) and its
//! bytes in the type's binary send format, then a trailer.

use arrow_array::cast::AsArray;
use arrow_array::types::{
    Date32Type, Decimal128Type, Float32Type, Float64Type, Int8Type, Int16Type, Int32Type,
    Int64Type, Time64MicrosecondType, TimestampMicrosecondType, TimestampMillisecondType,
    TimestampSecondType, UInt8Type, UInt16Type, UInt32Type,
};
use arrow_array::{Array, RecordBatch};
use arrow_schema::{DataType, TimeUnit};
use bytes::{BufMut, BytesMut};
use dexaflow_engine_core::Error;

/// The signature, flags and header extension of a binary `COPY`.
pub(crate) const HEADER: &[u8] = b"PGCOPY\n\xff\r\n\0\0\0\0\0\0\0\0\0";

/// The end of a binary `COPY`.
pub(crate) const TRAILER: &[u8] = &[0xff, 0xff];

/// Days from the Unix epoch to the Postgres epoch, 2000-01-01.
const EPOCH_DAYS: i32 = 10_957;

/// Microseconds from the Unix epoch to the Postgres epoch.
const EPOCH_MICROS: i64 = 946_684_800_000_000;

/// Appends the rows of `batch` to `out`, without header or trailer.
///
/// # Errors
///
/// [`Error::SchemaMismatch`] for a column the type table refuses;
/// [`Error::Invalid`] for a value Postgres cannot hold (a timestamp out of
/// its range).
pub fn encode(batch: &RecordBatch, out: &mut BytesMut) -> Result<(), Error> {
    let columns = batch.columns();
    let n = i16::try_from(columns.len())
        .map_err(|_| Error::Invalid("a row has more columns than COPY carries".into()))?;
    for c in columns {
        crate::types::column_type(c.data_type())
            .map_err(|why| Error::SchemaMismatch(format!("{}: {why}", c.data_type())))?;
    }
    for row in 0..batch.num_rows() {
        out.put_i16(n);
        for c in columns {
            if c.is_null(row) {
                out.put_i32(-1);
            } else {
                field(c.as_ref(), row, out)?;
            }
        }
    }
    Ok(())
}

/// Writes a length then `bytes`.
fn put(out: &mut BytesMut, bytes: &[u8]) -> Result<(), Error> {
    let len = i32::try_from(bytes.len())
        .map_err(|_| Error::Invalid("a value is larger than COPY carries (2 GiB)".into()))?;
    out.put_i32(len);
    out.put_slice(bytes);
    Ok(())
}

fn micros(value: i64, per_second: i64) -> Result<i64, Error> {
    value
        .checked_mul(1_000_000 / per_second)
        .and_then(|us| us.checked_sub(EPOCH_MICROS))
        .ok_or_else(|| Error::Invalid(format!("timestamp {value} is outside what Postgres holds")))
}

fn field(c: &dyn Array, row: usize, out: &mut BytesMut) -> Result<(), Error> {
    match c.data_type() {
        DataType::Boolean => put(out, &[u8::from(c.as_boolean().value(row))]),
        DataType::Int8 => put(
            out,
            &i16::from(c.as_primitive::<Int8Type>().value(row)).to_be_bytes(),
        ),
        DataType::UInt8 => put(
            out,
            &i16::from(c.as_primitive::<UInt8Type>().value(row)).to_be_bytes(),
        ),
        DataType::Int16 => put(out, &c.as_primitive::<Int16Type>().value(row).to_be_bytes()),
        DataType::UInt16 => put(
            out,
            &i32::from(c.as_primitive::<UInt16Type>().value(row)).to_be_bytes(),
        ),
        DataType::Int32 => put(out, &c.as_primitive::<Int32Type>().value(row).to_be_bytes()),
        DataType::UInt32 => put(
            out,
            &i64::from(c.as_primitive::<UInt32Type>().value(row)).to_be_bytes(),
        ),
        DataType::Int64 => put(out, &c.as_primitive::<Int64Type>().value(row).to_be_bytes()),
        DataType::Float32 => put(
            out,
            &c.as_primitive::<Float32Type>().value(row).to_be_bytes(),
        ),
        DataType::Float64 => put(
            out,
            &c.as_primitive::<Float64Type>().value(row).to_be_bytes(),
        ),
        DataType::Utf8 => put(out, c.as_string::<i32>().value(row).as_bytes()),
        DataType::LargeUtf8 => put(out, c.as_string::<i64>().value(row).as_bytes()),
        DataType::Utf8View => put(out, c.as_string_view().value(row).as_bytes()),
        DataType::Binary => put(out, c.as_binary::<i32>().value(row)),
        DataType::LargeBinary => put(out, c.as_binary::<i64>().value(row)),
        DataType::BinaryView => put(out, c.as_binary_view().value(row)),
        DataType::Date32 => {
            let days = c.as_primitive::<Date32Type>().value(row);
            let pg = days.checked_sub(EPOCH_DAYS).ok_or_else(|| {
                Error::Invalid(format!("date {days} is outside what Postgres holds"))
            })?;
            put(out, &pg.to_be_bytes())
        }
        DataType::Time64(TimeUnit::Microsecond) => put(
            out,
            &c.as_primitive::<Time64MicrosecondType>()
                .value(row)
                .to_be_bytes(),
        ),
        DataType::Timestamp(unit, _) => {
            let us = match unit {
                TimeUnit::Second => micros(c.as_primitive::<TimestampSecondType>().value(row), 1)?,
                TimeUnit::Millisecond => micros(
                    c.as_primitive::<TimestampMillisecondType>().value(row),
                    1_000,
                )?,
                TimeUnit::Microsecond => micros(
                    c.as_primitive::<TimestampMicrosecondType>().value(row),
                    1_000_000,
                )?,
                TimeUnit::Nanosecond => {
                    return Err(Error::SchemaMismatch("nanosecond timestamps".into()));
                }
            };
            put(out, &us.to_be_bytes())
        }
        DataType::Decimal128(_, scale) => {
            let v = c.as_primitive::<Decimal128Type>().value(row);
            put(out, &numeric(v, *scale))
        }
        other => Err(Error::SchemaMismatch(format!(
            "no Postgres type for {other}"
        ))),
    }
}

/// The binary send format of `numeric`: digit count, weight of the first
/// base 10000 digit, sign, display scale, then the digits.
fn numeric(value: i128, scale: i8) -> Vec<u8> {
    let scale = usize::from(scale.unsigned_abs());
    let negative = value < 0;
    let text = value.unsigned_abs().to_string();
    let (int, frac) = text.split_at(text.len().saturating_sub(scale));
    // Whole groups of four: the integer part padded with zeros on the left,
    // the fraction on the right, to the scale first.
    let frac = format!("{frac:0>scale$}");
    let int = format!("{int:0>w$}", w = int.len().next_multiple_of(4));
    let frac = format!("{frac:0<w$}", w = frac.len().next_multiple_of(4));
    let group = |s: &str| -> Vec<i16> {
        s.as_bytes()
            .chunks(4)
            .map(|c| {
                c.iter()
                    .fold(0_i16, |acc, d| acc * 10 + i16::from(*d - b'0'))
            })
            .collect()
    };
    let int_groups = group(&int);
    let mut digits: Vec<i16> = int_groups.iter().copied().chain(group(&frac)).collect();
    #[allow(
        clippy::cast_possible_truncation,
        clippy::cast_possible_wrap,
        reason = "at most 10 groups"
    )]
    let mut weight = int_groups.len() as i16 - 1;
    let leading = digits.iter().take_while(|d| **d == 0).count();
    digits.drain(..leading);
    #[allow(
        clippy::cast_possible_truncation,
        clippy::cast_possible_wrap,
        reason = "at most 10 groups"
    )]
    {
        weight -= leading as i16;
    }
    let kept = digits.len() - digits.iter().rev().take_while(|d| **d == 0).count();
    digits.truncate(kept);
    if digits.is_empty() {
        weight = 0;
    }
    let mut out = Vec::with_capacity(8 + 2 * digits.len());
    #[allow(
        clippy::cast_possible_truncation,
        clippy::cast_possible_wrap,
        reason = "at most 12 digits"
    )]
    out.extend_from_slice(&(digits.len() as i16).to_be_bytes());
    out.extend_from_slice(&weight.to_be_bytes());
    let sign: u16 = if negative { 0x4000 } else { 0 };
    out.extend_from_slice(&sign.to_be_bytes());
    #[allow(
        clippy::cast_possible_truncation,
        clippy::cast_possible_wrap,
        reason = "scale is an i8"
    )]
    out.extend_from_slice(&(scale as i16).to_be_bytes());
    for d in digits {
        out.extend_from_slice(&d.to_be_bytes());
    }
    out
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, reason = "tests")]

    use std::sync::Arc;

    use arrow_array::{
        BooleanArray, Date32Array, Int64Array, StringArray, TimestampMicrosecondArray,
    };
    use arrow_schema::{Field, Schema};

    use super::*;

    fn words(b: &[u8]) -> Vec<i16> {
        b.chunks(2)
            .map(|c| i16::from_be_bytes([c[0], c[1]]))
            .collect()
    }

    #[test]
    fn numeric_is_base_ten_thousand_with_weight_sign_and_scale() {
        // 12345.678 at scale 3: digits 1, 2345, 6780; weight 1.
        assert_eq!(words(&numeric(12_345_678, 3)), [3, 1, 0, 3, 1, 2345, 6780]);
        assert_eq!(words(&numeric(-5, 0)), [1, 0, 0x4000, 0, 5]);
        // 0.0001 at scale 4: one digit, weight -1.
        assert_eq!(words(&numeric(1, 4)), [1, -1, 0, 4, 1]);
        // 0.00001 at scale 5: digit 1000 at weight -2.
        assert_eq!(words(&numeric(1, 5)), [1, -2, 0, 5, 1000]);
        // 10000 at scale 0: digit 1 at weight 1, the trailing zero group gone.
        assert_eq!(words(&numeric(10_000, 0)), [1, 1, 0, 0, 1]);
        assert_eq!(words(&numeric(0, 2)), [0, 0, 0, 2]);
        assert_eq!(words(&numeric(-0, 0)), [0, 0, 0, 0]);
    }

    #[test]
    fn a_batch_is_rows_of_lengths_and_send_formats() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
            Field::new("ok", DataType::Boolean, true),
            Field::new("day", DataType::Date32, true),
            Field::new(
                "at",
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                true,
            ),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![7])),
                Arc::new(StringArray::from(vec![None::<&str>])),
                Arc::new(BooleanArray::from(vec![true])),
                Arc::new(Date32Array::from(vec![EPOCH_DAYS + 1])),
                Arc::new(
                    TimestampMicrosecondArray::from(vec![EPOCH_MICROS + 5]).with_timezone("UTC"),
                ),
            ],
        )
        .unwrap();
        let mut out = BytesMut::new();
        encode(&batch, &mut out).unwrap();
        let mut want = vec![0, 5];
        want.extend_from_slice(&8_i32.to_be_bytes());
        want.extend_from_slice(&7_i64.to_be_bytes());
        want.extend_from_slice(&(-1_i32).to_be_bytes());
        want.extend_from_slice(&1_i32.to_be_bytes());
        want.push(1);
        want.extend_from_slice(&4_i32.to_be_bytes());
        want.extend_from_slice(&1_i32.to_be_bytes());
        want.extend_from_slice(&8_i32.to_be_bytes());
        want.extend_from_slice(&5_i64.to_be_bytes());
        assert_eq!(out.as_ref(), want.as_slice());
    }

    #[test]
    fn a_timestamp_postgres_cannot_hold_is_refused() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "at",
            DataType::Timestamp(TimeUnit::Microsecond, None),
            false,
        )]));
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(TimestampMicrosecondArray::from(vec![i64::MIN]))],
        )
        .unwrap();
        assert!(matches!(
            encode(&batch, &mut BytesMut::new()),
            Err(Error::Invalid(_))
        ));
    }
}
