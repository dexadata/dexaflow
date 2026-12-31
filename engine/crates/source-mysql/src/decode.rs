//! Binary protocol rows decoded straight into Arrow builders (ADR 0129 item
//! 4).
//!
//! # Format
//!
//! A row is `0x00`, a null bitmap of `(columns + 9) / 8` bytes whose bits
//! start at offset 2, then the values of the columns that are not null:
//! integers and floats little endian at their width, decimals and strings as
//! length encoded bytes, dates and times as a length byte and packed fields.
//!
//! # Cost
//!
//! One pass per row, O(row bytes); no allocation per value outside the
//! Arrow buffers. A decimal is folded from its digits into `i64` when it has
//! at most 18 digits, else into `i128` or `i256`: O(digits). Builders are
//! made again with the capacity of the previous batch when a batch is
//! handed out, because a finished Arrow builder starts with none.
//!
//! # Limits
//!
//! A batch closes after `rows` rows or once its row bytes reach `bytes`; a
//! row larger than that still makes a batch of one row. MySQL caps a row at
//! `max_allowed_packet`, at most 1 GiB, and the byte limit is held under
//! 1 GiB, so a batch's text or binary column never overflows the 2 GiB of
//! 32 bit Arrow offsets.

use std::sync::Arc;

use arrow_array::builder::{
    BinaryBuilder, Date32Builder, Decimal128Builder, Decimal256Builder, DurationMicrosecondBuilder,
    Float32Builder, Float64Builder, Int8Builder, Int16Builder, Int32Builder, Int64Builder,
    StringBuilder, TimestampMicrosecondBuilder, UInt8Builder, UInt16Builder, UInt32Builder,
    UInt64Builder,
};
use arrow_array::{ArrayRef, RecordBatch};
use arrow_buffer::i256;
use arrow_schema::SchemaRef;
use dexaflow_source_contract::BatchLimits;

use crate::error::{Error, Result};
use crate::types::{Decoder, PlannedColumn, arrow_schema};

/// Most bytes a batch may collect before it closes.
const MAX_BATCH_BYTES: usize = 1 << 30;

const MICROS_PER_SECOND: i64 = 1_000_000;
const MICROS_PER_DAY: i64 = 86_400 * MICROS_PER_SECOND;

/// Decodes binary protocol rows into Arrow record batches.
pub struct RowDecoder {
    schema: SchemaRef,
    names: Vec<String>,
    decoders: Vec<Decoder>,
    builders: Vec<Builder>,
    limits: BatchLimits,
    bitmap_len: usize,
    batch_rows: usize,
    batch_bytes: usize,
    rows_total: u64,
}

impl std::fmt::Debug for RowDecoder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RowDecoder")
            .field("columns", &self.names)
            .field("rows_total", &self.rows_total)
            .finish_non_exhaustive()
    }
}

enum Builder {
    I8(Int8Builder),
    U8(UInt8Builder),
    I16(Int16Builder),
    U16(UInt16Builder),
    I32(Int32Builder),
    U32(UInt32Builder),
    I64(Int64Builder),
    U64(UInt64Builder),
    F32(Float32Builder),
    F64(Float64Builder),
    D128(Decimal128Builder, u8, i8),
    D256(Decimal256Builder, u8, i8),
    Date(Date32Builder),
    Ts(TimestampMicrosecondBuilder, bool),
    Dur(DurationMicrosecondBuilder),
    Str(StringBuilder),
    Bin(BinaryBuilder),
}

impl Builder {
    fn new(d: Decoder, rows: usize, bytes: usize) -> Self {
        match d {
            Decoder::Int8 => Self::I8(Int8Builder::with_capacity(rows)),
            Decoder::UInt8 => Self::U8(UInt8Builder::with_capacity(rows)),
            Decoder::Int16 | Decoder::Year => Self::I16(Int16Builder::with_capacity(rows)),
            Decoder::UInt16 => Self::U16(UInt16Builder::with_capacity(rows)),
            Decoder::Int32 => Self::I32(Int32Builder::with_capacity(rows)),
            Decoder::UInt32 => Self::U32(UInt32Builder::with_capacity(rows)),
            Decoder::Int64 => Self::I64(Int64Builder::with_capacity(rows)),
            Decoder::UInt64 | Decoder::Bit => Self::U64(UInt64Builder::with_capacity(rows)),
            Decoder::Float32 => Self::F32(Float32Builder::with_capacity(rows)),
            Decoder::Float64 => Self::F64(Float64Builder::with_capacity(rows)),
            Decoder::Decimal128 { precision, scale } => {
                Self::D128(Decimal128Builder::with_capacity(rows), precision, scale)
            }
            Decoder::Decimal256 { precision, scale } => {
                Self::D256(Decimal256Builder::with_capacity(rows), precision, scale)
            }
            Decoder::Date => Self::Date(Date32Builder::with_capacity(rows)),
            Decoder::DateTime => Self::Ts(TimestampMicrosecondBuilder::with_capacity(rows), false),
            Decoder::Timestamp => Self::Ts(TimestampMicrosecondBuilder::with_capacity(rows), true),
            Decoder::Time => Self::Dur(DurationMicrosecondBuilder::with_capacity(rows)),
            Decoder::Text | Decoder::Json => Self::Str(StringBuilder::with_capacity(rows, bytes)),
            Decoder::Binary => Self::Bin(BinaryBuilder::with_capacity(rows, bytes)),
        }
    }

    fn append_null(&mut self) {
        match self {
            Self::I8(b) => b.append_null(),
            Self::U8(b) => b.append_null(),
            Self::I16(b) => b.append_null(),
            Self::U16(b) => b.append_null(),
            Self::I32(b) => b.append_null(),
            Self::U32(b) => b.append_null(),
            Self::I64(b) => b.append_null(),
            Self::U64(b) => b.append_null(),
            Self::F32(b) => b.append_null(),
            Self::F64(b) => b.append_null(),
            Self::D128(b, ..) => b.append_null(),
            Self::D256(b, ..) => b.append_null(),
            Self::Date(b) => b.append_null(),
            Self::Ts(b, _) => b.append_null(),
            Self::Dur(b) => b.append_null(),
            Self::Str(b) => b.append_null(),
            Self::Bin(b) => b.append_null(),
        }
    }

    /// Bytes of variable width values so far, to size the next builder.
    fn value_bytes(&self) -> usize {
        match self {
            Self::Str(b) => b.values_slice().len(),
            Self::Bin(b) => b.values_slice().len(),
            _ => 0,
        }
    }

    fn finish(&mut self) -> Result<ArrayRef> {
        Ok(match self {
            Self::I8(b) => Arc::new(b.finish()),
            Self::U8(b) => Arc::new(b.finish()),
            Self::I16(b) => Arc::new(b.finish()),
            Self::U16(b) => Arc::new(b.finish()),
            Self::I32(b) => Arc::new(b.finish()),
            Self::U32(b) => Arc::new(b.finish()),
            Self::I64(b) => Arc::new(b.finish()),
            Self::U64(b) => Arc::new(b.finish()),
            Self::F32(b) => Arc::new(b.finish()),
            Self::F64(b) => Arc::new(b.finish()),
            Self::D128(b, p, s) => Arc::new(
                b.finish()
                    .with_precision_and_scale(*p, *s)
                    .map_err(|e| Error::Protocol(e.to_string()))?,
            ),
            Self::D256(b, p, s) => Arc::new(
                b.finish()
                    .with_precision_and_scale(*p, *s)
                    .map_err(|e| Error::Protocol(e.to_string()))?,
            ),
            Self::Date(b) => Arc::new(b.finish()),
            Self::Ts(b, utc) => {
                let a = b.finish();
                if *utc {
                    Arc::new(a.with_timezone("UTC"))
                } else {
                    Arc::new(a)
                }
            }
            Self::Dur(b) => Arc::new(b.finish()),
            Self::Str(b) => Arc::new(b.finish()),
            Self::Bin(b) => Arc::new(b.finish()),
        })
    }
}

/// A value fault, before the decoder adds the column and row.
type Fault = String;

/// Reads values from one row's bytes.
struct Cursor<'a> {
    p: &'a [u8],
    at: usize,
    /// Bytes of the largest value one column may hold.
    max_value: usize,
}

impl<'a> Cursor<'a> {
    fn take(&mut self, n: usize) -> std::result::Result<&'a [u8], Fault> {
        let s = self
            .p
            .get(self.at..self.at + n)
            .ok_or_else(|| "the row ends inside the value".to_owned())?;
        self.at += n;
        Ok(s)
    }

    fn fixed<const N: usize>(&mut self) -> std::result::Result<[u8; N], Fault> {
        let s = self.take(N)?;
        let mut a = [0u8; N];
        a.copy_from_slice(s);
        Ok(a)
    }

    fn lenenc_bytes(&mut self) -> std::result::Result<&'a [u8], Fault> {
        let len = crate::wire::lenenc(self.p, &mut self.at)
            .map_err(|e| e.to_string())?
            .ok_or_else(|| "a NULL marker where a value was expected".to_owned())?;
        let len = usize::try_from(len).map_err(|_| "value length overflows".to_owned())?;
        if len > self.max_value {
            return Err(format!(
                "a value of {len} bytes is over the {} bytes one value may take of this task's memory",
                self.max_value
            ));
        }
        self.take(len)
    }

    fn byte(&mut self) -> std::result::Result<u8, Fault> {
        Ok(self.fixed::<1>()?[0])
    }
}

impl RowDecoder {
    /// A decoder for rows of the planned columns.
    #[must_use]
    pub fn new(columns: &[PlannedColumn], limits: BatchLimits) -> Self {
        let limits = BatchLimits {
            rows: limits.rows.max(1),
            bytes: limits.bytes.clamp(1, MAX_BATCH_BYTES),
            max_value_bytes: limits.max_value_bytes,
        };
        let decoders: Vec<Decoder> = columns.iter().map(|c| c.decoder).collect();
        let builders = decoders.iter().map(|d| Builder::new(*d, 1024, 0)).collect();
        Self {
            schema: arrow_schema(columns),
            names: columns.iter().map(|c| c.name.clone()).collect(),
            bitmap_len: (decoders.len() + 9) / 8,
            decoders,
            builders,
            limits,
            batch_rows: 0,
            batch_bytes: 0,
            rows_total: 0,
        }
    }

    /// The schema of every batch.
    #[must_use]
    pub fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    /// Rows decoded so far, handed out or not.
    #[must_use]
    pub fn rows(&self) -> u64 {
        self.rows_total
    }

    /// Appends one row. Returns whether the batch is full.
    ///
    /// # Errors
    ///
    /// [`Error::Protocol`] when the bytes do not follow the format;
    /// [`Error::Value`] when a value cannot be held by its Arrow type.
    pub fn push(&mut self, row: &[u8]) -> Result<bool> {
        if row.first() != Some(&0x00) {
            return Err(Error::Protocol("a binary row must start with 0x00".into()));
        }
        let bitmap = row
            .get(1..1 + self.bitmap_len)
            .ok_or_else(|| Error::Protocol("row shorter than its null bitmap".into()))?;
        let mut cur = Cursor {
            p: row,
            at: 1 + self.bitmap_len,
            max_value: self.limits.max_value_bytes,
        };
        for i in 0..self.decoders.len() {
            let bit = i + 2;
            if bitmap[bit / 8] & (1 << (bit % 8)) != 0 {
                self.builders[i].append_null();
                continue;
            }
            if let Err(reason) = append(&mut self.builders[i], self.decoders[i], &mut cur) {
                return Err(Error::Value {
                    column: self.names[i].clone(),
                    row: self.rows_total,
                    reason,
                });
            }
        }
        if cur.at != row.len() {
            return Err(Error::Protocol(format!(
                "{} bytes left after the last column",
                row.len() - cur.at
            )));
        }
        self.rows_total += 1;
        self.batch_rows += 1;
        self.batch_bytes += row.len();
        Ok(self.batch_rows >= self.limits.rows || self.batch_bytes >= self.limits.bytes)
    }

    /// Hands out the rows appended since the last batch, or `None` when
    /// there are none.
    ///
    /// # Errors
    ///
    /// [`Error::Protocol`] when Arrow refuses the arrays.
    pub fn finish(&mut self) -> Result<Option<RecordBatch>> {
        if self.batch_rows == 0 {
            return Ok(None);
        }
        let rows = self.batch_rows;
        let mut arrays = Vec::with_capacity(self.builders.len());
        for (b, d) in self.builders.iter_mut().zip(&self.decoders) {
            let bytes = b.value_bytes();
            arrays.push(b.finish()?);
            *b = Builder::new(*d, rows, bytes);
        }
        self.batch_rows = 0;
        self.batch_bytes = 0;
        RecordBatch::try_new(Arc::clone(&self.schema), arrays)
            .map(Some)
            .map_err(|e| Error::Protocol(e.to_string()))
    }
}

fn append(b: &mut Builder, d: Decoder, cur: &mut Cursor<'_>) -> std::result::Result<(), Fault> {
    match b {
        Builder::I8(b) => b.append_value(i8::from_le_bytes(cur.fixed()?)),
        Builder::U8(b) => b.append_value(cur.byte()?),
        Builder::I16(b) => b.append_value(i16::from_le_bytes(cur.fixed()?)),
        Builder::U16(b) => b.append_value(u16::from_le_bytes(cur.fixed()?)),
        Builder::I32(b) => b.append_value(i32::from_le_bytes(cur.fixed()?)),
        Builder::U32(b) => b.append_value(u32::from_le_bytes(cur.fixed()?)),
        Builder::I64(b) => b.append_value(i64::from_le_bytes(cur.fixed()?)),
        Builder::U64(b) if d == Decoder::Bit => b.append_value(bits(cur.lenenc_bytes()?)?),
        Builder::U64(b) => b.append_value(u64::from_le_bytes(cur.fixed()?)),
        Builder::F32(b) => b.append_value(f32::from_le_bytes(cur.fixed()?)),
        Builder::F64(b) => b.append_value(f64::from_le_bytes(cur.fixed()?)),
        Builder::D128(b, p, s) => b.append_value(decimal128(cur.lenenc_bytes()?, *p, *s)?),
        Builder::D256(b, p, s) => b.append_value(decimal256(cur.lenenc_bytes()?, *p, *s)?),
        Builder::Date(b) => b.append_value(date(cur)?),
        Builder::Ts(b, _) => b.append_value(datetime(cur)?),
        Builder::Dur(b) => b.append_value(time(cur)?),
        Builder::Str(b) => {
            let v = cur.lenenc_bytes()?;
            let s = std::str::from_utf8(v)
                .map_err(|e| format!("invalid UTF-8 at byte {}", e.valid_up_to()))?;
            b.append_value(s);
        }
        Builder::Bin(b) => b.append_value(cur.lenenc_bytes()?),
    }
    Ok(())
}

/// `bit(n)` arrives as `ceil(n / 8)` big endian bytes.
fn bits(v: &[u8]) -> std::result::Result<u64, Fault> {
    if v.len() > 8 {
        return Err(format!("bit value of {} bytes", v.len()));
    }
    let mut be = [0u8; 8];
    be[8 - v.len()..].copy_from_slice(v);
    Ok(u64::from_be_bytes(be))
}

/// The digits of a decimal as MySQL prints it: an optional sign, digits,
/// and exactly `scale` fraction digits after a point when the scale is not
/// zero. Returns the sign and the digits without the point.
fn decimal_digits(v: &[u8], scale: i8) -> std::result::Result<(bool, Vec<u8>), Fault> {
    let text = || String::from_utf8_lossy(v).into_owned();
    let (neg, body) = match v.split_first() {
        Some((b'-', rest)) => (true, rest),
        _ => (false, v),
    };
    let (int, frac) = match body.iter().position(|c| *c == b'.') {
        Some(i) => (&body[..i], &body[i + 1..]),
        None => (body, &[][..]),
    };
    let scale = usize::try_from(scale).map_err(|_| text())?;
    if int.is_empty() || frac.len() != scale || !int.iter().chain(frac).all(u8::is_ascii_digit) {
        return Err(format!("decimal {:?} does not have scale {scale}", text()));
    }
    let digits: Vec<u8> = int.iter().chain(frac).map(|c| c - b'0').collect();
    Ok((neg, digits))
}

/// Digits after stripping leading zeros, checked against the precision.
fn significant(digits: &[u8], precision: u8) -> std::result::Result<&[u8], Fault> {
    let start = digits.iter().position(|d| *d != 0).unwrap_or(digits.len());
    let d = &digits[start..];
    if d.len() > usize::from(precision) {
        return Err(format!(
            "decimal of {} digits exceeds precision {precision}",
            d.len()
        ));
    }
    Ok(d)
}

fn decimal128(v: &[u8], precision: u8, scale: i8) -> std::result::Result<i128, Fault> {
    let (neg, digits) = decimal_digits(v, scale)?;
    let d = significant(&digits, precision)?;
    let value = if d.len() <= 18 {
        i128::from(d.iter().fold(0i64, |acc, x| acc * 10 + i64::from(*x)))
    } else {
        d.iter().fold(0i128, |acc, x| acc * 10 + i128::from(*x))
    };
    Ok(if neg { -value } else { value })
}

fn decimal256(v: &[u8], precision: u8, scale: i8) -> std::result::Result<i256, Fault> {
    let (neg, digits) = decimal_digits(v, scale)?;
    let d = significant(&digits, precision)?;
    let ten = i256::from_i128(10);
    let value = d.iter().fold(i256::ZERO, |acc, x| {
        acc.wrapping_mul(ten)
            .wrapping_add(i256::from_i128(i128::from(*x)))
    });
    Ok(if neg { value.wrapping_neg() } else { value })
}

pub(crate) use dexaflow_source_contract::civil::{civil_from_days, days_from_civil, days_in_month};

/// Reads a date part: the length byte, then year, month and day when the
/// length is at least 4. Returns the length and the days.
fn date_part(cur: &mut Cursor<'_>) -> std::result::Result<(u8, i64), Fault> {
    let len = cur.byte()?;
    if !matches!(len, 0 | 4 | 7 | 11) {
        return Err(format!("date of length {len}"));
    }
    if len == 0 {
        return Err("zero date (0000-00-00) has no Arrow value".into());
    }
    let [y0, y1, m, d] = cur.fixed::<4>()?;
    let y = i64::from(u16::from_le_bytes([y0, y1]));
    let (m, d) = (i64::from(m), i64::from(d));
    if m == 0 || d == 0 {
        return Err(format!("date {y:04}-{m:02}-{d:02} has a zero month or day"));
    }
    if m > 12 || d > days_in_month(y, m) {
        return Err(format!("date {y:04}-{m:02}-{d:02} does not exist"));
    }
    Ok((len, days_from_civil(y, m, d)))
}

fn date(cur: &mut Cursor<'_>) -> std::result::Result<i32, Fault> {
    let (len, days) = date_part(cur)?;
    if len != 4 {
        return Err(format!("date of length {len}"));
    }
    i32::try_from(days).map_err(|_| "date out of range".into())
}

fn datetime(cur: &mut Cursor<'_>) -> std::result::Result<i64, Fault> {
    let (len, days) = date_part(cur)?;
    let mut micros = days * MICROS_PER_DAY;
    if len >= 7 {
        let [h, mi, s] = cur.fixed::<3>()?;
        if h > 23 || mi > 59 || s > 59 {
            return Err(format!("time {h}:{mi}:{s} out of range"));
        }
        micros += (i64::from(h) * 3600 + i64::from(mi) * 60 + i64::from(s)) * MICROS_PER_SECOND;
    }
    if len == 11 {
        let us = u32::from_le_bytes(cur.fixed()?);
        if us >= 1_000_000 {
            return Err(format!("{us} microseconds"));
        }
        micros += i64::from(us);
    }
    Ok(micros)
}

fn time(cur: &mut Cursor<'_>) -> std::result::Result<i64, Fault> {
    let len = cur.byte()?;
    match len {
        0 => return Ok(0),
        8 | 12 => {}
        _ => return Err(format!("time of length {len}")),
    }
    let neg = cur.byte()? == 1;
    let days = i64::from(u32::from_le_bytes(cur.fixed()?));
    let [h, mi, s] = cur.fixed::<3>()?;
    if h > 23 || mi > 59 || s > 59 {
        return Err(format!("time {h}:{mi}:{s} out of range"));
    }
    let mut micros =
        ((days * 24 + i64::from(h)) * 3600 + i64::from(mi) * 60 + i64::from(s)) * MICROS_PER_SECOND;
    if len == 12 {
        let us = u32::from_le_bytes(cur.fixed()?);
        if us >= 1_000_000 {
            return Err(format!("{us} microseconds"));
        }
        micros += i64::from(us);
    }
    Ok(if neg { -micros } else { micros })
}

#[cfg(test)]
mod tests {
    use arrow_array::Array;
    use arrow_array::builder::{BinaryBuilder, StringBuilder};
    use arrow_array::cast::AsArray;
    use arrow_array::types::{
        Date32Type, Decimal128Type, Decimal256Type, DurationMicrosecondType, Int16Type, Int64Type,
        TimestampMicrosecondType, UInt64Type,
    };

    use super::*;

    fn col(name: &str, decoder: Decoder) -> PlannedColumn {
        PlannedColumn {
            name: name.into(),
            source_type: String::new(),
            cast: None,
            decoder,
        }
    }

    /// A binary row of these values, `None` for NULL.
    fn row(values: &[Option<Vec<u8>>]) -> Vec<u8> {
        let mut bitmap = vec![0u8; (values.len() + 9) / 8];
        let mut body = Vec::new();
        for (i, v) in values.iter().enumerate() {
            match v {
                None => bitmap[(i + 2) / 8] |= 1 << ((i + 2) % 8),
                Some(b) => body.extend_from_slice(b),
            }
        }
        let mut out = vec![0x00];
        out.extend(bitmap);
        out.extend(body);
        out
    }

    fn lenenc(v: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        match v.len() {
            n if n < 251 => out.push(u8::try_from(n).unwrap()),
            n if n < 1 << 16 => {
                out.push(0xFC);
                out.extend_from_slice(&u16::try_from(n).unwrap().to_le_bytes());
            }
            n => {
                out.push(0xFD);
                out.extend_from_slice(&u32::try_from(n).unwrap().to_le_bytes()[..3]);
            }
        }
        out.extend_from_slice(v);
        out
    }

    fn one(decoder: Decoder, value: Vec<u8>) -> Result<RecordBatch> {
        let mut d = RowDecoder::new(&[col("v", decoder)], BatchLimits::default());
        d.push(&row(&[Some(value)]))?;
        Ok(d.finish()?.unwrap())
    }

    fn dt(
        year: u16,
        month: u8,
        day: u8,
        hour: u8,
        minute: u8,
        second: u8,
        us: Option<u32>,
    ) -> Vec<u8> {
        let mut v = vec![if us.is_some() { 11 } else { 7 }];
        v.extend_from_slice(&year.to_le_bytes());
        v.extend_from_slice(&[month, day, hour, minute, second]);
        if let Some(us) = us {
            v.extend_from_slice(&us.to_le_bytes());
        }
        v
    }

    #[test]
    fn fixed_width_values_and_nulls() {
        let cols = [
            col("a", Decoder::Int8),
            col("b", Decoder::UInt8),
            col("c", Decoder::Int16),
            col("d", Decoder::UInt16),
            col("e", Decoder::Int32),
            col("f", Decoder::UInt32),
            col("g", Decoder::Int64),
            col("h", Decoder::UInt64),
            col("i", Decoder::Float32),
            col("j", Decoder::Float64),
            col("k", Decoder::Year),
        ];
        let mut d = RowDecoder::new(&cols, BatchLimits::default());
        let values = vec![
            Some((-5i8).to_le_bytes().to_vec()),
            Some(vec![250]),
            Some((-300i16).to_le_bytes().to_vec()),
            Some(65_000u16.to_le_bytes().to_vec()),
            Some(i32::MIN.to_le_bytes().to_vec()),
            Some(u32::MAX.to_le_bytes().to_vec()),
            Some(i64::MIN.to_le_bytes().to_vec()),
            Some(u64::MAX.to_le_bytes().to_vec()),
            Some(1.5f32.to_le_bytes().to_vec()),
            Some((-2.25f64).to_le_bytes().to_vec()),
            Some(2155u16.to_le_bytes().to_vec()),
        ];
        assert!(!d.push(&row(&values)).unwrap());
        d.push(&row(&vec![None; cols.len()])).unwrap();
        let b = d.finish().unwrap().unwrap();
        assert_eq!(b.num_rows(), 2);
        assert_eq!(
            b.column(0)
                .as_primitive::<arrow_array::types::Int8Type>()
                .value(0),
            -5
        );
        assert_eq!(
            b.column(1)
                .as_primitive::<arrow_array::types::UInt8Type>()
                .value(0),
            250
        );
        assert_eq!(b.column(2).as_primitive::<Int16Type>().value(0), -300);
        assert_eq!(
            b.column(3)
                .as_primitive::<arrow_array::types::UInt16Type>()
                .value(0),
            65_000
        );
        assert_eq!(
            b.column(4)
                .as_primitive::<arrow_array::types::Int32Type>()
                .value(0),
            i32::MIN
        );
        assert_eq!(
            b.column(5)
                .as_primitive::<arrow_array::types::UInt32Type>()
                .value(0),
            u32::MAX
        );
        assert_eq!(b.column(6).as_primitive::<Int64Type>().value(0), i64::MIN);
        assert_eq!(b.column(7).as_primitive::<UInt64Type>().value(0), u64::MAX);
        assert!(
            (b.column(8)
                .as_primitive::<arrow_array::types::Float32Type>()
                .value(0)
                - 1.5)
                .abs()
                < f32::EPSILON
        );
        assert!(
            (b.column(9)
                .as_primitive::<arrow_array::types::Float64Type>()
                .value(0)
                + 2.25)
                .abs()
                < f64::EPSILON
        );
        assert_eq!(b.column(10).as_primitive::<Int16Type>().value(0), 2155);
        for c in b.columns() {
            assert!(c.is_valid(0) && c.is_null(1));
        }
        assert_eq!(d.rows(), 2);
        assert!(d.finish().unwrap().is_none());
    }

    #[test]
    fn bitmap_offsets_cover_the_ninth_column_and_beyond() {
        // Bit i + 2: the 7th column is the first in the second bitmap byte.
        let cols: Vec<_> = (0..10)
            .map(|i| col(&format!("c{i}"), Decoder::UInt8))
            .collect();
        let mut d = RowDecoder::new(&cols, BatchLimits::default());
        let values: Vec<_> = (0u8..10)
            .map(|i| if i % 3 == 0 { None } else { Some(vec![i]) })
            .collect();
        d.push(&row(&values)).unwrap();
        let b = d.finish().unwrap().unwrap();
        for i in 0..10 {
            assert_eq!(b.column(i).is_null(0), i % 3 == 0, "column {i}");
        }
        assert_eq!(
            b.column(8)
                .as_primitive::<arrow_array::types::UInt8Type>()
                .value(0),
            8
        );
    }

    #[test]
    fn decimals_are_exact() {
        let d128 = Decoder::Decimal128 {
            precision: 38,
            scale: 2,
        };
        for (text, want) in [
            ("0.00", 0i128),
            ("-12.30", -1230),
            ("123456789012345678.99", 12_345_678_901_234_567_899),
            (
                "999999999999999999999999999999999999.99",
                99_999_999_999_999_999_999_999_999_999_999_999_999,
            ),
            ("-0.01", -1),
        ] {
            let b = one(d128, lenenc(text.as_bytes())).unwrap();
            assert_eq!(
                b.column(0).as_primitive::<Decimal128Type>().value(0),
                want,
                "{text}"
            );
        }
        let d0 = Decoder::Decimal128 {
            precision: 5,
            scale: 0,
        };
        let b = one(d0, lenenc(b"-00042")).unwrap();
        assert_eq!(b.column(0).as_primitive::<Decimal128Type>().value(0), -42);
        for bad in ["1.2", "1.234", "abc", "", "-", "1.2x", "+1.00", ".50"] {
            assert!(one(d128, lenenc(bad.as_bytes())).is_err(), "{bad}");
        }
        assert!(
            one(
                Decoder::Decimal128 {
                    precision: 3,
                    scale: 0
                },
                lenenc(b"1234")
            )
            .is_err()
        );
        let d256 = Decoder::Decimal256 {
            precision: 65,
            scale: 30,
        };
        let text = format!("-{}.{}", "9".repeat(35), "1".repeat(30));
        let b = one(d256, lenenc(text.as_bytes())).unwrap();
        let v = b.column(0).as_primitive::<Decimal256Type>().value(0);
        let want = i256::from_string(&format!("-{}{}", "9".repeat(35), "1".repeat(30))).unwrap();
        assert_eq!(v, want);
        let b = one(
            Decoder::Decimal256 {
                precision: 40,
                scale: 1,
            },
            lenenc(b"7.5"),
        )
        .unwrap();
        assert_eq!(
            b.column(0).as_primitive::<Decimal256Type>().value(0),
            i256::from_i128(75)
        );
    }

    #[test]
    fn dates_and_times() {
        let b = one(Decoder::Date, vec![4, 0xB2, 0x07, 1, 1]).unwrap();
        assert_eq!(b.column(0).as_primitive::<Date32Type>().value(0), 0);
        let b = one(Decoder::Date, {
            let mut v = vec![4];
            v.extend_from_slice(&2024u16.to_le_bytes());
            v.extend_from_slice(&[2, 29]);
            v
        })
        .unwrap();
        assert_eq!(
            b.column(0).as_primitive::<Date32Type>().value(0),
            i32::try_from(days_from_civil(2024, 2, 29)).unwrap()
        );
        for bad in [
            vec![0],
            vec![4, 0xB2, 0x07, 0, 1],
            vec![4, 0xB2, 0x07, 1, 0],
            vec![4, 0xB2, 0x07, 2, 30],
            vec![4, 0xB2, 0x07, 13, 1],
            vec![5, 0, 0, 0, 0, 0],
            vec![7, 0xB2, 0x07, 1, 1, 0, 0, 0],
        ] {
            assert!(one(Decoder::Date, bad.clone()).is_err(), "{bad:?}");
        }
        let micros = |v| {
            one(Decoder::DateTime, v)
                .unwrap()
                .column(0)
                .as_primitive::<TimestampMicrosecondType>()
                .value(0)
        };
        assert_eq!(micros(dt(1970, 1, 1, 0, 0, 1, None)), 1_000_000);
        assert_eq!(micros(dt(1969, 12, 31, 23, 59, 59, Some(999_999))), -1);
        assert_eq!(micros(vec![4, 0xB2, 0x07, 1, 2]), MICROS_PER_DAY);
        assert_eq!(
            micros(dt(9999, 12, 31, 23, 59, 59, Some(999_999))),
            (days_from_civil(9999, 12, 31) + 1) * MICROS_PER_DAY - 1
        );
        assert!(one(Decoder::DateTime, vec![0]).is_err());
        assert!(one(Decoder::DateTime, dt(2000, 1, 1, 24, 0, 0, None)).is_err());
        assert!(one(Decoder::DateTime, dt(2000, 1, 1, 0, 60, 0, None)).is_err());
        assert!(one(Decoder::DateTime, dt(2000, 1, 1, 0, 0, 60, None)).is_err());
        assert!(one(Decoder::DateTime, dt(2000, 1, 1, 0, 0, 0, Some(1_000_000))).is_err());
        let ts = one(Decoder::Timestamp, dt(1970, 1, 1, 0, 0, 0, Some(5))).unwrap();
        assert_eq!(ts.column(0).data_type(), &Decoder::Timestamp.arrow_type());
        let dur = |v| {
            one(Decoder::Time, v)
                .unwrap()
                .column(0)
                .as_primitive::<DurationMicrosecondType>()
                .value(0)
        };
        assert_eq!(dur(vec![0]), 0);
        // -838:59:59.000001 is 34 days and 22:59:59.
        let mut v = vec![12, 1];
        v.extend_from_slice(&34u32.to_le_bytes());
        v.extend_from_slice(&[22, 59, 59]);
        v.extend_from_slice(&1u32.to_le_bytes());
        assert_eq!(
            dur(v),
            -((838 * 3600 + 59 * 60 + 59) * MICROS_PER_SECOND + 1)
        );
        let mut v = vec![8, 0];
        v.extend_from_slice(&0u32.to_le_bytes());
        v.extend_from_slice(&[1, 2, 3]);
        assert_eq!(dur(v), 3723 * MICROS_PER_SECOND);
        for bad in [
            vec![3, 0, 0, 0],
            {
                let mut v = vec![8, 0, 0, 0, 0, 0];
                v.extend_from_slice(&[24, 0, 0]);
                v
            },
            {
                let mut v = vec![12, 0, 0, 0, 0, 0, 1, 1, 1];
                v.extend_from_slice(&1_000_000u32.to_le_bytes());
                v
            },
        ] {
            assert!(one(Decoder::Time, bad.clone()).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn strings_bits_and_json() {
        let b = one(Decoder::Text, lenenc("ação".as_bytes())).unwrap();
        assert_eq!(b.column(0).as_string::<i32>().value(0), "ação");
        let e = one(Decoder::Text, lenenc(&[b'a', 0xFF])).unwrap_err();
        assert!(e.to_string().contains("invalid UTF-8 at byte 1"), "{e}");
        let b = one(Decoder::Binary, lenenc(&[0, 1, 0xFF])).unwrap();
        assert_eq!(b.column(0).as_binary::<i32>().value(0), &[0, 1, 0xFF]);
        let long = vec![b'x'; 70_000];
        let b = one(Decoder::Binary, lenenc(&long)).unwrap();
        assert_eq!(b.column(0).as_binary::<i32>().value(0).len(), 70_000);
        let b = one(Decoder::Bit, lenenc(&[0x01, 0x02])).unwrap();
        assert_eq!(b.column(0).as_primitive::<UInt64Type>().value(0), 0x0102);
        assert!(one(Decoder::Bit, lenenc(&[1; 9])).is_err());
        let b = one(Decoder::Json, lenenc(br#"{"a": 1}"#)).unwrap();
        assert_eq!(b.column(0).as_string::<i32>().value(0), r#"{"a": 1}"#);
        assert_eq!(
            b.schema()
                .field(0)
                .metadata()
                .get("ARROW:extension:name")
                .map(String::as_str),
            Some("arrow.json")
        );
    }

    #[test]
    fn malformed_rows_fail() {
        let cols = [col("a", Decoder::Int32)];
        let mut d = RowDecoder::new(&cols, BatchLimits::default());
        assert!(matches!(d.push(&[0x01, 0]), Err(Error::Protocol(_))));
        assert!(matches!(d.push(&[0x00]), Err(Error::Protocol(_))));
        let e = d.push(&[0x00, 0, 1, 2]).unwrap_err();
        assert!(
            matches!(e, Error::Value { ref column, row: 0, .. } if column == "a"),
            "{e}"
        );
        assert!(matches!(
            d.push(&[0x00, 0, 1, 0, 0, 0, 9]),
            Err(Error::Protocol(_))
        ));
        assert!(matches!(
            one(Decoder::Text, vec![0xFB]),
            Err(Error::Value { .. })
        ));
    }

    #[test]
    fn a_value_over_the_task_share_fails_with_its_column_and_row() {
        let cols = [col("a", Decoder::Binary), col("t", Decoder::Text)];
        let mut d = RowDecoder::new(
            &cols,
            BatchLimits {
                max_value_bytes: 4,
                ..BatchLimits::default()
            },
        );
        assert!(
            d.push(&row(&[Some(lenenc(b"abcd")), Some(lenenc(b"wxyz"))]))
                .is_ok()
        );
        match d.push(&row(&[Some(lenenc(b"ab")), Some(lenenc(b"vwxyz"))])) {
            Err(Error::Value {
                column,
                row,
                reason,
            }) => {
                assert_eq!((column.as_str(), row), ("t", 1));
                assert!(
                    reason.contains("a value of 5 bytes is over the 4 bytes"),
                    "{reason}"
                );
            }
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn batches_close_on_rows_or_bytes() {
        let cols = [col("a", Decoder::Binary)];
        let mut d = RowDecoder::new(
            &cols,
            BatchLimits {
                rows: 3,
                bytes: 1 << 20,
                ..BatchLimits::default()
            },
        );
        let r = row(&[Some(lenenc(b"ab"))]);
        assert!(!d.push(&r).unwrap());
        assert!(!d.push(&r).unwrap());
        assert!(d.push(&r).unwrap());
        assert_eq!(d.finish().unwrap().unwrap().num_rows(), 3);
        let mut d = RowDecoder::new(
            &cols,
            BatchLimits {
                rows: 100,
                bytes: 10,
                ..BatchLimits::default()
            },
        );
        let r = row(&[Some(lenenc(b"abcd"))]);
        assert_eq!(r.len(), 7);
        assert!(!d.push(&r).unwrap());
        assert!(d.push(&r).unwrap(), "14 bytes reach the limit of 10");
        let b = d.finish().unwrap().unwrap();
        assert_eq!(b.num_rows(), 2);
        assert!(!d.push(&r).unwrap(), "the count starts again after a batch");
        let mut d = RowDecoder::new(
            &cols,
            BatchLimits {
                rows: 0,
                bytes: 0,
                ..BatchLimits::default()
            },
        );
        assert!(d.push(&r).unwrap(), "limits of zero mean one row per batch");
        assert_eq!(d.rows(), 1);
        assert_eq!(d.schema().fields().len(), 1);
    }

    #[test]
    fn bits_are_big_endian_of_any_width() {
        assert_eq!(bits(&[]), Ok(0));
        assert_eq!(bits(&[0x01, 0x02]), Ok(0x0102));
        assert_eq!(bits(&[0xff; 8]), Ok(u64::MAX));
        assert_eq!(
            bits(&[0x80, 0, 0, 0, 0, 0, 0, 1]),
            Ok(0x8000_0000_0000_0001)
        );
        assert!(bits(&[0; 9]).is_err());
    }

    #[test]
    fn times_check_each_field_alone() {
        let t = |h: u8, mi: u8, s: u8| {
            let mut p = vec![8u8, 0];
            p.extend_from_slice(&0u32.to_le_bytes());
            p.extend_from_slice(&[h, mi, s]);
            time(&mut Cursor {
                p: &p,
                at: 0,
                max_value: usize::MAX,
            })
        };
        assert_eq!(t(23, 59, 59), Ok(86_399 * MICROS_PER_SECOND));
        assert!(t(24, 0, 0).is_err());
        assert!(t(0, 60, 0).is_err());
        assert!(t(0, 0, 60).is_err());
    }

    #[test]
    fn variable_width_builders_report_their_bytes() {
        let mut s = StringBuilder::new();
        s.append_value("abcd");
        assert_eq!(Builder::Str(s).value_bytes(), 4);
        let mut b = BinaryBuilder::new();
        b.append_value(b"xyz");
        assert_eq!(Builder::Bin(b).value_bytes(), 3);
        assert_eq!(Builder::I8(Int8Builder::new()).value_bytes(), 0);
        let d = RowDecoder::new(&[col("named", Decoder::Text)], BatchLimits::default());
        let shown = format!("{d:?}");
        assert!(
            shown.contains("RowDecoder") && shown.contains("named"),
            "{shown}"
        );
    }

    #[test]
    fn arbitrary_rows_fail_cleanly() {
        let all = [
            Decoder::Int8,
            Decoder::UInt8,
            Decoder::Int16,
            Decoder::UInt16,
            Decoder::Int32,
            Decoder::UInt32,
            Decoder::Int64,
            Decoder::UInt64,
            Decoder::Float32,
            Decoder::Float64,
            Decoder::Decimal128 {
                precision: 10,
                scale: 2,
            },
            Decoder::Decimal256 {
                precision: 65,
                scale: 30,
            },
            Decoder::Bit,
            Decoder::Year,
            Decoder::Date,
            Decoder::DateTime,
            Decoder::Timestamp,
            Decoder::Time,
            Decoder::Text,
            Decoder::Json,
            Decoder::Binary,
        ];
        // xorshift, seeded, so a failure names its case.
        let mut x: u64 = 0x2545_F491_4F6C_DD1D;
        let mut next = move || {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x
        };
        for case in 0..20_000 {
            let n = usize::try_from(next() % 4).unwrap() + 1;
            let columns: Vec<PlannedColumn> = (0..n)
                .map(|i| {
                    let d = all[usize::try_from(next()).unwrap() % all.len()];
                    col(&format!("c{i}"), d)
                })
                .collect();
            let mut d = RowDecoder::new(&columns, BatchLimits::default());
            let len = usize::try_from(next() % 48).unwrap();
            let mut raw: Vec<u8> = (0..len).map(|_| next().to_le_bytes()[0]).collect();
            if case % 2 == 0
                && let Some(first) = raw.first_mut()
            {
                // Most real rows start with the 0x00 header.
                *first = 0;
            }
            if d.push(&raw).is_ok() {
                let _ = d.finish();
            }
        }
    }
}
