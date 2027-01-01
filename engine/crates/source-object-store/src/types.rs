//! The type tables of the object storage source (ADR 0128 item 6).
//!
//! # Parquet
//!
//! A Parquet file carries its own schema, and the Arrow type of each column
//! is the one the Parquet reader of Arrow derives, which keeps the Arrow
//! schema the writer embedded when there is one. The mapping is lossless:
//!
//! | Parquet | Arrow |
//! |---|---|
//! | `BOOLEAN` | `Boolean` |
//! | `INT32`, `INT64` with or without an integer logical type | `Int8` to `Int64`, `UInt8` to `UInt64` by the logical type |
//! | `FLOAT`, `DOUBLE`, `FLOAT16` | `Float32`, `Float64`, `Float16`; NaN and infinities kept |
//! | `DECIMAL(p,s)` on any physical type | `Decimal32` to `Decimal256(p,s)` |
//! | `DATE` | `Date32` |
//! | `TIME(unit)` | `Time32` or `Time64` in the unit |
//! | `TIMESTAMP(unit, adjusted to UTC)` | `Timestamp(unit, "UTC")`; without the UTC flag `Timestamp(unit)` |
//! | `INT96` | `Timestamp(ns)` |
//! | `STRING`, `ENUM`, `JSON` | `Utf8` (or the embedded Arrow string type) |
//! | `BYTE_ARRAY`, `FIXED_LEN_BYTE_ARRAY` | `Binary`, `FixedSizeBinary` |
//! | `UUID` | `FixedSizeBinary(16)` |
//! | `LIST`, `MAP`, groups | `List`, `Map`, `Struct` of the above |
//!
//! Every file of one plan must have the same Arrow schema; a file that does
//! not fails the plan with its name.
//!
//! # CSV
//!
//! CSV has no types. Every column is `Utf8` unless the stream declares its
//! type; a declared type is parsed strictly, and a value that does not
//! parse fails the read with its file, column and row. Nothing is inferred
//! from the data.
//!
//! | Declared | Arrow | Accepted text |
//! |---|---|---|
//! | `utf8` (default) | `Utf8` | anything valid in UTF-8 |
//! | `boolean` | `Boolean` | `true`, `false`, any case |
//! | `int32`, `int64` | `Int32`, `Int64` | an optional sign and digits |
//! | `float64` | `Float64` | Rust's float syntax, `NaN` and `inf` included |
//! | `decimal(p,s)` | `Decimal128(p,s)`, `Decimal256(p,s)` above 38 | digits with at most `s` fraction digits after trailing zeros; no exponent, no rounding |
//! | `date` | `Date32` | `YYYY-MM-DD` |
//! | `timestamp` | `Timestamp(us)` | `YYYY-MM-DD HH:MM:SS[.f]`, `T` or a space between; digits past microseconds must be zeros |
//! | `timestamp_tz` | `Timestamp(us, "UTC")` | the same with `Z` or `+HH:MM` / `-HH:MM` |
//!
//! An empty field is NULL in every column, `Utf8` included: CSV cannot tell
//! an empty value from a missing one.

use std::sync::Arc;

use arrow_array::types::{
    ArrowPrimitiveType, Date32Type, Decimal128Type, Decimal256Type, Float64Type, Int32Type,
    Int64Type, TimestampMicrosecondType,
};
use arrow_array::{Array, ArrayRef, BooleanArray, PrimitiveArray, StringArray};
use arrow_buffer::{BooleanBufferBuilder, i256};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use dexaflow_source_contract::civil::{days_from_civil, days_in_month};
use serde::{Deserialize, Serialize};

/// One column of a plan.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlannedColumn {
    /// Name.
    pub name: String,
    /// The Arrow type every batch has for it.
    pub data_type: DataType,
    /// The CSV type the stream declared; `None` for Parquet.
    pub csv_type: Option<CsvType>,
    /// The type as the file names it, for messages: the Arrow type of a
    /// Parquet column, the declaration of a CSV column.
    pub source_type: String,
}

impl PlannedColumn {
    /// A Parquet column.
    #[must_use]
    pub fn parquet(name: &str, data_type: DataType) -> Self {
        Self {
            name: name.to_owned(),
            source_type: data_type.to_string(),
            data_type,
            csv_type: None,
        }
    }

    /// A CSV column of a declared type.
    #[must_use]
    pub fn csv(name: &str, csv_type: CsvType) -> Self {
        Self {
            name: name.to_owned(),
            data_type: csv_type.arrow_type(),
            source_type: csv_type.declaration(),
            csv_type: Some(csv_type),
        }
    }

    /// The Arrow field of the column.
    #[must_use]
    pub fn field(&self) -> Field {
        Field::new(&self.name, self.data_type.clone(), true)
    }
}

impl dexaflow_source_contract::PlanColumn for PlannedColumn {
    fn name(&self) -> &str {
        &self.name
    }
    fn source_type(&self) -> &str {
        &self.source_type
    }
    fn same_type(&self, other: &Self) -> bool {
        self.data_type == other.data_type && self.csv_type == other.csv_type
    }
}

/// The Arrow schema of planned columns.
#[must_use]
pub fn arrow_schema(columns: &[PlannedColumn]) -> SchemaRef {
    Arc::new(Schema::new(
        columns.iter().map(PlannedColumn::field).collect::<Vec<_>>(),
    ))
}

/// A declared CSV column type.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "type")]
pub enum CsvType {
    /// Text.
    Utf8,
    /// `true` or `false`.
    Boolean,
    /// A 32 bit integer.
    Int32,
    /// A 64 bit integer.
    Int64,
    /// A double.
    Float64,
    /// An exact decimal.
    Decimal {
        /// Precision.
        precision: u8,
        /// Scale.
        scale: i8,
    },
    /// A date.
    Date,
    /// A time without a zone.
    Timestamp,
    /// An instant with its offset.
    TimestampTz,
}

impl CsvType {
    /// Parses a declared type.
    ///
    /// # Errors
    ///
    /// Why the declaration is not accepted.
    pub fn parse(text: &str) -> Result<Self, String> {
        let t = text.trim().to_ascii_lowercase();
        let simple = match t.as_str() {
            "utf8" | "string" | "text" => Some(Self::Utf8),
            "boolean" | "bool" => Some(Self::Boolean),
            "int32" => Some(Self::Int32),
            "int64" | "bigint" => Some(Self::Int64),
            "float64" | "double" => Some(Self::Float64),
            "date" => Some(Self::Date),
            "timestamp" => Some(Self::Timestamp),
            "timestamp_tz" | "timestamptz" => Some(Self::TimestampTz),
            _ => None,
        };
        if let Some(s) = simple {
            return Ok(s);
        }
        let bad = || {
            format!(
                "type {text:?} is not one of utf8, boolean, int32, int64, float64, decimal(p,s), date, timestamp, timestamp_tz"
            )
        };
        let inner = t
            .strip_prefix("decimal(")
            .and_then(|r| r.strip_suffix(')'))
            .ok_or_else(bad)?;
        let (p, s) = inner.split_once(',').ok_or_else(bad)?;
        let precision: u8 = p.trim().parse().map_err(|_| bad())?;
        let scale: i8 = s.trim().parse().map_err(|_| bad())?;
        if precision == 0 || precision > 76 || scale < 0 || i16::from(scale) > i16::from(precision)
        {
            return Err(format!(
                "decimal({precision},{scale}): precision 1 to 76, scale 0 to precision"
            ));
        }
        Ok(Self::Decimal { precision, scale })
    }

    /// The name of the type, for messages.
    #[must_use]
    pub fn name(&self) -> &'static str {
        match self {
            Self::Utf8 => "utf8",
            Self::Boolean => "boolean",
            Self::Int32 => "int32",
            Self::Int64 => "int64",
            Self::Float64 => "float64",
            Self::Decimal { .. } => "decimal",
            Self::Date => "date",
            Self::Timestamp => "timestamp",
            Self::TimestampTz => "timestamp_tz",
        }
    }

    /// The declaration as a stream writes it, `decimal(10,2)` included.
    #[must_use]
    pub fn declaration(&self) -> String {
        match self {
            Self::Decimal { precision, scale } => format!("decimal({precision},{scale})"),
            other => other.name().to_owned(),
        }
    }

    /// The Arrow type of the values.
    #[must_use]
    pub fn arrow_type(&self) -> DataType {
        match *self {
            Self::Utf8 => DataType::Utf8,
            Self::Boolean => DataType::Boolean,
            Self::Int32 => DataType::Int32,
            Self::Int64 => DataType::Int64,
            Self::Float64 => DataType::Float64,
            Self::Decimal { precision, scale } if precision <= 38 => {
                DataType::Decimal128(precision, scale)
            }
            Self::Decimal { precision, scale } => DataType::Decimal256(precision, scale),
            Self::Date => DataType::Date32,
            Self::Timestamp => DataType::Timestamp(TimeUnit::Microsecond, None),
            Self::TimestampTz => DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
        }
    }

    /// Converts a column of text into the type. Returns the row and the
    /// reason of the first value that does not parse.
    ///
    /// # Errors
    ///
    /// `(row, reason)` of the first bad value.
    pub fn convert(&self, text: &StringArray) -> Result<ArrayRef, (usize, String)> {
        Ok(match *self {
            Self::Utf8 => Arc::new(text.clone()),
            Self::Boolean => {
                let mut values = BooleanBufferBuilder::new(text.len());
                for i in 0..text.len() {
                    let v = text.is_valid(i) && parse_bool(text.value(i)).map_err(|e| (i, e))?;
                    values.append(v);
                }
                Arc::new(BooleanArray::new(values.finish(), text.nulls().cloned()))
            }
            Self::Int32 => Arc::new(primitive::<Int32Type>(text, |s| {
                s.parse::<i32>().map_err(|e| format!("{s:?}: {e}"))
            })?),
            Self::Int64 => Arc::new(primitive::<Int64Type>(text, |s| {
                s.parse::<i64>().map_err(|e| format!("{s:?}: {e}"))
            })?),
            Self::Float64 => Arc::new(primitive::<Float64Type>(text, |s| {
                s.parse::<f64>().map_err(|e| format!("{s:?}: {e}"))
            })?),
            Self::Decimal { precision, scale } if precision <= 38 => Arc::new(
                primitive::<Decimal128Type>(text, |s| decimal128(s, precision, scale))?
                    .with_precision_and_scale(precision, scale)
                    .map_err(|e| (0, e.to_string()))?,
            ),
            Self::Decimal { precision, scale } => Arc::new(
                primitive::<Decimal256Type>(text, |s| {
                    decimal_digits(s, precision, scale).map(|(neg, d)| fold_i256(neg, &d))
                })?
                .with_precision_and_scale(precision, scale)
                .map_err(|e| (0, e.to_string()))?,
            ),
            Self::Date => Arc::new(primitive::<Date32Type>(text, parse_date)?),
            Self::Timestamp => Arc::new(primitive::<TimestampMicrosecondType>(text, |s| {
                parse_timestamp(s, false)
            })?),
            Self::TimestampTz => Arc::new(
                primitive::<TimestampMicrosecondType>(text, |s| parse_timestamp(s, true))?
                    .with_timezone("UTC"),
            ),
        })
    }
}

/// Parses every valid value of `text` with `parse`; the nulls stay those of
/// the text. O(rows), one allocation for the values.
fn primitive<T: ArrowPrimitiveType>(
    text: &StringArray,
    parse: impl Fn(&str) -> Result<T::Native, String>,
) -> Result<PrimitiveArray<T>, (usize, String)> {
    let mut values = Vec::with_capacity(text.len());
    for i in 0..text.len() {
        if text.is_valid(i) {
            values.push(parse(text.value(i)).map_err(|e| (i, e))?);
        } else {
            values.push(T::Native::default());
        }
    }
    Ok(PrimitiveArray::new(values.into(), text.nulls().cloned()))
}

/// An exact decimal of precision 38 or less, read straight into its
/// unscaled integer: no allocation, no rounding. O(digits).
fn decimal128(s: &str, precision: u8, scale: i8) -> Result<i128, String> {
    let bad = || format!("{s:?} is not a decimal({precision},{scale})");
    let b = s.as_bytes();
    let (neg, body) = match b.first() {
        Some(b'-') => (true, &b[1..]),
        Some(b'+') => (false, &b[1..]),
        _ => (false, b),
    };
    let scale = usize::try_from(scale).map_err(|_| bad())?;
    let (mut v, mut significant, mut frac, mut dot, mut any) =
        (0i128, 0usize, 0usize, false, false);
    for &c in body {
        if c == b'.' && !dot {
            dot = true;
            continue;
        }
        if !c.is_ascii_digit() {
            return Err(bad());
        }
        any = true;
        let d = i128::from(c - b'0');
        if dot {
            frac += 1;
            if frac > scale {
                if d != 0 {
                    return Err(format!("{s:?} has more than {scale} fraction digits"));
                }
                continue;
            }
        }
        if significant > 0 || d != 0 {
            significant += 1;
            if significant > usize::from(precision) {
                return Err(format!("{s:?} does not fit precision {precision}"));
            }
        }
        v = v * 10 + d;
    }
    if !any {
        return Err(bad());
    }
    // The fraction digits the text left out count as significant once a
    // nonzero digit came. A zero never fails here: its padding is at most
    // the scale, which is at most the precision.
    let pad = scale - frac.min(scale);
    if significant + pad > usize::from(precision) {
        return Err(format!("{s:?} does not fit precision {precision}"));
    }
    v *= 10i128.pow(u32::try_from(pad).map_err(|_| bad())?);
    Ok(if neg { -v } else { v })
}

fn parse_bool(s: &str) -> Result<bool, String> {
    if s.eq_ignore_ascii_case("true") {
        Ok(true)
    } else if s.eq_ignore_ascii_case("false") {
        Ok(false)
    } else {
        Err(format!("{s:?} is not true or false"))
    }
}

/// The sign and the digits of an exact decimal at `scale`: fraction digits
/// past the scale must be zeros, and the significant digits must fit the
/// precision.
fn decimal_digits(s: &str, precision: u8, scale: i8) -> Result<(bool, Vec<u8>), String> {
    let bad = || format!("{s:?} is not a decimal({precision},{scale})");
    let b = s.as_bytes();
    let (neg, body) = match b.first() {
        Some(b'-') => (true, &b[1..]),
        Some(b'+') => (false, &b[1..]),
        _ => (false, b),
    };
    let (int, frac) = match body.iter().position(|c| *c == b'.') {
        Some(i) => (&body[..i], &body[i + 1..]),
        None => (body, &[][..]),
    };
    if (int.is_empty() && frac.is_empty()) || !int.iter().chain(frac).all(u8::is_ascii_digit) {
        return Err(bad());
    }
    let scale = usize::try_from(scale).map_err(|_| bad())?;
    if frac
        .get(scale..)
        .is_some_and(|rest| rest.iter().any(|c| *c != b'0'))
    {
        return Err(format!("{s:?} has more than {scale} fraction digits"));
    }
    let mut digits: Vec<u8> = int.iter().map(|c| c - b'0').collect();
    for i in 0..scale {
        digits.push(frac.get(i).map_or(0, |c| c - b'0'));
    }
    let start = digits.iter().position(|d| *d != 0).unwrap_or(digits.len());
    if digits.len() - start > usize::from(precision) {
        return Err(format!("{s:?} does not fit precision {precision}"));
    }
    Ok((neg, digits[start..].to_vec()))
}

fn fold_i256(neg: bool, d: &[u8]) -> i256 {
    let ten = i256::from_i128(10);
    let v = d.iter().fold(i256::ZERO, |acc, x| {
        acc.wrapping_mul(ten)
            .wrapping_add(i256::from_i128(i128::from(*x)))
    });
    if neg { v.wrapping_neg() } else { v }
}

/// The value of exactly `n` ASCII digits.
fn digits(s: &str, n: usize) -> Option<i64> {
    let b = s.as_bytes();
    if b.len() != n {
        return None;
    }
    b.iter().try_fold(0i64, |acc, c| {
        c.is_ascii_digit().then(|| acc * 10 + i64::from(c - b'0'))
    })
}

/// Days of `YYYY-MM-DD`.
#[allow(clippy::many_single_char_names)]
fn date_days(s: &str) -> Option<i64> {
    let b = s.as_bytes();
    if b.len() != 10 || b[4] != b'-' || b[7] != b'-' {
        return None;
    }
    let (y, m, d) = (
        digits(&s[..4], 4)?,
        digits(&s[5..7], 2)?,
        digits(&s[8..], 2)?,
    );
    if !(1..=12).contains(&m) || d < 1 || d > days_in_month(y, m) {
        return None;
    }
    Some(days_from_civil(y, m, d))
}

fn parse_date(s: &str) -> Result<i32, String> {
    date_days(s)
        .and_then(|d| i32::try_from(d).ok())
        .ok_or_else(|| format!("{s:?} is not a date YYYY-MM-DD"))
}

/// Microseconds of `YYYY-MM-DD[T ]HH:MM:SS[.f]`, then the offset when `tz`.
fn parse_timestamp(s: &str, tz: bool) -> Result<i64, String> {
    let bad = || {
        if tz {
            format!("{s:?} is not a timestamp with an offset (YYYY-MM-DD HH:MM:SS[.f]Z or +HH:MM)")
        } else {
            format!("{s:?} is not a timestamp YYYY-MM-DD HH:MM:SS[.f]")
        }
    };
    let days = date_days(s.get(..10).ok_or_else(bad)?).ok_or_else(bad)?;
    let rest = s[10..].strip_prefix(['T', ' ']).ok_or_else(bad)?;
    let hms = rest.get(..8).ok_or_else(bad)?;
    let mut rest = &rest[8..];
    let t = hms.as_bytes();
    if t[2] != b':' || t[5] != b':' {
        return Err(bad());
    }
    let (h, mi, sec) = (
        digits(&hms[..2], 2).ok_or_else(bad)?,
        digits(&hms[3..5], 2).ok_or_else(bad)?,
        digits(&hms[6..], 2).ok_or_else(bad)?,
    );
    if h > 23 || mi > 59 || sec > 59 {
        return Err(bad());
    }
    let mut micros = 0i64;
    if let Some(f) = rest.strip_prefix('.') {
        let end = f
            .bytes()
            .position(|b| !b.is_ascii_digit())
            .unwrap_or(f.len());
        let frac = &f[..end];
        if frac.is_empty() {
            return Err(bad());
        }
        if frac.get(6..).is_some_and(|r| r.bytes().any(|b| b != b'0')) {
            return Err(format!("{s:?} is more precise than microseconds"));
        }
        for i in 0..6 {
            micros = micros * 10 + frac.as_bytes().get(i).map_or(0, |c| i64::from(c - b'0'));
        }
        rest = &f[end..];
    }
    let offset = if tz {
        match rest {
            "Z" | "z" => 0,
            _ => {
                let (sign, hm) = match rest.as_bytes().first() {
                    Some(b'+') => (1, &rest[1..]),
                    Some(b'-') => (-1, &rest[1..]),
                    _ => return Err(bad()),
                };
                let (oh, om) = hm.split_once(':').ok_or_else(bad)?;
                let (oh, om) = (
                    digits(oh, 2).ok_or_else(bad)?,
                    digits(om, 2).ok_or_else(bad)?,
                );
                if oh > 23 || om > 59 {
                    return Err(bad());
                }
                sign * (oh * 3600 + om * 60)
            }
        }
    } else if rest.is_empty() {
        0
    } else {
        return Err(bad());
    };
    Ok(((days * 86_400 + h * 3600 + mi * 60 + sec) - offset) * 1_000_000 + micros)
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::cast::AsArray;

    fn text(values: &[Option<&str>]) -> StringArray {
        values.iter().copied().collect()
    }

    #[test]
    fn declarations_parse() {
        let ok = [
            ("utf8", CsvType::Utf8),
            ("String", CsvType::Utf8),
            ("text", CsvType::Utf8),
            ("bool", CsvType::Boolean),
            ("BOOLEAN", CsvType::Boolean),
            ("int32", CsvType::Int32),
            ("bigint", CsvType::Int64),
            ("int64", CsvType::Int64),
            ("double", CsvType::Float64),
            ("float64", CsvType::Float64),
            ("date", CsvType::Date),
            ("timestamp", CsvType::Timestamp),
            ("timestamptz", CsvType::TimestampTz),
            ("timestamp_tz", CsvType::TimestampTz),
            (
                " decimal( 10 , 2 ) ",
                CsvType::Decimal {
                    precision: 10,
                    scale: 2,
                },
            ),
            (
                "decimal(5,5)",
                CsvType::Decimal {
                    precision: 5,
                    scale: 5,
                },
            ),
            (
                "decimal(76,0)",
                CsvType::Decimal {
                    precision: 76,
                    scale: 0,
                },
            ),
        ];
        for (t, want) in ok {
            assert_eq!(CsvType::parse(t), Ok(want), "{t}");
        }
        for bad in [
            "int",
            "decimal",
            "decimal(10)",
            "decimal(77,0)",
            "decimal(0,0)",
            "decimal(5,6)",
            "decimal(5,-1)",
            "decimal(a,b)",
            "decimal(10,2",
            "varchar",
        ] {
            assert!(CsvType::parse(bad).is_err(), "{bad}");
        }
        assert_eq!(
            CsvType::Decimal {
                precision: 38,
                scale: 2
            }
            .arrow_type(),
            DataType::Decimal128(38, 2)
        );
        assert_eq!(
            CsvType::Decimal {
                precision: 39,
                scale: 2
            }
            .arrow_type(),
            DataType::Decimal256(39, 2)
        );
        assert_eq!(
            CsvType::TimestampTz.arrow_type(),
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
        );
        assert_eq!(
            CsvType::Timestamp.arrow_type(),
            DataType::Timestamp(TimeUnit::Microsecond, None)
        );
        for t in [
            CsvType::Utf8,
            CsvType::Boolean,
            CsvType::Int32,
            CsvType::Int64,
            CsvType::Float64,
            CsvType::Date,
            CsvType::Timestamp,
            CsvType::TimestampTz,
        ] {
            assert_eq!(CsvType::parse(t.name()), Ok(t), "{t:?}");
        }
        assert_eq!(
            CsvType::Decimal {
                precision: 1,
                scale: 0
            }
            .name(),
            "decimal"
        );
    }

    #[test]
    fn integers_floats_and_booleans_parse_strictly() {
        let a = CsvType::Int64
            .convert(&text(&[Some("-9223372036854775808"), None, Some("+7")]))
            .unwrap();
        let a = a.as_primitive::<Int64Type>();
        assert_eq!((a.value(0), a.is_null(1), a.value(2)), (i64::MIN, true, 7));
        assert_eq!(
            CsvType::Int64
                .convert(&text(&[Some("1"), Some("1.0")]))
                .unwrap_err()
                .0,
            1
        );
        assert!(
            CsvType::Int32
                .convert(&text(&[Some("2147483648")]))
                .is_err()
        );
        let a = CsvType::Int32.convert(&text(&[Some("-5")])).unwrap();
        assert_eq!(a.as_primitive::<Int32Type>().value(0), -5);
        let a = CsvType::Float64
            .convert(&text(&[Some("NaN"), Some("-inf"), Some("1e3")]))
            .unwrap();
        let a = a.as_primitive::<Float64Type>();
        assert!(
            a.value(0).is_nan() && a.value(1).is_infinite() && (a.value(2) - 1000.0).abs() < 1e-9
        );
        assert!(CsvType::Float64.convert(&text(&[Some("x")])).is_err());
        let a = CsvType::Boolean
            .convert(&text(&[Some("TRUE"), Some("false"), None]))
            .unwrap();
        let a = a.as_boolean();
        assert!(a.value(0) && !a.value(1) && a.is_null(2));
        assert!(CsvType::Boolean.convert(&text(&[Some("1")])).is_err());
        let a = CsvType::Utf8.convert(&text(&[Some("é")])).unwrap();
        assert_eq!(a.as_string::<i32>().value(0), "é");
    }

    #[test]
    fn decimals_are_exact_and_never_round() {
        let t = CsvType::Decimal {
            precision: 6,
            scale: 2,
        };
        let a = t
            .convert(&text(&[
                Some("1234.5"),
                Some("-0.01"),
                Some("12.3400"),
                Some(".5"),
                Some("7."),
                Some("+3"),
            ]))
            .unwrap();
        let a = a.as_primitive::<Decimal128Type>();
        assert_eq!(a.values().to_vec(), vec![123_450, -1, 1234, 50, 700, 300]);
        for bad in [
            "1.234", "12345.0", "1e3", "", ".", "-", "1.2.3", "abc", "1,5",
        ] {
            assert!(t.convert(&text(&[Some(bad)])).is_err(), "{bad}");
        }
        let t = CsvType::Decimal {
            precision: 50,
            scale: 10,
        };
        let s = format!("-{}.{}", "9".repeat(40), "1".repeat(10));
        let a = t.convert(&text(&[Some(&s)])).unwrap();
        assert_eq!(
            a.as_primitive::<Decimal256Type>().value(0),
            i256::from_string(&format!("-{}{}", "9".repeat(40), "1".repeat(10))).unwrap()
        );
    }

    #[test]
    fn both_decimal_paths_agree_on_every_case() {
        let cases = [
            "+3", "-0.01", "1.2300", "1.234", ".5", "7.", "", ".", "-", "+", "1.2.3", "00012.5",
            "9999.99", "99999.99", "999999", "0.00", "-0", "1e3", "12,5", "\u{661}", "0",
            "000.000", "12345", "1234.5", "-1234.56", "0.1", "0.10", "0.101",
        ];
        for (p, sc) in [(6u8, 2i8), (3, 1), (2, 2), (5, 0), (7, 3)] {
            for c in cases {
                let narrow = decimal128(c, p, sc);
                let wide = decimal_digits(c, p, sc).map(|(neg, d)| fold_i256(neg, &d));
                match (&narrow, &wide) {
                    (Ok(a), Ok(b)) => assert_eq!(i256::from_i128(*a), *b, "{c} ({p},{sc})"),
                    (Err(_), Err(_)) => {}
                    _ => panic!("{c} ({p},{sc}): {narrow:?} vs {wide:?}"),
                }
            }
        }
        assert_eq!(decimal128("00012.5", 3, 1), Ok(125));
        assert_eq!(decimal128("9999.99", 6, 2), Ok(999_999));
        assert!(decimal128("99999.99", 6, 2).is_err());
        assert_eq!(decimal128("0", 2, 2), Ok(0));
        assert_eq!(decimal128("12", 4, 2), Ok(1200));
        assert!(decimal128("123", 4, 2).is_err());
        assert_eq!(decimal_digits("+3", 2, 0), Ok((false, vec![3])));
        assert_eq!(decimal_digits("0.10", 3, 2), Ok((false, vec![1, 0])));
    }

    #[test]
    fn dates_and_timestamps_parse_strictly() {
        let a = CsvType::Date
            .convert(&text(&[Some("1970-01-02"), Some("2024-02-29")]))
            .unwrap();
        let a = a.as_primitive::<Date32Type>();
        assert_eq!(a.value(0), 1);
        assert_eq!(i64::from(a.value(1)), days_from_civil(2024, 2, 29));
        for bad in [
            "2023-02-29",
            "2024-13-01",
            "2024-00-10",
            "2024-01-00",
            "24-01-01",
            "2024/01/01",
            "2024/01-01",
            "2024-01/01",
            "2024-1-1",
        ] {
            assert!(CsvType::Date.convert(&text(&[Some(bad)])).is_err(), "{bad}");
        }
        let ts = |s: &str, tz: bool| parse_timestamp(s, tz);
        assert_eq!(ts("1970-01-01 00:00:01", false), Ok(1_000_000));
        assert_eq!(ts("1970-01-01T00:00:00.5", false), Ok(500_000));
        assert_eq!(ts("1970-01-01T00:00:00.123456000", false), Ok(123_456));
        assert_eq!(ts("1970-01-01T00:00:00.123456", false), Ok(123_456));
        assert_eq!(ts("1969-12-31 23:59:59.999999", false), Ok(-1));
        assert_eq!(ts("1970-01-01 01:00:00+01:00", true), Ok(0));
        assert_eq!(ts("1970-01-02 23:59:00+23:59", true), Ok(86_400_000_000));
        assert_eq!(ts("1970-01-01 00:00:00-00:30", true), Ok(1_800_000_000));
        assert_eq!(ts("1970-01-01T00:00:00.000001Z", true), Ok(1));
        for bad in [
            "1970-01-01 00:00:00.1234567",
            "1970-01-01 24:00:00",
            "1970-01-01 00:60:00",
            "1970-01-01 00:00:60",
            "1970-01-01 00:00",
            "1970-01-01_00:00:00",
            "1970-01-01 00:00:00.",
            "1970-01-01 00:00:00Z",
            "1970-01-01 0a:00:00",
            "1970-01-01 00x00:00",
            "1970-01-01 00:00x00",
            "1970-01-0é 00:00:00",
            "1970-01-01 00:00:0é0",
            "1970-01-01",
        ] {
            assert!(ts(bad, false).is_err(), "{bad}");
        }
        for bad in [
            "1970-01-01 00:00:00",
            "1970-01-01 00:00:00+1:00",
            "1970-01-01 00:00:00+24:00",
            "1970-01-01 00:00:00+01:60",
            "1970-01-01 00:00:00 UTC",
            "1970-01-01 00:00:00+0100",
        ] {
            assert!(ts(bad, true).is_err(), "{bad}");
        }
        let a = CsvType::TimestampTz
            .convert(&text(&[Some("1970-01-01 00:00:00Z"), None]))
            .unwrap();
        assert_eq!(a.data_type(), &CsvType::TimestampTz.arrow_type());
        assert_eq!(a.as_primitive::<TimestampMicrosecondType>().value(0), 0);
        let a = CsvType::Timestamp
            .convert(&text(&[Some("1970-01-01 00:00:00")]))
            .unwrap();
        assert_eq!(a.data_type(), &CsvType::Timestamp.arrow_type());
        assert!(ts("é970-01-01 00:00:00", false).is_err());
        assert!(ts("2024-01-01 00:00:0é", false).is_err());
        assert!(ts("2024-01-01 00:00:00é", false).is_err());
        assert!(CsvType::Date.convert(&text(&[Some("2024-01-é1")])).is_err());
    }

    #[test]
    fn planned_columns_compare_by_types() {
        use dexaflow_source_contract::PlanColumn;
        let a = PlannedColumn::csv("a", CsvType::Int64);
        assert!(a.same_type(&a.clone()));
        assert_eq!(PlanColumn::source_type(&a), "int64");
        assert_eq!(PlanColumn::name(&a), "a");
        let b = PlannedColumn::parquet("a", DataType::Int64);
        assert!(!a.same_type(&b));
        assert_eq!(PlanColumn::source_type(&b), "Int64");
        let mut c = a.clone();
        c.data_type = DataType::Int32;
        assert!(!a.same_type(&c));
        let d = PlannedColumn::csv(
            "d",
            CsvType::Decimal {
                precision: 10,
                scale: 2,
            },
        );
        assert_eq!(PlanColumn::source_type(&d), "decimal(10,2)");
        assert_eq!(d.data_type, DataType::Decimal128(10, 2));
        assert_eq!(arrow_schema(&[a]).field(0).name(), "a");
    }
}
