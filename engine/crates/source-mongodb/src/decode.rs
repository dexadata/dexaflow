//! Raw BSON documents decoded straight into Arrow builders.
//!
//! The reader hands each document as the server sent it (a borrowed
//! `RawDocument`); the decoder walks its elements once, finds each field's
//! column by name and appends the value, so no document object is built.
//! A column the document lacks is null.
//!
//! # Bad values
//!
//! A value its column's kind does not hold (see [`crate::types`]) and a
//! field the plan has no column for are bad values for a schema the plan
//! fixed from a sample. MongoDB meets them in ordinary use, so the default
//! is [`OnBadValue::Rescue`] (ADR 0128 item 6 as amended, rule 4): the
//! column stays null and the value goes, as relaxed Extended JSON, into the
//! `_rescued_data` column, a JSON object of field name to value, its keys
//! sorted. Totals
//! reconcile: every field of every document is either in its column or in
//! the rescue column. Under [`OnBadValue::Fail`] the read fails, naming the
//! field, the document's `_id` and the type found.
//!
//! Cost: O(fields) per document plus a hash lookup per field; text kinds
//! copy their bytes once into the builder.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::builder::{
    BinaryBuilder, BooleanBuilder, Float64Builder, Int32Builder, Int64Builder, StringBuilder,
    TimestampMicrosecondBuilder,
};
use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::SchemaRef;
use bson::{Bson, RawBsonRef, RawDocument};
use dexaflow_source_contract::BatchLimits;
use serde::{Deserialize, Serialize};

use crate::error::{Error, Result};
use crate::types::{Kind, PlannedColumn, Seen, arrow_schema};

/// What a read does with a bad value.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OnBadValue {
    /// The column stays null and the value goes to `_rescued_data`.
    #[default]
    Rescue,
    /// The read fails, naming the field and the document.
    Fail,
}

enum Column {
    Text(StringBuilder),
    Int32(Int32Builder),
    Int64(Int64Builder),
    Double(Float64Builder),
    Boolean(BooleanBuilder),
    Date(TimestampMicrosecondBuilder),
    Binary(BinaryBuilder),
}

impl Column {
    fn new(kind: Kind, rows: usize) -> Self {
        match kind {
            Kind::ObjectId | Kind::String | Kind::Decimal | Kind::Uuid | Kind::Json => {
                Self::Text(StringBuilder::with_capacity(rows, rows * 16))
            }
            Kind::Int32 => Self::Int32(Int32Builder::with_capacity(rows)),
            Kind::Int64 => Self::Int64(Int64Builder::with_capacity(rows)),
            Kind::Double => Self::Double(Float64Builder::with_capacity(rows)),
            Kind::Boolean => Self::Boolean(BooleanBuilder::with_capacity(rows)),
            Kind::Date => Self::Date(TimestampMicrosecondBuilder::with_capacity(rows)),
            Kind::Binary => Self::Binary(BinaryBuilder::with_capacity(rows, rows * 16)),
        }
    }

    fn null(&mut self) {
        match self {
            Self::Text(b) => b.append_null(),
            Self::Int32(b) => b.append_null(),
            Self::Int64(b) => b.append_null(),
            Self::Double(b) => b.append_null(),
            Self::Boolean(b) => b.append_null(),
            Self::Date(b) => b.append_null(),
            Self::Binary(b) => b.append_null(),
        }
    }

    fn finish(&mut self) -> ArrayRef {
        match self {
            Self::Text(b) => Arc::new(b.finish()),
            Self::Int32(b) => Arc::new(b.finish()),
            Self::Int64(b) => Arc::new(b.finish()),
            Self::Double(b) => Arc::new(b.finish()),
            Self::Boolean(b) => Arc::new(b.finish()),
            Self::Date(b) => Arc::new(b.finish().with_timezone("UTC")),
            Self::Binary(b) => Arc::new(b.finish()),
        }
    }
}

/// Appends `value` to `col` of `kind`; `false` when the kind does not hold
/// it (nothing is appended then).
/// The input bytes of one value: its text, bytes or nested document; a
/// value of a fixed size counts as none, since no limit is that small.
fn value_bytes(value: &RawBsonRef<'_>) -> usize {
    match value {
        RawBsonRef::String(t) | RawBsonRef::JavaScriptCode(t) => t.len(),
        RawBsonRef::Binary(b) => b.bytes.len(),
        RawBsonRef::Document(d) => d.as_bytes().len(),
        RawBsonRef::Array(a) => a.as_bytes().len(),
        _ => 0,
    }
}

fn append(col: &mut Column, kind: Kind, value: &RawBsonRef<'_>) -> bool {
    match (col, kind, value) {
        (Column::Text(b), Kind::ObjectId, RawBsonRef::ObjectId(o)) => b.append_value(o.to_hex()),
        (Column::Text(b), Kind::String, RawBsonRef::String(s)) => b.append_value(s),
        (Column::Text(b), Kind::Decimal, RawBsonRef::Decimal128(d)) => {
            b.append_value(d.to_string());
        }
        (Column::Text(b), Kind::Uuid, RawBsonRef::Binary(bin)) if Seen::of(value) == Seen::Uuid => {
            b.append_value(uuid_text(bin.bytes));
        }
        (Column::Text(b), Kind::Json, v) => b.append_value(json_text(v)),
        (Column::Int32(b), _, RawBsonRef::Int32(v)) => b.append_value(*v),
        (Column::Int64(b), _, RawBsonRef::Int32(v)) => b.append_value(i64::from(*v)),
        (Column::Int64(b), _, RawBsonRef::Int64(v)) => b.append_value(*v),
        (Column::Double(b), _, RawBsonRef::Double(v)) => b.append_value(*v),
        (Column::Double(b), _, RawBsonRef::Int32(v)) => b.append_value(f64::from(*v)),
        (Column::Boolean(b), _, RawBsonRef::Boolean(v)) => b.append_value(*v),
        (Column::Date(b), _, RawBsonRef::DateTime(d)) => {
            match d.timestamp_millis().checked_mul(1000) {
                Some(us) => b.append_value(us),
                None => return false,
            }
        }
        (Column::Binary(b), _, RawBsonRef::Binary(bin)) if Seen::of(value) == Seen::Binary => {
            b.append_value(bin.bytes);
        }
        _ => return false,
    }
    true
}

/// A UUID as its hyphenated lowercase text.
fn uuid_text(bytes: &[u8]) -> String {
    let mut s = String::with_capacity(36);
    for (i, b) in bytes.iter().enumerate() {
        if matches!(i, 4 | 6 | 8 | 10) {
            s.push('-');
        }
        s.push(char::from(HEX[usize::from(b >> 4)]));
        s.push(char::from(HEX[usize::from(b & 0xf)]));
    }
    s
}

const HEX: &[u8; 16] = b"0123456789abcdef";

/// A value as relaxed Extended JSON, MongoDB's own text form.
#[must_use]
pub fn json_value(value: &RawBsonRef<'_>) -> serde_json::Value {
    match Bson::try_from(*value) {
        Ok(b) => b.into_relaxed_extjson(),
        // A value the driver already parsed out of a valid document always
        // converts; keep the type name rather than lose the field.
        Err(e) => serde_json::Value::String(format!("unreadable BSON value: {e}")),
    }
}

fn json_text(value: &RawBsonRef<'_>) -> String {
    json_value(value).to_string()
}

/// Turns documents into record batches of a plan's schema.
pub struct Decoder {
    schema: SchemaRef,
    kinds: Vec<Kind>,
    by_name: HashMap<String, usize>,
    columns: Vec<Column>,
    rescued: Option<StringBuilder>,
    on_bad_value: OnBadValue,
    limits: BatchLimits,
    filled: Vec<bool>,
    batch_rows: usize,
    batch_bytes: usize,
    rows: u64,
    rescued_values: u64,
}

impl Decoder {
    /// A decoder for `columns`, closing batches at `limits`.
    #[must_use]
    pub fn new(columns: &[PlannedColumn], on_bad_value: OnBadValue, limits: BatchLimits) -> Self {
        let rescue = on_bad_value == OnBadValue::Rescue;
        let rows = limits.rows.clamp(1, 4096);
        Self {
            schema: arrow_schema(columns, rescue),
            kinds: columns.iter().map(|c| c.kind).collect(),
            by_name: columns
                .iter()
                .enumerate()
                .map(|(i, c)| (c.name.clone(), i))
                .collect(),
            columns: columns.iter().map(|c| Column::new(c.kind, rows)).collect(),
            rescued: rescue.then(StringBuilder::new),
            on_bad_value,
            limits,
            filled: vec![false; columns.len()],
            batch_rows: 0,
            batch_bytes: 0,
            rows: 0,
            rescued_values: 0,
        }
    }

    /// The schema of every batch.
    #[must_use]
    pub fn schema(&self) -> SchemaRef {
        SchemaRef::clone(&self.schema)
    }

    /// Documents decoded so far.
    #[must_use]
    pub fn rows(&self) -> u64 {
        self.rows
    }

    /// Values sent to the rescue column so far.
    #[must_use]
    pub fn rescued_values(&self) -> u64 {
        self.rescued_values
    }

    /// Decodes one document; `true` when the batch is full.
    ///
    /// # Errors
    ///
    /// [`Error::BadValue`] under [`OnBadValue::Fail`]; [`Error::Bson`] for
    /// a malformed document.
    pub fn push(&mut self, doc: &RawDocument) -> Result<bool> {
        self.filled.fill(false);
        let mut rescued: Option<serde_json::Map<String, serde_json::Value>> = None;
        for element in doc {
            let (name, value) = element.map_err(|e| Error::Bson(e.to_string()))?;
            let name = name.as_str();
            let size = value_bytes(&value);
            if size > self.limits.max_value_bytes {
                return Err(Error::ValueTooLarge {
                    field: name.to_owned(),
                    id: id_text(doc),
                    bytes: size,
                    limit: self.limits.max_value_bytes,
                });
            }
            let seen = Seen::of(&value);
            let slot = self.by_name.get(name).copied();
            let repeated = slot.is_some_and(|i| self.filled[i]);
            let placed = match slot {
                Some(i) if !self.filled[i] => {
                    self.filled[i] = true;
                    if seen == Seen::Null {
                        self.columns[i].null();
                        true
                    } else if append(&mut self.columns[i], self.kinds[i], &value) {
                        true
                    } else {
                        self.columns[i].null();
                        false
                    }
                }
                _ => seen == Seen::Null && slot.is_none() && self.rescued.is_none(),
            };
            if placed {
                continue;
            }
            match self.on_bad_value {
                OnBadValue::Fail => {
                    let expected = slot.map(|i| self.kinds[i].name());
                    return Err(Error::BadValue {
                        field: name.to_owned(),
                        id: id_text(doc),
                        found: seen.name().to_owned(),
                        expected: expected.map(str::to_owned),
                    });
                }
                OnBadValue::Rescue => {
                    let map = rescued.get_or_insert_with(serde_json::Map::new);
                    let key = if repeated || map.contains_key(name) {
                        // A field repeated in one document (BSON allows it):
                        // the first is in its column, the others are kept
                        // under a numbered name.
                        unique_key(map, name)
                    } else {
                        name.to_owned()
                    };
                    map.insert(key, json_value(&value));
                    self.rescued_values += 1;
                }
            }
        }
        for (i, filled) in self.filled.iter().enumerate() {
            if !filled {
                self.columns[i].null();
            }
        }
        if let Some(r) = self.rescued.as_mut() {
            match rescued {
                Some(map) => r.append_value(serde_json::Value::Object(map).to_string()),
                None => r.append_null(),
            }
        }
        self.rows += 1;
        self.batch_rows += 1;
        self.batch_bytes += doc.as_bytes().len();
        Ok(self.batch_rows >= self.limits.rows.max(1) || self.batch_bytes >= self.limits.bytes)
    }

    /// The documents decoded since the last batch, or `None` when there are
    /// none.
    ///
    /// # Errors
    ///
    /// When Arrow refuses the arrays (a bug).
    pub fn finish(&mut self) -> Result<Option<RecordBatch>> {
        if self.batch_rows == 0 {
            return Ok(None);
        }
        let mut arrays: Vec<ArrayRef> = self.columns.iter_mut().map(Column::finish).collect();
        if let Some(r) = self.rescued.as_mut() {
            arrays.push(Arc::new(r.finish()));
        }
        self.batch_rows = 0;
        self.batch_bytes = 0;
        RecordBatch::try_new(self.schema(), arrays)
            .map(Some)
            .map_err(|e| Error::Arrow(e.to_string()))
    }
}

/// A field name not yet in `map`: `name`, then `name#2`, `name#3` and so on.
fn unique_key(map: &serde_json::Map<String, serde_json::Value>, name: &str) -> String {
    // A map of n keys holds at most n numbered names, so n + 2 tries find a
    // free one.
    (2..map.len() + 3)
        .map(|n| format!("{name}#{n}"))
        .find(|k| !map.contains_key(k))
        .unwrap_or_default()
}

/// The document's `_id` as relaxed Extended JSON, for messages.
fn id_text(doc: &RawDocument) -> String {
    match doc.get("_id") {
        Ok(Some(v)) => json_text(&v),
        _ => "(no _id)".to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use arrow_array::cast::AsArray;
    use arrow_array::types::{Float64Type, Int32Type, Int64Type, TimestampMicrosecondType};
    use arrow_array::{Array, BinaryArray, BooleanArray};
    use bson::spec::BinarySubtype;
    use bson::{Binary, Decimal128, oid::ObjectId, rawdoc};

    use super::*;

    fn col(name: &str, kind: Kind) -> PlannedColumn {
        PlannedColumn::new(name, kind, "test")
    }

    fn all_kinds() -> Vec<PlannedColumn> {
        vec![
            col("_id", Kind::ObjectId),
            col("s", Kind::String),
            col("i", Kind::Int32),
            col("l", Kind::Int64),
            col("d", Kind::Double),
            col("b", Kind::Boolean),
            col("t", Kind::Date),
            col("m", Kind::Decimal),
            col("bin", Kind::Binary),
            col("u", Kind::Uuid),
            col("j", Kind::Json),
        ]
    }

    #[test]
    fn every_kind_decodes_its_values_and_widenings() {
        let oid = ObjectId::parse_str("65a1b2c3d4e5f60718293a4b").unwrap();
        let mut dec = Decoder::new(&all_kinds(), OnBadValue::Fail, BatchLimits::default());
        let uuid: Vec<u8> = (0..16).collect();
        let doc = rawdoc! {
            "_id": oid,
            "s": "olá",
            "i": -7,
            "l": 9_007_199_254_740_993_i64,
            "d": 2.5,
            "b": true,
            "t": bson::DateTime::from_millis(1_700_000_000_123),
            "m": "12345678901234567890.123456789".parse::<Decimal128>().unwrap(),
            "bin": Binary { subtype: BinarySubtype::Generic, bytes: vec![0, 255] },
            "u": Binary { subtype: BinarySubtype::Uuid, bytes: uuid },
            "j": { "a": [1, { "b": bson::DateTime::from_millis(0) }], "n": 9_007_199_254_740_993_i64 },
        };
        assert!(!dec.push(&doc).unwrap());
        // Widenings: an int in a long and in a double column.
        dec.push(&rawdoc! { "_id": oid, "l": 3, "d": 4 }).unwrap();
        let batch = dec.finish().unwrap().unwrap();
        assert_eq!(batch.num_rows(), 2);
        assert_eq!(batch.num_columns(), 11, "no rescue column under fail");
        let text = |i: usize, row: usize| batch.column(i).as_string::<i32>().value(row).to_owned();
        assert_eq!(text(0, 0), "65a1b2c3d4e5f60718293a4b");
        assert_eq!(text(1, 0), "olá");
        assert_eq!(batch.column(2).as_primitive::<Int32Type>().value(0), -7);
        let l = batch.column(3).as_primitive::<Int64Type>();
        assert_eq!((l.value(0), l.value(1)), (9_007_199_254_740_993, 3));
        let d = batch.column(4).as_primitive::<Float64Type>();
        assert!((d.value(0) - 2.5).abs() < f64::EPSILON && (d.value(1) - 4.0).abs() < f64::EPSILON);
        let b = batch
            .column(5)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .unwrap();
        assert!(b.value(0) && b.is_null(1));
        let t = batch.column(6).as_primitive::<TimestampMicrosecondType>();
        assert_eq!(t.value(0), 1_700_000_000_123_000);
        assert_eq!(t.timezone(), Some("UTC"));
        assert_eq!(text(7, 0), "12345678901234567890.123456789");
        let bin = batch
            .column(8)
            .as_any()
            .downcast_ref::<BinaryArray>()
            .unwrap();
        assert_eq!(bin.value(0), &[0, 255]);
        assert_eq!(text(9, 0), "00010203-0405-0607-0809-0a0b0c0d0e0f");
        assert_eq!(
            text(10, 0),
            r#"{"a":[1,{"b":{"$date":"1970-01-01T00:00:00Z"}}],"n":9007199254740993}"#
        );
        for c in 1..11 {
            if ![3, 4].contains(&c) {
                assert!(batch.column(c).is_null(1), "column {c} is null when absent");
            }
        }
        assert_eq!(dec.rows(), 2);
        assert_eq!(dec.finish().unwrap(), None);
    }

    #[test]
    fn bad_values_and_unplanned_fields_are_rescued_with_their_json() {
        let cols = vec![col("_id", Kind::Int32), col("n", Kind::Int32)];
        let mut dec = Decoder::new(&cols, OnBadValue::Rescue, BatchLimits::default());
        dec.push(&rawdoc! { "_id": 1, "n": 2 }).unwrap();
        dec.push(
            &rawdoc! { "_id": 2, "n": "two", "extra": { "x": 1 }, "gone": bson::RawBson::Null },
        )
        .unwrap();
        dec.push(&rawdoc! { "_id": 3, "n": 9_000_000_000_i64 })
            .unwrap();
        let batch = dec.finish().unwrap().unwrap();
        assert_eq!(batch.schema().field(2).name(), "_rescued_data");
        let n = batch.column(1).as_primitive::<Int32Type>();
        assert_eq!(n.value(0), 2);
        assert!(n.is_null(1) && n.is_null(2));
        let r = batch.column(2).as_string::<i32>();
        assert!(r.is_null(0));
        assert_eq!(r.value(1), r#"{"extra":{"x":1},"gone":null,"n":"two"}"#);
        assert_eq!(r.value(2), r#"{"n":9000000000}"#);
        assert_eq!(dec.rescued_values(), 4);
    }

    #[test]
    fn a_date_past_the_microsecond_range_is_a_bad_value() {
        let cols = vec![col("t", Kind::Date)];
        let mut dec = Decoder::new(&cols, OnBadValue::Rescue, BatchLimits::default());
        dec.push(&rawdoc! { "t": bson::DateTime::MAX }).unwrap();
        dec.push(&rawdoc! { "t": bson::DateTime::from_millis(-1) })
            .unwrap();
        let batch = dec.finish().unwrap().unwrap();
        let t = batch.column(0).as_primitive::<TimestampMicrosecondType>();
        assert!(t.is_null(0));
        assert_eq!(t.value(1), -1000);
        let r = batch.column(1).as_string::<i32>().value(0).to_owned();
        assert!(r.starts_with(r#"{"t":{"$date":"#), "{r}");
    }

    #[test]
    fn a_repeated_field_keeps_the_first_and_rescues_the_rest() {
        let cols = vec![col("a", Kind::Int32)];
        let mut dec = Decoder::new(&cols, OnBadValue::Rescue, BatchLimits::default());
        // BSON allows a name twice; the builder macros do not, so join two
        // documents' bytes by hand.
        let mut bytes = Vec::new();
        let body = [rawdoc! { "a": 1 }, rawdoc! { "a": 2 }, rawdoc! { "a": 3 }]
            .iter()
            .flat_map(|d| d.as_bytes()[4..d.as_bytes().len() - 1].to_vec())
            .collect::<Vec<u8>>();
        let len = i32::try_from(body.len() + 5).unwrap();
        bytes.extend_from_slice(&len.to_le_bytes());
        bytes.extend_from_slice(&body);
        bytes.push(0);
        let doc = RawDocument::from_bytes(&bytes).unwrap();
        dec.push(doc).unwrap();
        let batch = dec.finish().unwrap().unwrap();
        assert_eq!(batch.column(0).as_primitive::<Int32Type>().value(0), 1);
        assert_eq!(
            batch.column(1).as_string::<i32>().value(0),
            r#"{"a#2":2,"a#3":3}"#
        );
    }

    #[test]
    fn under_fail_a_bad_value_names_the_field_the_document_and_the_types() {
        let cols = vec![col("_id", Kind::ObjectId), col("n", Kind::Int32)];
        let mut dec = Decoder::new(&cols, OnBadValue::Fail, BatchLimits::default());
        let oid = ObjectId::parse_str("65a1b2c3d4e5f60718293a4b").unwrap();
        let e = dec.push(&rawdoc! { "_id": oid, "n": 1.5 }).unwrap_err();
        assert_eq!(
            e.to_string(),
            r#"field "n" of the document with _id {"$oid":"65a1b2c3d4e5f60718293a4b"} holds a value of type double where the plan fixed int; set on_bad_value: rescue to keep the row, or declare the field's type"#
        );
        let e = dec.push(&rawdoc! { "x": 1 }).unwrap_err();
        assert_eq!(
            e.to_string(),
            r#"field "x" of the document with _id (no _id) holds a value of type int and the plan has no column for it; set on_bad_value: rescue to keep the row, or declare the field's type"#
        );
        // A null is never bad, in a column or not.
        dec.push(&rawdoc! { "_id": oid, "n": bson::RawBson::Null, "x": bson::RawBson::Null })
            .unwrap();
    }

    #[test]
    fn a_value_over_the_value_limit_fails_whatever_the_rescue() {
        let cols = vec![
            col("_id", Kind::Int32),
            col("s", Kind::String),
            col("b", Kind::Binary),
            col("n", Kind::Int64),
            col("x", Kind::Json),
            col("y", Kind::Boolean),
        ];
        let limits = BatchLimits {
            max_value_bytes: 4,
            ..BatchLimits::default()
        };
        for on_bad_value in [OnBadValue::Rescue, OnBadValue::Fail] {
            let mut dec = Decoder::new(&cols, on_bad_value, limits);
            dec.push(&rawdoc! { "_id": 1, "s": "four", "n": 123_456_789_i64 })
                .unwrap();
            let e = dec.push(&rawdoc! { "_id": 2, "s": "fiver" }).unwrap_err();
            assert_eq!(
                e.to_string(),
                r#"field "s" of the document with _id 2 holds a value of 5 bytes, over the 4 bytes one value may take of this task's memory"#
            );
            let big = bson::Binary {
                subtype: bson::spec::BinarySubtype::Generic,
                bytes: vec![0; 5],
            };
            assert!(dec.push(&rawdoc! { "b": big }).is_err());
            assert!(dec.push(&rawdoc! { "x": { "a": 1 } }).is_err());
            assert!(dec.push(&rawdoc! { "x": [1, 2] }).is_err());
            assert!(
                dec.push(&rawdoc! { "x": bson::RawBson::JavaScriptCode("12345".into()) })
                    .is_err()
            );
            assert!(dec.push(&rawdoc! { "x": 1.5, "y": true }).is_ok());
            assert_eq!(dec.rescued_values(), 0);
        }
    }

    #[test]
    fn batches_close_at_the_row_or_byte_limit() {
        let cols = vec![col("s", Kind::String)];
        let limits = BatchLimits {
            rows: 3,
            bytes: 1 << 20,
            ..BatchLimits::default()
        };
        let mut dec = Decoder::new(&cols, OnBadValue::Rescue, limits);
        assert!(!dec.push(&rawdoc! { "s": "a" }).unwrap());
        assert!(!dec.push(&rawdoc! { "s": "b" }).unwrap());
        assert!(dec.push(&rawdoc! { "s": "c" }).unwrap());
        assert_eq!(dec.finish().unwrap().unwrap().num_rows(), 3);
        let limits = BatchLimits {
            rows: 100,
            bytes: 40,
            ..BatchLimits::default()
        };
        let mut dec = Decoder::new(&cols, OnBadValue::Rescue, limits);
        let big = "x".repeat(50);
        assert!(
            dec.push(&rawdoc! { "s": big }).unwrap(),
            "one large document is one batch"
        );
        assert_eq!(dec.finish().unwrap().unwrap().num_rows(), 1);
    }

    #[test]
    fn uuid_of_another_length_and_other_binary_subtypes() {
        let cols = vec![col("u", Kind::Uuid), col("b", Kind::Binary)];
        let mut dec = Decoder::new(&cols, OnBadValue::Rescue, BatchLimits::default());
        dec.push(&rawdoc! {
            "u": Binary { subtype: BinarySubtype::Uuid, bytes: vec![1, 2] },
            "b": Binary { subtype: BinarySubtype::Uuid, bytes: vec![0; 16] },
        })
        .unwrap();
        dec.push(&rawdoc! { "b": Binary { subtype: BinarySubtype::Md5, bytes: vec![7] } })
            .unwrap();
        let batch = dec.finish().unwrap().unwrap();
        assert!(batch.column(0).is_null(0) && batch.column(1).is_null(0));
        let r = batch.column(2).as_string::<i32>().value(0).to_owned();
        assert_eq!(
            r,
            r#"{"b":{"$binary":{"base64":"AAAAAAAAAAAAAAAAAAAAAA==","subType":"04"}},"u":{"$binary":{"base64":"AQI=","subType":"04"}}}"#
        );
        let bin = batch
            .column(1)
            .as_any()
            .downcast_ref::<BinaryArray>()
            .unwrap();
        assert_eq!(bin.value(1), &[7]);
    }
}
