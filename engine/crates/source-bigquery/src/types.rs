//! How BigQuery types reach the engine.
//!
//! The Storage Read API sends Arrow. The types every sink writes pass
//! through as they come; the others become text by default (ADR 0128 item
//! 6, amendment of 2026-12-30), with the BigQuery type kept in the field's
//! `dexaflow.source_type` metadata, and `unknown_types: fail` refuses them
//! at plan time instead:
//!
//! | BigQuery | Arrow from the service | Engine |
//! |---|---|---|
//! | BOOL | Boolean | as is |
//! | INT64 | Int64 | as is |
//! | FLOAT64 | Float64 | as is |
//! | NUMERIC | Decimal128(38, 9) | as is |
//! | BIGNUMERIC | Decimal256(76, 38) | text, every digit kept |
//! | STRING | Utf8 | as is |
//! | BYTES | Binary | as is |
//! | DATE | Date32 | as is |
//! | DATETIME | Timestamp(us, no zone) | as is |
//! | TIME | Time64(us) | as is |
//! | TIMESTAMP | Timestamp(us, UTC) | as is |
//! | GEOGRAPHY | Utf8 (WKT) | as is, `dexaflow.source_type` GEOGRAPHY |
//! | JSON | Utf8 | as is, `dexaflow.source_type` JSON |
//! | INTERVAL | Interval(MonthDayNano) | text |
//! | STRUCT, RANGE | Struct | JSON text |
//! | ARRAY | List | JSON text |

use std::sync::Arc;

use arrow_array::{Array, ArrayRef, RecordBatch, StringArray};
#[cfg(test)]
use arrow_schema::Fields;
use arrow_schema::{DataType, Field, FieldRef, Schema, SchemaRef, TimeUnit};
use serde::{Deserialize, Serialize};

use crate::{Error, Result};

/// The metadata key that keeps a column's BigQuery type.
pub const SOURCE_TYPE: &str = "dexaflow.source_type";

/// What a plan does with a column of a type no sink writes.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UnknownTypes {
    /// Read it as text (the default).
    #[default]
    Text,
    /// Fail the plan.
    Fail,
}

/// One column of a plan.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlannedColumn {
    /// The column's name.
    pub name: String,
    /// Its type as BigQuery names it (`INT64`, `STRUCT`, ...).
    pub source_type: String,
    /// Whether the reader turns it into text.
    pub as_text: bool,
    /// Whether it may be null.
    pub nullable: bool,
}

/// The BigQuery type an Arrow field from the service stands for.
fn source_type(field: &Field) -> String {
    if let Some(t) = field
        .metadata()
        .get("ARROW:extension:name")
        .and_then(|e| e.strip_prefix("google:sqlType:"))
    {
        return t.to_ascii_uppercase();
    }
    match field.data_type() {
        DataType::Boolean => "BOOL",
        DataType::Int64 => "INT64",
        DataType::Float64 => "FLOAT64",
        DataType::Decimal128(..) => "NUMERIC",
        DataType::Decimal256(..) => "BIGNUMERIC",
        DataType::Utf8 | DataType::LargeUtf8 => "STRING",
        DataType::Binary | DataType::LargeBinary => "BYTES",
        DataType::Date32 => "DATE",
        DataType::Timestamp(_, None) => "DATETIME",
        DataType::Timestamp(_, Some(_)) => "TIMESTAMP",
        DataType::Time64(_) => "TIME",
        DataType::Interval(_) => "INTERVAL",
        DataType::Struct(_) => "STRUCT",
        DataType::List(_) | DataType::LargeList(_) => "ARRAY",
        _ => "UNKNOWN",
    }
    .to_owned()
}

/// Whether every sink writes the type as it comes.
fn writable(dt: &DataType) -> bool {
    match dt {
        DataType::Boolean
        | DataType::Int64
        | DataType::Float64
        | DataType::Utf8
        | DataType::Binary
        | DataType::Date32
        | DataType::Time64(TimeUnit::Microsecond)
        | DataType::Timestamp(TimeUnit::Microsecond, _) => true,
        DataType::Decimal128(p, _) => *p <= 38,
        _ => false,
    }
}

/// The columns of a session's schema, and the schema the reader yields.
///
/// # Errors
///
/// [`Error::UnsupportedType`] for a column no sink writes when `unknown`
/// is [`UnknownTypes::Fail`].
pub fn plan_columns(schema: &Schema, unknown: UnknownTypes) -> Result<Vec<PlannedColumn>> {
    schema
        .fields()
        .iter()
        .map(|f| {
            let as_text = !writable(f.data_type());
            let source_type = source_type(f);
            if as_text && unknown == UnknownTypes::Fail {
                return Err(Error::UnsupportedType(format!(
                    "column {} is {source_type} ({}), which no sink writes; \
                     leave unknown_types at text to read it as text",
                    f.name(),
                    f.data_type()
                )));
            }
            Ok(PlannedColumn {
                name: f.name().clone(),
                source_type,
                as_text,
                nullable: f.is_nullable(),
            })
        })
        .collect()
}

/// The schema the reader yields for planned columns over the session's
/// schema.
#[must_use]
pub fn output_schema(session: &Schema, columns: &[PlannedColumn]) -> SchemaRef {
    let fields: Vec<FieldRef> = session
        .fields()
        .iter()
        .zip(columns)
        .map(|(f, c)| {
            let mut meta = f.metadata().clone();
            meta.remove("ARROW:extension:name");
            meta.remove("ARROW:extension:metadata");
            meta.insert(SOURCE_TYPE.to_owned(), c.source_type.clone());
            let dt = if c.as_text {
                DataType::Utf8
            } else {
                f.data_type().clone()
            };
            Arc::new(Field::new(f.name(), dt, f.is_nullable()).with_metadata(meta))
        })
        .collect();
    Arc::new(Schema::new(fields))
}

/// One column as text: decimals and intervals by Arrow's cast, nested
/// values as JSON.
fn column_text(field: &FieldRef, array: &ArrayRef) -> Result<ArrayRef> {
    let nested = matches!(
        field.data_type(),
        DataType::Struct(_) | DataType::List(_) | DataType::LargeList(_)
    );
    if let (DataType::Timestamp(TimeUnit::Microsecond, Some(_)), Some(ts)) = (
        field.data_type(),
        array
            .as_any()
            .downcast_ref::<arrow_array::TimestampMicrosecondArray>(),
    ) {
        // The service names the zone `UTC`, which the cast cannot parse
        // without a zone database; the values are UTC instants, so they
        // are written with the offset that says so.
        let utc: ArrayRef = Arc::new(ts.clone().with_timezone("+00:00"));
        return arrow_cast::cast(&utc, &DataType::Utf8)
            .map_err(|e| Error::Decode(format!("column {} as text: {e}", field.name())));
    }
    if !nested {
        return arrow_cast::cast(array, &DataType::Utf8)
            .map_err(|e| Error::Decode(format!("column {} as text: {e}", field.name())));
    }
    let options = arrow_json::writer::EncoderOptions::default();
    let mut enc = arrow_json::writer::make_encoder(field, array.as_ref(), &options)
        .map_err(|e| Error::Decode(format!("column {} as JSON: {e}", field.name())))?;
    let mut buf = Vec::new();
    let values: Vec<Option<String>> = (0..array.len())
        .map(|i| {
            if array.is_null(i) {
                return None;
            }
            buf.clear();
            enc.encode(i, &mut buf);
            Some(String::from_utf8_lossy(&buf).into_owned())
        })
        .collect();
    Ok(Arc::new(StringArray::from(values)))
}

/// A batch from the service, in the planned schema.
///
/// # Errors
///
/// [`Error::Decode`] when the batch has another shape than the session's
/// schema or a column cannot be turned into text.
pub fn to_output(
    batch: &RecordBatch,
    columns: &[PlannedColumn],
    out: &SchemaRef,
) -> Result<RecordBatch> {
    if batch.num_columns() != columns.len() {
        return Err(Error::Decode(format!(
            "a batch has {} columns, the session {}",
            batch.num_columns(),
            columns.len()
        )));
    }
    let schema = batch.schema();
    let arrays = batch
        .columns()
        .iter()
        .zip(columns)
        .zip(schema.fields())
        .map(|((a, c), f)| {
            if c.as_text {
                column_text(f, a)
            } else {
                Ok(Arc::clone(a))
            }
        })
        .collect::<Result<Vec<_>>>()?;
    RecordBatch::try_new(Arc::clone(out), arrays).map_err(|e| Error::Decode(e.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_type_of_the_table_maps_as_documented() {
        let us = TimeUnit::Microsecond;
        let item = Arc::new(Field::new("item", DataType::Int64, true));
        let cases = [
            (DataType::Boolean, "BOOL", false),
            (DataType::Int64, "INT64", false),
            (DataType::Float64, "FLOAT64", false),
            (DataType::Decimal128(38, 9), "NUMERIC", false),
            (DataType::Decimal256(76, 38), "BIGNUMERIC", true),
            (DataType::Utf8, "STRING", false),
            (DataType::LargeUtf8, "STRING", true),
            (DataType::Binary, "BYTES", false),
            (DataType::LargeBinary, "BYTES", true),
            (DataType::Date32, "DATE", false),
            (DataType::Timestamp(us, None), "DATETIME", false),
            (DataType::Time64(us), "TIME", false),
            (
                DataType::Timestamp(us, Some("UTC".into())),
                "TIMESTAMP",
                false,
            ),
            (
                DataType::Interval(arrow_schema::IntervalUnit::MonthDayNano),
                "INTERVAL",
                true,
            ),
            (DataType::Struct(Fields::empty()), "STRUCT", true),
            (DataType::List(Arc::clone(&item)), "ARRAY", true),
            (DataType::LargeList(item), "ARRAY", true),
            (DataType::UInt8, "UNKNOWN", true),
        ];
        let schema = Schema::new(
            cases
                .iter()
                .enumerate()
                .map(|(i, (t, _, _))| Field::new(format!("c{i}"), t.clone(), true))
                .collect::<Vec<_>>(),
        );
        let got = plan_columns(&schema, UnknownTypes::Text).unwrap();
        for ((t, name, text), c) in cases.iter().zip(&got) {
            assert_eq!((c.source_type.as_str(), c.as_text), (*name, *text), "{t}");
        }
    }

    #[test]
    fn numerics_wider_than_38_digits_are_text() {
        let schema = Schema::new(vec![Field::new("n", DataType::Decimal128(39, 0), true)]);
        // Arrow caps Decimal128 at 38 digits, so a wider one is refused or
        // text, never passed through.
        let got = plan_columns(&schema, UnknownTypes::Text).unwrap();
        assert!(got[0].as_text);
    }
}
