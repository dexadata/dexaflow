//! What a changed table of a log capture means for the table its sink
//! holds: which columns the sink keeps, which it gains, and when the two
//! no longer fit.
//!
//! The sink's table never loses a column or a value. A column the source
//! dropped stays and takes nulls; a new column is added at the end; a
//! type that holds every value of the other is kept or taken; any other
//! change of type does not fit, and the table is held.

use std::str::FromStr;

use arrow_schema::{DataType, Field, Schema};
use serde::{Deserialize, Serialize};

use crate::Error;

/// One source column of a captured table, as the table head records it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HeadColumn {
    /// The column.
    pub name: String,
    /// Its Arrow type, as Arrow prints it.
    #[serde(rename = "type")]
    pub kind: String,
    /// Whether the source says it is never null.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub required: bool,
}

/// The columns of `schema` as a table head records them.
#[must_use]
pub fn head_columns(schema: &Schema) -> Vec<HeadColumn> {
    schema
        .fields()
        .iter()
        .map(|f| HeadColumn {
            name: f.name().clone(),
            kind: f.data_type().to_string(),
            required: !f.is_nullable(),
        })
        .collect()
}

/// The schema a table head recorded.
///
/// # Errors
///
/// [`Error::Invalid`] when a recorded type is not an Arrow type.
pub fn columns_schema(columns: &[HeadColumn]) -> Result<Schema, Error> {
    let fields = columns
        .iter()
        .map(|c| {
            DataType::from_str(&c.kind)
                .map(|kind| Field::new(&c.name, kind, !c.required))
                .map_err(|e| {
                    Error::Invalid(format!(
                        "the table head records column {} with type {}, which is no type: {e}",
                        c.name, c.kind
                    ))
                })
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok(Schema::new(fields))
}

/// Whether every value of `from` is a value of `to`, so a cast loses
/// nothing.
#[must_use]
pub fn widens(from: &DataType, to: &DataType) -> bool {
    use DataType::{
        Decimal128, Float32, Float64, Int8, Int16, Int32, Int64, LargeUtf8, UInt8, UInt16, UInt32,
        UInt64, Utf8,
    };
    let rank = |t: &DataType| match t {
        Int8 | UInt8 => Some(1),
        Int16 | UInt16 => Some(2),
        Int32 | UInt32 => Some(3),
        Int64 | UInt64 => Some(4),
        _ => None,
    };
    let signed = |t: &DataType| matches!(t, Int8 | Int16 | Int32 | Int64);
    match (from, to) {
        (Float32, Float64) | (Utf8, LargeUtf8) => true,
        (Decimal128(p, s), Decimal128(q, t)) => s == t && p < q,
        _ => match (rank(from), rank(to)) {
            (Some(a), Some(b)) => signed(from) == signed(to) && a < b,
            _ => false,
        },
    }
}

/// The source columns of the sink's table after the source table became
/// `source`, when the sink held `held`: the columns of `held` in their
/// order, then the new ones. With `strict`, any change at all does not
/// fit.
///
/// # Errors
///
/// The reason the table no longer fits, in words an operator reads.
pub fn fit(held: &Schema, source: &Schema, strict: bool) -> Result<Schema, String> {
    let mut fields = Vec::with_capacity(source.fields().len());
    for h in held.fields() {
        let Ok(s) = source.field_with_name(h.name()) else {
            if strict {
                return Err(format!("column {} is no longer in the source", h.name()));
            }
            fields.push(h.as_ref().clone().with_nullable(true));
            continue;
        };
        let nullable = h.is_nullable() || s.is_nullable();
        if s.data_type() == h.data_type() {
            fields.push(s.clone().with_nullable(nullable));
        } else if !strict && widens(s.data_type(), h.data_type()) {
            fields.push(h.as_ref().clone().with_nullable(nullable));
        } else if !strict && widens(h.data_type(), s.data_type()) {
            fields.push(s.clone().with_nullable(nullable));
        } else {
            return Err(format!(
                "column {} changed type from {} to {}",
                h.name(),
                h.data_type(),
                s.data_type()
            ));
        }
    }
    for s in source.fields() {
        if held.field_with_name(s.name()).is_err() {
            if strict {
                return Err(format!("column {} is new in the source", s.name()));
            }
            fields.push(s.as_ref().clone().with_nullable(true));
        }
    }
    Ok(Schema::new(fields))
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    reason = "a test fails on the first unexpected result"
)]
mod tests {
    use arrow_schema::{DataType, Field, Schema, TimeUnit};

    use super::{columns_schema, fit, head_columns, widens};
    use crate::Error;

    fn schema(fields: &[(&str, DataType, bool)]) -> Schema {
        Schema::new(
            fields
                .iter()
                .map(|(n, t, nullable)| Field::new(*n, t.clone(), *nullable))
                .collect::<Vec<_>>(),
        )
    }

    fn held() -> Schema {
        schema(&[
            ("id", DataType::Int64, false),
            ("name", DataType::Utf8, true),
            ("qty", DataType::Int32, true),
        ])
    }

    #[test]
    fn a_head_records_every_type_a_source_reads_and_gives_it_back() {
        let all = schema(&[
            ("a", DataType::Int16, false),
            ("b", DataType::Int64, true),
            ("c", DataType::Float64, true),
            ("d", DataType::Utf8, true),
            ("e", DataType::Binary, true),
            ("f", DataType::Boolean, true),
            ("g", DataType::Date32, true),
            ("h", DataType::Decimal128(38, 9), true),
            ("i", DataType::Timestamp(TimeUnit::Microsecond, None), true),
            (
                "j",
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                true,
            ),
            ("k", DataType::Time64(TimeUnit::Microsecond), true),
        ]);
        let columns = head_columns(&all);
        assert_eq!(columns_schema(&columns).unwrap(), all);
        let text = serde_json::to_string(&columns[..2]).unwrap();
        assert_eq!(
            text,
            r#"[{"name":"a","type":"Int16","required":true},{"name":"b","type":"Int64"}]"#
        );
        let mut bad = columns;
        bad[0].kind = "Whatever".to_owned();
        let err = columns_schema(&bad).unwrap_err();
        assert!(matches!(err, Error::Invalid(m) if m.contains("column a with type Whatever")));
    }

    #[test]
    fn a_type_widens_only_to_one_that_holds_all_its_values() {
        use DataType::{
            Decimal128, Float32, Float64, Int8, Int16, Int32, Int64, LargeUtf8, UInt16, UInt32,
            Utf8,
        };
        for (from, to) in [
            (Int8, Int16),
            (Int16, Int64),
            (Int32, Int64),
            (UInt16, UInt32),
            (Float32, Float64),
            (Utf8, LargeUtf8),
            (Decimal128(10, 2), Decimal128(12, 2)),
        ] {
            assert!(widens(&from, &to), "{from} to {to}");
            assert!(!widens(&to, &from), "{to} to {from}");
        }
        for (from, to) in [
            (Int64, Int64),
            (Int32, UInt32),
            (UInt16, Int64),
            (Int64, Float64),
            (Int32, Utf8),
            (Utf8, Int64),
            (Decimal128(10, 2), Decimal128(12, 3)),
            (Decimal128(10, 2), Decimal128(10, 2)),
            (Float64, Float64),
        ] {
            assert!(!widens(&from, &to), "{from} to {to}");
        }
    }

    #[test]
    fn a_dropped_column_stays_and_a_new_one_goes_last() {
        let source = schema(&[
            ("extra", DataType::Utf8, false),
            ("id", DataType::Int64, false),
            ("qty", DataType::Int32, true),
        ]);
        let fitted = fit(&held(), &source, false).unwrap();
        assert_eq!(
            fitted,
            schema(&[
                ("id", DataType::Int64, false),
                ("name", DataType::Utf8, true),
                ("qty", DataType::Int32, true),
                ("extra", DataType::Utf8, true),
            ])
        );
        // The same table fits as it is.
        assert_eq!(fit(&held(), &held(), false).unwrap(), held());
        assert_eq!(fit(&held(), &held(), true).unwrap(), held());
    }

    #[test]
    fn a_narrower_source_keeps_the_type_and_a_wider_one_gives_its_own() {
        let narrower = schema(&[
            ("id", DataType::Int32, false),
            ("name", DataType::Utf8, false),
            ("qty", DataType::Int64, true),
        ]);
        let fitted = fit(&held(), &narrower, false).unwrap();
        assert_eq!(
            fitted,
            schema(&[
                ("id", DataType::Int64, false),
                ("name", DataType::Utf8, true),
                ("qty", DataType::Int64, true),
            ])
        );
        // A column that may now be null is nullable, whatever its type.
        let nullable = schema(&[("id", DataType::Int32, true)]);
        assert!(
            fit(&held(), &nullable, false)
                .unwrap()
                .field(0)
                .is_nullable()
        );
        let same = schema(&[("id", DataType::Int64, true)]);
        assert!(fit(&held(), &same, false).unwrap().field(0).is_nullable());
    }

    #[test]
    fn another_type_does_not_fit_and_says_which_column() {
        let retyped = schema(&[
            ("id", DataType::Int64, false),
            ("qty", DataType::Utf8, true),
        ]);
        assert_eq!(
            fit(&held(), &retyped, false).unwrap_err(),
            "column qty changed type from Int32 to Utf8"
        );
    }

    #[test]
    fn a_strict_table_fits_no_change() {
        let fewer = schema(&[
            ("id", DataType::Int64, false),
            ("name", DataType::Utf8, true),
        ]);
        assert_eq!(
            fit(&held(), &fewer, true).unwrap_err(),
            "column qty is no longer in the source"
        );
        let mut more = held()
            .fields()
            .iter()
            .map(|f| f.as_ref().clone())
            .collect::<Vec<_>>();
        more.push(Field::new("extra", DataType::Utf8, true));
        assert_eq!(
            fit(&held(), &Schema::new(more), true).unwrap_err(),
            "column extra is new in the source"
        );
        for other in [DataType::Int64, DataType::Int16] {
            let retyped = schema(&[
                ("id", DataType::Int64, false),
                ("name", DataType::Utf8, true),
                ("qty", other.clone(), true),
            ]);
            assert_eq!(
                fit(&held(), &retyped, true).unwrap_err(),
                format!("column qty changed type from Int32 to {other}")
            );
        }
    }
}
