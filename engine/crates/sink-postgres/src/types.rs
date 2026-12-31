//! The sink's type table: the Postgres type each Arrow type is written as,
//! losslessly, or a refusal that names a cast that works (ADR 0128 item 6).

use arrow_schema::{DataType, Schema, TimeUnit};
use dexaflow_engine_core::Error;

/// The Postgres type a column of `data_type` is created with, or why the
/// sink cannot write it.
///
/// # Errors
///
/// The reason, with a cast the stream can use instead.
pub fn column_type(data_type: &DataType) -> Result<String, String> {
    Ok(match data_type {
        DataType::Boolean => "boolean".into(),
        DataType::Int8 | DataType::Int16 | DataType::UInt8 => "smallint".into(),
        DataType::Int32 | DataType::UInt16 => "integer".into(),
        DataType::Int64 | DataType::UInt32 => "bigint".into(),
        DataType::Float32 => "real".into(),
        DataType::Float64 => "double precision".into(),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => "text".into(),
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView => "bytea".into(),
        DataType::Date32 => "date".into(),
        DataType::Time64(TimeUnit::Microsecond) => "time".into(),
        DataType::Timestamp(
            TimeUnit::Second | TimeUnit::Millisecond | TimeUnit::Microsecond,
            tz,
        ) => {
            if tz.is_some() {
                "timestamptz".into()
            } else {
                "timestamp".into()
            }
        }
        DataType::Decimal128(p, s) if *s >= 0 && i16::from(*s) <= i16::from(*p) => {
            format!("numeric({p}, {s})")
        }
        DataType::UInt64 => {
            return Err(
                "Postgres has no unsigned 64-bit type; cast to numeric(20, 0) or bigint".into(),
            );
        }
        DataType::Timestamp(TimeUnit::Nanosecond, _) => {
            return Err("Postgres keeps microseconds; cast to a microsecond timestamp".into());
        }
        DataType::Time64(TimeUnit::Nanosecond) | DataType::Time32(_) => {
            return Err("cast to a microsecond time (time64(us))".into());
        }
        DataType::Decimal128(..) => {
            return Err(
                "a negative scale has no numeric; cast to a decimal with scale >= 0".into(),
            );
        }
        other => return Err(format!("no Postgres type for {other}; cast it to text")),
    })
}

/// Checks that the sink writes every column of `schema`.
///
/// # Errors
///
/// [`Error::SchemaMismatch`] naming every column it cannot write, with its
/// type and a cast that works.
pub fn check_writable(schema: &Schema) -> Result<(), Error> {
    let refused: Vec<String> = schema
        .fields()
        .iter()
        .filter_map(|f| {
            column_type(f.data_type())
                .err()
                .map(|why| format!("{} ({}): {why}", f.name(), f.data_type()))
        })
        .collect();
    if refused.is_empty() {
        Ok(())
    } else {
        Err(Error::SchemaMismatch(format!(
            "the Postgres sink cannot write {}",
            refused.join("; ")
        )))
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::panic, reason = "tests")]

    use std::sync::Arc;

    use arrow_schema::Field;

    use super::*;

    #[test]
    fn each_arrow_type_has_its_postgres_type_or_a_cast() {
        let utc = Some(Arc::from("UTC"));
        for (t, want) in [
            (DataType::Boolean, "boolean"),
            (DataType::Int8, "smallint"),
            (DataType::UInt8, "smallint"),
            (DataType::Int16, "smallint"),
            (DataType::UInt16, "integer"),
            (DataType::Int32, "integer"),
            (DataType::UInt32, "bigint"),
            (DataType::Int64, "bigint"),
            (DataType::Float32, "real"),
            (DataType::Float64, "double precision"),
            (DataType::Utf8, "text"),
            (DataType::LargeUtf8, "text"),
            (DataType::Binary, "bytea"),
            (DataType::Date32, "date"),
            (DataType::Time64(TimeUnit::Microsecond), "time"),
            (
                DataType::Timestamp(TimeUnit::Microsecond, None),
                "timestamp",
            ),
            (
                DataType::Timestamp(TimeUnit::Millisecond, utc.clone()),
                "timestamptz",
            ),
            (DataType::Timestamp(TimeUnit::Second, utc), "timestamptz"),
            (DataType::Decimal128(38, 9), "numeric(38, 9)"),
            (DataType::Decimal128(5, 5), "numeric(5, 5)"),
        ] {
            assert_eq!(column_type(&t).as_deref(), Ok(want), "{t}");
        }
        for t in [
            DataType::UInt64,
            DataType::Timestamp(TimeUnit::Nanosecond, None),
            DataType::Time64(TimeUnit::Nanosecond),
            DataType::Decimal128(10, -2),
            DataType::Float16,
        ] {
            assert!(column_type(&t).is_err(), "{t}");
        }
    }

    #[test]
    fn a_schema_is_refused_naming_every_column_it_cannot_write() {
        let schema = Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("big", DataType::UInt64, true),
            Field::new("at", DataType::Timestamp(TimeUnit::Nanosecond, None), true),
        ]);
        match check_writable(&schema) {
            Err(Error::SchemaMismatch(m)) => {
                assert!(
                    m.contains("big (UInt64)") && m.contains("at (Timestamp"),
                    "{m}"
                );
                assert!(!m.contains("id ("), "{m}");
            }
            other => panic!("{other:?}"),
        }
        assert!(
            check_writable(&Schema::new(vec![Field::new("id", DataType::Int64, false)])).is_ok()
        );
    }
}
