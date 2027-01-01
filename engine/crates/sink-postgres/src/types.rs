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

/// A type as `format_type` spells it, from the short name
/// [`column_type`] gives.
#[must_use]
pub(crate) fn canonical(short: &str) -> String {
    match short {
        "timestamptz" => "timestamp with time zone".into(),
        "timestamp" => "timestamp without time zone".into(),
        "time" => "time without time zone".into(),
        other => other.replace(", ", ","),
    }
}

/// The precision and scale of a `numeric(p,s)`, `None` for an
/// unconstrained `numeric` or another type.
fn numeric_of(t: &str) -> Option<(u32, u32)> {
    let (p, s) = t
        .strip_prefix("numeric(")?
        .strip_suffix(')')?
        .split_once(',')?;
    Some((p.trim().parse().ok()?, s.trim().parse().ok()?))
}

/// How many decimal digits an integer type holds, `None` for another.
fn integer_digits(t: &str) -> Option<u32> {
    match t {
        "smallint" => Some(5),
        "integer" => Some(10),
        "bigint" => Some(19),
        _ => None,
    }
}

/// Whether a column of type `from` (as `format_type` spells it) can be
/// written into one of type `to` with no value lost or changed: the same
/// type, or a widening (a wider integer, an integer or a decimal into a
/// numeric that holds every value of it, `real` into `double precision`,
/// `text` into an unbounded `character varying`). A narrowing, a change of
/// time zone handling or any other cast is refused, since an assignment
/// cast would round or drop data in silence.
#[must_use]
pub(crate) fn lossless(from: &str, to: &str) -> bool {
    if from == to {
        return true;
    }
    let digits = integer_digits(from)
        .map(|d| (d, 0))
        .or_else(|| numeric_of(from));
    if let (Some(a), Some(b)) = (integer_digits(from), integer_digits(to)) {
        return a <= b;
    }
    match to {
        "numeric" => digits.is_some(),
        "double precision" => from == "real",
        "character varying" => from == "text",
        _ => match (digits, numeric_of(to)) {
            (Some((p, s)), Some((p2, s2))) => s2 >= s && p2 - s2 >= p - s,
            _ => false,
        },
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

    #[test]
    fn only_a_widening_is_lossless() {
        for (from, to) in [
            ("bigint", "bigint"),
            ("smallint", "integer"),
            ("integer", "bigint"),
            ("smallint", "bigint"),
            ("integer", "numeric"),
            ("bigint", "numeric(19,0)"),
            ("integer", "numeric(12,2)"),
            ("numeric(12,2)", "numeric(14,2)"),
            ("numeric(12,2)", "numeric(13,3)"),
            ("numeric(12,2)", "numeric"),
            ("real", "double precision"),
            ("text", "character varying"),
            ("timestamp with time zone", "timestamp with time zone"),
        ] {
            assert!(lossless(from, to), "{from} into {to}");
        }
        for (from, to) in [
            ("bigint", "integer"),
            ("integer", "smallint"),
            ("numeric(12,2)", "integer"),
            ("double precision", "bigint"),
            ("double precision", "real"),
            ("bigint", "numeric(18,0)"),
            ("numeric(12,2)", "numeric(12,1)"),
            ("numeric(12,2)", "numeric(11,2)"),
            ("numeric(12,2)", "numeric(13,1)"),
            ("timestamp with time zone", "timestamp without time zone"),
            ("timestamp without time zone", "timestamp with time zone"),
            ("text", "character varying(20)"),
            ("text", "integer"),
            ("bigint", "text"),
            ("bigint", "double precision"),
            ("date", "timestamp without time zone"),
            ("numeric", "numeric(12,2)"),
        ] {
            assert!(!lossless(from, to), "{from} into {to}");
        }
    }

    #[test]
    fn short_names_read_as_format_type_spells_them() {
        assert_eq!(canonical("timestamptz"), "timestamp with time zone");
        assert_eq!(canonical("timestamp"), "timestamp without time zone");
        assert_eq!(canonical("time"), "time without time zone");
        assert_eq!(canonical("numeric(12, 2)"), "numeric(12,2)");
        assert_eq!(canonical("double precision"), "double precision");
    }
}
