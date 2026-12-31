//! The type mapping table of the Postgres source (ADR 0128 item 6).
//!
//! Every Postgres type the source reads has exactly one Arrow type, chosen so
//! the value round trips without loss. A type with no such mapping is read
//! as the server's own text (`::text` in the `COPY`), with its name in the
//! field metadata, unless the stream is strict (`unknown_types: fail`):
//! then the plan refuses it with the reason and a cast that would work
//! (ADR 0128 item 6, amendment of 2026-12-30). The table, as documentation:
//!
//! | Postgres | Arrow | Notes |
//! |---|---|---|
//! | `boolean` | `Boolean` | |
//! | `smallint`, `integer`, `bigint` | `Int16`, `Int32`, `Int64` | |
//! | `oid` | `UInt32` | |
//! | `real`, `double precision` | `Float32`, `Float64` | NaN and infinities kept |
//! | `numeric(p,s)`, p up to 38 | `Decimal128(p,s)` | NaN and infinities fail the read |
//! | `numeric(p,s)`, p 39 to 76 | `Decimal256(p,s)` | same |
//! | `numeric` without precision, p above 76, negative scale or scale above p | `Utf8`, read as text | strict: refused, cast to `numeric(p,s)`, `float8` or `text` |
//! | `text`, `varchar`, `char(n)`, `name`, enums | `Utf8` | `char(n)` keeps its padding; invalid UTF-8 fails the read |
//! | `json`, `jsonb` | `Utf8` with extension `arrow.json` | text as the server prints it |
//! | `bytea` | `Binary` | |
//! | `uuid` | `FixedSizeBinary(16)` with extension `arrow.uuid` | |
//! | `date` | `Date32` | infinities, and dates past 5874868 AD, fail the read |
//! | `timestamp` | `Timestamp(us)` | infinities, and times past 294246 AD, fail the read |
//! | `timestamptz` | `Timestamp(us, "UTC")` | the instant, not the session zone |
//! | `time` | `Time64(us)` | |
//! | `interval` | `Interval(MonthDayNano)` | months, days and time kept apart, as Postgres does |
//! | one dimensional arrays of the types above | `List` | lower bound other than 1 or more dimensions fail the read |
//! | domains | the table row of the base type | |
//! | `timetz`, `money`, `inet`, `cidr`, `xml`, ranges, composites, geometric and other types | `Utf8`, read as text | strict: refused, cast to `text` or another listed type |

use std::collections::HashMap;
use std::sync::Arc;

use arrow_schema::{DataType, Field, IntervalUnit, TimeUnit};
use serde::{Deserialize, Serialize};
use tokio_postgres::types::{Kind, Type};

/// Name of the Arrow extension metadata key.
pub const EXTENSION_NAME_KEY: &str = "ARROW:extension:name";

/// Largest precision that fits `Decimal128`.
const DECIMAL128_MAX_PRECISION: u16 = 38;
/// Largest precision that fits `Decimal256`.
const DECIMAL256_MAX_PRECISION: u16 = 76;

/// How one column's binary values become Arrow values.
///
/// It is recorded in the plan, so a read decodes exactly what the plan chose.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "kind")]
pub enum Decoder {
    /// `boolean`.
    Bool,
    /// `smallint`.
    Int16,
    /// `integer`.
    Int32,
    /// `bigint`.
    Int64,
    /// `oid`.
    Oid,
    /// `real`.
    Float32,
    /// `double precision`.
    Float64,
    /// `numeric(p,s)` with p up to 38.
    Decimal128 {
        /// Precision.
        precision: u8,
        /// Scale.
        scale: i8,
    },
    /// `numeric(p,s)` with p from 39 to 76.
    Decimal256 {
        /// Precision.
        precision: u8,
        /// Scale.
        scale: i8,
    },
    /// Text types and enums.
    Text,
    /// `json`: the text of the document.
    Json,
    /// `jsonb`: a version byte, then the text of the document.
    Jsonb,
    /// `bytea`.
    Bytea,
    /// `uuid`.
    Uuid,
    /// `date`.
    Date,
    /// `timestamp`.
    Timestamp,
    /// `timestamptz`.
    TimestampTz,
    /// `time`.
    Time,
    /// `interval`.
    Interval,
    /// A one dimensional array.
    Array {
        /// Decoder of the elements.
        element: Box<Decoder>,
        /// Type OID the server writes in each array header.
        element_oid: u32,
    },
}

impl Decoder {
    /// The Arrow field a column with this decoder becomes.
    #[must_use]
    pub fn field(&self, name: &str) -> Field {
        let field = Field::new(name, self.data_type(), true);
        match self.extension() {
            Some(ext) => field.with_metadata(HashMap::from([(
                EXTENSION_NAME_KEY.to_string(),
                ext.to_string(),
            )])),
            None => field,
        }
    }

    /// The Arrow type of the values.
    #[must_use]
    pub fn data_type(&self) -> DataType {
        match self {
            Self::Bool => DataType::Boolean,
            Self::Int16 => DataType::Int16,
            Self::Int32 => DataType::Int32,
            Self::Int64 => DataType::Int64,
            Self::Oid => DataType::UInt32,
            Self::Float32 => DataType::Float32,
            Self::Float64 => DataType::Float64,
            Self::Decimal128 { precision, scale } => DataType::Decimal128(*precision, *scale),
            Self::Decimal256 { precision, scale } => DataType::Decimal256(*precision, *scale),
            Self::Text | Self::Json | Self::Jsonb => DataType::Utf8,
            Self::Bytea => DataType::Binary,
            Self::Uuid => DataType::FixedSizeBinary(16),
            Self::Date => DataType::Date32,
            Self::Timestamp => DataType::Timestamp(TimeUnit::Microsecond, None),
            Self::TimestampTz => DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            Self::Time => DataType::Time64(TimeUnit::Microsecond),
            Self::Interval => DataType::Interval(IntervalUnit::MonthDayNano),
            Self::Array { element, .. } => DataType::List(Arc::new(element.field("item"))),
        }
    }

    fn extension(&self) -> Option<&'static str> {
        match self {
            Self::Json | Self::Jsonb => Some("arrow.json"),
            Self::Uuid => Some("arrow.uuid"),
            _ => None,
        }
    }
}

/// Chooses the decoder of a column, or says why the column has no lossless
/// Arrow type.
///
/// `typmod` is the type modifier the server reports for the column (for an
/// array, the modifier of its elements); -1 means none.
///
/// # Errors
///
/// Returns the reason, with a cast that would work, when the type has no
/// lossless mapping.
pub fn decoder_for(ty: &Type, typmod: i32) -> Result<Decoder, String> {
    match ty.kind() {
        Kind::Domain(base) => decoder_for(base, typmod),
        Kind::Enum(_) => Ok(Decoder::Text),
        Kind::Array(element) => {
            if matches!(element.kind(), Kind::Array(_)) {
                return Err("arrays of arrays have no Arrow mapping; cast to text".into());
            }
            let inner = decoder_for(element, typmod)
                .map_err(|reason| format!("array elements: {reason}"))?;
            Ok(Decoder::Array {
                element: Box::new(inner),
                element_oid: base_oid(element),
            })
        }
        Kind::Simple => simple_decoder(ty, typmod),
        _ => Err(format!(
            "{} has no lossless Arrow mapping; cast to text",
            ty.name()
        )),
    }
}

/// OID of the type the server writes in an array header: the domain's base
/// type for a domain, as Postgres stores elements by their base type.
fn base_oid(ty: &Type) -> u32 {
    match ty.kind() {
        Kind::Domain(base) => base_oid(base),
        _ => ty.oid(),
    }
}

fn simple_decoder(ty: &Type, typmod: i32) -> Result<Decoder, String> {
    let decoder = match *ty {
        Type::BOOL => Decoder::Bool,
        Type::INT2 => Decoder::Int16,
        Type::INT4 => Decoder::Int32,
        Type::INT8 => Decoder::Int64,
        Type::OID => Decoder::Oid,
        Type::FLOAT4 => Decoder::Float32,
        Type::FLOAT8 => Decoder::Float64,
        Type::NUMERIC => return numeric_decoder(typmod),
        Type::TEXT | Type::VARCHAR | Type::BPCHAR | Type::NAME => Decoder::Text,
        Type::JSON => Decoder::Json,
        Type::JSONB => Decoder::Jsonb,
        Type::BYTEA => Decoder::Bytea,
        Type::UUID => Decoder::Uuid,
        Type::DATE => Decoder::Date,
        Type::TIMESTAMP => Decoder::Timestamp,
        Type::TIMESTAMPTZ => Decoder::TimestampTz,
        Type::TIME => Decoder::Time,
        Type::INTERVAL => Decoder::Interval,
        Type::TIMETZ => {
            return Err(
                "timetz has no lossless Arrow mapping (Arrow times carry no offset); \
                 cast to time or text"
                    .into(),
            );
        }
        _ => {
            return Err(format!(
                "{} has no lossless Arrow mapping; cast to text",
                ty.name()
            ));
        }
    };
    Ok(decoder)
}

/// Precision and scale of a `numeric` type modifier, or `None` when the
/// column is unconstrained.
#[must_use]
pub fn numeric_precision_scale(typmod: i32) -> Option<(u16, i16)> {
    // VARHDRSZ is 4; Postgres stores (precision << 16 | scale) + 4, and since
    // version 15 the scale is an 11 bit signed number.
    let t = typmod.checked_sub(4).filter(|t| *t >= 0)?;
    let precision = u16::try_from((t >> 16) & 0xffff).ok()?;
    let scale = i16::try_from(((t & 0x7ff) ^ 1024) - 1024).ok()?;
    Some((precision, scale))
}

fn numeric_decoder(typmod: i32) -> Result<Decoder, String> {
    let Some((precision, scale)) = numeric_precision_scale(typmod) else {
        return Err("numeric without a precision has no lossless Arrow type; \
             cast to numeric(p,s), float8 or text"
            .into());
    };
    if scale < 0 || i32::from(scale) > i32::from(precision) {
        return Err(format!(
            "numeric({precision},{scale}) has a scale Arrow decimals cannot hold; \
             cast to numeric(p,s) with 0 <= s <= p, or to text"
        ));
    }
    if precision > DECIMAL256_MAX_PRECISION {
        return Err(format!(
            "numeric({precision},{scale}) exceeds the 76 digits of Decimal256; cast to text"
        ));
    }
    let p = u8::try_from(precision).map_err(|e| e.to_string())?;
    let s = i8::try_from(scale).map_err(|e| e.to_string())?;
    if precision <= DECIMAL128_MAX_PRECISION {
        Ok(Decoder::Decimal128 {
            precision: p,
            scale: s,
        })
    } else {
        Ok(Decoder::Decimal256 {
            precision: p,
            scale: s,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn numeric_typmod(p: i32, s: i32) -> i32 {
        ((p << 16) | (s & 0x7ff)) + 4
    }

    #[test]
    fn every_scalar_row_of_the_table_maps_to_its_arrow_type() {
        let rows = [
            (Type::BOOL, DataType::Boolean),
            (Type::INT2, DataType::Int16),
            (Type::INT4, DataType::Int32),
            (Type::INT8, DataType::Int64),
            (Type::OID, DataType::UInt32),
            (Type::FLOAT4, DataType::Float32),
            (Type::FLOAT8, DataType::Float64),
            (Type::TEXT, DataType::Utf8),
            (Type::VARCHAR, DataType::Utf8),
            (Type::BPCHAR, DataType::Utf8),
            (Type::NAME, DataType::Utf8),
            (Type::JSON, DataType::Utf8),
            (Type::JSONB, DataType::Utf8),
            (Type::BYTEA, DataType::Binary),
            (Type::UUID, DataType::FixedSizeBinary(16)),
            (Type::DATE, DataType::Date32),
            (
                Type::TIMESTAMP,
                DataType::Timestamp(TimeUnit::Microsecond, None),
            ),
            (
                Type::TIMESTAMPTZ,
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            ),
            (Type::TIME, DataType::Time64(TimeUnit::Microsecond)),
            (
                Type::INTERVAL,
                DataType::Interval(IntervalUnit::MonthDayNano),
            ),
        ];
        for (ty, want) in rows {
            let d = decoder_for(&ty, -1).unwrap_or_else(|e| panic!("{ty}: {e}"));
            assert_eq!(d.data_type(), want, "{ty}");
        }
    }

    #[test]
    fn json_and_uuid_carry_their_extension_name() {
        for (ty, ext) in [
            (Type::JSON, "arrow.json"),
            (Type::JSONB, "arrow.json"),
            (Type::UUID, "arrow.uuid"),
        ] {
            let f = decoder_for(&ty, -1).unwrap().field("c");
            assert_eq!(
                f.metadata().get(EXTENSION_NAME_KEY).map(String::as_str),
                Some(ext)
            );
        }
        assert!(Decoder::Text.field("c").metadata().is_empty());
        assert!(Decoder::Text.field("c").is_nullable());
        assert_eq!(Decoder::Text.field("c").name(), "c");
    }

    #[test]
    fn numeric_precision_picks_the_decimal_width() {
        assert_eq!(
            decoder_for(&Type::NUMERIC, numeric_typmod(38, 9)),
            Ok(Decoder::Decimal128 {
                precision: 38,
                scale: 9
            })
        );
        assert_eq!(
            decoder_for(&Type::NUMERIC, numeric_typmod(39, 0)),
            Ok(Decoder::Decimal256 {
                precision: 39,
                scale: 0
            })
        );
        assert_eq!(
            decoder_for(&Type::NUMERIC, numeric_typmod(76, 76)),
            Ok(Decoder::Decimal256 {
                precision: 76,
                scale: 76
            })
        );
        assert_eq!(
            decoder_for(&Type::NUMERIC, numeric_typmod(1, 0)),
            Ok(Decoder::Decimal128 {
                precision: 1,
                scale: 0
            })
        );
    }

    #[test]
    fn numeric_without_lossless_decimal_is_refused_with_a_cast() {
        for typmod in [
            -1,
            numeric_typmod(77, 0),
            numeric_typmod(10, -2),
            numeric_typmod(2, 5),
        ] {
            let e = decoder_for(&Type::NUMERIC, typmod).unwrap_err();
            assert!(e.contains("cast to"), "{typmod}: {e}");
        }
    }

    #[test]
    fn numeric_typmod_decodes_negative_scales() {
        assert_eq!(numeric_precision_scale(-1), None);
        assert_eq!(numeric_precision_scale(3), None);
        assert_eq!(numeric_precision_scale(4), Some((0, 0)));
        assert_eq!(
            numeric_precision_scale(numeric_typmod(10, 2)),
            Some((10, 2))
        );
        assert_eq!(
            numeric_precision_scale(numeric_typmod(10, -3)),
            Some((10, -3))
        );
        assert_eq!(
            numeric_precision_scale(numeric_typmod(1000, 1000)),
            Some((1000, 1000))
        );
    }

    #[test]
    fn types_without_a_lossless_mapping_are_refused() {
        for ty in [
            Type::TIMETZ,
            Type::MONEY,
            Type::INET,
            Type::CIDR,
            Type::XML,
            Type::POINT,
            Type::INT4_RANGE,
            Type::CHAR,
        ] {
            let e = decoder_for(&ty, -1).unwrap_err();
            assert!(e.contains("cast to"), "{ty}: {e}");
        }
    }

    #[test]
    fn arrays_map_to_lists_of_their_element() {
        let d = decoder_for(&Type::INT4_ARRAY, -1).unwrap();
        assert_eq!(
            d,
            Decoder::Array {
                element: Box::new(Decoder::Int32),
                element_oid: Type::INT4.oid()
            }
        );
        let DataType::List(item) = d.data_type() else {
            panic!("not a list");
        };
        assert_eq!(item.data_type(), &DataType::Int32);
        assert_eq!(item.name(), "item");
        // The element modifier is the column's: numeric(10,2)[].
        let d = decoder_for(&Type::NUMERIC_ARRAY, numeric_typmod(10, 2)).unwrap();
        assert_eq!(
            d.data_type(),
            DataType::List(Arc::new(Field::new(
                "item",
                DataType::Decimal128(10, 2),
                true
            )))
        );
        // A uuid list keeps the extension on its items.
        let d = decoder_for(&Type::UUID_ARRAY, -1).unwrap();
        let DataType::List(item) = d.data_type() else {
            panic!("not a list");
        };
        assert_eq!(
            item.metadata().get(EXTENSION_NAME_KEY).map(String::as_str),
            Some("arrow.uuid")
        );
        let e = decoder_for(&Type::INET_ARRAY, -1).unwrap_err();
        assert!(e.starts_with("array elements: "), "{e}");
    }

    #[test]
    fn domains_and_enums_use_their_base() {
        let domain = Type::new(
            "positive".into(),
            90_001,
            Kind::Domain(Type::INT8),
            "public".into(),
        );
        assert_eq!(decoder_for(&domain, -1), Ok(Decoder::Int64));
        let mood = Type::new(
            "mood".into(),
            90_002,
            Kind::Enum(vec!["sad".into(), "ok".into()]),
            "public".into(),
        );
        assert_eq!(decoder_for(&mood, -1), Ok(Decoder::Text));
        let domain_array = Type::new(
            "_positive".into(),
            90_003,
            Kind::Array(domain),
            "public".into(),
        );
        assert_eq!(
            decoder_for(&domain_array, -1),
            Ok(Decoder::Array {
                element: Box::new(Decoder::Int64),
                element_oid: Type::INT8.oid()
            })
        );
        let composite = Type::new(
            "pair".into(),
            90_004,
            Kind::Composite(vec![]),
            "public".into(),
        );
        assert!(decoder_for(&composite, -1).unwrap_err().contains("cast to"));
        let nested = Type::new(
            "nested".into(),
            90_005,
            Kind::Array(Type::INT4_ARRAY),
            "public".into(),
        );
        assert!(
            decoder_for(&nested, -1)
                .unwrap_err()
                .contains("arrays of arrays")
        );
    }

    #[test]
    fn the_decoder_serializes_for_the_manifest() {
        let d = Decoder::Array {
            element: Box::new(Decoder::Decimal128 {
                precision: 10,
                scale: 2,
            }),
            element_oid: 1700,
        };
        let json = serde_json::to_string(&d).unwrap();
        assert_eq!(
            json,
            r#"{"kind":"array","element":{"kind":"decimal128","precision":10,"scale":2},"element_oid":1700}"#
        );
        let back: Decoder = serde_json::from_str(&json).unwrap();
        assert_eq!(back, d);
    }
}
