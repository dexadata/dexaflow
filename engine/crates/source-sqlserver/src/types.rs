//! The type mapping table of the SQL Server source (ADR 0128 item 6).
//!
//! Every SQL Server type the source reads has exactly one Arrow type. The
//! table, as documentation:
//!
//! | SQL Server | Arrow | Notes |
//! |---|---|---|
//! | `bit` | `Boolean` | |
//! | `tinyint`, `smallint`, `int`, `bigint` | `UInt8`, `Int16`, `Int32`, `Int64` | `tinyint` is unsigned in SQL Server |
//! | `real`, `float` | `Float32`, `Float64` | SQL Server stores no NaN or infinity |
//! | `decimal(p,s)`, `numeric(p,s)` | `Decimal128(p,s)` | p is at most 38 |
//! | `money`, `smallmoney` | `Decimal128(19,4)`, `Decimal128(10,4)` | read as `decimal`, exact |
//! | `date` | `Date32` | |
//! | `datetime2(n)` | `Timestamp(us)` | the time as written; scale 7 truncated to microseconds, see below |
//! | `datetime`, `smalldatetime` | `Timestamp(us)` | `datetime` counts 1/300 s, truncated to microseconds |
//! | `datetimeoffset(n)` | `Timestamp(us, "UTC")` | the instant; the offset is dropped, as Postgres `timestamptz` keeps none; scale 7 truncated |
//! | `time(n)` | `Time64(us)` | scale 7 truncated |
//! | `char`, `varchar`, `text`, `nchar`, `nvarchar`, `ntext`, `sysname` | `Utf8` | `char(n)` keeps its padding; code pages converted to UTF-8 |
//! | `xml` | `Utf8` | the document as the server prints it |
//! | `json` (SQL Server 2025) | `Utf8` with extension `arrow.json` | |
//! | `uniqueidentifier` | `FixedSizeBinary(16)` with extension `arrow.uuid` | RFC 4122 byte order, not the mixed endian bytes SQL Server stores |
//! | `binary`, `varbinary`, `image` | `Binary` | `binary(n)` keeps its zero padding |
//! | `rowversion` (`timestamp`) | `Binary` | 8 bytes, big endian |
//! | alias types | the row of the base type | |
//! | `hierarchyid`, `geometry`, `geography` | `Utf8` | read as text, see below |
//! | `sql_variant` | `Utf8` | read as text, see below |
//! | `vector` and any other type | `Utf8` | read as text, see below |
//!
//! # Read as text
//!
//! A type with no row above is read as the server's own text (ADR 0128
//! item 6, amendment of 2026-12-30): `hierarchyid`, `geometry` and
//! `geography` with their `ToString()` method (well known text with Z and
//! M values for the spatial types, the SRID is not part of it),
//! `sql_variant` through its base type with explicit styles (the date and
//! time types with style 121, every digit; `float` and `real` with style 3,
//! seventeen digits; binary values as `0x` hex), anything else with
//! `CONVERT(nvarchar(max), x)`. Every style is explicit, so `SET LANGUAGE`
//! and `SET DATEFORMAT` never change the text, and a log reader that renders
//! the same expressions produces the same bytes. The field names the
//! source type in its `dexaflow.source_type` metadata. Under
//! `unknown_types: fail` the plan refuses such a column, naming a cast.
//!
//! # Truncated to microseconds
//!
//! `datetime2`, `time` and `datetimeoffset` have a scale of 7 (100 ns) by
//! default, and Arrow has no type that holds 100 ns over the years 0001 to
//! 9999 (`Timestamp(ns)` ends in 2262, before the common 9999-12-31 end date).
//! A scale 7 column is read as microseconds, the 7th digit truncated, never
//! rounded, so a value never moves into the next day or past 9999-12-31.
//! It is the one mapping of the table that loses digits, and the only
//! exception to "lossless" in ADR 0128 item 6: reading the default type
//! of the database as text would make every timestamp a string. The plan
//! lists the truncated columns (a warning in the task log, and a span
//! attribute), the field names the source type in `dexaflow.source_type`,
//! and `unknown_types: fail` refuses them, naming the casts that keep
//! every digit (`nvarchar`) or say the rounding out loud (`datetime2(6)`).
//! `datetime` counts in 1/300 s, which microseconds do not divide either;
//! it is truncated the same way and listed the same way.
//!
//! A cursor on such a column is never truncated: the bound the plan stores
//! is in 100 ns ticks, every digit of the column, and every window compares
//! in the server's own type, so a row a few hundred nanoseconds past
//! another is never skipped and never read twice.
//!
//! # Casts
//!
//! A cast is `CONVERT(target, column)` with the target as written, one of:
//! `nvarchar`, `nvarchar(max)` and `varchar(max)` (`Utf8`), `varbinary(max)`
//! (`Binary`), `bigint` (`Int64`), `float` (`Float64`), `decimal(p,s)`,
//! `date`, `datetime2(n)` with n up to 6, `datetimeoffset(n)` with n up to
//! 6, and `time(n)` with n up to 6.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use serde::{Deserialize, Serialize};

/// Name of the Arrow extension metadata key.
pub const EXTENSION_NAME_KEY: &str = "ARROW:extension:name";

/// Field metadata key naming the source's own type of a column the source
/// read as text, or read with digits truncated.
pub const SOURCE_TYPE_KEY: &str = "dexaflow.source_type";

/// Largest precision of a SQL Server decimal; it fits `Decimal128`.
const MAX_PRECISION: u8 = 38;

/// Scale of a time type above which values are truncated.
const MICRO_SCALE: u8 = 6;

/// What a plan does with a column whose type has no Arrow type in the
/// table, or would be truncated (ADR 0128 item 6, amendment of 2026-12-30).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UnknownTypes {
    /// Read as the server's text, and time types of scale 7 as
    /// microseconds.
    #[default]
    Text,
    /// The plan fails, naming the column and a cast that works.
    Fail,
}

/// How one column's TDS values become Arrow values.
///
/// It is recorded in the plan, so a read decodes exactly what the plan chose.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "kind")]
pub enum Decoder {
    /// `bit`.
    Bool,
    /// `tinyint`.
    UInt8,
    /// `smallint`.
    Int16,
    /// `int`.
    Int32,
    /// `bigint`.
    Int64,
    /// `real`.
    Float32,
    /// `float`.
    Float64,
    /// `decimal(p,s)`, `numeric(p,s)`, `money` and `smallmoney`.
    Decimal {
        /// Precision.
        precision: u8,
        /// Scale.
        scale: i8,
    },
    /// `date`.
    Date,
    /// `datetime2`, `datetime`, `smalldatetime`: the time as written.
    DateTime,
    /// `datetimeoffset`: the instant.
    DateTimeOffset,
    /// `time`.
    Time,
    /// Character strings, `xml`, and every type read as text.
    Text,
    /// `json`.
    Json,
    /// `uniqueidentifier`.
    Uuid,
    /// `binary`, `varbinary`, `image`, `rowversion`.
    Binary,
}

impl Decoder {
    /// The Arrow type the values become.
    #[must_use]
    pub fn arrow_type(self) -> DataType {
        match self {
            Self::Bool => DataType::Boolean,
            Self::UInt8 => DataType::UInt8,
            Self::Int16 => DataType::Int16,
            Self::Int32 => DataType::Int32,
            Self::Int64 => DataType::Int64,
            Self::Float32 => DataType::Float32,
            Self::Float64 => DataType::Float64,
            Self::Decimal { precision, scale } => DataType::Decimal128(precision, scale),
            Self::Date => DataType::Date32,
            Self::DateTime => DataType::Timestamp(TimeUnit::Microsecond, None),
            Self::DateTimeOffset => DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            Self::Time => DataType::Time64(TimeUnit::Microsecond),
            Self::Text | Self::Json => DataType::Utf8,
            Self::Uuid => DataType::FixedSizeBinary(16),
            Self::Binary => DataType::Binary,
        }
    }

    fn extension(self) -> Option<&'static str> {
        match self {
            Self::Json => Some("arrow.json"),
            Self::Uuid => Some("arrow.uuid"),
            _ => None,
        }
    }
}

/// How the select of a split reads one column.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "read")]
pub enum ReadAs {
    /// The column itself.
    Column,
    /// `CONVERT(target, column)`: a cast the stream named, or the exact
    /// decimal of `money`.
    Convert {
        /// The target type, as SQL.
        target: String,
    },
    /// The server's text of a type with no Arrow type.
    Text {
        /// How the text is made.
        render: Render,
    },
}

/// How a column with no Arrow type becomes text.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Render {
    /// `x.ToString()`: `hierarchyid`, `geometry`, `geography`.
    ToString,
    /// `sql_variant` through its base type, with explicit styles.
    Variant,
    /// `CONVERT(nvarchar(max), x)`.
    Convert,
}

/// A column as the catalog describes it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SourceColumn {
    /// Name.
    pub name: String,
    /// The type's own name (`sys.types.name`): an alias type's name for
    /// an alias.
    pub type_name: String,
    /// The system type it stores as (the base of an alias type).
    pub base_type: String,
    /// `sys.columns.max_length` in bytes, -1 for `max`.
    pub max_length: i16,
    /// Precision.
    pub precision: u8,
    /// Scale.
    pub scale: u8,
    /// Whether the column takes nulls.
    pub nullable: bool,
}

impl SourceColumn {
    /// The type as SQL Server prints it, with its length, precision or
    /// scale: `nvarchar(50)`, `decimal(18,2)`, `datetime2(7)`.
    #[must_use]
    pub fn display_type(&self) -> String {
        let base = self.base_type.as_str();
        let shown = if self.type_name == self.base_type {
            String::new()
        } else {
            format!("{} as ", self.type_name)
        };
        let length = |unit: i16| {
            // The catalog says -1 for (max).
            if self.max_length == -1 {
                "max".to_owned()
            } else {
                (self.max_length / unit).to_string()
            }
        };
        let t = match base {
            "char" | "varchar" | "binary" | "varbinary" => format!("{base}({})", length(1)),
            "nchar" | "nvarchar" => format!("{base}({})", length(2)),
            "decimal" | "numeric" => format!("{base}({},{})", self.precision, self.scale),
            "datetime2" | "datetimeoffset" | "time" => format!("{base}({})", self.scale),
            other => other.to_owned(),
        };
        format!("{shown}{t}")
    }
}

/// One column of a plan: what the source has and what the read produces.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlannedColumn {
    /// Name.
    pub name: String,
    /// Type of the source column as SQL Server prints it, before any cast.
    pub source_type: String,
    /// Whether the column takes nulls.
    pub nullable: bool,
    /// How the select reads it.
    pub read: ReadAs,
    /// The cast the stream named, as written.
    pub cast: Option<String>,
    /// How the values are decoded.
    pub decoder: Decoder,
    /// Whether the read truncates digits the source has (a time of scale
    /// 7, a `datetime`).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub truncated: bool,
}

impl PlannedColumn {
    /// The Arrow field of the column.
    #[must_use]
    pub fn field(&self) -> Field {
        let mut metadata = HashMap::new();
        if let Some(ext) = self.decoder.extension() {
            metadata.insert(EXTENSION_NAME_KEY.to_owned(), ext.to_owned());
        }
        if self.truncated || matches!(self.read, ReadAs::Text { .. }) {
            metadata.insert(SOURCE_TYPE_KEY.to_owned(), self.source_type.clone());
        }
        let field = Field::new(&self.name, self.decoder.arrow_type(), self.nullable);
        if metadata.is_empty() {
            field
        } else {
            field.with_metadata(metadata)
        }
    }

    /// Whether the column reads the same values the same way as `other`.
    #[must_use]
    pub fn same_type(&self, other: &Self) -> bool {
        self.source_type == other.source_type
            && self.decoder == other.decoder
            && self.read == other.read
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
        PlannedColumn::same_type(self, other)
    }
}

/// The Arrow schema of a plan's columns.
#[must_use]
pub fn arrow_schema(columns: &[PlannedColumn]) -> SchemaRef {
    Arc::new(Schema::new(
        columns.iter().map(PlannedColumn::field).collect::<Vec<_>>(),
    ))
}

/// What the type table says of a column read without a cast.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Mapping {
    /// How the select reads it.
    pub read: ReadAs,
    /// How the values are decoded.
    pub decoder: Decoder,
    /// Whether digits are truncated.
    pub truncated: bool,
}

impl Mapping {
    fn plain(decoder: Decoder) -> Self {
        Self {
            read: ReadAs::Column,
            decoder,
            truncated: false,
        }
    }

    fn text(render: Render) -> Self {
        Self {
            read: ReadAs::Text { render },
            decoder: Decoder::Text,
            truncated: false,
        }
    }

    /// Whether the plan refuses this mapping under `unknown_types: fail`.
    #[must_use]
    pub fn strict_refuses(&self) -> bool {
        self.truncated || matches!(self.read, ReadAs::Text { .. })
    }
}

/// The type table: how a column is read and decoded when the stream names
/// no cast. Total: a type with no row is read as text.
#[must_use]
pub fn map_column(c: &SourceColumn) -> Mapping {
    let scaled = |d: Decoder| Mapping {
        read: ReadAs::Column,
        decoder: d,
        truncated: c.scale > MICRO_SCALE,
    };
    match c.base_type.as_str() {
        "bit" => Mapping::plain(Decoder::Bool),
        "tinyint" => Mapping::plain(Decoder::UInt8),
        "smallint" => Mapping::plain(Decoder::Int16),
        "int" => Mapping::plain(Decoder::Int32),
        "bigint" => Mapping::plain(Decoder::Int64),
        "real" => Mapping::plain(Decoder::Float32),
        "float" => Mapping::plain(Decoder::Float64),
        "decimal" | "numeric" if c.precision <= MAX_PRECISION => Mapping::plain(Decoder::Decimal {
            precision: c.precision,
            scale: i8::try_from(c.scale).unwrap_or(i8::MAX),
        }),
        "money" => Mapping {
            read: ReadAs::Convert {
                target: "decimal(19,4)".into(),
            },
            decoder: Decoder::Decimal {
                precision: 19,
                scale: 4,
            },
            truncated: false,
        },
        "smallmoney" => Mapping {
            read: ReadAs::Convert {
                target: "decimal(10,4)".into(),
            },
            decoder: Decoder::Decimal {
                precision: 10,
                scale: 4,
            },
            truncated: false,
        },
        "date" => Mapping::plain(Decoder::Date),
        "datetime2" => scaled(Decoder::DateTime),
        "datetimeoffset" => scaled(Decoder::DateTimeOffset),
        "time" => scaled(Decoder::Time),
        "datetime" => Mapping {
            read: ReadAs::Column,
            decoder: Decoder::DateTime,
            truncated: true,
        },
        "smalldatetime" => Mapping::plain(Decoder::DateTime),
        "char" | "varchar" | "text" | "nchar" | "nvarchar" | "ntext" | "sysname" | "xml" => {
            Mapping::plain(Decoder::Text)
        }
        "json" => Mapping {
            read: ReadAs::Convert {
                target: "nvarchar(max)".into(),
            },
            decoder: Decoder::Json,
            truncated: false,
        },
        "uniqueidentifier" => Mapping::plain(Decoder::Uuid),
        "binary" | "varbinary" | "image" | "timestamp" | "rowversion" => {
            Mapping::plain(Decoder::Binary)
        }
        "hierarchyid" | "geometry" | "geography" => Mapping::text(Render::ToString),
        "sql_variant" => Mapping::text(Render::Variant),
        _ => Mapping::text(Render::Convert),
    }
}

/// The casts a stream may name for a column whose mapping it refuses or
/// truncates, for the message of a refusal.
#[must_use]
pub fn suggested_casts(c: &SourceColumn) -> &'static str {
    match c.base_type.as_str() {
        "datetime2" | "datetime" => "datetime2(6), or nvarchar for every digit",
        "datetimeoffset" => "datetimeoffset(6), or nvarchar for every digit",
        "time" => "time(6), or nvarchar for every digit",
        "geometry" | "geography" => "varbinary(max) for the stored bytes, or nvarchar",
        _ => "nvarchar(max)",
    }
}

/// Parses a cast target into its decoder. Only the targets of the module
/// table are accepted, written in lower case as there.
///
/// # Errors
///
/// Why the target is not accepted.
pub fn parse_cast(target: &str) -> Result<Decoder, String> {
    let t = target.trim().to_ascii_lowercase();
    let scale_of = |prefix: &str| -> Option<u8> {
        let inner = t
            .strip_prefix(prefix)?
            .strip_prefix('(')?
            .strip_suffix(')')?;
        inner.trim().parse().ok()
    };
    match t.as_str() {
        "nvarchar" | "nvarchar(max)" | "varchar(max)" => return Ok(Decoder::Text),
        "varbinary(max)" => return Ok(Decoder::Binary),
        "bigint" => return Ok(Decoder::Int64),
        "float" => return Ok(Decoder::Float64),
        "date" => return Ok(Decoder::Date),
        _ => {}
    }
    for (prefix, decoder) in [
        ("datetime2", Decoder::DateTime),
        ("datetimeoffset", Decoder::DateTimeOffset),
        ("time", Decoder::Time),
    ] {
        if let Some(scale) = scale_of(prefix) {
            return if scale <= MICRO_SCALE {
                Ok(decoder)
            } else {
                Err(format!(
                    "{prefix}({scale}) would truncate again; cast to {prefix}(6) or nvarchar"
                ))
            };
        }
    }
    if let Some(inner) = t.strip_prefix("decimal(").and_then(|r| r.strip_suffix(')')) {
        let mut parts = inner.split(',').map(str::trim);
        let p = parts.next().and_then(|p| p.parse::<u8>().ok());
        let s = parts.next().and_then(|s| s.parse::<u8>().ok());
        if let (Some(precision), Some(scale), None) = (p, s, parts.next())
            && (1..=MAX_PRECISION).contains(&precision)
            && scale <= precision
        {
            return Ok(Decoder::Decimal {
                precision,
                scale: i8::try_from(scale).unwrap_or(i8::MAX),
            });
        }
    }
    Err(format!(
        "cast target {target:?} is not one of nvarchar, nvarchar(max), varchar(max), \
         varbinary(max), bigint, float, decimal(p,s), date, datetime2(n), datetimeoffset(n), \
         time(n) with n up to 6"
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn col(base: &str, max_length: i16, precision: u8, scale: u8) -> SourceColumn {
        SourceColumn {
            name: "c".into(),
            type_name: base.into(),
            base_type: base.into(),
            max_length,
            precision,
            scale,
            nullable: true,
        }
    }

    #[test]
    fn types_print_as_sql_server_does() {
        assert_eq!(col("nvarchar", 100, 0, 0).display_type(), "nvarchar(50)");
        assert_eq!(col("nvarchar", -1, 0, 0).display_type(), "nvarchar(max)");
        assert_eq!(col("varchar", 10, 0, 0).display_type(), "varchar(10)");
        assert_eq!(col("varbinary", -1, 0, 0).display_type(), "varbinary(max)");
        assert_eq!(col("decimal", 9, 18, 2).display_type(), "decimal(18,2)");
        assert_eq!(col("datetime2", 8, 27, 7).display_type(), "datetime2(7)");
        assert_eq!(col("int", 4, 10, 0).display_type(), "int");
        let mut alias = col("nvarchar", 40, 0, 0);
        alias.type_name = "Name".into();
        assert_eq!(alias.display_type(), "Name as nvarchar(20)");
    }

    #[test]
    fn json_is_read_as_text_and_named_json() {
        let m = map_column(&col("json", -1, 0, 0));
        assert_eq!(
            m.read,
            ReadAs::Convert {
                target: "nvarchar(max)".into()
            }
        );
        assert_eq!(m.decoder, Decoder::Json);
        assert!(!m.strict_refuses());
        let planned = PlannedColumn {
            name: "doc".into(),
            source_type: "json".into(),
            nullable: true,
            read: m.read,
            cast: None,
            decoder: m.decoder,
            truncated: false,
        };
        let f = planned.field();
        assert_eq!(f.data_type(), &DataType::Utf8);
        assert_eq!(
            f.metadata().get(EXTENSION_NAME_KEY).map(String::as_str),
            Some("arrow.json")
        );
    }

    #[test]
    fn a_column_reads_the_same_only_when_type_decoder_and_read_agree() {
        let base = PlannedColumn {
            name: "c".into(),
            source_type: "int".into(),
            nullable: false,
            read: ReadAs::Column,
            cast: None,
            decoder: Decoder::Int32,
            truncated: false,
        };
        assert!(base.same_type(&base.clone()));
        let other_type = PlannedColumn {
            source_type: "bigint".into(),
            ..base.clone()
        };
        assert!(!base.same_type(&other_type));
        let other_decoder = PlannedColumn {
            decoder: Decoder::Int64,
            ..base.clone()
        };
        assert!(!base.same_type(&other_decoder));
        let other_read = PlannedColumn {
            read: ReadAs::Convert {
                target: "bigint".into(),
            },
            ..base.clone()
        };
        assert!(!base.same_type(&other_read));
    }

    #[test]
    fn refusals_name_a_cast_that_fits_the_type() {
        assert!(
            suggested_casts(&col("datetimeoffset", 10, 34, 7)).starts_with("datetimeoffset(6)")
        );
        assert!(suggested_casts(&col("datetime2", 8, 27, 7)).starts_with("datetime2(6)"));
        assert!(suggested_casts(&col("time", 5, 16, 7)).starts_with("time(6)"));
        assert_eq!(suggested_casts(&col("xml", -1, 0, 0)), "nvarchar(max)");
    }

    #[test]
    fn every_cast_target_of_the_table_parses() {
        assert_eq!(parse_cast("float"), Ok(Decoder::Float64));
        assert_eq!(parse_cast("date"), Ok(Decoder::Date));
        assert_eq!(parse_cast("BIGINT"), Ok(Decoder::Int64));
        assert!(parse_cast("real").is_err());
    }

    #[test]
    fn the_table_maps_each_type_once() {
        let d = |base: &str, scale: u8| map_column(&col(base, 8, 18, scale)).decoder;
        assert_eq!(d("bit", 0), Decoder::Bool);
        assert_eq!(d("tinyint", 0), Decoder::UInt8);
        assert_eq!(d("smallint", 0), Decoder::Int16);
        assert_eq!(d("int", 0), Decoder::Int32);
        assert_eq!(d("bigint", 0), Decoder::Int64);
        assert_eq!(d("real", 0), Decoder::Float32);
        assert_eq!(d("float", 0), Decoder::Float64);
        assert_eq!(
            d("numeric", 3),
            Decoder::Decimal {
                precision: 18,
                scale: 3
            }
        );
        assert_eq!(d("date", 0), Decoder::Date);
        assert_eq!(d("datetime2", 3), Decoder::DateTime);
        assert_eq!(d("smalldatetime", 0), Decoder::DateTime);
        assert_eq!(d("datetimeoffset", 7), Decoder::DateTimeOffset);
        assert_eq!(d("time", 7), Decoder::Time);
        for t in [
            "char", "varchar", "text", "nchar", "nvarchar", "ntext", "xml",
        ] {
            assert_eq!(d(t, 0), Decoder::Text, "{t}");
        }
        assert_eq!(d("uniqueidentifier", 0), Decoder::Uuid);
        for t in ["binary", "varbinary", "image", "timestamp"] {
            assert_eq!(d(t, 0), Decoder::Binary, "{t}");
        }
    }

    #[test]
    fn money_reads_as_its_exact_decimal() {
        let m = map_column(&col("money", 8, 19, 4));
        assert_eq!(
            m.read,
            ReadAs::Convert {
                target: "decimal(19,4)".into()
            }
        );
        assert_eq!(
            m.decoder,
            Decoder::Decimal {
                precision: 19,
                scale: 4
            }
        );
        assert_eq!(
            map_column(&col("smallmoney", 4, 10, 4)).decoder,
            Decoder::Decimal {
                precision: 10,
                scale: 4
            }
        );
        assert!(!m.strict_refuses());
    }

    #[test]
    fn scale_seven_and_datetime_are_truncated_and_listed() {
        for (t, scale, truncated) in [
            ("datetime2", 7, true),
            ("datetime2", 6, false),
            ("datetimeoffset", 7, true),
            ("time", 7, true),
            ("time", 0, false),
            ("datetime", 3, true),
            ("smalldatetime", 0, false),
        ] {
            let m = map_column(&col(t, 8, 0, scale));
            assert_eq!(m.truncated, truncated, "{t}({scale})");
            assert_eq!(m.strict_refuses(), truncated, "{t}({scale})");
        }
    }

    #[test]
    fn types_with_no_arrow_type_are_read_as_text() {
        for (t, render) in [
            ("hierarchyid", Render::ToString),
            ("geometry", Render::ToString),
            ("geography", Render::ToString),
            ("sql_variant", Render::Variant),
            ("vector", Render::Convert),
            ("some_clr_type", Render::Convert),
        ] {
            let m = map_column(&col(t, -1, 0, 0));
            assert_eq!(m.read, ReadAs::Text { render }, "{t}");
            assert_eq!(m.decoder, Decoder::Text, "{t}");
            assert!(m.strict_refuses(), "{t}");
        }
    }

    #[test]
    fn text_and_truncated_fields_name_the_source_type() {
        let planned = |c: &SourceColumn| {
            let m = map_column(c);
            PlannedColumn {
                name: "c".into(),
                source_type: c.display_type(),
                nullable: false,
                read: m.read,
                cast: None,
                decoder: m.decoder,
                truncated: m.truncated,
            }
        };
        let f = planned(&col("geography", -1, 0, 0)).field();
        assert_eq!(
            f.metadata().get(SOURCE_TYPE_KEY).map(String::as_str),
            Some("geography")
        );
        assert!(!f.is_nullable(), "a NOT NULL column stays NOT NULL");
        let f = planned(&col("datetime2", 8, 27, 7)).field();
        assert_eq!(
            f.metadata().get(SOURCE_TYPE_KEY).map(String::as_str),
            Some("datetime2(7)")
        );
        let f = planned(&col("int", 4, 10, 0)).field();
        assert!(f.metadata().is_empty());
        let f = planned(&col("uniqueidentifier", 16, 0, 0)).field();
        assert_eq!(
            f.metadata().get(EXTENSION_NAME_KEY).map(String::as_str),
            Some("arrow.uuid")
        );
        assert_eq!(f.data_type(), &DataType::FixedSizeBinary(16));
    }

    #[test]
    fn casts_are_parsed_from_the_short_list() {
        assert_eq!(parse_cast("nvarchar"), Ok(Decoder::Text));
        assert_eq!(parse_cast(" NVARCHAR(MAX) "), Ok(Decoder::Text));
        assert_eq!(parse_cast("varbinary(max)"), Ok(Decoder::Binary));
        assert_eq!(parse_cast("bigint"), Ok(Decoder::Int64));
        assert_eq!(parse_cast("datetime2(6)"), Ok(Decoder::DateTime));
        assert_eq!(parse_cast("datetimeoffset(3)"), Ok(Decoder::DateTimeOffset));
        assert_eq!(parse_cast("time(0)"), Ok(Decoder::Time));
        assert_eq!(
            parse_cast("decimal(10, 2)"),
            Ok(Decoder::Decimal {
                precision: 10,
                scale: 2
            })
        );
        assert!(
            parse_cast("datetime2(7)")
                .unwrap_err()
                .contains("datetime2(6)")
        );
        assert!(parse_cast("decimal(39,0)").is_err());
        assert!(parse_cast("decimal(5,6)").is_err());
        assert!(parse_cast("decimal(5,1,1)").is_err());
        assert!(
            parse_cast("sql_variant")
                .unwrap_err()
                .contains("not one of")
        );
    }

    #[test]
    fn refusals_name_a_cast_that_works() {
        assert!(suggested_casts(&col("datetime2", 8, 0, 7)).contains("datetime2(6)"));
        assert!(suggested_casts(&col("time", 5, 0, 7)).contains("time(6)"));
        assert!(suggested_casts(&col("geography", -1, 0, 0)).contains("varbinary(max)"));
        assert_eq!(
            suggested_casts(&col("sql_variant", 0, 0, 0)),
            "nvarchar(max)"
        );
    }

    #[test]
    fn decimals_above_38_digits_cannot_exist_and_fall_to_text() {
        // SQL Server caps precision at 38; a catalog that says more is read
        // as text rather than misread.
        let m = map_column(&col("decimal", 17, 39, 0));
        assert_eq!(m.decoder, Decoder::Text);
    }
}
