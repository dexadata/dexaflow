//! The type mapping table of the MySQL source (ADR 0128 item 6).
//!
//! Every MySQL type the source reads has exactly one Arrow type, chosen so
//! the value round trips without loss. A type with no such mapping is
//! refused at plan time with the reason and a cast that would work; the
//! stream may then name that cast. The table, as documentation:
//!
//! | MySQL | Arrow | Notes |
//! |---|---|---|
//! | `tinyint`, `smallint`, `mediumint`, `int`, `bigint` | `Int8`, `Int16`, `Int32`, `Int32`, `Int64` | |
//! | the same, `unsigned` | `UInt8`, `UInt16`, `UInt32`, `UInt32`, `UInt64` | |
//! | `float`, `double` | `Float32`, `Float64` | MySQL stores no NaN or infinity |
//! | `decimal(p,s)`, p up to 38 | `Decimal128(p,s)` | |
//! | `decimal(p,s)`, p 39 to 65 | `Decimal256(p,s)` | |
//! | `bit(n)` | `UInt64` | the bits as an unsigned number |
//! | `year` | `Int16` | |
//! | `date` | `Date32` | zero dates and dates with a zero month or day fail the read |
//! | `datetime(n)` | `Timestamp(us)` | the time as written; zero dates fail the read |
//! | `timestamp(n)` | `Timestamp(us, "UTC")` | the instant, read in a UTC session |
//! | `time(n)` | `Duration(us)` | MySQL `time` is an interval of up to 838 hours, not a time of day |
//! | `char`, `varchar`, `text` types, `enum`, `set` in a character set | `Utf8` | converted to UTF-8 by the server; invalid UTF-8 fails the read |
//! | `json` | `Utf8` with extension `arrow.json` | text as the server prints it |
//! | `binary`, `varbinary`, `blob` types | `Binary` | `binary(n)` keeps its zero padding |
//! | `geometry` and the spatial types, `vector` | refused | cast to `BINARY`, or read `ST_AsWKB` through a view |
//!
//! A cast is a MySQL `CAST(column AS target)`. The targets accepted, and
//! their Arrow types: `CHAR` (`Utf8`), `BINARY` (`Binary`), `SIGNED`
//! (`Int64`), `UNSIGNED` (`UInt64`), `DECIMAL(p,s)`, `DOUBLE`, `FLOAT`,
//! `DATE`, `DATETIME(n)`, `TIME(n)` and `JSON`, mapped as in the table.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use mysql_common::constants::ColumnType;
use serde::{Deserialize, Serialize};

use crate::wire::ResultColumn;

/// Name of the Arrow extension metadata key.
pub const EXTENSION_NAME_KEY: &str = "ARROW:extension:name";

/// Largest precision that fits `Decimal128`.
const DECIMAL128_MAX_PRECISION: u8 = 38;
/// Largest precision of a MySQL decimal.
const MYSQL_MAX_PRECISION: u8 = 65;

/// How one column's binary protocol values become Arrow values.
///
/// It is recorded in the plan, so a read decodes exactly what the plan chose.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "kind")]
pub enum Decoder {
    /// `tinyint`.
    Int8,
    /// `tinyint unsigned`.
    UInt8,
    /// `smallint`.
    Int16,
    /// `smallint unsigned`.
    UInt16,
    /// `mediumint`, `int`.
    Int32,
    /// `mediumint unsigned`, `int unsigned`.
    UInt32,
    /// `bigint`.
    Int64,
    /// `bigint unsigned`.
    UInt64,
    /// `float`.
    Float32,
    /// `double`.
    Float64,
    /// `decimal(p,s)` with p up to 38.
    Decimal128 {
        /// Precision.
        precision: u8,
        /// Scale.
        scale: i8,
    },
    /// `decimal(p,s)` with p from 39 to 65.
    Decimal256 {
        /// Precision.
        precision: u8,
        /// Scale.
        scale: i8,
    },
    /// `bit(n)`.
    Bit,
    /// `year`.
    Year,
    /// `date`.
    Date,
    /// `datetime`.
    DateTime,
    /// `timestamp`.
    Timestamp,
    /// `time`.
    Time,
    /// Text in a character set.
    Text,
    /// `json`.
    Json,
    /// Binary strings.
    Binary,
}

impl Decoder {
    /// The Arrow type the values become.
    #[must_use]
    pub fn arrow_type(self) -> DataType {
        match self {
            Self::Int8 => DataType::Int8,
            Self::UInt8 => DataType::UInt8,
            Self::Int16 | Self::Year => DataType::Int16,
            Self::UInt16 => DataType::UInt16,
            Self::Int32 => DataType::Int32,
            Self::UInt32 => DataType::UInt32,
            Self::Int64 => DataType::Int64,
            Self::UInt64 | Self::Bit => DataType::UInt64,
            Self::Float32 => DataType::Float32,
            Self::Float64 => DataType::Float64,
            Self::Decimal128 { precision, scale } => DataType::Decimal128(precision, scale),
            Self::Decimal256 { precision, scale } => DataType::Decimal256(precision, scale),
            Self::Date => DataType::Date32,
            Self::DateTime => DataType::Timestamp(TimeUnit::Microsecond, None),
            Self::Timestamp => DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            Self::Time => DataType::Duration(TimeUnit::Microsecond),
            Self::Text | Self::Json => DataType::Utf8,
            Self::Binary => DataType::Binary,
        }
    }

    /// The Arrow field of a column decoded this way.
    #[must_use]
    pub fn field(self, name: &str) -> Field {
        let field = Field::new(name, self.arrow_type(), true);
        match self {
            Self::Json => field.with_metadata(HashMap::from([(
                EXTENSION_NAME_KEY.to_owned(),
                "arrow.json".to_owned(),
            )])),
            _ => field,
        }
    }

    /// Whether a result column the server describes carries values this
    /// decoder reads. A data task checks every column before reading.
    pub(crate) fn accepts(self, c: &ResultColumn) -> bool {
        use ColumnType as T;
        let t = c.column_type;
        match self {
            Self::Int8 => t == T::MYSQL_TYPE_TINY && !c.unsigned,
            Self::UInt8 => t == T::MYSQL_TYPE_TINY && c.unsigned,
            Self::Int16 => t == T::MYSQL_TYPE_SHORT && !c.unsigned,
            Self::UInt16 => t == T::MYSQL_TYPE_SHORT && c.unsigned,
            Self::Int32 => matches!(t, T::MYSQL_TYPE_LONG | T::MYSQL_TYPE_INT24) && !c.unsigned,
            Self::UInt32 => matches!(t, T::MYSQL_TYPE_LONG | T::MYSQL_TYPE_INT24) && c.unsigned,
            Self::Int64 => t == T::MYSQL_TYPE_LONGLONG && !c.unsigned,
            Self::UInt64 => t == T::MYSQL_TYPE_LONGLONG && c.unsigned,
            Self::Float32 => t == T::MYSQL_TYPE_FLOAT,
            Self::Float64 => t == T::MYSQL_TYPE_DOUBLE,
            Self::Decimal128 { .. } | Self::Decimal256 { .. } => t == T::MYSQL_TYPE_NEWDECIMAL,
            Self::Bit => t == T::MYSQL_TYPE_BIT,
            Self::Year => t == T::MYSQL_TYPE_YEAR,
            Self::Date => t == T::MYSQL_TYPE_DATE,
            Self::DateTime => t == T::MYSQL_TYPE_DATETIME,
            Self::Timestamp => t == T::MYSQL_TYPE_TIMESTAMP,
            Self::Time => t == T::MYSQL_TYPE_TIME,
            Self::Json => t == T::MYSQL_TYPE_JSON,
            Self::Text => is_string(t) && !c.binary_charset,
            Self::Binary => is_string(t) && c.binary_charset,
        }
    }
}

fn is_string(t: ColumnType) -> bool {
    use ColumnType as T;
    matches!(
        t,
        T::MYSQL_TYPE_VARCHAR
            | T::MYSQL_TYPE_VAR_STRING
            | T::MYSQL_TYPE_STRING
            | T::MYSQL_TYPE_TINY_BLOB
            | T::MYSQL_TYPE_MEDIUM_BLOB
            | T::MYSQL_TYPE_LONG_BLOB
            | T::MYSQL_TYPE_BLOB
            | T::MYSQL_TYPE_ENUM
            | T::MYSQL_TYPE_SET
    )
}

/// A column as `information_schema.COLUMNS` describes it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SourceColumn {
    /// `COLUMN_NAME`.
    pub(crate) name: String,
    /// `DATA_TYPE`, lower case, such as `int` or `varchar`.
    pub(crate) data_type: String,
    /// `COLUMN_TYPE`, such as `int unsigned` or `decimal(10,2)`.
    pub(crate) column_type: String,
    /// `NUMERIC_PRECISION`.
    pub(crate) precision: Option<u32>,
    /// `NUMERIC_SCALE`.
    pub(crate) scale: Option<u32>,
    /// `CHARACTER_SET_NAME`.
    pub(crate) charset: Option<String>,
    /// `IS_NULLABLE` is `YES`.
    pub(crate) nullable: bool,
}

/// The decoder of a source column, or why there is none and which cast
/// would work.
///
/// # Errors
///
/// The reason, naming a cast, for a type without a lossless mapping.
pub(crate) fn map_column(c: &SourceColumn) -> Result<Decoder, String> {
    let unsigned = c.column_type.contains("unsigned");
    let pick = |s, u| if unsigned { u } else { s };
    Ok(match c.data_type.as_str() {
        "tinyint" => pick(Decoder::Int8, Decoder::UInt8),
        "smallint" => pick(Decoder::Int16, Decoder::UInt16),
        "mediumint" | "int" | "integer" => pick(Decoder::Int32, Decoder::UInt32),
        "bigint" => pick(Decoder::Int64, Decoder::UInt64),
        "float" => Decoder::Float32,
        "double" | "real" => Decoder::Float64,
        "decimal" | "numeric" => {
            let (Some(p), Some(s)) = (
                c.precision.and_then(|p| u8::try_from(p).ok()),
                c.scale.and_then(|s| i8::try_from(s).ok()),
            ) else {
                return Err("a decimal without precision and scale".into());
            };
            decimal(p, s).ok_or_else(|| {
                format!("precision {p} and scale {s} are outside what MySQL defines")
            })?
        }
        "bit" => Decoder::Bit,
        "year" => Decoder::Year,
        "date" => Decoder::Date,
        "datetime" => Decoder::DateTime,
        "timestamp" => Decoder::Timestamp,
        "time" => Decoder::Time,
        "json" => Decoder::Json,
        "char" | "varchar" | "tinytext" | "text" | "mediumtext" | "longtext" | "enum" | "set" => {
            if c.charset.as_deref() == Some("binary") {
                Decoder::Binary
            } else {
                Decoder::Text
            }
        }
        "binary" | "varbinary" | "tinyblob" | "blob" | "mediumblob" | "longblob" => Decoder::Binary,
        "geometry" | "point" | "linestring" | "polygon" | "multipoint" | "multilinestring"
        | "multipolygon" | "geometrycollection" | "geomcollection" => {
            return Err(
                "spatial values have no lossless Arrow type here; cast to BINARY (MySQL's internal \
                 format: SRID then WKB), or read ST_AsWKB through a view"
                    .into(),
            );
        }
        "vector" => {
            return Err("vectors are not mapped yet; cast to BINARY for the raw floats".into());
        }
        other => {
            return Err(format!(
                "type {other} is not in the type table; cast to CHAR"
            ));
        }
    })
}

fn decimal(precision: u8, scale: i8) -> Option<Decoder> {
    if precision == 0
        || precision > MYSQL_MAX_PRECISION
        || scale < 0
        || i16::from(scale) > i16::from(precision)
    {
        return None;
    }
    Some(if precision <= DECIMAL128_MAX_PRECISION {
        Decoder::Decimal128 { precision, scale }
    } else {
        Decoder::Decimal256 { precision, scale }
    })
}

/// A cast target the source accepts: the SQL to put after `AS`, and the
/// decoder of what it returns.
///
/// # Errors
///
/// Why the target is not accepted.
pub(crate) fn parse_cast(target: &str) -> Result<(String, Decoder), String> {
    let t = target.trim().to_ascii_uppercase();
    let (name, args) = match t.split_once('(') {
        Some((n, rest)) => {
            let inner = rest
                .strip_suffix(')')
                .ok_or_else(|| format!("cast {target:?}: unbalanced parenthesis"))?;
            let args: Vec<u32> = inner
                .split(',')
                .map(|a| a.trim().parse::<u32>())
                .collect::<Result<_, _>>()
                .map_err(|_| format!("cast {target:?}: arguments must be numbers"))?;
            (n.trim().to_owned(), args)
        }
        None => (t.clone(), Vec::new()),
    };
    let bad = || {
        format!(
            "cast {target:?} is not one of CHAR, BINARY, SIGNED, UNSIGNED, DECIMAL(p,s), DOUBLE, FLOAT, DATE, DATETIME(n), TIME(n), JSON"
        )
    };
    let fsp = |args: &[u32]| match args {
        [] => Ok(0),
        [n] if *n <= 6 => Ok(*n),
        _ => Err(format!(
            "cast {target:?}: fractional seconds go from 0 to 6"
        )),
    };
    let decoder = match (name.as_str(), args.as_slice()) {
        ("CHAR", []) => Decoder::Text,
        ("BINARY", []) => Decoder::Binary,
        ("SIGNED", []) => Decoder::Int64,
        ("UNSIGNED", []) => Decoder::UInt64,
        ("DOUBLE", []) => Decoder::Float64,
        ("FLOAT", []) => Decoder::Float32,
        ("DATE", []) => Decoder::Date,
        ("JSON", []) => Decoder::Json,
        ("DECIMAL", [p, s]) => {
            let p = u8::try_from(*p).map_err(|_| bad())?;
            let s = i8::try_from(*s).map_err(|_| bad())?;
            decimal(p, s).ok_or_else(|| {
                format!("cast {target:?}: precision 1 to 65, scale 0 to precision")
            })?
        }
        ("DATETIME", a) => {
            let n = fsp(a)?;
            return Ok((format!("DATETIME({n})"), Decoder::DateTime));
        }
        ("TIME", a) => {
            let n = fsp(a)?;
            return Ok((format!("TIME({n})"), Decoder::Time));
        }
        _ => return Err(bad()),
    };
    let sql = match decoder {
        Decoder::Decimal128 { precision, scale } | Decoder::Decimal256 { precision, scale } => {
            format!("DECIMAL({precision},{scale})")
        }
        Decoder::Text => "CHAR CHARACTER SET utf8mb4".to_owned(),
        _ => name,
    };
    Ok((sql, decoder))
}

/// One column of a plan: what the source has and what the read produces.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlannedColumn {
    /// Name.
    pub name: String,
    /// Type of the source column as MySQL prints it (`COLUMN_TYPE`), before
    /// any cast.
    pub source_type: String,
    /// The cast the stream named, as the SQL after `AS`.
    pub cast: Option<String>,
    /// How the values are decoded.
    pub decoder: Decoder,
}

impl dexaflow_source_contract::PlanColumn for PlannedColumn {
    fn name(&self) -> &str {
        &self.name
    }
    fn source_type(&self) -> &str {
        &self.source_type
    }
    fn same_type(&self, other: &Self) -> bool {
        self.source_type == other.source_type
            && self.cast == other.cast
            && self.decoder == other.decoder
    }
}

/// The Arrow schema of planned columns.
#[must_use]
pub fn arrow_schema(columns: &[PlannedColumn]) -> SchemaRef {
    Arc::new(Schema::new(
        columns
            .iter()
            .map(|c| c.decoder.field(&c.name))
            .collect::<Vec<_>>(),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn col(data_type: &str, column_type: &str) -> SourceColumn {
        SourceColumn {
            name: "c".into(),
            data_type: data_type.into(),
            column_type: column_type.into(),
            precision: None,
            scale: None,
            charset: None,
            nullable: true,
        }
    }

    #[test]
    fn integers_keep_their_width_and_sign() {
        let cases = [
            ("tinyint", "tinyint", Decoder::Int8),
            ("tinyint", "tinyint unsigned", Decoder::UInt8),
            ("smallint", "smallint", Decoder::Int16),
            ("smallint", "smallint unsigned", Decoder::UInt16),
            ("mediumint", "mediumint", Decoder::Int32),
            ("mediumint", "mediumint unsigned", Decoder::UInt32),
            ("int", "int", Decoder::Int32),
            ("int", "int unsigned zerofill", Decoder::UInt32),
            ("bigint", "bigint", Decoder::Int64),
            ("bigint", "bigint unsigned", Decoder::UInt64),
            ("float", "float", Decoder::Float32),
            ("double", "double", Decoder::Float64),
            ("bit", "bit(5)", Decoder::Bit),
            ("year", "year", Decoder::Year),
            ("date", "date", Decoder::Date),
            ("datetime", "datetime(6)", Decoder::DateTime),
            ("timestamp", "timestamp(3)", Decoder::Timestamp),
            ("time", "time", Decoder::Time),
            ("json", "json", Decoder::Json),
            ("blob", "blob", Decoder::Binary),
            ("varbinary", "varbinary(4)", Decoder::Binary),
        ];
        for (dt, ct, want) in cases {
            assert_eq!(map_column(&col(dt, ct)), Ok(want), "{ct}");
        }
    }

    #[test]
    fn text_follows_its_character_set() {
        let mut c = col("varchar", "varchar(10)");
        c.charset = Some("latin1".into());
        assert_eq!(map_column(&c), Ok(Decoder::Text));
        c.charset = Some("binary".into());
        assert_eq!(map_column(&c), Ok(Decoder::Binary));
        for t in [
            "char",
            "text",
            "longtext",
            "enum",
            "set",
            "tinytext",
            "mediumtext",
        ] {
            let mut c = col(t, t);
            c.charset = Some("utf8mb4".into());
            assert_eq!(map_column(&c), Ok(Decoder::Text), "{t}");
        }
    }

    #[test]
    fn decimals_pick_their_width_by_precision() {
        let mut c = col("decimal", "decimal(38,2)");
        c.precision = Some(38);
        c.scale = Some(2);
        assert_eq!(
            map_column(&c),
            Ok(Decoder::Decimal128 {
                precision: 38,
                scale: 2
            })
        );
        c.precision = Some(39);
        assert_eq!(
            map_column(&c),
            Ok(Decoder::Decimal256 {
                precision: 39,
                scale: 2
            })
        );
        c.precision = Some(65);
        c.scale = Some(30);
        assert!(matches!(map_column(&c), Ok(Decoder::Decimal256 { .. })));
        c.precision = Some(66);
        assert!(map_column(&c).is_err());
        c.precision = None;
        assert!(map_column(&c).is_err());
        c.precision = Some(5);
        c.scale = Some(6);
        assert!(map_column(&c).is_err());
        c.scale = Some(5);
        assert!(map_column(&c).is_ok());
        c.scale = None;
        assert_eq!(
            map_column(&c),
            Err("a decimal without precision and scale".into())
        );
    }

    #[test]
    fn types_without_a_mapping_name_a_cast() {
        for t in [
            "geometry",
            "point",
            "polygon",
            "geomcollection",
            "vector",
            "foo",
        ] {
            let reason = map_column(&col(t, t)).unwrap_err();
            assert!(reason.contains("cast to"), "{t}: {reason}");
        }
    }

    #[test]
    fn casts_are_a_closed_list() {
        let ok = [
            ("char", "CHAR CHARACTER SET utf8mb4", Decoder::Text),
            ("binary", "BINARY", Decoder::Binary),
            ("Signed", "SIGNED", Decoder::Int64),
            ("UNSIGNED", "UNSIGNED", Decoder::UInt64),
            ("double", "DOUBLE", Decoder::Float64),
            ("float", "FLOAT", Decoder::Float32),
            ("date", "DATE", Decoder::Date),
            ("json", "JSON", Decoder::Json),
            ("datetime", "DATETIME(0)", Decoder::DateTime),
            ("datetime(6)", "DATETIME(6)", Decoder::DateTime),
            ("time( 3 )", "TIME(3)", Decoder::Time),
            (
                "decimal(10, 2)",
                "DECIMAL(10,2)",
                Decoder::Decimal128 {
                    precision: 10,
                    scale: 2,
                },
            ),
            (
                "DECIMAL(50,0)",
                "DECIMAL(50,0)",
                Decoder::Decimal256 {
                    precision: 50,
                    scale: 0,
                },
            ),
        ];
        for (t, sql, d) in ok {
            assert_eq!(parse_cast(t), Ok((sql.to_owned(), d)), "{t}");
        }
        for bad in [
            "text",
            "char(10)",
            "decimal(10)",
            "decimal(70,2)",
            "decimal(5,6)",
            "decimal(300,2)",
            "datetime(7)",
            "time(1,2)",
            "signed; DROP TABLE x",
            "decimal(a,b)",
            "decimal(10,2",
        ] {
            assert!(parse_cast(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn arrow_types_and_fields() {
        assert_eq!(
            Decoder::Timestamp.arrow_type(),
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
        );
        assert_eq!(
            Decoder::DateTime.arrow_type(),
            DataType::Timestamp(TimeUnit::Microsecond, None)
        );
        assert_eq!(
            Decoder::Time.arrow_type(),
            DataType::Duration(TimeUnit::Microsecond)
        );
        assert_eq!(Decoder::Bit.arrow_type(), DataType::UInt64);
        assert_eq!(Decoder::Year.arrow_type(), DataType::Int16);
        let f = Decoder::Json.field("doc");
        assert_eq!(
            f.metadata().get(EXTENSION_NAME_KEY).map(String::as_str),
            Some("arrow.json")
        );
        assert!(Decoder::Text.field("t").metadata().is_empty());
        let s = arrow_schema(&[PlannedColumn {
            name: "a".into(),
            source_type: "int".into(),
            cast: None,
            decoder: Decoder::Int32,
        }]);
        assert_eq!(s.field(0).name(), "a");
        assert_eq!(s.field(0).data_type(), &DataType::Int32);
    }

    fn rc(t: ColumnType, unsigned: bool, binary: bool) -> ResultColumn {
        ResultColumn {
            name: "c".into(),
            column_type: t,
            unsigned,
            binary_charset: binary,
        }
    }

    #[test]
    fn decoders_accept_only_their_wire_types() {
        use ColumnType as T;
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
                precision: 5,
                scale: 0,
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
        let wire = [
            rc(T::MYSQL_TYPE_TINY, false, false),
            rc(T::MYSQL_TYPE_TINY, true, false),
            rc(T::MYSQL_TYPE_SHORT, false, false),
            rc(T::MYSQL_TYPE_SHORT, true, false),
            rc(T::MYSQL_TYPE_LONG, false, false),
            rc(T::MYSQL_TYPE_LONG, true, false),
            rc(T::MYSQL_TYPE_LONGLONG, false, false),
            rc(T::MYSQL_TYPE_LONGLONG, true, false),
            rc(T::MYSQL_TYPE_FLOAT, false, false),
            rc(T::MYSQL_TYPE_DOUBLE, false, false),
            rc(T::MYSQL_TYPE_NEWDECIMAL, false, false),
            rc(T::MYSQL_TYPE_BIT, true, true),
            rc(T::MYSQL_TYPE_YEAR, true, false),
            rc(T::MYSQL_TYPE_DATE, false, true),
            rc(T::MYSQL_TYPE_DATETIME, false, true),
            rc(T::MYSQL_TYPE_TIMESTAMP, false, true),
            rc(T::MYSQL_TYPE_TIME, false, true),
            rc(T::MYSQL_TYPE_VAR_STRING, false, false),
            rc(T::MYSQL_TYPE_JSON, false, false),
            rc(T::MYSQL_TYPE_BLOB, false, true),
        ];
        // Each decoder accepts its own wire column and no other in the list.
        for (i, d) in all.iter().enumerate() {
            for (j, w) in wire.iter().enumerate() {
                assert_eq!(d.accepts(w), i == j, "{d:?} vs {w:?}");
            }
        }
        assert!(Decoder::Int32.accepts(&rc(T::MYSQL_TYPE_INT24, false, false)));
        assert!(Decoder::UInt32.accepts(&rc(T::MYSQL_TYPE_INT24, true, false)));
        for t in [
            T::MYSQL_TYPE_STRING,
            T::MYSQL_TYPE_ENUM,
            T::MYSQL_TYPE_SET,
            T::MYSQL_TYPE_VARCHAR,
            T::MYSQL_TYPE_MEDIUM_BLOB,
            T::MYSQL_TYPE_TINY_BLOB,
            T::MYSQL_TYPE_LONG_BLOB,
        ] {
            assert!(Decoder::Text.accepts(&rc(t, false, false)), "{t:?}");
            assert!(Decoder::Binary.accepts(&rc(t, false, true)), "{t:?}");
        }
        assert!(!Decoder::Text.accepts(&rc(T::MYSQL_TYPE_GEOMETRY, false, false)));
    }

    #[test]
    fn planned_columns_compare_by_type_and_cast() {
        use dexaflow_source_contract::PlanColumn;
        let a = PlannedColumn {
            name: "a".into(),
            source_type: "int".into(),
            cast: None,
            decoder: Decoder::Int32,
        };
        assert!(a.same_type(&a.clone()));
        assert_eq!((a.name(), PlanColumn::source_type(&a)), ("a", "int"));
        let mut b = a.clone();
        b.source_type = "bigint".into();
        assert!(!a.same_type(&b));
        let mut b = a.clone();
        b.cast = Some("SIGNED".into());
        assert!(!a.same_type(&b));
        let mut b = a.clone();
        b.decoder = Decoder::Int64;
        assert!(!a.same_type(&b));
    }
}
