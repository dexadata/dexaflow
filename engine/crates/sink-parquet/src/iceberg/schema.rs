//! The Iceberg schema of a stream, derived from its Arrow schema.
//!
//! Field ids are the positions of the columns, from 1. Every data task of a
//! stream derives the same ids from the same Arrow schema, and the writer
//! stamps them on the Parquet columns, so readers match columns by id as
//! the Iceberg specification requires.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use dexaflow_engine_core::Error;
use parquet::arrow::PARQUET_FIELD_ID_META_KEY;
use serde::{Deserialize, Serialize};

/// An Iceberg primitive type, as far as the sink writes them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Primitive {
    Boolean,
    Int,
    Long,
    Float,
    Double,
    Date,
    Time,
    Timestamp,
    Timestamptz,
    String,
    Binary,
    Decimal(u8, i8),
    Fixed(i32),
}

impl Primitive {
    fn of(t: &DataType) -> Result<Self, String> {
        Ok(match t {
            DataType::Boolean => Self::Boolean,
            DataType::Int8 | DataType::Int16 | DataType::Int32 => Self::Int,
            DataType::Int64 => Self::Long,
            DataType::Float32 => Self::Float,
            DataType::Float64 => Self::Double,
            DataType::Date32 => Self::Date,
            DataType::Time64(TimeUnit::Microsecond) => Self::Time,
            DataType::Timestamp(TimeUnit::Microsecond, None) => Self::Timestamp,
            DataType::Timestamp(TimeUnit::Microsecond, Some(_)) => Self::Timestamptz,
            DataType::Utf8 | DataType::LargeUtf8 => Self::String,
            DataType::Binary | DataType::LargeBinary => Self::Binary,
            DataType::Decimal128(p, s) if *p <= 38 && *s >= 0 => Self::Decimal(*p, *s),
            DataType::FixedSizeBinary(n) => Self::Fixed(*n),
            other => return Err(format!("{other} has no Iceberg type the sink writes")),
        })
    }

    fn name(self) -> String {
        match self {
            Self::Boolean => "boolean".into(),
            Self::Int => "int".into(),
            Self::Long => "long".into(),
            Self::Float => "float".into(),
            Self::Double => "double".into(),
            Self::Date => "date".into(),
            Self::Time => "time".into(),
            Self::Timestamp => "timestamp".into(),
            Self::Timestamptz => "timestamptz".into(),
            Self::String => "string".into(),
            Self::Binary => "binary".into(),
            Self::Decimal(p, s) => format!("decimal({p}, {s})"),
            Self::Fixed(n) => format!("fixed[{n}]"),
        }
    }

    fn parse(name: &str) -> Option<Self> {
        Some(match name {
            "boolean" => Self::Boolean,
            "int" => Self::Int,
            "long" => Self::Long,
            "float" => Self::Float,
            "double" => Self::Double,
            "date" => Self::Date,
            "time" => Self::Time,
            "timestamp" => Self::Timestamp,
            "timestamptz" => Self::Timestamptz,
            "string" => Self::String,
            "binary" => Self::Binary,
            other => {
                if let Some(inner) = other
                    .strip_prefix("decimal(")
                    .and_then(|r| r.strip_suffix(')'))
                {
                    let (p, s) = inner.split_once(',')?;
                    Self::Decimal(p.trim().parse().ok()?, s.trim().parse().ok()?)
                } else {
                    let n = other.strip_prefix("fixed[")?.strip_suffix(']')?;
                    Self::Fixed(n.parse().ok()?)
                }
            }
        })
    }
}

impl Serialize for Primitive {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&self.name())
    }
}

impl<'de> Deserialize<'de> for Primitive {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let name = String::deserialize(d)?;
        Self::parse(&name)
            .ok_or_else(|| serde::de::Error::custom(format!("unknown Iceberg type {name}")))
    }
}

/// One column of an Iceberg schema.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Column {
    pub(crate) id: i32,
    pub(crate) name: String,
    pub(crate) required: bool,
    #[serde(rename = "type")]
    pub(crate) kind: Primitive,
}

/// An Iceberg schema: a struct of primitive columns.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub(crate) struct TableSchema {
    #[serde(rename = "type")]
    pub(crate) kind: StructTag,
    pub(crate) schema_id: i32,
    pub(crate) fields: Vec<Column>,
}

/// The constant `"struct"` of a schema.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum StructTag {
    Struct,
}

impl TableSchema {
    /// The schema of `arrow`, and `arrow` with the field ids stamped on its
    /// fields.
    pub(crate) fn of(arrow: &Schema) -> Result<(Self, SchemaRef), Error> {
        let mut fields = Vec::with_capacity(arrow.fields().len());
        let mut stamped = Vec::with_capacity(arrow.fields().len());
        for (i, f) in arrow.fields().iter().enumerate() {
            let id =
                i32::try_from(i + 1).map_err(|_| Error::Invalid("too many columns".to_owned()))?;
            let kind = Primitive::of(f.data_type())
                .map_err(|e| Error::SchemaMismatch(format!("column {}: {e}", f.name())))?;
            fields.push(Column {
                id,
                name: f.name().clone(),
                required: !f.is_nullable(),
                kind,
            });
            let mut meta: HashMap<String, String> = f.metadata().clone().into();
            meta.insert(PARQUET_FIELD_ID_META_KEY.to_owned(), id.to_string());
            stamped.push(Field::clone(f).with_metadata(meta));
        }
        let schema = Self {
            kind: StructTag::Struct,
            schema_id: 0,
            fields,
        };
        let arrow = Schema::new(stamped).with_metadata(arrow.metadata().clone());
        Ok((schema, Arc::new(arrow)))
    }

    /// The highest field id.
    pub(crate) fn last_column_id(&self) -> i32 {
        self.fields.iter().map(|c| c.id).max().unwrap_or(0)
    }

    /// The type of the column with field id `id`.
    pub(crate) fn kind_of(&self, id: i32) -> Option<Primitive> {
        self.fields.iter().find(|c| c.id == id).map(|c| c.kind)
    }

    /// Whether `other` has the same columns, whatever its schema id.
    pub(crate) fn same_columns(&self, other: &Self) -> bool {
        self.fields == other.fields
    }

    pub(crate) fn to_json(&self) -> Result<String, Error> {
        serde_json::to_string(self).map_err(|e| Error::Invalid(e.to_string()))
    }

    pub(crate) fn from_json(text: &str) -> Result<Self, Error> {
        serde_json::from_str(text).map_err(|e| Error::Invalid(format!("table schema: {e}")))
    }
}

#[cfg(test)]
mod tests {
    use arrow_schema::{DataType, Field, Schema, TimeUnit};
    use parquet::arrow::PARQUET_FIELD_ID_META_KEY;

    use super::{Primitive, TableSchema};

    fn all_types() -> Schema {
        Schema::new(vec![
            Field::new("b", DataType::Boolean, true),
            Field::new("i8", DataType::Int8, true),
            Field::new("i16", DataType::Int16, true),
            Field::new("i32", DataType::Int32, false),
            Field::new("i64", DataType::Int64, false),
            Field::new("f32", DataType::Float32, true),
            Field::new("f64", DataType::Float64, true),
            Field::new("d", DataType::Date32, true),
            Field::new("t", DataType::Time64(TimeUnit::Microsecond), true),
            Field::new("ts", DataType::Timestamp(TimeUnit::Microsecond, None), true),
            Field::new(
                "tz",
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                true,
            ),
            Field::new("s", DataType::Utf8, true),
            Field::new("ls", DataType::LargeUtf8, true),
            Field::new("bin", DataType::Binary, true),
            Field::new("lbin", DataType::LargeBinary, true),
            Field::new("dec", DataType::Decimal128(10, 2), true),
            Field::new("fx", DataType::FixedSizeBinary(16), true),
        ])
    }

    #[test]
    fn every_supported_type_maps_and_round_trips() {
        let (s, stamped) = TableSchema::of(&all_types()).unwrap_or_else(|e| unreachable!("{e}"));
        let names: Vec<String> = s
            .fields
            .iter()
            .map(|c| serde_json::to_string(&c.kind).unwrap_or_default())
            .collect();
        assert_eq!(
            names,
            [
                "\"boolean\"",
                "\"int\"",
                "\"int\"",
                "\"int\"",
                "\"long\"",
                "\"float\"",
                "\"double\"",
                "\"date\"",
                "\"time\"",
                "\"timestamp\"",
                "\"timestamptz\"",
                "\"string\"",
                "\"string\"",
                "\"binary\"",
                "\"binary\"",
                "\"decimal(10, 2)\"",
                "\"fixed[16]\""
            ]
        );
        let ids: Vec<i32> = s.fields.iter().map(|c| c.id).collect();
        assert_eq!(ids, (1..=17).collect::<Vec<i32>>());
        assert_eq!(s.last_column_id(), 17);
        assert!(s.fields[3].required && !s.fields[0].required);
        for (i, f) in stamped.fields().iter().enumerate() {
            assert_eq!(
                f.metadata().get(PARQUET_FIELD_ID_META_KEY),
                Some(&(i + 1).to_string())
            );
        }
        let text = s.to_json().unwrap_or_else(|e| unreachable!("{e}"));
        assert!(text.starts_with(r#"{"type":"struct","schema-id":0,"fields":[{"id":1,"name":"b","required":false,"type":"boolean"}"#), "{text}");
        assert_eq!(TableSchema::from_json(&text).ok(), Some(s.clone()));
        assert_eq!(s.kind_of(16), Some(Primitive::Decimal(10, 2)));
        assert_eq!(s.kind_of(18), None);
    }

    #[test]
    fn unsupported_types_are_refused_by_column() {
        for t in [
            DataType::UInt8,
            DataType::UInt32,
            DataType::UInt64,
            DataType::Timestamp(TimeUnit::Millisecond, None),
            DataType::Timestamp(TimeUnit::Nanosecond, None),
            DataType::Time64(TimeUnit::Nanosecond),
            DataType::Time32(TimeUnit::Millisecond),
            DataType::Decimal128(10, -2),
            DataType::Decimal256(40, 2),
            DataType::Float16,
            DataType::Utf8View,
            DataType::new_list(DataType::Int32, true),
        ] {
            let s = Schema::new(vec![Field::new("c", t.clone(), true)]);
            let err = TableSchema::of(&s)
                .err()
                .map_or_else(String::new, |e| e.to_string());
            assert!(err.contains("column c"), "{t}: {err}");
        }
    }

    #[test]
    fn same_columns_ignores_the_schema_id_only() {
        let (a, _) = TableSchema::of(&all_types()).unwrap_or_else(|e| unreachable!("{e}"));
        let mut b = a.clone();
        b.schema_id = 3;
        assert!(a.same_columns(&b));
        b.fields[0].required = true;
        assert!(!a.same_columns(&b));
    }

    #[test]
    fn unknown_type_names_do_not_parse() {
        for bad in [
            "\"uuid2\"",
            "\"decimal(1)\"",
            "\"decimal(a, 1)\"",
            "\"fixed[x]\"",
            "\"fixed[1\"",
        ] {
            assert!(serde_json::from_str::<Primitive>(bad).is_err(), "{bad}");
        }
        for good in ["\"decimal(38,0)\"", "\"fixed[1]\""] {
            assert!(serde_json::from_str::<Primitive>(good).is_ok(), "{good}");
        }
    }
}
