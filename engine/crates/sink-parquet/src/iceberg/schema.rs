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
            DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::UInt8
            | DataType::UInt16 => Self::Int,
            DataType::Int64 | DataType::UInt32 => Self::Long,
            DataType::UInt64 => Self::Decimal(20, 0),
            DataType::Decimal32(p, s) | DataType::Decimal64(p, s) if *s >= 0 => {
                Self::Decimal(*p, *s)
            }
            DataType::Float32 => Self::Float,
            DataType::Float64 => Self::Double,
            DataType::Date32 => Self::Date,
            DataType::Time32(_) | DataType::Time64(TimeUnit::Microsecond) => Self::Time,
            DataType::Timestamp(
                TimeUnit::Second | TimeUnit::Millisecond | TimeUnit::Microsecond,
                None,
            ) => Self::Timestamp,
            DataType::Timestamp(
                TimeUnit::Second | TimeUnit::Millisecond | TimeUnit::Microsecond,
                Some(_),
            ) => Self::Timestamptz,
            DataType::Utf8 | DataType::LargeUtf8 => Self::String,
            DataType::Binary | DataType::LargeBinary => Self::Binary,
            DataType::Decimal128(p, s) if *p <= 38 && *s >= 0 => Self::Decimal(*p, *s),
            DataType::FixedSizeBinary(n) => Self::Fixed(*n),
            other => return Err(format!("{other} has no Iceberg type the sink writes")),
        })
    }

    /// The Iceberg name of the type (`fixed[16]`, `decimal(10, 2)`).
    pub(crate) fn type_name(self) -> String {
        self.name()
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

/// The Arrow type the sink writes a column of type `t` as: the type
/// itself, or the wider one Iceberg has, for the types it has no exact
/// match for (Iceberg has no unsigned integers, keeps decimals in one type
/// and times in microseconds). Every widening holds every value of the
/// narrower type, so none is ever narrowed or rounded, but a timestamp of
/// seconds or milliseconds far enough from 1970 has no microsecond value,
/// and the writer's checked cast fails it (ADR 0128 item 6).
pub(crate) fn written(t: &DataType) -> DataType {
    match t {
        DataType::UInt8 | DataType::UInt16 => DataType::Int32,
        DataType::UInt32 => DataType::Int64,
        DataType::UInt64 => DataType::Decimal128(20, 0),
        DataType::Decimal32(p, s) | DataType::Decimal64(p, s) => DataType::Decimal128(*p, *s),
        DataType::Timestamp(TimeUnit::Second | TimeUnit::Millisecond, zone) => {
            DataType::Timestamp(TimeUnit::Microsecond, zone.clone())
        }
        DataType::Time32(_) => DataType::Time64(TimeUnit::Microsecond),
        other => other.clone(),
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
    /// What the engine records about the column in Iceberg's field `doc`:
    /// the source's Arrow type of a widened column and the source's own
    /// type name. Both are part of the column, so a source type that
    /// changes under the same widened type (`UInt32` to `Int64`, both
    /// `long`) is still a retype of the table (ADR 0128 item 7).
    #[serde(default, skip_serializing_if = "ColumnDoc::is_empty")]
    pub(crate) doc: ColumnDoc,
}

/// The Arrow field metadata key a source sets to its own name of a
/// column's type, such as `inet`; the sink keeps it in the field's doc.
pub(crate) const SOURCE_TYPE_META: &str = dexaflow_engine_core::SOURCE_TYPE_KEY;

/// The engine's part of an Iceberg field `doc`, written as one fixed line,
/// `dexaflow: arrow_type=UInt32; source_type=objectId`, either key left out
/// when it has no value and the order fixed. Reading takes only that exact
/// form. Any other text, such as a doc someone else wrote on the table, is
/// no metadata and is kept as it was; the sentence an earlier engine wrote
/// for a widened column (`widened from the source's Arrow type UInt32`)
/// reads as its Arrow type and the one for a column read as text (`the
/// source's inet, read as text`) as its source type, so the retype check
/// holds on those tables.
#[derive(Debug, Clone, Default)]
pub(crate) struct ColumnDoc {
    /// The source's Arrow type of a widened column.
    pub(crate) arrow_type: Option<String>,
    /// The source's own name of the column's type.
    pub(crate) source_type: Option<String>,
    /// A doc the engine did not write, kept as it was.
    foreign: Option<String>,
}

const DOC_PREFIX: &str = "dexaflow: ";
const DOC_ARROW_TYPE: &str = "arrow_type=";
const DOC_SOURCE_TYPE: &str = "source_type=";
const OLD_WIDENED: &str = "widened from the source's Arrow type ";
const OLD_TEXT: (&str, &str) = ("the source's ", ", read as text");

impl ColumnDoc {
    pub(crate) fn is_empty(&self) -> bool {
        self.arrow_type.is_none() && self.source_type.is_none() && self.foreign.is_none()
    }

    /// The doc's line, none when there is nothing to say.
    pub(crate) fn render(&self) -> Option<String> {
        let ours: Vec<String> = [
            (DOC_ARROW_TYPE, &self.arrow_type),
            (DOC_SOURCE_TYPE, &self.source_type),
        ]
        .into_iter()
        .filter_map(|(k, v)| v.as_deref().map(|v| format!("{k}{}", escape(v))))
        .collect();
        if ours.is_empty() {
            self.foreign.clone()
        } else {
            Some(format!("{DOC_PREFIX}{}", ours.join("; ")))
        }
    }

    /// The engine's metadata in `doc`, none for text of any other form.
    pub(crate) fn parse(doc: &str) -> Self {
        let foreign = || Self {
            foreign: Some(doc.to_owned()),
            ..Self::default()
        };
        if let Some(from) = doc.strip_prefix(OLD_WIDENED) {
            return Self {
                arrow_type: Some(from.to_owned()),
                ..Self::default()
            };
        }
        if let Some(ty) = doc
            .strip_prefix(OLD_TEXT.0)
            .and_then(|d| d.strip_suffix(OLD_TEXT.1))
        {
            return Self {
                source_type: Some(ty.to_owned()),
                ..Self::default()
            };
        }
        let Some(rest) = doc.strip_prefix(DOC_PREFIX) else {
            return foreign();
        };
        let mut parts = rest.split("; ").peekable();
        let mut take = |key: &str| {
            parts
                .next_if(|p| p.starts_with(key))
                .map(|p| unescape(&p[key.len()..]))
        };
        let arrow_type = take(DOC_ARROW_TYPE);
        let source_type = take(DOC_SOURCE_TYPE);
        if parts.next().is_some() || (arrow_type.is_none() && source_type.is_none()) {
            return foreign();
        }
        Self {
            arrow_type,
            source_type,
            foreign: None,
        }
    }
}

/// Two docs say the same of a column when the engine's keys match; text
/// the engine did not write says nothing about it.
impl PartialEq for ColumnDoc {
    fn eq(&self, other: &Self) -> bool {
        self.arrow_type == other.arrow_type && self.source_type == other.source_type
    }
}

impl Eq for ColumnDoc {}

impl Serialize for ColumnDoc {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        self.render().serialize(s)
    }
}

impl<'de> Deserialize<'de> for ColumnDoc {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        Ok(Option::<String>::deserialize(d)?
            .as_deref()
            .map_or_else(Self::default, Self::parse))
    }
}

/// A value with `%` and `;` escaped, so it cannot end its key early.
fn escape(v: &str) -> String {
    v.replace('%', "%25").replace(';', "%3B")
}

fn unescape(v: &str) -> String {
    v.replace("%3B", ";").replace("%25", "%")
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

/// What to cast a column of type `t` to so the sink can write it.
fn cast_hint(t: &DataType) -> &'static str {
    match t {
        DataType::Decimal128(..)
        | DataType::Decimal256(..)
        | DataType::Decimal32(..)
        | DataType::Decimal64(..) => {
            "cast it to a decimal of precision 38 or less with a scale of 0 or more, or to text"
        }
        DataType::Timestamp(..) | DataType::Time32(_) | DataType::Time64(_) => {
            "cast it to a time or timestamp of microseconds"
        }
        _ => "cast it to text",
    }
}

/// The columns of `arrow` the sink has no Iceberg type for, each with its
/// type and a cast that works; empty when the sink writes every column.
/// The plan checks this before any data task reads a row.
pub(crate) fn unwritable_columns(arrow: &Schema) -> Vec<String> {
    arrow
        .fields()
        .iter()
        .filter_map(|f| {
            Primitive::of(f.data_type())
                .err()
                .map(|e| format!("column {}: {e}; {}", f.name(), cast_hint(f.data_type())))
        })
        .collect()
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
            let to = written(f.data_type());
            let doc = ColumnDoc {
                arrow_type: (to != *f.data_type()).then(|| f.data_type().to_string()),
                source_type: f.metadata().get(SOURCE_TYPE_META).cloned(),
                foreign: None,
            };
            fields.push(Column {
                id,
                name: f.name().clone(),
                required: !f.is_nullable(),
                kind,
                doc,
            });
            let mut meta: HashMap<String, String> = f.metadata().clone().into();
            meta.insert(PARQUET_FIELD_ID_META_KEY.to_owned(), id.to_string());
            stamped.push(Field::clone(f).with_data_type(to).with_metadata(meta));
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

    /// How `other`, the schema of new files, differs from this table's
    /// columns: the columns it adds, the ones it lacks and the ones whose
    /// type, source type or nullability changed, each by name. Empty when they are the
    /// same columns in another order.
    pub(crate) fn difference(&self, other: &Self) -> String {
        let name_of = |c: &Column| c.name.clone();
        let find = |in_: &Self, name: &str| in_.fields.iter().find(|c| c.name == name).cloned();
        let added: Vec<String> = other
            .fields
            .iter()
            .filter(|c| find(self, &c.name).is_none())
            .map(name_of)
            .collect();
        let missing: Vec<String> = self
            .fields
            .iter()
            .filter(|c| find(other, &c.name).is_none())
            .map(name_of)
            .collect();
        let changed: Vec<String> = self
            .fields
            .iter()
            .filter(|c| {
                find(other, &c.name).is_some_and(|o| {
                    o.kind != c.kind || (c.required && !o.required) || o.doc != c.doc
                })
            })
            .map(name_of)
            .collect();
        [
            ("new", added),
            ("no longer there", missing),
            ("of another type", changed),
        ]
        .into_iter()
        .filter(|(_, names)| !names.is_empty())
        .map(|(what, names)| format!("{what}: {}", names.join(", ")))
        .collect::<Vec<_>>()
        .join("; ")
    }

    /// This table's schema once it takes files of `file` (a schema whose
    /// field ids are by position, as [`TableSchema::of`] makes them): the
    /// table's columns with their ids, matched by name, and the file's new
    /// columns appended as optional columns with ids past the table's last
    /// one, under `next_schema_id`. The table's own schema when no column
    /// is new.
    ///
    /// # Errors
    ///
    /// [`Error::SchemaMismatch`] when a table column is missing from the
    /// file, has another type, or is required in the table and optional
    /// in the file: the sink only adds columns.
    pub(crate) fn extend(&self, file: &Self, next_schema_id: i32) -> Result<Self, Error> {
        let mut broken: Vec<String> = Vec::new();
        for c in &self.fields {
            match file.fields.iter().find(|f| f.name == c.name) {
                None => broken.push(format!("{} is no longer there", c.name)),
                Some(f) if f.kind != c.kind => broken.push(format!(
                    "{} is {} in the table and {} in the new files",
                    c.name,
                    c.kind.type_name(),
                    f.kind.type_name()
                )),
                Some(f) if f.doc != c.doc => broken.push(format!(
                    "{} comes from another source type in the new files",
                    c.name
                )),
                Some(f) if c.required && !f.required => {
                    broken.push(format!(
                        "{} is required in the table and may be null now",
                        c.name
                    ));
                }
                Some(_) => {}
            }
        }
        if !broken.is_empty() {
            return Err(Error::SchemaMismatch(format!(
                "the table cannot take the new files ({}); the sink only adds nullable columns",
                broken.join("; ")
            )));
        }
        let mut next = self.last_column_id();
        let added: Vec<Column> = file
            .fields
            .iter()
            .filter(|f| !self.fields.iter().any(|c| c.name == f.name))
            .map(|f| {
                next += 1;
                Column {
                    id: next,
                    name: f.name.clone(),
                    required: false,
                    kind: f.kind,
                    doc: f.doc.clone(),
                }
            })
            .collect();
        if added.is_empty() {
            return Ok(self.clone());
        }
        let mut fields = self.fields.clone();
        fields.extend(added);
        Ok(Self {
            kind: StructTag::Struct,
            schema_id: next_schema_id,
            fields,
        })
    }

    /// Whether `next` is this schema with optional columns appended past
    /// its last field id, under another schema id: what
    /// [`TableSchema::extend`] makes.
    pub(crate) fn evolves_to(&self, next: &Self) -> bool {
        next.schema_id != self.schema_id
            && next.fields.len() > self.fields.len()
            && next.fields[..self.fields.len()] == self.fields[..]
            && next.fields[self.fields.len()..]
                .iter()
                .all(|c| !c.required && c.id > self.last_column_id())
    }

    /// `arrow` with the field id of its column of the same name in this
    /// schema stamped on each field.
    ///
    /// # Errors
    ///
    /// [`Error::SchemaMismatch`] for a column this schema does not have.
    pub(crate) fn stamp(&self, arrow: &Schema) -> Result<SchemaRef, Error> {
        let mut stamped = Vec::with_capacity(arrow.fields().len());
        for f in arrow.fields() {
            let c = self
                .fields
                .iter()
                .find(|c| &c.name == f.name())
                .ok_or_else(|| {
                    Error::SchemaMismatch(format!("column {} is not in the table", f.name()))
                })?;
            let mut meta: HashMap<String, String> = f.metadata().clone().into();
            meta.insert(PARQUET_FIELD_ID_META_KEY.to_owned(), c.id.to_string());
            stamped.push(
                Field::clone(f)
                    .with_data_type(written(f.data_type()))
                    .with_metadata(meta),
            );
        }
        Ok(Arc::new(
            Schema::new(stamped).with_metadata(arrow.metadata().clone()),
        ))
    }

    pub(crate) fn to_json(&self) -> Result<String, Error> {
        serde_json::to_string(self).map_err(|e| Error::Invalid(e.to_string()))
    }

    pub(crate) fn from_json(text: &str) -> Result<Self, Error> {
        serde_json::from_str(text).map_err(|e| Error::Invalid(format!("table schema: {e}")))
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::panic)]
mod tests {
    use arrow_schema::{DataType, Field, IntervalUnit, Schema, TimeUnit};
    use dexaflow_engine_core::Error;
    use parquet::arrow::PARQUET_FIELD_ID_META_KEY;
    use std::collections::HashMap;

    use super::{Column, ColumnDoc, Primitive, SOURCE_TYPE_META, TableSchema, unwritable_columns};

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
            DataType::Timestamp(TimeUnit::Nanosecond, None),
            DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
            DataType::Time64(TimeUnit::Nanosecond),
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

    #[test]
    fn every_column_the_sink_cannot_write_is_named_with_a_cast_that_works() {
        let f = |name: &str, t: DataType| Field::new(name, t, true);
        let schema = Schema::new(vec![
            f("ok", DataType::Int64),
            f("d", DataType::Interval(IntervalUnit::MonthDayNano)),
            f("big", DataType::Decimal256(50, 2)),
            f("neg", DataType::Decimal128(10, -2)),
            f("wide", DataType::Decimal128(39, 0)),
            f("u8", DataType::UInt8),
            f("u16", DataType::UInt16),
            f("u32", DataType::UInt32),
            f("u64", DataType::UInt64),
            f("ns", DataType::Timestamp(TimeUnit::Nanosecond, None)),
            f("t32", DataType::Time32(TimeUnit::Millisecond)),
            f("t64", DataType::Time64(TimeUnit::Nanosecond)),
            f("fine", DataType::Utf8),
        ]);
        let bad = unwritable_columns(&schema);
        let hint = |col: &str| {
            bad.iter()
                .find(|b| b.starts_with(&format!("column {col}: ")))
                .unwrap_or_else(|| panic!("{col} not in {bad:?}"))
                .rsplit("; ")
                .next()
                .unwrap()
                .to_owned()
        };
        // Unsigned integers and second or millisecond times widen, so the
        // sink writes them.
        assert_eq!(bad.len(), 6, "{bad:?}");
        assert_eq!(hint("d"), "cast it to text");
        for col in ["big", "neg", "wide"] {
            assert!(hint(col).contains("precision 38 or less"), "{col}");
        }
        for col in ["u8", "u16", "u32", "u64", "t32"] {
            assert!(
                !bad.iter().any(|b| b.starts_with(&format!("column {col}:"))),
                "{col}"
            );
        }
        for col in ["ns", "t64"] {
            assert_eq!(
                hint(col),
                "cast it to a time or timestamp of microseconds",
                "{col}"
            );
        }
        assert!(bad[0].starts_with("column d: Interval(MonthDayNano) has no Iceberg type"));
        let fine = Schema::new(vec![f("ok", DataType::Int64)]);
        assert_eq!(unwritable_columns(&fine), Vec::<String>::new());
        let sink = crate::ParquetSink::new(
            std::sync::Arc::new(object_store::memory::InMemory::new()),
            object_store::path::Path::from("t"),
            "memory:///t",
            crate::WriterOptions::default(),
        );
        assert!(dexaflow_engine_core::Sink::check_writable(&sink, &fine).is_ok());
        let e = dexaflow_engine_core::Sink::check_writable(&sink, &schema).unwrap_err();
        assert!(
            matches!(&e, Error::SchemaMismatch(m) if m.starts_with("the sink cannot write 6 of the stream's columns: column d:")),
            "{e}"
        );
    }

    #[test]
    fn the_sink_widens_only_what_iceberg_has_no_exact_type_for() {
        let cases = [
            (DataType::UInt8, DataType::Int32, "int"),
            (DataType::UInt16, DataType::Int32, "int"),
            (DataType::UInt32, DataType::Int64, "long"),
            (
                DataType::UInt64,
                DataType::Decimal128(20, 0),
                "decimal(20, 0)",
            ),
            (
                DataType::Decimal32(9, 3),
                DataType::Decimal128(9, 3),
                "decimal(9, 3)",
            ),
            (
                DataType::Decimal64(18, 0),
                DataType::Decimal128(18, 0),
                "decimal(18, 0)",
            ),
            (
                DataType::Timestamp(TimeUnit::Second, None),
                DataType::Timestamp(TimeUnit::Microsecond, None),
                "timestamp",
            ),
            (
                DataType::Timestamp(TimeUnit::Millisecond, None),
                DataType::Timestamp(TimeUnit::Microsecond, None),
                "timestamp",
            ),
            (
                DataType::Timestamp(TimeUnit::Second, Some("+02:00".into())),
                DataType::Timestamp(TimeUnit::Microsecond, Some("+02:00".into())),
                "timestamptz",
            ),
            (
                DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into())),
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                "timestamptz",
            ),
            (
                DataType::Time32(TimeUnit::Second),
                DataType::Time64(TimeUnit::Microsecond),
                "time",
            ),
            (
                DataType::Time32(TimeUnit::Millisecond),
                DataType::Time64(TimeUnit::Microsecond),
                "time",
            ),
        ];
        for (from, to, iceberg) in cases {
            let schema = Schema::new(vec![Field::new("c", from.clone(), true)]);
            let (table, stamped) = TableSchema::of(&schema).unwrap();
            assert_eq!(stamped.field(0).data_type(), &to, "{from}");
            assert_eq!(table.fields[0].kind.name(), iceberg, "{from}");
            assert_eq!(
                table.fields[0].doc.render(),
                Some(format!("dexaflow: arrow_type={from}"))
            );
        }
        // An exact type is written as it is, with no doc.
        for t in [DataType::Int64, DataType::Decimal128(10, 2), DataType::Utf8] {
            let (table, stamped) =
                TableSchema::of(&Schema::new(vec![Field::new("c", t.clone(), true)])).unwrap();
            assert_eq!(stamped.field(0).data_type(), &t);
            assert!(table.fields[0].doc.is_empty());
        }
        // A negative scale has no Iceberg decimal, widened or not.
        assert!(
            TableSchema::of(&Schema::new(vec![Field::new(
                "c",
                DataType::Decimal64(10, -1),
                true
            )]))
            .is_err()
        );
        // The source type is part of the column: UInt32 and Int64 are both
        // long, and still not the same column.
        let of = |t| {
            TableSchema::of(&Schema::new(vec![Field::new("c", t, true)]))
                .unwrap()
                .0
        };
        assert!(!of(DataType::UInt32).same_columns(&of(DataType::Int64)));
        assert!(of(DataType::UInt32).same_columns(&of(DataType::UInt32)));
        // And it survives the JSON the markers and the table carry.
        let t = of(DataType::UInt32);
        assert_eq!(TableSchema::from_json(&t.to_json().unwrap()).unwrap(), t);
    }

    #[test]
    fn the_doc_keeps_the_arrow_type_and_the_source_type_on_one_line() {
        let doc = |a: Option<&str>, s: Option<&str>| ColumnDoc {
            arrow_type: a.map(str::to_owned),
            source_type: s.map(str::to_owned),
            foreign: None,
        };
        for (d, line) in [
            (doc(Some("UInt32"), None), "dexaflow: arrow_type=UInt32"),
            (
                doc(None, Some("objectId")),
                "dexaflow: source_type=objectId",
            ),
            (
                doc(Some("UInt32"), Some("objectId")),
                "dexaflow: arrow_type=UInt32; source_type=objectId",
            ),
            (doc(None, Some("a;b%c")), "dexaflow: source_type=a%3Bb%25c"),
        ] {
            assert_eq!(d.render().as_deref(), Some(line));
            let back = ColumnDoc::parse(line);
            assert_eq!(
                (back.arrow_type.as_deref(), back.source_type.as_deref()),
                (d.arrow_type.as_deref(), d.source_type.as_deref()),
                "{line}"
            );
            assert_eq!(back.render().as_deref(), Some(line));
        }
        assert_eq!(doc(None, None).render(), None);
        // The sentence of an earlier engine is its Arrow type.
        let old = ColumnDoc::parse("widened from the source's Arrow type UInt32");
        assert_eq!(old, doc(Some("UInt32"), None));
        let old = ColumnDoc::parse("the source's inet, read as text");
        assert_eq!(old, doc(None, Some("inet")));
        // Any other text is no metadata, and stays as it was.
        for text in [
            "The order's id",
            "dexaflow: note=x",
            "dexaflow: source_type=a; arrow_type=b",
            "dexaflow: arrow_type=a; arrow_type=b",
            "dexaflow: ",
        ] {
            let d = ColumnDoc::parse(text);
            assert_eq!(d, doc(None, None), "{text}");
            assert!(!d.is_empty(), "{text}");
            assert_eq!(d.render().as_deref(), Some(text));
        }
        // Through the JSON of a column, absent, null and present.
        let col = |doc: &str| -> Column {
            serde_json::from_str(&format!(
                r#"{{"id":1,"name":"c","required":false,"type":"long"{doc}}}"#
            ))
            .unwrap()
        };
        assert!(col("").doc.is_empty());
        assert!(col(r#","doc":null"#).doc.is_empty());
        let c = col(r#","doc":"dexaflow: source_type=objectId""#);
        assert_eq!(c.doc, doc(None, Some("objectId")));
        assert!(
            serde_json::to_string(&c)
                .unwrap()
                .contains(r#""doc":"dexaflow: source_type=objectId""#)
        );
        assert!(!serde_json::to_string(&col("")).unwrap().contains("doc"));
    }

    #[test]
    fn a_source_type_from_the_field_metadata_is_part_of_the_column() {
        let field = |t: Option<&str>| {
            let f = Field::new("c", DataType::Utf8, true);
            match t {
                Some(t) => {
                    f.with_metadata(HashMap::from([(SOURCE_TYPE_META.to_owned(), t.to_owned())]))
                }
                None => f,
            }
        };
        let t = |f: Field| {
            TableSchema::of(&Schema::new(vec![f]))
                .unwrap_or_else(|e| unreachable!("{e}"))
                .0
        };
        let oid = t(field(Some("objectId")));
        assert_eq!(oid.fields[0].doc.source_type.as_deref(), Some("objectId"));
        // A change of either key is a retype the sink refuses.
        for other in [t(field(Some("string"))), t(field(None))] {
            assert!(oid.extend(&other, 1).is_err());
            assert!(other.extend(&oid, 1).is_err());
            assert!(!oid.same_columns(&other));
        }
        let wide = t(Field::new("c", DataType::UInt32, true));
        let mut tagged = wide.clone();
        tagged.fields[0].doc.source_type = Some("int4".into());
        assert!(wide.extend(&tagged, 1).is_err());
        assert!(wide.extend(&wide, 1).is_ok());
        // A doc someone else wrote on the table changes nothing.
        let mut documented = wide.clone();
        documented.fields[0].doc.foreign = Some("note".into());
        assert!(documented.extend(&wide, 1).is_ok());
    }

    #[test]
    fn only_new_optional_columns_with_new_ids_are_an_evolution() {
        let t = |fields: Vec<Field>| {
            TableSchema::of(&Schema::new(fields))
                .unwrap_or_else(|e| unreachable!("{e}"))
                .0
        };
        let base = t(vec![Field::new("a", DataType::Int64, false)]);
        let grown = base
            .extend(
                &t(vec![
                    Field::new("a", DataType::Int64, false),
                    Field::new("b", DataType::Int64, true),
                ]),
                1,
            )
            .unwrap_or_else(|e| unreachable!("{e}"));
        assert!(base.evolves_to(&grown));
        // The same columns under another id are no evolution.
        let mut renumbered = base.clone();
        renumbered.schema_id = 1;
        assert!(!base.evolves_to(&renumbered));
        // A new column must be optional and take an id past the last one.
        let mut required = grown.clone();
        required.fields[1].required = true;
        assert!(!base.evolves_to(&required));
        let mut reused = grown.clone();
        reused.fields[1].id = base.last_column_id();
        assert!(!base.evolves_to(&reused));
    }

    #[test]
    fn a_table_takes_new_nullable_columns_and_keeps_its_ids_by_name() {
        let of = |fields: Vec<Field>| {
            TableSchema::of(&Schema::new(fields))
                .unwrap_or_else(|e| unreachable!("{e}"))
                .0
        };
        let id = || Field::new("id", DataType::Int64, false);
        let name = || Field::new("name", DataType::Utf8, true);
        let table = of(vec![id(), name()]);
        // The same columns in another order: the table's schema, unchanged.
        let same = table
            .extend(&of(vec![name(), id()]), 1)
            .unwrap_or_else(|e| unreachable!("{e}"));
        assert_eq!(same, table);
        // A new column, first in the file and required there: appended,
        // optional, with the next id, under the next schema id.
        let file = of(vec![
            Field::new("at", DataType::Date32, false),
            id(),
            name(),
        ]);
        let next = table
            .extend(&file, 1)
            .unwrap_or_else(|e| unreachable!("{e}"));
        assert_eq!(next.schema_id, 1);
        let ids: Vec<(i32, &str, bool)> = next
            .fields
            .iter()
            .map(|c| (c.id, c.name.as_str(), c.required))
            .collect();
        assert_eq!(ids, [(1, "id", true), (2, "name", false), (3, "at", false)]);
        assert!(table.evolves_to(&next));
        assert!(!table.evolves_to(&table));
        assert!(!next.evolves_to(&table));
        // The file's columns get the table's ids by name.
        let arrow = Schema::new(vec![
            Field::new("at", DataType::Date32, false),
            id(),
            name(),
        ]);
        let stamped = next.stamp(&arrow).unwrap_or_else(|e| unreachable!("{e}"));
        let stamp_ids: Vec<&str> = stamped
            .fields()
            .iter()
            .map(|f| f.metadata()[PARQUET_FIELD_ID_META_KEY].as_str())
            .collect();
        assert_eq!(stamp_ids, ["3", "1", "2"]);
    }

    #[test]
    fn a_table_refuses_dropped_retyped_and_loosened_columns() {
        let of = |fields: Vec<Field>| {
            TableSchema::of(&Schema::new(fields))
                .unwrap_or_else(|e| unreachable!("{e}"))
                .0
        };
        let table = of(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
        ]);
        let err = |file: TableSchema| {
            table
                .extend(&file, 1)
                .err()
                .map_or_else(String::new, |e| e.to_string())
        };
        let e = err(of(vec![Field::new("id", DataType::Int64, false)]));
        assert!(e.contains("name is no longer there"), "{e}");
        let e = err(of(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("name", DataType::Utf8, true),
        ]));
        assert!(
            e.contains("id is long in the table and string in the new files"),
            "{e}"
        );
        let e = err(of(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("name", DataType::Utf8, true),
        ]));
        assert!(
            e.contains("id is required in the table and may be null now"),
            "{e}"
        );
        // A column optional in the table may be required in the files.
        assert!(
            table
                .extend(
                    &of(vec![
                        Field::new("id", DataType::Int64, false),
                        Field::new("name", DataType::Utf8, false),
                    ]),
                    1
                )
                .is_ok()
        );
    }

    #[test]
    fn the_difference_names_new_missing_and_retyped_columns() {
        let table = |fields: Vec<Field>| {
            TableSchema::of(&Schema::new(fields))
                .unwrap_or_else(|e| unreachable!("{e}"))
                .0
        };
        let a = || Field::new("a", DataType::Int64, true);
        let b = || Field::new("b", DataType::Utf8, true);
        let c = || Field::new("c", DataType::Int32, true);
        let old = table(vec![a(), b()]);
        assert_eq!(old.difference(&table(vec![b(), a()])), "");
        assert_eq!(old.difference(&table(vec![a(), c(), b()])), "new: c");
        assert_eq!(old.difference(&table(vec![a()])), "no longer there: b");
        assert_eq!(
            old.difference(&table(vec![a(), Field::new("b", DataType::Int64, true)])),
            "of another type: b"
        );
        // Non-null values fit a nullable column; the other way does not.
        assert_eq!(
            old.difference(&table(vec![a(), Field::new("b", DataType::Utf8, false)])),
            ""
        );
        assert_eq!(
            table(vec![a(), Field::new("b", DataType::Utf8, false)]).difference(&old),
            "of another type: b"
        );
        assert_eq!(
            old.difference(&table(vec![Field::new("a", DataType::Float64, true), c()])),
            "new: c; no longer there: b; of another type: a"
        );
    }
}
