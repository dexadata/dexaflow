//! The type table: how a field's BSON values become one Arrow column.
//!
//! A collection has no schema, so the plan fixes one: declared by the
//! stream, or inferred from a sample of documents (see [`infer`]). Each
//! top level field becomes one nullable column of a [`Kind`]; a document
//! that lacks the field, or holds `null`, leaves it null. Nested documents
//! and arrays stay whole, as text.
//!
//! | Kind | BSON values it takes | Arrow type |
//! |---|---|---|
//! | `objectId` | objectId | `Utf8`, 24 lowercase hex digits |
//! | `string` | string | `Utf8` |
//! | `int` | int | `Int32` |
//! | `long` | int, long | `Int64` |
//! | `double` | int, double | `Float64` |
//! | `bool` | bool | `Boolean` |
//! | `date` | date | `Timestamp(us, UTC)`: the milliseconds times 1000, as the lake formats take time (a date past year 294,000 does not fit and is a bad value) |
//! | `decimal` | decimal | `Utf8`, the decimal's own digits (34 digits and an exponent do not fit a fixed scale) |
//! | `binData` | binData of any subtype but 4 | `Binary` |
//! | `uuid` | binData subtype 4 of 16 bytes | `Utf8`, hyphenated |
//! | `json` | any | `Utf8`, MongoDB relaxed Extended JSON, as `mongoexport` writes it |
//!
//! Every widening in the table is lossless: an int fits a long and a
//! double exactly. A long does not fit a double exactly, so a field seen
//! with both is `json`. Each field carries its kind in the Arrow field
//! metadata (`dexaflow.source_type`), so a change of kind is a schema
//! change for the sink.
//!
//! # Inference
//!
//! A field seen with values of one kind (after the widenings above) takes
//! that kind. A field seen with values that no kind holds together, or
//! with a type the table does not list (regular expression, JavaScript,
//! timestamp, min and max key, symbol, `DBPointer`), or holding documents or
//! arrays, is `json` (ADR 0128, item 6 as amended: an unknown type is read
//! as the source's text). A field seen only as `null` is `json` too. Under
//! `unknown_types: fail` the plan refuses the field instead, naming it and
//! the BSON types seen, and a declared schema is the way out.
//!
//! A value of a kind its column does not hold (a document outside the
//! sample) is a bad value: rescued or refused, see [`crate::decode`].

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use bson::RawBsonRef;
use bson::spec::{BinarySubtype, ElementType};
use dexaflow_source_contract::PlanColumn;
use serde::{Deserialize, Serialize};

/// The Arrow field metadata key that names the source type.
pub const SOURCE_TYPE_KEY: &str = "dexaflow.source_type";

/// The rescue column of ADR 0128 item 6 (rule 4).
pub const RESCUED_COLUMN: &str = "_rescued_data";

/// The kind of one column.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub enum Kind {
    /// `ObjectId` as hex text.
    #[serde(rename = "objectId")]
    ObjectId,
    /// A string.
    #[serde(rename = "string")]
    String,
    /// A 32 bit integer.
    #[serde(rename = "int")]
    Int32,
    /// A 64 bit integer.
    #[serde(rename = "long")]
    Int64,
    /// A double.
    #[serde(rename = "double")]
    Double,
    /// A boolean.
    #[serde(rename = "bool")]
    Boolean,
    /// A UTC date in milliseconds.
    #[serde(rename = "date")]
    Date,
    /// A decimal128 as its text.
    #[serde(rename = "decimal")]
    Decimal,
    /// Binary data.
    #[serde(rename = "binData")]
    Binary,
    /// A UUID (binary subtype 4) as hyphenated text.
    #[serde(rename = "uuid")]
    Uuid,
    /// Any value as relaxed Extended JSON.
    #[serde(rename = "json")]
    Json,
}

impl Kind {
    /// Every kind, in the order of the type table.
    pub const ALL: [Self; 11] = [
        Self::ObjectId,
        Self::String,
        Self::Int32,
        Self::Int64,
        Self::Double,
        Self::Boolean,
        Self::Date,
        Self::Decimal,
        Self::Binary,
        Self::Uuid,
        Self::Json,
    ];

    /// The name of the kind, as a declared schema writes it.
    #[must_use]
    pub fn name(self) -> &'static str {
        match self {
            Self::ObjectId => "objectId",
            Self::String => "string",
            Self::Int32 => "int",
            Self::Int64 => "long",
            Self::Double => "double",
            Self::Boolean => "bool",
            Self::Date => "date",
            Self::Decimal => "decimal",
            Self::Binary => "binData",
            Self::Uuid => "uuid",
            Self::Json => "json",
        }
    }

    /// The kind a declared schema names.
    ///
    /// # Errors
    ///
    /// The names a declared schema may use, when `name` is none of them.
    pub fn parse(name: &str) -> Result<Self, String> {
        Self::ALL
            .into_iter()
            .find(|k| k.name() == name)
            .ok_or_else(|| {
                format!(
                    "unknown type {name:?}; a declared type is one of {}",
                    Self::ALL.map(Self::name).join(", ")
                )
            })
    }

    /// The Arrow type of the column.
    #[must_use]
    pub fn data_type(self) -> DataType {
        match self {
            Self::ObjectId | Self::String | Self::Decimal | Self::Uuid | Self::Json => {
                DataType::Utf8
            }
            Self::Int32 => DataType::Int32,
            Self::Int64 => DataType::Int64,
            Self::Double => DataType::Float64,
            Self::Boolean => DataType::Boolean,
            Self::Date => DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            Self::Binary => DataType::Binary,
        }
    }

    /// Whether the column takes a value of BSON type `seen` without loss.
    #[must_use]
    pub fn holds(self, seen: Seen) -> bool {
        use Seen as S;
        match self {
            Self::Json => true,
            Self::ObjectId => seen == S::ObjectId,
            Self::String => seen == S::String,
            Self::Int32 => seen == S::Int32,
            Self::Int64 => matches!(seen, S::Int32 | S::Int64),
            Self::Double => matches!(seen, S::Int32 | S::Double),
            Self::Boolean => seen == S::Boolean,
            Self::Date => seen == S::Date,
            Self::Decimal => seen == S::Decimal,
            Self::Binary => seen == S::Binary,
            Self::Uuid => seen == S::Uuid,
        }
    }
}

/// The BSON type of one value, as inference and decoding tell them apart.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Seen {
    /// `null`, or the deprecated `undefined`: the column is left null.
    Null,
    /// objectId.
    ObjectId,
    /// string.
    String,
    /// int.
    Int32,
    /// long.
    Int64,
    /// double.
    Double,
    /// bool.
    Boolean,
    /// date.
    Date,
    /// decimal.
    Decimal,
    /// binData of a subtype other than a 16 byte UUID.
    Binary,
    /// binData subtype 4 of 16 bytes.
    Uuid,
    /// object or array.
    Nested,
    /// A type the table does not list, by the name `$type` gives it.
    Other(&'static str),
}

impl Seen {
    /// The type of a value.
    #[must_use]
    pub fn of(value: &RawBsonRef<'_>) -> Self {
        match value {
            RawBsonRef::Null | RawBsonRef::Undefined => Self::Null,
            RawBsonRef::ObjectId(_) => Self::ObjectId,
            RawBsonRef::String(_) => Self::String,
            RawBsonRef::Int32(_) => Self::Int32,
            RawBsonRef::Int64(_) => Self::Int64,
            RawBsonRef::Double(_) => Self::Double,
            RawBsonRef::Boolean(_) => Self::Boolean,
            RawBsonRef::DateTime(_) => Self::Date,
            RawBsonRef::Decimal128(_) => Self::Decimal,
            RawBsonRef::Binary(b) if b.subtype == BinarySubtype::Uuid && b.bytes.len() == 16 => {
                Self::Uuid
            }
            RawBsonRef::Binary(_) => Self::Binary,
            RawBsonRef::Document(_) | RawBsonRef::Array(_) => Self::Nested,
            other => Self::Other(other_name(other.element_type())),
        }
    }

    /// The name MongoDB's `$type` gives it.
    #[must_use]
    pub fn name(self) -> &'static str {
        match self {
            Self::Null => "null",
            Self::ObjectId => "objectId",
            Self::String => "string",
            Self::Int32 => "int",
            Self::Int64 => "long",
            Self::Double => "double",
            Self::Boolean => "bool",
            Self::Date => "date",
            Self::Decimal => "decimal",
            Self::Binary => "binData",
            Self::Uuid => "uuid",
            Self::Nested => "object or array",
            Self::Other(name) => name,
        }
    }

    /// The kind a value of this type alone takes.
    fn kind(self) -> Option<Kind> {
        Some(match self {
            Self::ObjectId => Kind::ObjectId,
            Self::String => Kind::String,
            Self::Int32 => Kind::Int32,
            Self::Int64 => Kind::Int64,
            Self::Double => Kind::Double,
            Self::Boolean => Kind::Boolean,
            Self::Date => Kind::Date,
            Self::Decimal => Kind::Decimal,
            Self::Binary => Kind::Binary,
            Self::Uuid => Kind::Uuid,
            Self::Null | Self::Nested | Self::Other(_) => return None,
        })
    }
}

fn other_name(t: ElementType) -> &'static str {
    match t {
        ElementType::RegularExpression => "regex",
        ElementType::JavaScriptCode => "javascript",
        ElementType::JavaScriptCodeWithScope => "javascriptWithScope",
        ElementType::Timestamp => "timestamp",
        ElementType::Symbol => "symbol",
        ElementType::DbPointer => "dbPointer",
        ElementType::MinKey => "minKey",
        ElementType::MaxKey => "maxKey",
        _ => "unknown",
    }
}

/// A column a plan fixed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlannedColumn {
    /// The field name.
    pub name: String,
    /// Its kind.
    pub kind: Kind,
    /// What the kind came from: the BSON types seen, or `declared`.
    pub origin: String,
}

impl PlannedColumn {
    /// A column of `kind`.
    #[must_use]
    pub fn new(name: impl Into<String>, kind: Kind, origin: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            kind,
            origin: origin.into(),
        }
    }
}

impl PlanColumn for PlannedColumn {
    fn name(&self) -> &str {
        &self.name
    }

    fn source_type(&self) -> &str {
        self.kind.name()
    }

    fn same_type(&self, other: &Self) -> bool {
        self.kind == other.kind
    }
}

/// The Arrow schema of a plan's columns, with the rescue column last when
/// `rescue` is on. Every column is nullable: a document may lack any field.
#[must_use]
pub fn arrow_schema(columns: &[PlannedColumn], rescue: bool) -> SchemaRef {
    let mut fields: Vec<Field> = columns
        .iter()
        .map(|c| {
            Field::new(&c.name, c.kind.data_type(), true).with_metadata(HashMap::from([(
                SOURCE_TYPE_KEY.to_owned(),
                format!("mongodb {}", c.kind.name()),
            )]))
        })
        .collect();
    if rescue {
        fields.push(Field::new(RESCUED_COLUMN, DataType::Utf8, true));
    }
    Arc::new(Schema::new(fields))
}

/// The BSON types seen per field over a sample, in first seen order.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Observed {
    order: Vec<String>,
    seen: HashMap<String, BTreeSet<Seen>>,
}

impl Observed {
    /// Records every top level field of one document.
    ///
    /// # Errors
    ///
    /// When the document is not valid BSON.
    pub fn add(&mut self, doc: &bson::RawDocument) -> Result<(), bson::error::Error> {
        for element in doc {
            let (name, value) = element?;
            let name = name.as_str();
            let seen = Seen::of(&value);
            if let Some(set) = self.seen.get_mut(name) {
                set.insert(seen);
            } else {
                self.order.push(name.to_owned());
                self.seen.insert(name.to_owned(), BTreeSet::from([seen]));
            }
        }
        Ok(())
    }

    /// The types seen for `field`.
    #[must_use]
    pub fn types(&self, field: &str) -> Option<&BTreeSet<Seen>> {
        self.seen.get(field)
    }

    /// Fields in first seen order.
    pub fn fields(&self) -> impl Iterator<Item = &str> {
        self.order.iter().map(String::as_str)
    }
}

/// Why a field has no kind under `unknown_types: fail`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Unmapped {
    /// The field.
    pub field: String,
    /// The BSON types seen, by name.
    pub seen: Vec<&'static str>,
}

/// The kind of one field from the types seen (see the module docs).
/// `Err` names the types when no kind but `json` holds them.
///
/// # Errors
///
/// The types seen, when only `json` holds them.
pub fn kind_of(seen: &BTreeSet<Seen>) -> Result<Kind, Vec<&'static str>> {
    let values: Vec<Seen> = seen.iter().copied().filter(|s| *s != Seen::Null).collect();
    let names = || seen.iter().map(|s| s.name()).collect::<Vec<_>>();
    let candidates = values.iter().filter_map(|s| s.kind());
    // The narrowest kind that holds every value: a single type's own kind,
    // or the one widening of the table that covers them.
    for kind in candidates.chain([Kind::Int64, Kind::Double]) {
        if !values.is_empty() && values.iter().all(|s| kind.holds(*s)) {
            return Ok(kind);
        }
    }
    Err(names())
}

/// The columns of a sample, `_id` first, then in first seen order.
/// Fields no kind holds become `json`, or fail under `strict`.
///
/// # Errors
///
/// Every field no kind holds, under `strict`.
pub fn infer(observed: &Observed, strict: bool) -> Result<Vec<PlannedColumn>, Vec<Unmapped>> {
    let mut columns = Vec::new();
    let mut unmapped = Vec::new();
    let mut fields: Vec<&str> = observed.fields().collect();
    if let Some(i) = fields.iter().position(|f| *f == "_id") {
        let id = fields.remove(i);
        fields.insert(0, id);
    }
    for field in fields {
        let Some(seen) = observed.types(field) else {
            continue;
        };
        let origin = seen.iter().map(|s| s.name()).collect::<Vec<_>>().join(", ");
        match kind_of(seen) {
            Ok(kind) => columns.push(PlannedColumn::new(field, kind, origin)),
            Err(names) if strict => unmapped.push(Unmapped {
                field: field.to_owned(),
                seen: names,
            }),
            Err(_) => columns.push(PlannedColumn::new(field, Kind::Json, origin)),
        }
    }
    if unmapped.is_empty() {
        Ok(columns)
    } else {
        Err(unmapped)
    }
}

/// The columns of the table a sink already published, in its order, with
/// the rescue column left out (ADR 0128 item 7: after the first publish the
/// kinds come from the table, never from a new sample). A field names its
/// kind in its metadata (`dexaflow.source_type`, as [`arrow_schema()`]
/// writes it). A sink that keeps only the Arrow type gives the kind back
/// from it; a text column without metadata keeps the kind of `sampled` when
/// that kind is text too, and is `json` otherwise.
///
/// # Errors
///
/// A field whose Arrow type no kind has: the stream cannot write that table.
pub fn published(schema: &Schema, sampled: &[PlannedColumn]) -> Result<Vec<PlannedColumn>, String> {
    let mut columns = Vec::new();
    for field in schema.fields() {
        let name = field.name();
        if name == RESCUED_COLUMN {
            continue;
        }
        let ty = field.data_type();
        let named = field
            .metadata()
            .get(SOURCE_TYPE_KEY)
            .and_then(|t| t.strip_prefix("mongodb "))
            .and_then(|t| Kind::parse(t).ok())
            .filter(|k| k.data_type() == *ty);
        let kind = match named {
            Some(kind) => kind,
            None => match ty {
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => sampled
                    .iter()
                    .find(|c| c.name == *name)
                    .map(|c| c.kind)
                    .filter(|k| k.data_type() == DataType::Utf8)
                    .unwrap_or(Kind::Json),
                DataType::Int32 => Kind::Int32,
                DataType::Int64 => Kind::Int64,
                DataType::Float64 => Kind::Double,
                DataType::Boolean => Kind::Boolean,
                DataType::Timestamp(TimeUnit::Microsecond, Some(_)) => Kind::Date,
                DataType::Binary | DataType::LargeBinary | DataType::BinaryView => Kind::Binary,
                other => {
                    return Err(format!(
                        "the published column {name:?} is {other}, which no MongoDB kind writes"
                    ));
                }
            },
        };
        columns.push(PlannedColumn::new(name.as_str(), kind, "published"));
    }
    Ok(columns)
}

/// The columns of a declared schema, in its order, `_id` first: from the
/// declaration when it names `_id`, otherwise of the kind `id` the sample
/// gives it.
///
/// # Errors
///
/// An unknown type name, or a field declared twice.
pub fn declared(
    declared: &BTreeMap<String, String>,
    order: &[String],
    id: Option<Kind>,
) -> Result<Vec<PlannedColumn>, String> {
    let mut columns = Vec::new();
    if !declared.contains_key("_id") {
        columns.push(PlannedColumn::new(
            "_id",
            id.unwrap_or(Kind::Json),
            "sampled",
        ));
    }
    let mut names = BTreeSet::new();
    for name in order {
        if !names.insert(name.as_str()) {
            return Err(format!("field {name:?} is declared twice"));
        }
        let Some(ty) = declared.get(name) else {
            return Err(format!("field {name:?} has no declared type"));
        };
        let kind = Kind::parse(ty).map_err(|e| format!("field {name:?}: {e}"))?;
        let column = PlannedColumn::new(name, kind, "declared");
        if name == "_id" {
            columns.insert(0, column);
        } else {
            columns.push(column);
        }
    }
    Ok(columns)
}

#[cfg(test)]
mod tests {
    use bson::{Binary, doc, oid::ObjectId, rawdoc};

    use super::*;

    fn set(items: &[Seen]) -> BTreeSet<Seen> {
        items.iter().copied().collect()
    }

    #[test]
    fn one_type_takes_its_own_kind() {
        for (seen, kind) in [
            (Seen::ObjectId, Kind::ObjectId),
            (Seen::String, Kind::String),
            (Seen::Int32, Kind::Int32),
            (Seen::Int64, Kind::Int64),
            (Seen::Double, Kind::Double),
            (Seen::Boolean, Kind::Boolean),
            (Seen::Date, Kind::Date),
            (Seen::Decimal, Kind::Decimal),
            (Seen::Binary, Kind::Binary),
            (Seen::Uuid, Kind::Uuid),
        ] {
            assert_eq!(kind_of(&set(&[seen])), Ok(kind), "{seen:?}");
            assert_eq!(kind_of(&set(&[seen, Seen::Null])), Ok(kind), "{seen:?}");
        }
    }

    #[test]
    fn a_published_table_gives_its_kinds_back_with_or_without_metadata() {
        let ours: Vec<PlannedColumn> = Kind::ALL
            .iter()
            .map(|k| PlannedColumn::new(format!("f_{}", k.name()), *k, "seen"))
            .collect();
        let table = arrow_schema(&ours, true);
        let back = published(&table, &[]).unwrap();
        assert_eq!(
            back.iter()
                .map(|c| (c.name.clone(), c.kind))
                .collect::<Vec<_>>(),
            ours.iter()
                .map(|c| (c.name.clone(), c.kind))
                .collect::<Vec<_>>(),
            "the rescue column is left out"
        );
        assert!(back.iter().all(|c| c.origin == "published"));
        // Without metadata: text keeps a sampled text kind, else json.
        let bare = Schema::new(vec![
            Field::new("_id", DataType::Utf8, true),
            Field::new("s", DataType::Utf8, true),
            Field::new("n", DataType::Utf8, true),
            Field::new("i", DataType::Int32, true),
            Field::new("l", DataType::Int64, true),
            Field::new("d", DataType::Float64, true),
            Field::new("b", DataType::Boolean, true),
            Field::new(
                "t",
                DataType::Timestamp(TimeUnit::Microsecond, Some("+00:00".into())),
                true,
            ),
            Field::new("x", DataType::Binary, true),
        ]);
        let sampled = [
            PlannedColumn::new("_id", Kind::ObjectId, "seen"),
            PlannedColumn::new("n", Kind::Int64, "seen"),
        ];
        let kinds: Vec<Kind> = published(&bare, &sampled)
            .unwrap()
            .into_iter()
            .map(|c| c.kind)
            .collect();
        assert_eq!(
            kinds,
            [
                Kind::ObjectId,
                Kind::Json,
                Kind::Json,
                Kind::Int32,
                Kind::Int64,
                Kind::Double,
                Kind::Boolean,
                Kind::Date,
                Kind::Binary
            ]
        );
        // Metadata that does not match the type is not trusted.
        let lying = Schema::new(vec![
            Field::new("a", DataType::Int64, true).with_metadata(std::collections::HashMap::from(
                [(SOURCE_TYPE_KEY.to_owned(), "mongodb int".to_owned())],
            )),
            Field::new("b", DataType::Utf8, true).with_metadata(std::collections::HashMap::from([
                (SOURCE_TYPE_KEY.to_owned(), "postgres text".to_owned()),
            ])),
        ]);
        let kinds: Vec<Kind> = published(&lying, &[])
            .unwrap()
            .into_iter()
            .map(|c| c.kind)
            .collect();
        assert_eq!(kinds, [Kind::Int64, Kind::Json]);
        let ns = Schema::new(vec![
            Field::new(
                "a",
                DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
                true,
            )
            .with_metadata(std::collections::HashMap::from([(
                SOURCE_TYPE_KEY.to_owned(),
                "mongodb date".to_owned(),
            )])),
        ]);
        assert!(published(&ns, &[]).is_err(), "a date is microseconds");
        let odd = Schema::new(vec![Field::new("a", DataType::Int16, true)]);
        let e = published(&odd, &[]).unwrap_err();
        assert!(e.contains(r#""a" is Int16"#), "{e}");
        let ms = Schema::new(vec![Field::new(
            "a",
            DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into())),
            true,
        )]);
        assert!(published(&ms, &[]).is_err());
    }

    #[test]
    fn a_column_names_its_kind_to_the_shared_schema_policy() {
        let a = PlannedColumn::new("a", Kind::Int32, "seen");
        assert_eq!(PlanColumn::name(&a), "a");
        assert_eq!(a.source_type(), "int");
        assert!(a.same_type(&PlannedColumn::new("b", Kind::Int32, "declared")));
        assert!(!a.same_type(&PlannedColumn::new("a", Kind::Int64, "seen")));
    }

    #[test]
    fn types_without_a_kind_are_named_as_mongodb_names_them() {
        for (t, name) in [
            (ElementType::RegularExpression, "regex"),
            (ElementType::JavaScriptCode, "javascript"),
            (ElementType::JavaScriptCodeWithScope, "javascriptWithScope"),
            (ElementType::Timestamp, "timestamp"),
            (ElementType::Symbol, "symbol"),
            (ElementType::DbPointer, "dbPointer"),
            (ElementType::MinKey, "minKey"),
            (ElementType::MaxKey, "maxKey"),
            (ElementType::Undefined, "unknown"),
        ] {
            assert_eq!(other_name(t), name, "{t:?}");
        }
    }

    #[test]
    fn only_lossless_widenings_merge_types() {
        assert_eq!(kind_of(&set(&[Seen::Int32, Seen::Int64])), Ok(Kind::Int64));
        assert_eq!(
            kind_of(&set(&[Seen::Int32, Seen::Double])),
            Ok(Kind::Double)
        );
        assert_eq!(
            kind_of(&set(&[Seen::Int64, Seen::Double])),
            Err(vec!["long", "double"])
        );
        assert_eq!(
            kind_of(&set(&[Seen::Int32, Seen::Int64, Seen::Double])),
            Err(vec!["int", "long", "double"])
        );
        assert_eq!(
            kind_of(&set(&[Seen::String, Seen::Int32])),
            Err(vec!["string", "int"])
        );
    }

    #[test]
    fn nested_unknown_and_null_only_fields_have_no_kind() {
        assert_eq!(kind_of(&set(&[Seen::Nested])), Err(vec!["object or array"]));
        assert_eq!(
            kind_of(&set(&[Seen::Other("timestamp")])),
            Err(vec!["timestamp"])
        );
        assert_eq!(kind_of(&set(&[Seen::Null])), Err(vec!["null"]));
        assert_eq!(kind_of(&BTreeSet::new()), Err(vec![]));
    }

    #[test]
    fn values_are_told_apart_by_type_and_uuid_by_subtype_and_length() {
        let doc = rawdoc! {
            "n": bson::RawBson::Null,
            "o": ObjectId::new(),
            "u": Binary { subtype: BinarySubtype::Uuid, bytes: vec![0; 16] },
            "short": Binary { subtype: BinarySubtype::Uuid, bytes: vec![0; 3] },
            "b": Binary { subtype: BinarySubtype::Generic, bytes: vec![1] },
            "d": { "x": 1 },
            "a": [1, 2],
            "t": bson::Timestamp { time: 1, increment: 1 },
            "r": bson::Regex { pattern: "a".try_into().unwrap(), options: "".try_into().unwrap() },
        };
        let seen: Vec<_> = doc.iter().map(|e| Seen::of(&e.unwrap().1).name()).collect();
        assert_eq!(
            seen,
            [
                "null",
                "objectId",
                "uuid",
                "binData",
                "binData",
                "object or array",
                "object or array",
                "timestamp",
                "regex"
            ]
        );
    }

    #[test]
    fn inference_puts_id_first_and_texts_what_no_kind_holds() {
        let mut o = Observed::default();
        o.add(&rawdoc! { "a": 1, "_id": 1, "m": "x" }).unwrap();
        o.add(&rawdoc! { "_id": 2, "a": 2_i64, "m": 3, "z": { "k": 1 } })
            .unwrap();
        let cols = infer(&o, false).unwrap();
        assert_eq!(
            cols,
            vec![
                PlannedColumn::new("_id", Kind::Int32, "int"),
                PlannedColumn::new("a", Kind::Int64, "int, long"),
                PlannedColumn::new("m", Kind::Json, "string, int"),
                PlannedColumn::new("z", Kind::Json, "object or array"),
            ]
        );
        let err = infer(&o, true).unwrap_err();
        assert_eq!(
            err,
            vec![
                Unmapped {
                    field: "m".into(),
                    seen: vec!["string", "int"]
                },
                Unmapped {
                    field: "z".into(),
                    seen: vec!["object or array"]
                }
            ]
        );
        assert_eq!(o.types("nope"), None);
    }

    #[test]
    fn a_declared_schema_keeps_its_order_and_gets_an_id() {
        let types = BTreeMap::from([
            ("b".to_owned(), "long".to_owned()),
            ("a".to_owned(), "json".to_owned()),
        ]);
        let order = vec!["b".to_owned(), "a".to_owned()];
        let cols = declared(&types, &order, Some(Kind::ObjectId)).unwrap();
        assert_eq!(
            cols,
            vec![
                PlannedColumn::new("_id", Kind::ObjectId, "sampled"),
                PlannedColumn::new("b", Kind::Int64, "declared"),
                PlannedColumn::new("a", Kind::Json, "declared"),
            ]
        );
        let mut with_id = types.clone();
        with_id.insert("_id".into(), "string".into());
        let order2 = vec!["b".to_owned(), "_id".to_owned()];
        let cols = declared(&with_id, &order2, None).unwrap();
        assert_eq!(cols[0], PlannedColumn::new("_id", Kind::String, "declared"));
        assert_eq!(declared(&types, &[], None).unwrap()[0].kind, Kind::Json);
        let bad = BTreeMap::from([("a".to_owned(), "integer".to_owned())]);
        let e = declared(&bad, &["a".to_owned()], None).unwrap_err();
        assert!(
            e.contains("unknown type \"integer\"") && e.contains("objectId"),
            "{e}"
        );
        let e = declared(&types, &["a".to_owned(), "a".to_owned()], None).unwrap_err();
        assert!(e.contains("declared twice"), "{e}");
        let e = declared(&types, &["c".to_owned()], None).unwrap_err();
        assert!(e.contains("no declared type"), "{e}");
    }

    #[test]
    fn kinds_round_trip_by_name_and_through_json() {
        for k in Kind::ALL {
            assert_eq!(Kind::parse(k.name()), Ok(k));
            let json = serde_json::to_string(&k).unwrap();
            assert_eq!(json, format!("\"{}\"", k.name()));
            assert_eq!(serde_json::from_str::<Kind>(&json).unwrap(), k);
        }
    }

    #[test]
    fn the_schema_names_the_source_type_and_ends_with_the_rescue_column() {
        let cols = vec![
            PlannedColumn::new("_id", Kind::ObjectId, "objectId"),
            PlannedColumn::new("at", Kind::Date, "date"),
        ];
        let s = arrow_schema(&cols, true);
        assert_eq!(s.fields().len(), 3);
        assert!(s.fields().iter().all(|f| f.is_nullable()));
        assert_eq!(
            s.field(0)
                .metadata()
                .get(SOURCE_TYPE_KEY)
                .map(String::as_str),
            Some("mongodb objectId")
        );
        assert_eq!(
            s.field(1).data_type(),
            &DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
        );
        assert_eq!(s.field(2).name(), RESCUED_COLUMN);
        assert_eq!(arrow_schema(&cols, false).fields().len(), 2);
    }

    #[test]
    fn holds_is_the_widening_table() {
        assert!(Kind::Int64.holds(Seen::Int32));
        assert!(!Kind::Int32.holds(Seen::Int64));
        assert!(Kind::Double.holds(Seen::Int32));
        assert!(!Kind::Double.holds(Seen::Int64));
        assert!(Kind::Json.holds(Seen::Nested));
        assert!(!Kind::Uuid.holds(Seen::Binary));
        let _ = doc! {};
    }
}
