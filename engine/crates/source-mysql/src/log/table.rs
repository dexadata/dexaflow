//! A captured table as the binlog describes it, and its row images turned
//! into Arrow through the same decoder as the scheduled read.
//!
//! The shape comes from the `TABLE_MAP_EVENT` alone, with
//! `binlog_row_metadata=FULL` (column names, signedness, character sets,
//! ENUM and SET values, primary key): no DDL is parsed and no catalog is
//! read at the change point (hazard catalogue, rule R3).
//!
//! Each row image is written as a binary protocol row, the bytes the
//! scheduled read gets from `COM_STMT_EXECUTE`, and handed to the same
//! [`RowDecoder`]. The two paths then share one type map and one set of
//! value rules (a zero date fails both, a `decimal` keeps its scale, a
//! `json` value is the server's text). The binlog differs from what a
//! `SELECT` returns in a few places, each undone here:
//!
//! - strings are in the column's character set: converted to UTF-8 as
//!   the server converts them for a `utf8mb4` session;
//! - `binary(n)` drops its trailing zero bytes: they are put back, as a
//!   `SELECT` returns them (`char(n)` drops its trailing spaces there as a
//!   `SELECT` does);
//! - `enum` and `set` are numbers: mapped to their names;
//! - `timestamp` is seconds since the epoch: turned into the UTC time a
//!   UTC session reads, and `0` into the zero date it stands for;
//! - `year` is an offset from 1900.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, StringArray, new_null_array};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use dexaflow_engine_core::{LogTable, OP, Op, UNCHANGED};
use mysql_common::binlog::events::{OptionalMetadataField, TableMapEvent};
use mysql_common::binlog::row::BinlogRow;
use mysql_common::binlog::value::BinlogValue;
use mysql_common::constants::ColumnType;
use mysql_common::value::Value;

use crate::BatchLimits;
use crate::decode::{RowDecoder, civil_from_days};
use crate::error::{Error, Result};
use crate::log::json;
use crate::types::{Decoder, PlannedColumn, SourceColumn, map_column};

/// The collation id of the `binary` character set.
const BINARY: u16 = 63;

/// The character set of each collation id, as the server lists them.
pub type Collations = HashMap<u16, String>;

/// How the text of a column is turned into UTF-8.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Charset {
    /// Already UTF-8: `utf8mb4`, `utf8mb3`, `ascii`; checked, not changed.
    Utf8,
    /// `latin1`, which MySQL defines as Windows code page 1252.
    Latin1,
    /// Not text.
    Binary,
}

/// One column of the binlog's image of a table.
#[derive(Debug, Clone, PartialEq)]
struct Column {
    name: String,
    /// The real type (ENUM and SET resolved).
    kind: ColumnType,
    decoder: Decoder,
    charset: Charset,
    /// `binary(n)`: the width, to put back the zero bytes the binlog drops.
    pad_to: Option<usize>,
    /// ENUM names, or SET member names, by number.
    names: Vec<String>,
    nullable: bool,
}

/// A captured table as the last `TABLE_MAP_EVENT` described it.
#[derive(Debug, Clone)]
pub struct TableShape {
    /// `database.table`.
    pub name: String,
    columns: Vec<Column>,
    /// Indexes of the key columns, in key order.
    key: Vec<usize>,
    planned: Vec<PlannedColumn>,
    /// The table as the driver sees it.
    pub table: LogTable,
}

impl PartialEq for TableShape {
    fn eq(&self, other: &Self) -> bool {
        self.name == other.name && self.columns == other.columns && self.key == other.key
    }
}

fn refused(table: &str, column: &str, source_type: &str, reason: impl Into<String>) -> Error {
    Error::Refused {
        column: format!("{table}.{column}"),
        source_type: source_type.to_owned(),
        reason: reason.into(),
    }
}

fn charset_of(
    table: &str,
    column: &str,
    collation: u16,
    collations: &Collations,
) -> Result<Charset> {
    if collation == BINARY {
        return Ok(Charset::Binary);
    }
    match collations.get(&collation).map(String::as_str) {
        Some("utf8mb4" | "utf8mb3" | "utf8" | "ascii") => Ok(Charset::Utf8),
        Some("latin1") => Ok(Charset::Latin1),
        Some(other) => Err(refused(
            table,
            column,
            other,
            format!(
                "character set {other} is not read from the binlog yet (utf8mb4, utf8mb3, ascii, \
                 latin1 and binary are); convert the column to utf8mb4"
            ),
        )),
        None => Err(refused(
            table,
            column,
            &format!("collation {collation}"),
            "the server does not list this collation",
        )),
    }
}

/// The `information_schema.COLUMNS` words for a binlog column type, so
/// the scheduled read's type table maps it.
fn data_type_name(kind: ColumnType, charset: Charset) -> Option<&'static str> {
    use ColumnType as T;
    let text = charset != Charset::Binary;
    Some(match kind {
        T::MYSQL_TYPE_TINY => "tinyint",
        T::MYSQL_TYPE_SHORT => "smallint",
        T::MYSQL_TYPE_INT24 => "mediumint",
        T::MYSQL_TYPE_LONG => "int",
        T::MYSQL_TYPE_LONGLONG => "bigint",
        T::MYSQL_TYPE_FLOAT => "float",
        T::MYSQL_TYPE_DOUBLE => "double",
        T::MYSQL_TYPE_NEWDECIMAL => "decimal",
        T::MYSQL_TYPE_BIT => "bit",
        T::MYSQL_TYPE_YEAR => "year",
        T::MYSQL_TYPE_DATE | T::MYSQL_TYPE_NEWDATE => "date",
        T::MYSQL_TYPE_DATETIME | T::MYSQL_TYPE_DATETIME2 => "datetime",
        T::MYSQL_TYPE_TIMESTAMP | T::MYSQL_TYPE_TIMESTAMP2 => "timestamp",
        T::MYSQL_TYPE_TIME | T::MYSQL_TYPE_TIME2 => "time",
        T::MYSQL_TYPE_JSON => "json",
        T::MYSQL_TYPE_ENUM => "enum",
        T::MYSQL_TYPE_SET => "set",
        T::MYSQL_TYPE_VARCHAR | T::MYSQL_TYPE_VAR_STRING => {
            if text {
                "varchar"
            } else {
                "varbinary"
            }
        }
        T::MYSQL_TYPE_STRING => {
            if text {
                "char"
            } else {
                "binary"
            }
        }
        T::MYSQL_TYPE_BLOB
        | T::MYSQL_TYPE_TINY_BLOB
        | T::MYSQL_TYPE_MEDIUM_BLOB
        | T::MYSQL_TYPE_LONG_BLOB => {
            if text {
                "text"
            } else {
                "blob"
            }
        }
        T::MYSQL_TYPE_GEOMETRY => "geometry",
        T::MYSQL_TYPE_VECTOR => "vector",
        _ => return None,
    })
}

/// The width in bytes of a `char`/`binary` column from its metadata.
fn string_width(meta: &[u8]) -> usize {
    match meta {
        // Up to 255 bytes the type byte is the real type, 0xfe, and adds
        // nothing.
        [b0, b1, ..] => usize::from(*b1) + ((usize::from(b0 & 0x30) ^ 0x30) << 4),
        _ => 0,
    }
}

/// The optional metadata of a table map, by kind.
#[derive(Default)]
struct Meta {
    names: Vec<String>,
    unsigned: Vec<bool>,
    text_charsets: Vec<u16>,
    enum_set_charsets: Vec<u16>,
    /// ENUM and SET names in the column's character set, as the table map
    /// carries them.
    enum_names: Vec<Vec<Vec<u8>>>,
    set_names: Vec<Vec<Vec<u8>>>,
    key: Vec<usize>,
    default_text: Option<u16>,
    default_enum: Option<u16>,
    text_overrides: HashMap<u64, u16>,
    enum_overrides: HashMap<u64, u16>,
    /// How many columns of each kind were taken so far.
    taken: [usize; 5],
}

/// Indexes into [`Meta::taken`].
const NUMERIC: usize = 0;
const TEXT: usize = 1;
const ENUM_SET: usize = 2;
const ENUM: usize = 3;
const SET: usize = 4;

impl Meta {
    fn take(&mut self, kind: usize) -> usize {
        let i = self.taken[kind];
        self.taken[kind] += 1;
        i
    }

    /// The collation of the next text column or ENUM/SET column.
    fn collation(&mut self, kind: ColumnType) -> u16 {
        if kind.is_character_type() {
            let i = self.take(TEXT);
            self.text_charsets
                .get(i)
                .copied()
                .or_else(|| self.text_overrides.get(&(i as u64)).copied())
                .or(self.default_text)
                .unwrap_or(BINARY)
        } else if kind.is_enum_or_set_type() {
            let i = self.take(ENUM_SET);
            self.enum_set_charsets
                .get(i)
                .copied()
                .or_else(|| self.enum_overrides.get(&(i as u64)).copied())
                .or(self.default_enum)
                .unwrap_or(BINARY)
        } else {
            BINARY
        }
    }

    /// One column of the table map.
    fn column(
        &mut self,
        tme: &TableMapEvent<'_>,
        i: usize,
        table: &str,
        collations: &Collations,
    ) -> Result<Column> {
        let column_name = self.names[i].clone();
        let kind = tme
            .get_column_type(i)
            .map_err(|e| Error::Protocol(format!("table map of {table}: {e}")))?
            .ok_or_else(|| {
                Error::Protocol(format!("table map of {table}: no type for column {i}"))
            })?;
        let meta = tme.get_column_metadata(i).unwrap_or(&[]);
        let is_unsigned = kind.is_numeric_type() && {
            let n = self.take(NUMERIC);
            self.unsigned.get(n).copied().unwrap_or(false)
        };
        let is_text = kind.is_character_type() || kind.is_enum_or_set_type();
        let collation = self.collation(kind);
        let charset = if is_text {
            charset_of(table, &column_name, collation, collations)?
        } else {
            Charset::Binary
        };
        let data_type = data_type_name(kind, charset).ok_or_else(|| {
            refused(
                table,
                &column_name,
                &format!("{kind:?}"),
                "a binlog column type the reader does not know",
            )
        })?;
        let (precision, scale) = if kind == ColumnType::MYSQL_TYPE_NEWDECIMAL {
            (
                meta.first().map(|p| u32::from(*p)),
                meta.get(1).map(|s| u32::from(*s)),
            )
        } else {
            (None, None)
        };
        let source = SourceColumn {
            name: column_name.clone(),
            data_type: data_type.to_owned(),
            column_type: if is_unsigned {
                format!("{data_type} unsigned")
            } else {
                data_type.to_owned()
            },
            precision,
            scale,
            charset: (charset == Charset::Binary && is_text).then(|| "binary".to_owned()),
            nullable: tme.null_bitmask().get(i).is_some_and(|b| *b),
        };
        let decoder = map_column(&source)
            .map_err(|reason| refused(table, &column_name, data_type, reason))?;
        let raw_names = match kind {
            ColumnType::MYSQL_TYPE_ENUM => {
                let n = self.take(ENUM);
                self.enum_names.get(n).cloned().unwrap_or_default()
            }
            ColumnType::MYSQL_TYPE_SET => {
                let n = self.take(SET);
                self.set_names.get(n).cloned().unwrap_or_default()
            }
            _ => Vec::new(),
        };
        let names = raw_names
            .iter()
            .map(|b| decode(charset, b))
            .collect::<Result<Vec<String>, String>>()
            .map_err(|e| {
                Error::Protocol(format!("table map of {table}, column {column_name}: {e}"))
            })?;
        Ok(Column {
            name: column_name,
            kind,
            decoder,
            charset,
            pad_to: (kind == ColumnType::MYSQL_TYPE_STRING && charset == Charset::Binary)
                .then(|| string_width(meta)),
            names,
            nullable: source.nullable,
        })
    }

    fn read(tme: &TableMapEvent<'_>, name: &str) -> Result<Self> {
        let bad = |e: std::io::Error| Error::Protocol(format!("table map of {name}: {e}"));
        let mut m = Self::default();
        for field in tme.iter_optional_meta() {
            match field.map_err(bad)? {
                OptionalMetadataField::ColumnName(n) => {
                    for c in n.iter_names() {
                        m.names.push(c.map_err(bad)?.name().into_owned());
                    }
                }
                OptionalMetadataField::Signedness(bits) => {
                    m.unsigned = bits.iter().map(|b| *b).collect();
                }
                OptionalMetadataField::DefaultCharset(d) => {
                    m.default_text = Some(d.default_charset());
                    for nd in d.iter_non_default() {
                        let nd = nd.map_err(bad)?;
                        m.text_overrides.insert(nd.column_index(), nd.charset());
                    }
                }
                OptionalMetadataField::ColumnCharset(c) => {
                    for cs in c.iter_charsets() {
                        m.text_charsets.push(cs.map_err(bad)?);
                    }
                }
                OptionalMetadataField::EnumAndSetDefaultCharset(d) => {
                    m.default_enum = Some(d.default_charset());
                    for nd in d.iter_non_default() {
                        let nd = nd.map_err(bad)?;
                        m.enum_overrides.insert(nd.column_index(), nd.charset());
                    }
                }
                OptionalMetadataField::EnumAndSetColumnCharset(c) => {
                    for cs in c.iter_charsets() {
                        m.enum_set_charsets.push(cs.map_err(bad)?);
                    }
                }
                OptionalMetadataField::EnumStrValue(v) => {
                    for e in v.iter_values() {
                        let e = e.map_err(bad)?;
                        m.enum_names
                            .push(e.values().iter().map(|x| x.value_raw().to_vec()).collect());
                    }
                }
                OptionalMetadataField::SetStrValue(v) => {
                    for e in v.iter_values() {
                        let e = e.map_err(bad)?;
                        m.set_names
                            .push(e.values().iter().map(|x| x.value_raw().to_vec()).collect());
                    }
                }
                OptionalMetadataField::SimplePrimaryKey(pk) => {
                    for i in pk.iter_indexes() {
                        m.key
                            .push(usize::try_from(i.map_err(bad)?).unwrap_or(usize::MAX));
                    }
                }
                OptionalMetadataField::PrimaryKeyWithPrefix(pk) => {
                    for k in pk.iter_keys() {
                        let k = k.map_err(bad)?;
                        m.key
                            .push(usize::try_from(k.column_index()).unwrap_or(usize::MAX));
                    }
                }
                _ => {}
            }
        }
        Ok(m)
    }
}

impl TableShape {
    /// Reads the shape of a table from its table map event.
    ///
    /// # Errors
    ///
    /// [`Error::Refused`] when the binlog lacks the column names (the
    /// server does not run with `binlog_row_metadata=FULL`) or a column
    /// has no type the scheduled read would map, with the same reason.
    pub fn from_table_map(tme: &TableMapEvent<'_>, collations: &Collations) -> Result<Self> {
        let name = format!("{}.{}", tme.database_name(), tme.table_name());
        let count = usize::try_from(tme.columns_count())
            .map_err(|_| Error::Protocol("a table map with too many columns".into()))?;
        let mut meta = Meta::read(tme, &name)?;
        if meta.names.len() != count {
            return Err(refused(
                &name,
                "*",
                "binlog row metadata",
                "the binlog carries no column names: set binlog_row_metadata=FULL on the server",
            ));
        }
        let columns = (0..count)
            .map(|i| meta.column(tme, i, &name, collations))
            .collect::<Result<Vec<_>>>()?;
        let key = meta.key;
        if key.iter().any(|k| *k >= count) {
            return Err(Error::Protocol(format!(
                "table map of {name}: a key column out of range"
            )));
        }
        let planned: Vec<PlannedColumn> = columns
            .iter()
            .map(|c| PlannedColumn {
                name: c.name.clone(),
                source_type: data_type_name(c.kind, c.charset).unwrap_or("").to_owned(),
                cast: None,
                decoder: c.decoder,
            })
            .collect();
        let fields: Vec<Field> = columns
            .iter()
            .map(|c| c.decoder.field(&c.name).with_nullable(c.nullable))
            .collect();
        let table = LogTable {
            table: name.clone(),
            schema: Arc::new(Schema::new(fields)),
            key: key.iter().map(|k| columns[*k].name.clone()).collect(),
        };
        Ok(Self {
            name,
            columns,
            key,
            planned,
            table,
        })
    }

    /// The schema of the change rows: the columns, every non key column
    /// nullable, then `_op` and `_unchanged`.
    #[must_use]
    pub fn change_schema(&self) -> SchemaRef {
        let mut fields: Vec<Field> = self
            .table
            .schema
            .fields()
            .iter()
            .enumerate()
            .map(|(i, f)| {
                let nullable = f.is_nullable() || !self.key.contains(&i);
                f.as_ref().clone().with_nullable(nullable)
            })
            .collect();
        fields.push(Field::new(OP, DataType::Utf8, false));
        fields.push(Field::new(UNCHANGED, DataType::Utf8, true));
        Arc::new(Schema::new(fields))
    }

    /// Whether two images of a row have the same key. A table with no key
    /// never changes key: every update stays an update.
    #[must_use]
    pub fn same_key(&self, before: &BinlogRow, after: &BinlogRow) -> bool {
        self.key
            .iter()
            .all(|&k| before.as_ref(k) == after.as_ref(k))
    }

    /// A builder of change rows for this shape.
    #[must_use]
    pub fn changes(&self, limits: BatchLimits) -> Changes {
        Changes {
            decoder: RowDecoder::new(&self.planned, limits),
            ops: Vec::new(),
            row: Vec::new(),
            schema: self.change_schema(),
        }
    }
}

/// The change rows of one table in one transaction, being built.
pub struct Changes {
    decoder: RowDecoder,
    ops: Vec<&'static str>,
    row: Vec<u8>,
    schema: SchemaRef,
}

impl Changes {
    /// Adds one image as a change row. Returns whether the batch is full.
    ///
    /// # Errors
    ///
    /// [`Error::Value`] for a value the scheduled read would refuse too;
    /// [`Error::Protocol`] when the image does not fit the shape.
    pub fn push(&mut self, shape: &TableShape, op: Op, image: &BinlogRow) -> Result<bool> {
        if image.len() != shape.columns.len() {
            return Err(Error::Protocol(format!(
                "a row image of {} has {} columns, its table map {}",
                shape.name,
                image.len(),
                shape.columns.len()
            )));
        }
        let n = shape.columns.len();
        let bitmap_len = (n + 9) / 8;
        self.row.clear();
        self.row.push(0x00);
        self.row.resize(1 + bitmap_len, 0);
        for (i, column) in shape.columns.iter().enumerate() {
            let value = image.as_ref(i);
            let is_null = matches!(value, None | Some(BinlogValue::Value(Value::NULL)));
            if is_null {
                let bit = i + 2;
                self.row[1 + bit / 8] |= 1 << (bit % 8);
                continue;
            }
            if let Some(v) = value {
                encode(&mut self.row, column, v).map_err(|reason| Error::Value {
                    column: column.name.clone(),
                    row: self.decoder.rows(),
                    reason,
                })?;
            }
        }
        self.ops.push(op.as_str());
        self.decoder.push(&self.row)
    }

    /// The rows added since the last batch, or `None`.
    ///
    /// # Errors
    ///
    /// [`Error::Protocol`] when Arrow refuses the arrays.
    pub fn finish(&mut self) -> Result<Option<RecordBatch>> {
        let Some(batch) = self.decoder.finish()? else {
            return Ok(None);
        };
        let rows = batch.num_rows();
        let mut arrays: Vec<ArrayRef> = batch.columns().to_vec();
        arrays.push(Arc::new(StringArray::from(std::mem::take(&mut self.ops))));
        arrays.push(new_null_array(&DataType::Utf8, rows));
        RecordBatch::try_new(Arc::clone(&self.schema), arrays)
            .map(Some)
            .map_err(|e| Error::Protocol(format!("change rows: {e}")))
    }
}

fn lenenc(out: &mut Vec<u8>, bytes: &[u8]) {
    let n = bytes.len();
    let le = u64::try_from(n).unwrap_or(u64::MAX).to_le_bytes();
    if n < 251 {
        out.push(le[0]);
    } else if n < 1 << 16 {
        out.push(0xFC);
        out.extend_from_slice(&le[..2]);
    } else if n < 1 << 24 {
        out.push(0xFD);
        out.extend_from_slice(&le[..3]);
    } else {
        out.push(0xFE);
        out.extend_from_slice(&le);
    }
    out.extend_from_slice(bytes);
}

fn integer(v: &Value) -> Result<i128, String> {
    match v {
        Value::Int(i) => Ok(i128::from(*i)),
        Value::UInt(u) => Ok(i128::from(*u)),
        other => Err(format!("an integer column holds {other:?}")),
    }
}

fn fit<T: TryFrom<i128>>(v: i128) -> Result<T, String> {
    T::try_from(v).map_err(|_| format!("{v} is out of range for the column"))
}

/// `latin1` is Windows code page 1252 in MySQL; the five bytes the code
/// page leaves undefined map to the C1 control characters, as MySQL maps
/// them.
fn latin1_to_utf8(bytes: &[u8]) -> String {
    const HIGH: [char; 32] = [
        '\u{20ac}', '\u{81}', '\u{201a}', '\u{192}', '\u{201e}', '\u{2026}', '\u{2020}',
        '\u{2021}', '\u{2c6}', '\u{2030}', '\u{160}', '\u{2039}', '\u{152}', '\u{8d}', '\u{17d}',
        '\u{8f}', '\u{90}', '\u{2018}', '\u{2019}', '\u{201c}', '\u{201d}', '\u{2022}', '\u{2013}',
        '\u{2014}', '\u{2dc}', '\u{2122}', '\u{161}', '\u{203a}', '\u{153}', '\u{9d}', '\u{17e}',
        '\u{178}',
    ];
    bytes
        .iter()
        .map(|&b| match b {
            0x80..=0x9F => HIGH[usize::from(b - 0x80)],
            _ => char::from(b),
        })
        .collect()
}

/// Text in a character set as UTF-8; bytes of no character set as they
/// are, where they are UTF-8, and with replacement characters where not.
fn decode(charset: Charset, bytes: &[u8]) -> Result<String, String> {
    Ok(match charset {
        Charset::Utf8 => std::str::from_utf8(bytes)
            .map_err(|e| format!("invalid UTF-8 at byte {}", e.valid_up_to()))?
            .to_owned(),
        Charset::Latin1 => latin1_to_utf8(bytes),
        Charset::Binary => String::from_utf8_lossy(bytes).into_owned(),
    })
}

fn text(column: &Column, bytes: &[u8]) -> Result<Vec<u8>, String> {
    if column.charset == Charset::Binary {
        return Ok(bytes.to_vec());
    }
    decode(column.charset, bytes).map(String::into_bytes)
}

/// A civil date and time, as the binary protocol sends one.
#[derive(Debug, Clone, Copy, Default)]
struct Civil {
    year: u16,
    month: u8,
    day: u8,
    hour: u8,
    minute: u8,
    second: u8,
    micros: u32,
}

impl Civil {
    fn write(self, out: &mut Vec<u8>, with_time: bool) {
        out.push(if with_time { 11 } else { 4 });
        out.extend_from_slice(&self.year.to_le_bytes());
        out.extend_from_slice(&[self.month, self.day]);
        if with_time {
            out.extend_from_slice(&[self.hour, self.minute, self.second]);
            out.extend_from_slice(&self.micros.to_le_bytes());
        }
    }

    /// The UTC time of `seconds.micros` since the epoch.
    fn from_epoch(seconds: i64, micros: u32) -> Result<Self, String> {
        let (year, month, day) = civil_from_days(seconds.div_euclid(86_400));
        let rem = seconds.rem_euclid(86_400);
        let small = |v: i64| u8::try_from(v).map_err(|_| format!("timestamp {seconds}"));
        Ok(Self {
            year: u16::try_from(year).map_err(|_| format!("timestamp {seconds}"))?,
            month: small(month)?,
            day: small(day)?,
            hour: small(rem / 3600)?,
            minute: small(rem % 3600 / 60)?,
            second: small(rem % 60)?,
            micros,
        })
    }
}

/// Writes one binlog value in the binary protocol form the column's
/// decoder reads.
fn encode(out: &mut Vec<u8>, column: &Column, value: &BinlogValue<'_>) -> Result<(), String> {
    let v = match value {
        BinlogValue::Jsonb(j) => {
            lenenc(out, json::to_text(j)?.as_bytes());
            return Ok(());
        }
        BinlogValue::JsonDiff(_) => {
            return Err(
                "a partial JSON update; the server must run with binlog_row_value_options empty"
                    .into(),
            );
        }
        BinlogValue::Value(v) => v,
    };
    match column.decoder {
        Decoder::Int8
        | Decoder::UInt8
        | Decoder::Int16
        | Decoder::UInt16
        | Decoder::Int32
        | Decoder::UInt32
        | Decoder::Int64
        | Decoder::UInt64 => encode_integer(out, column, v),
        Decoder::Float32 => match v {
            Value::Float(f) => {
                out.extend_from_slice(&f.to_le_bytes());
                Ok(())
            }
            other => Err(format!("a float column holds {other:?}")),
        },
        Decoder::Float64 => match v {
            Value::Double(f) => {
                out.extend_from_slice(&f.to_le_bytes());
                Ok(())
            }
            other => Err(format!("a double column holds {other:?}")),
        },
        Decoder::Decimal128 { .. } | Decoder::Decimal256 { .. } | Decoder::Bit => match v {
            Value::Bytes(b) => {
                lenenc(out, b);
                Ok(())
            }
            other => Err(format!("a decimal or bit column holds {other:?}")),
        },
        Decoder::Year | Decoder::Date | Decoder::DateTime | Decoder::Timestamp | Decoder::Time => {
            encode_temporal(out, column.decoder, v)
        }
        Decoder::Text | Decoder::Binary | Decoder::Json => {
            lenenc(out, &string(column, v)?);
            Ok(())
        }
    }
}

fn encode_integer(out: &mut Vec<u8>, column: &Column, v: &Value) -> Result<(), String> {
    let mut i = integer(v)?;
    // `mysql_common` 0.38 reads a signed `mediumint` without extending its
    // sign: 0x800000 comes as 8388608, not -8388608.
    if column.decoder == Decoder::Int32
        && column.kind == ColumnType::MYSQL_TYPE_INT24
        && i >= 1 << 23
    {
        i -= 1 << 24;
    }
    match column.decoder {
        Decoder::Int8 => out.extend_from_slice(&fit::<i8>(i)?.to_le_bytes()),
        Decoder::UInt8 => out.push(fit::<u8>(i)?),
        Decoder::Int16 => out.extend_from_slice(&fit::<i16>(i)?.to_le_bytes()),
        Decoder::UInt16 => out.extend_from_slice(&fit::<u16>(i)?.to_le_bytes()),
        Decoder::Int32 => out.extend_from_slice(&fit::<i32>(i)?.to_le_bytes()),
        Decoder::UInt32 => out.extend_from_slice(&fit::<u32>(i)?.to_le_bytes()),
        Decoder::Int64 => out.extend_from_slice(&fit::<i64>(i)?.to_le_bytes()),
        _ => out.extend_from_slice(&fit::<u64>(i)?.to_le_bytes()),
    }
    Ok(())
}

fn encode_temporal(out: &mut Vec<u8>, decoder: Decoder, value: &Value) -> Result<(), String> {
    match (decoder, value) {
        (Decoder::Year, Value::Bytes(digits)) => {
            let year: u16 = std::str::from_utf8(digits)
                .ok()
                .and_then(|text| text.parse().ok())
                .ok_or_else(|| format!("a year column holds {digits:?}"))?;
            // The binlog stores the year as an offset from 1900, and 0 for
            // the year 0000.
            let year = if year == 1900 { 0 } else { year };
            out.extend_from_slice(&year.to_le_bytes());
        }
        (Decoder::Date | Decoder::DateTime, Value::Date(0, 0, 0, 0, 0, 0, 0)) => out.push(0),
        (
            Decoder::Date | Decoder::DateTime,
            Value::Date(year, month, day, hour, minute, second, micros),
        ) => {
            Civil {
                year: *year,
                month: *month,
                day: *day,
                hour: *hour,
                minute: *minute,
                second: *second,
                micros: *micros,
            }
            .write(out, decoder == Decoder::DateTime);
        }
        (Decoder::Timestamp, Value::Bytes(raw)) => {
            let text = std::str::from_utf8(raw)
                .map_err(|_| format!("a timestamp column holds {raw:?}"))?;
            let (seconds, micros) = match text.split_once('.') {
                Some((whole, fraction)) => (
                    whole,
                    fraction
                        .parse::<u32>()
                        .map_err(|_| format!("timestamp {text}"))?,
                ),
                None => (text, 0),
            };
            let seconds: i64 = seconds.parse().map_err(|_| format!("timestamp {text}"))?;
            // The range of TIMESTAMP starts at second 1: second 0 is the
            // zero timestamp, 0000-00-00 00:00:00.
            if seconds == 0 {
                out.push(0);
            } else {
                Civil::from_epoch(seconds, micros)?.write(out, true);
            }
        }
        (Decoder::Time, Value::Time(neg, days, hour, minute, second, micros)) => {
            let hours = *days * 24 + u32::from(*hour);
            out.push(12);
            out.push(u8::from(*neg));
            out.extend_from_slice(&(hours / 24).to_le_bytes());
            out.push(u8::try_from(hours % 24).unwrap_or(0));
            out.extend_from_slice(&[*minute, *second]);
            out.extend_from_slice(&micros.to_le_bytes());
        }
        (d, other) => return Err(format!("a {d:?} column holds {other:?}")),
    }
    Ok(())
}

/// The bytes of a text, JSON or binary value as a `SELECT` returns them.
fn string(column: &Column, v: &Value) -> Result<Vec<u8>, String> {
    Ok(match (column.kind, v) {
        (ColumnType::MYSQL_TYPE_ENUM, Value::Int(i)) => {
            // 0 is the empty string an invalid value was stored as.
            let i = usize::try_from(*i).map_err(|_| format!("enum number {i}"))?;
            match i.checked_sub(1) {
                None => Vec::new(),
                Some(n) => column
                    .names
                    .get(n)
                    .ok_or_else(|| format!("enum number {i} has no name"))?
                    .clone()
                    .into_bytes(),
            }
        }
        (ColumnType::MYSQL_TYPE_SET, Value::Bytes(b)) => {
            let mut bits = [0_u8; 8];
            let n = b.len().min(8);
            bits[..n].copy_from_slice(&b[..n]);
            let bits = u64::from_le_bytes(bits);
            let members: Vec<&str> = column
                .names
                .iter()
                .enumerate()
                .filter(|(bit, _)| bits & (1 << bit) != 0)
                .map(|(_, member)| member.as_str())
                .collect();
            members.join(",").into_bytes()
        }
        (_, Value::Bytes(b)) => {
            let mut b = text(column, b)?;
            if let Some(width) = column.pad_to {
                b.resize(b.len().max(width), 0);
            }
            b
        }
        (_, other) => return Err(format!("a string column holds {other:?}")),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn latin1_is_code_page_1252_as_mysql_maps_it() {
        assert_eq!(latin1_to_utf8(b"caf\xe9 \x80 \x81 \x9f"), "café € \u{81} Ÿ");
    }

    #[test]
    fn lengths_are_encoded_as_the_protocol_does() {
        for (n, head) in [
            (0, vec![0]),
            (250, vec![250]),
            (251, vec![0xFC, 251, 0]),
            (65_535, vec![0xFC, 0xFF, 0xFF]),
            (65_536, vec![0xFD, 0, 0, 1]),
            (70_000, vec![0xFD, 0x70, 0x11, 0x01]),
            ((1 << 24) - 1, vec![0xFD, 0xFF, 0xFF, 0xFF]),
            (1 << 24, vec![0xFE, 0, 0, 0, 1, 0, 0, 0, 0]),
        ] {
            let mut out = Vec::new();
            lenenc(&mut out, &vec![b'x'; n]);
            assert_eq!(&out[..head.len()], head.as_slice(), "{n}");
            assert_eq!(out.len(), head.len() + n);
        }
    }

    #[test]
    fn binlog_types_take_the_names_the_type_table_reads() {
        use ColumnType as T;
        let text = Charset::Utf8;
        let bin = Charset::Binary;
        for (kind, charset, want) in [
            (T::MYSQL_TYPE_TINY, bin, "tinyint"),
            (T::MYSQL_TYPE_SHORT, bin, "smallint"),
            (T::MYSQL_TYPE_INT24, bin, "mediumint"),
            (T::MYSQL_TYPE_LONG, bin, "int"),
            (T::MYSQL_TYPE_LONGLONG, bin, "bigint"),
            (T::MYSQL_TYPE_FLOAT, bin, "float"),
            (T::MYSQL_TYPE_DOUBLE, bin, "double"),
            (T::MYSQL_TYPE_NEWDECIMAL, bin, "decimal"),
            (T::MYSQL_TYPE_BIT, bin, "bit"),
            (T::MYSQL_TYPE_YEAR, bin, "year"),
            (T::MYSQL_TYPE_DATE, bin, "date"),
            (T::MYSQL_TYPE_NEWDATE, bin, "date"),
            (T::MYSQL_TYPE_DATETIME, bin, "datetime"),
            (T::MYSQL_TYPE_DATETIME2, bin, "datetime"),
            (T::MYSQL_TYPE_TIMESTAMP, bin, "timestamp"),
            (T::MYSQL_TYPE_TIMESTAMP2, bin, "timestamp"),
            (T::MYSQL_TYPE_TIME, bin, "time"),
            (T::MYSQL_TYPE_TIME2, bin, "time"),
            (T::MYSQL_TYPE_JSON, bin, "json"),
            (T::MYSQL_TYPE_ENUM, text, "enum"),
            (T::MYSQL_TYPE_SET, text, "set"),
            (T::MYSQL_TYPE_VARCHAR, text, "varchar"),
            (T::MYSQL_TYPE_VAR_STRING, text, "varchar"),
            (T::MYSQL_TYPE_VARCHAR, bin, "varbinary"),
            (T::MYSQL_TYPE_STRING, text, "char"),
            (T::MYSQL_TYPE_STRING, bin, "binary"),
            (T::MYSQL_TYPE_BLOB, text, "text"),
            (T::MYSQL_TYPE_TINY_BLOB, text, "text"),
            (T::MYSQL_TYPE_MEDIUM_BLOB, text, "text"),
            (T::MYSQL_TYPE_LONG_BLOB, text, "text"),
            (T::MYSQL_TYPE_BLOB, bin, "blob"),
            (T::MYSQL_TYPE_GEOMETRY, bin, "geometry"),
            (T::MYSQL_TYPE_VECTOR, bin, "vector"),
        ] {
            assert_eq!(data_type_name(kind, charset), Some(want), "{kind:?}");
        }
        assert_eq!(data_type_name(T::MYSQL_TYPE_NULL, bin), None);
    }

    #[test]
    fn char_widths_come_from_the_column_metadata() {
        // binary(16): real type STRING (0xfe), width 16.
        assert_eq!(string_width(&[0xfe, 16]), 16);
        // char(255) in utf8mb4 is 1020 bytes: the high bits of the width
        // live in the type byte.
        assert_eq!(string_width(&[0xce, 0xfc]), 1020);
        assert_eq!(string_width(&[0xee, 0x00]), 256);
        assert_eq!(string_width(&[0xfe]), 0);
    }
}
