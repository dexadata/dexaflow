//! Iceberg manifests and manifest lists (format version 2) as Avro object
//! container files: the subset of fields an unpartitioned table of data
//! files needs, with the field ids readers resolve them by.
//!
//! Files are named after what they hold and written create only: when two
//! processes of one commit race for a name, the second reuses the first's
//! file, which holds the same entries (the header map's order is the
//! library's, so the bytes may differ).

use std::sync::LazyLock;

use apache_avro::types::Value;
use apache_avro::{Codec, DeflateSettings, Reader, Schema, Writer};
use dexaflow_engine_core::{ColumnStats, Error};

const MANIFEST_SCHEMA: &str = r#"{"type":"record","name":"manifest_entry","fields":[
 {"name":"status","type":"int","field-id":0},
 {"name":"snapshot_id","type":["null","long"],"default":null,"field-id":1},
 {"name":"sequence_number","type":["null","long"],"default":null,"field-id":3},
 {"name":"file_sequence_number","type":["null","long"],"default":null,"field-id":4},
 {"name":"data_file","field-id":2,"type":{"type":"record","name":"r2","fields":[
  {"name":"content","type":"int","field-id":134},
  {"name":"file_path","type":"string","field-id":100},
  {"name":"file_format","type":"string","field-id":101},
  {"name":"partition","field-id":102,"type":{"type":"record","name":"r102","fields":[]}},
  {"name":"record_count","type":"long","field-id":103},
  {"name":"file_size_in_bytes","type":"long","field-id":104},
  {"name":"column_sizes","default":null,"field-id":108,"type":["null",{"type":"array","logicalType":"map","items":
   {"type":"record","name":"k117_v118","fields":[{"name":"key","type":"int","field-id":117},{"name":"value","type":"long","field-id":118}]}}]},
  {"name":"value_counts","default":null,"field-id":109,"type":["null",{"type":"array","logicalType":"map","items":
   {"type":"record","name":"k119_v120","fields":[{"name":"key","type":"int","field-id":119},{"name":"value","type":"long","field-id":120}]}}]},
  {"name":"null_value_counts","default":null,"field-id":110,"type":["null",{"type":"array","logicalType":"map","items":
   {"type":"record","name":"k121_v122","fields":[{"name":"key","type":"int","field-id":121},{"name":"value","type":"long","field-id":122}]}}]},
  {"name":"lower_bounds","default":null,"field-id":125,"type":["null",{"type":"array","logicalType":"map","items":
   {"type":"record","name":"k126_v127","fields":[{"name":"key","type":"int","field-id":126},{"name":"value","type":"bytes","field-id":127}]}}]},
  {"name":"upper_bounds","default":null,"field-id":128,"type":["null",{"type":"array","logicalType":"map","items":
   {"type":"record","name":"k129_v130","fields":[{"name":"key","type":"int","field-id":129},{"name":"value","type":"bytes","field-id":130}]}}]}
 ]}}
]}"#;

const LIST_SCHEMA: &str = r#"{"type":"record","name":"manifest_file","fields":[
 {"name":"manifest_path","type":"string","field-id":500},
 {"name":"manifest_length","type":"long","field-id":501},
 {"name":"partition_spec_id","type":"int","field-id":502},
 {"name":"content","type":"int","field-id":517},
 {"name":"sequence_number","type":"long","field-id":515},
 {"name":"min_sequence_number","type":"long","field-id":516},
 {"name":"added_snapshot_id","type":"long","field-id":503},
 {"name":"added_files_count","type":"int","field-id":504},
 {"name":"existing_files_count","type":"int","field-id":505},
 {"name":"deleted_files_count","type":"int","field-id":506},
 {"name":"added_rows_count","type":"long","field-id":512},
 {"name":"existing_rows_count","type":"long","field-id":513},
 {"name":"deleted_rows_count","type":"long","field-id":514}
]}"#;

static MANIFEST: LazyLock<Result<Schema, String>> =
    LazyLock::new(|| Schema::parse_str(MANIFEST_SCHEMA).map_err(|e| e.to_string()));
static LIST: LazyLock<Result<Schema, String>> =
    LazyLock::new(|| Schema::parse_str(LIST_SCHEMA).map_err(|e| e.to_string()));

fn schema(s: &'static LazyLock<Result<Schema, String>>) -> Result<&'static Schema, Error> {
    s.as_ref()
        .map_err(|e| Error::Invalid(format!("avro schema: {e}")))
}

fn avro(e: impl std::fmt::Display) -> Error {
    Error::Invalid(format!("avro: {e}"))
}

/// The state of a file in a manifest.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Status {
    Existing,
    Added,
    Deleted,
}

impl Status {
    fn code(self) -> i32 {
        match self {
            Self::Existing => 0,
            Self::Added => 1,
            Self::Deleted => 2,
        }
    }

    fn from_code(c: i32) -> Result<Self, Error> {
        match c {
            0 => Ok(Self::Existing),
            1 => Ok(Self::Added),
            2 => Ok(Self::Deleted),
            other => Err(Error::Invalid(format!("manifest entry status {other}"))),
        }
    }
}

/// A data file as a manifest records it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DataFile {
    /// Absolute location, as readers open it.
    pub(crate) path: String,
    pub(crate) records: u64,
    pub(crate) bytes: u64,
    pub(crate) columns: Vec<ColumnStats>,
}

/// One entry of a manifest. Sequence numbers left `None` are inherited
/// from the manifest's entry in the manifest list, as the specification
/// allows for added files.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Entry {
    pub(crate) status: Status,
    pub(crate) snapshot_id: Option<i64>,
    pub(crate) sequence: Option<i64>,
    pub(crate) file_sequence: Option<i64>,
    pub(crate) file: DataFile,
}

/// One entry of a manifest list.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ManifestFile {
    pub(crate) path: String,
    pub(crate) length: i64,
    pub(crate) sequence: i64,
    pub(crate) min_sequence: i64,
    pub(crate) added_snapshot_id: i64,
    pub(crate) added_files: i32,
    pub(crate) existing_files: i32,
    pub(crate) deleted_files: i32,
    pub(crate) added_rows: i64,
    pub(crate) existing_rows: i64,
    pub(crate) deleted_rows: i64,
}

impl ManifestFile {
    /// Whether the manifest lists a file a reader of its snapshot reads.
    pub(crate) fn has_live_files(&self) -> bool {
        self.added_files > 0 || self.existing_files > 0
    }
}

fn long(v: u64) -> Result<Value, Error> {
    i64::try_from(v)
        .map(Value::Long)
        .map_err(|_| Error::Invalid(format!("{v} does not fit an Avro long")))
}

fn opt(v: Option<Value>) -> Value {
    match v {
        None => Value::Union(0, Box::new(Value::Null)),
        Some(v) => Value::Union(1, Box::new(v)),
    }
}

fn pairs(items: Vec<(i32, Value)>) -> Value {
    if items.is_empty() {
        return opt(None);
    }
    opt(Some(Value::Array(
        items
            .into_iter()
            .map(|(k, v)| Value::Record(vec![("key".into(), Value::Int(k)), ("value".into(), v)]))
            .collect(),
    )))
}

fn data_file(f: &DataFile) -> Result<Value, Error> {
    let mut sizes = Vec::new();
    let mut values = Vec::new();
    let mut nulls = Vec::new();
    let mut lower = Vec::new();
    let mut upper = Vec::new();
    for c in &f.columns {
        sizes.push((c.id, long(c.bytes)?));
        values.push((c.id, long(c.values)?));
        if let Some(n) = c.nulls {
            nulls.push((c.id, long(n)?));
        }
        if let Some(b) = &c.lower {
            lower.push((c.id, Value::Bytes(b.clone())));
        }
        if let Some(b) = &c.upper {
            upper.push((c.id, Value::Bytes(b.clone())));
        }
    }
    Ok(Value::Record(vec![
        ("content".into(), Value::Int(0)),
        ("file_path".into(), Value::String(f.path.clone())),
        ("file_format".into(), Value::String("PARQUET".into())),
        ("partition".into(), Value::Record(Vec::new())),
        ("record_count".into(), long(f.records)?),
        ("file_size_in_bytes".into(), long(f.bytes)?),
        ("column_sizes".into(), pairs(sizes)),
        ("value_counts".into(), pairs(values)),
        ("null_value_counts".into(), pairs(nulls)),
        ("lower_bounds".into(), pairs(lower)),
        ("upper_bounds".into(), pairs(upper)),
    ]))
}

fn write(schema: &Schema, meta: &[(&str, String)], rows: Vec<Value>) -> Result<Vec<u8>, Error> {
    let mut w = Writer::builder()
        .schema(schema)
        .writer(Vec::new())
        // Deflate, as Iceberg writers do: some readers take a file without
        // a codec entry for a compressed one.
        .codec(Codec::Deflate(DeflateSettings::default()))
        .build()
        .map_err(avro)?;
    for (k, v) in meta {
        w.add_user_metadata((*k).to_owned(), v).map_err(avro)?;
    }
    for r in rows {
        w.append_value(r).map_err(avro)?;
    }
    w.into_inner().map_err(avro)
}

/// A manifest listing `entries`, for the table schema `table_schema`
/// (Iceberg JSON).
pub(crate) fn write_manifest(table_schema: &str, entries: &[Entry]) -> Result<Vec<u8>, Error> {
    let rows = entries
        .iter()
        .map(|e| {
            Ok(Value::Record(vec![
                ("status".into(), Value::Int(e.status.code())),
                ("snapshot_id".into(), opt(e.snapshot_id.map(Value::Long))),
                ("sequence_number".into(), opt(e.sequence.map(Value::Long))),
                (
                    "file_sequence_number".into(),
                    opt(e.file_sequence.map(Value::Long)),
                ),
                ("data_file".into(), data_file(&e.file)?),
            ]))
        })
        .collect::<Result<Vec<_>, Error>>()?;
    write(
        schema(&MANIFEST)?,
        &[
            ("schema", table_schema.to_owned()),
            ("schema-id", "0".to_owned()),
            ("partition-spec", "[]".to_owned()),
            ("partition-spec-id", "0".to_owned()),
            ("format-version", "2".to_owned()),
            ("content", "data".to_owned()),
        ],
        rows,
    )
}

/// The manifest list of snapshot `snapshot_id`.
pub(crate) fn write_manifest_list(
    snapshot_id: i64,
    parent: Option<i64>,
    sequence: i64,
    files: &[ManifestFile],
) -> Result<Vec<u8>, Error> {
    let rows = files
        .iter()
        .map(|m| {
            Value::Record(vec![
                ("manifest_path".into(), Value::String(m.path.clone())),
                ("manifest_length".into(), Value::Long(m.length)),
                ("partition_spec_id".into(), Value::Int(0)),
                ("content".into(), Value::Int(0)),
                ("sequence_number".into(), Value::Long(m.sequence)),
                ("min_sequence_number".into(), Value::Long(m.min_sequence)),
                ("added_snapshot_id".into(), Value::Long(m.added_snapshot_id)),
                ("added_files_count".into(), Value::Int(m.added_files)),
                ("existing_files_count".into(), Value::Int(m.existing_files)),
                ("deleted_files_count".into(), Value::Int(m.deleted_files)),
                ("added_rows_count".into(), Value::Long(m.added_rows)),
                ("existing_rows_count".into(), Value::Long(m.existing_rows)),
                ("deleted_rows_count".into(), Value::Long(m.deleted_rows)),
            ])
        })
        .collect();
    let mut meta = vec![
        ("snapshot-id", snapshot_id.to_string()),
        ("sequence-number", sequence.to_string()),
        ("format-version", "2".to_owned()),
    ];
    if let Some(p) = parent {
        meta.push(("parent-snapshot-id", p.to_string()));
    }
    write(schema(&LIST)?, &meta, rows)
}

/// The fields of one decoded record, by name.
struct Fields(Vec<(String, Value)>);

impl Fields {
    fn of(v: Value) -> Result<Self, Error> {
        match v {
            Value::Record(f) => Ok(Self(f)),
            other => Err(avro(format!("expected a record, got {other:?}"))),
        }
    }

    fn take(&mut self, name: &str) -> Result<Value, Error> {
        let i = self
            .0
            .iter()
            .position(|(n, _)| n == name)
            .ok_or_else(|| avro(format!("field {name} is missing")))?;
        let v = self.0.swap_remove(i).1;
        Ok(match v {
            Value::Union(_, inner) => *inner,
            v => v,
        })
    }

    fn int(&mut self, name: &str) -> Result<i32, Error> {
        match self.take(name)? {
            Value::Int(v) => Ok(v),
            other => Err(avro(format!("{name}: expected an int, got {other:?}"))),
        }
    }

    fn long(&mut self, name: &str) -> Result<i64, Error> {
        match self.take(name)? {
            Value::Long(v) => Ok(v),
            other => Err(avro(format!("{name}: expected a long, got {other:?}"))),
        }
    }

    fn opt_long(&mut self, name: &str) -> Result<Option<i64>, Error> {
        match self.take(name)? {
            Value::Null => Ok(None),
            Value::Long(v) => Ok(Some(v)),
            other => Err(avro(format!("{name}: expected a long, got {other:?}"))),
        }
    }

    fn count(&mut self, name: &str) -> Result<u64, Error> {
        u64::try_from(self.long(name)?).map_err(|_| avro(format!("{name} is negative")))
    }

    fn string(&mut self, name: &str) -> Result<String, Error> {
        match self.take(name)? {
            Value::String(v) => Ok(v),
            other => Err(avro(format!("{name}: expected a string, got {other:?}"))),
        }
    }

    fn pairs(&mut self, name: &str) -> Result<Vec<(i32, Value)>, Error> {
        match self.take(name)? {
            Value::Null => Ok(Vec::new()),
            Value::Array(items) => items
                .into_iter()
                .map(|kv| {
                    let mut f = Self::of(kv)?;
                    Ok((f.int("key")?, f.take("value")?))
                })
                .collect(),
            other => Err(avro(format!("{name}: expected a map, got {other:?}"))),
        }
    }
}

fn read_data_file(v: Value) -> Result<DataFile, Error> {
    let mut f = Fields::of(v)?;
    let content = f.int("content")?;
    let format = f.string("file_format")?;
    if content != 0 || !format.eq_ignore_ascii_case("parquet") {
        return Err(Error::Invalid(format!(
            "manifest lists a {format} file of content {content}; the sink reads Parquet data files only"
        )));
    }
    let path = f.string("file_path")?;
    let records = f.count("record_count")?;
    let bytes = f.count("file_size_in_bytes")?;
    let mut columns: Vec<ColumnStats> = Vec::new();
    let as_count = |v: Value| match v {
        Value::Long(n) => u64::try_from(n).map_err(|_| avro("negative count")),
        other => Err(avro(format!("expected a long, got {other:?}"))),
    };
    let as_bytes = |v: Value| match v {
        Value::Bytes(b) => Ok(b),
        other => Err(avro(format!("expected bytes, got {other:?}"))),
    };
    let column = |id: i32, columns: &mut Vec<ColumnStats>| -> usize {
        if let Some(i) = columns.iter().position(|c| c.id == id) {
            return i;
        }
        columns.push(ColumnStats {
            id,
            bytes: 0,
            values: 0,
            nulls: None,
            lower: None,
            upper: None,
        });
        columns.len() - 1
    };
    for (id, v) in f.pairs("column_sizes")? {
        let i = column(id, &mut columns);
        columns[i].bytes = as_count(v)?;
    }
    for (id, v) in f.pairs("value_counts")? {
        let i = column(id, &mut columns);
        columns[i].values = as_count(v)?;
    }
    for (id, v) in f.pairs("null_value_counts")? {
        let i = column(id, &mut columns);
        columns[i].nulls = Some(as_count(v)?);
    }
    for (id, v) in f.pairs("lower_bounds")? {
        let i = column(id, &mut columns);
        columns[i].lower = Some(as_bytes(v)?);
    }
    for (id, v) in f.pairs("upper_bounds")? {
        let i = column(id, &mut columns);
        columns[i].upper = Some(as_bytes(v)?);
    }
    Ok(DataFile {
        path,
        records,
        bytes,
        columns,
    })
}

/// The entries of a manifest.
pub(crate) fn read_manifest(bytes: &[u8]) -> Result<Vec<Entry>, Error> {
    Reader::new(bytes)
        .map_err(avro)?
        .map(|v| {
            let mut f = Fields::of(v.map_err(avro)?)?;
            Ok(Entry {
                status: Status::from_code(f.int("status")?)?,
                snapshot_id: f.opt_long("snapshot_id")?,
                sequence: f.opt_long("sequence_number")?,
                file_sequence: f.opt_long("file_sequence_number")?,
                file: read_data_file(f.take("data_file")?)?,
            })
        })
        .collect()
}

/// The entries of a manifest list.
pub(crate) fn read_manifest_list(bytes: &[u8]) -> Result<Vec<ManifestFile>, Error> {
    Reader::new(bytes)
        .map_err(avro)?
        .map(|v| {
            let mut f = Fields::of(v.map_err(avro)?)?;
            if f.int("content")? != 0 {
                return Err(Error::Invalid(
                    "manifest list names a delete manifest; the sink reads data manifests only"
                        .to_owned(),
                ));
            }
            Ok(ManifestFile {
                path: f.string("manifest_path")?,
                length: f.long("manifest_length")?,
                sequence: f.long("sequence_number")?,
                min_sequence: f.long("min_sequence_number")?,
                added_snapshot_id: f.long("added_snapshot_id")?,
                added_files: f.int("added_files_count")?,
                existing_files: f.int("existing_files_count")?,
                deleted_files: f.int("deleted_files_count")?,
                added_rows: f.long("added_rows_count")?,
                existing_rows: f.long("existing_rows_count")?,
                deleted_rows: f.long("deleted_rows_count")?,
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use apache_avro::types::Value;
    use apache_avro::{Reader, Schema, Writer};
    use dexaflow_engine_core::ColumnStats;

    use super::{
        DataFile, Entry, LIST_SCHEMA, MANIFEST_SCHEMA, ManifestFile, Status, read_manifest,
        read_manifest_list, write_manifest, write_manifest_list,
    };

    fn file(path: &str, columns: Vec<ColumnStats>) -> DataFile {
        DataFile {
            path: path.into(),
            records: 3,
            bytes: 100,
            columns,
        }
    }

    fn stats(id: i32, full: bool) -> ColumnStats {
        ColumnStats {
            id,
            bytes: 10 + u64::try_from(id).unwrap_or(0),
            values: 3,
            nulls: full.then_some(1),
            lower: full.then(|| vec![1, 2]),
            upper: full.then(|| vec![9]),
        }
    }

    fn entries() -> Vec<Entry> {
        vec![
            Entry {
                status: Status::Added,
                snapshot_id: Some(7),
                sequence: None,
                file_sequence: None,
                file: file("/t/data/a.parquet", vec![stats(1, true), stats(2, false)]),
            },
            Entry {
                status: Status::Existing,
                snapshot_id: Some(5),
                sequence: Some(2),
                file_sequence: Some(2),
                file: file("/t/data/b.parquet", Vec::new()),
            },
            Entry {
                status: Status::Deleted,
                snapshot_id: Some(7),
                sequence: Some(1),
                file_sequence: Some(1),
                file: file("/t/data/c.parquet", vec![stats(3, true)]),
            },
        ]
    }

    #[test]
    fn manifests_round_trip_and_carry_the_header_readers_need() {
        let bytes = write_manifest("{\"s\":1}", &entries()).unwrap_or_else(|e| unreachable!("{e}"));
        assert_eq!(read_manifest(&bytes).ok(), Some(entries()));
        let r = Reader::new(&bytes[..]).unwrap_or_else(|e| unreachable!("{e}"));
        let meta = r.user_metadata();
        for (k, v) in [
            ("schema", "{\"s\":1}"),
            ("schema-id", "0"),
            ("partition-spec", "[]"),
            ("partition-spec-id", "0"),
            ("format-version", "2"),
            ("content", "data"),
        ] {
            assert_eq!(meta.get(k).map(Vec::as_slice), Some(v.as_bytes()), "{k}");
        }
        let header = String::from_utf8_lossy(&bytes);
        assert!(
            header.contains("avro.codec\u{e}deflate"),
            "deflate is named in the header"
        );
        for id in [
            "\"field-id\":117",
            "\"field-id\":130",
            "\"logicalType\":\"map\"",
        ] {
            assert!(header.contains(id), "{id} is in the written schema");
        }
    }

    #[test]
    fn the_same_content_reads_the_same_and_has_the_same_length() {
        let a = write_manifest("{}", &entries()).unwrap_or_default();
        let b = write_manifest("{}", &entries()).unwrap_or_default();
        assert_ne!(a.len(), 0);
        assert_eq!(a.len(), b.len());
        assert_eq!(read_manifest(&a).ok(), read_manifest(&b).ok());
    }

    fn list() -> Vec<ManifestFile> {
        vec![ManifestFile {
            path: "/t/metadata/m.avro".into(),
            length: 1234,
            sequence: 4,
            min_sequence: 2,
            added_snapshot_id: 9,
            added_files: 1,
            existing_files: 2,
            deleted_files: 3,
            added_rows: 10,
            existing_rows: 20,
            deleted_rows: 30,
        }]
    }

    #[test]
    fn manifest_lists_round_trip_with_their_snapshot_header() {
        let bytes =
            write_manifest_list(9, Some(8), 4, &list()).unwrap_or_else(|e| unreachable!("{e}"));
        assert_eq!(read_manifest_list(&bytes).ok(), Some(list()));
        let r = Reader::new(&bytes[..]).unwrap_or_else(|e| unreachable!("{e}"));
        let meta = r.user_metadata();
        assert_eq!(meta.get("snapshot-id").map(Vec::as_slice), Some(&b"9"[..]));
        assert_eq!(
            meta.get("parent-snapshot-id").map(Vec::as_slice),
            Some(&b"8"[..])
        );
        assert_eq!(
            meta.get("sequence-number").map(Vec::as_slice),
            Some(&b"4"[..])
        );
        let first = write_manifest_list(9, None, 1, &[]).unwrap_or_default();
        let r = Reader::new(&first[..]).unwrap_or_else(|e| unreachable!("{e}"));
        assert!(!r.user_metadata().contains_key("parent-snapshot-id"));
        assert_eq!(read_manifest_list(&first).ok(), Some(Vec::new()));
    }

    #[test]
    fn live_files_are_added_or_existing_ones() {
        let mut m = list().remove(0);
        assert!(m.has_live_files());
        m.added_files = 0;
        assert!(m.has_live_files());
        m.existing_files = 0;
        assert!(!m.has_live_files());
        m.added_files = 1;
        assert!(m.has_live_files());
    }

    fn raw(schema: &str, edit: impl Fn(&mut Vec<(String, Value)>)) -> Vec<u8> {
        let s = Schema::parse_str(schema).unwrap_or_else(|e| unreachable!("{e}"));
        let good = if schema == MANIFEST_SCHEMA {
            write_manifest("{}", &entries()[..1]).unwrap_or_default()
        } else {
            write_manifest_list(1, None, 1, &list()).unwrap_or_default()
        };
        let mut rec = match Reader::new(&good[..])
            .ok()
            .and_then(|mut r| r.next())
            .and_then(Result::ok)
        {
            Some(Value::Record(f)) => f,
            other => unreachable!("{other:?}"),
        };
        edit(&mut rec);
        let mut w = Writer::new(&s, Vec::new()).unwrap_or_else(|e| unreachable!("{e}"));
        w.append_value(Value::Record(rec))
            .unwrap_or_else(|e| unreachable!("{e}"));
        w.into_inner().unwrap_or_default()
    }

    fn set(rec: &mut [(String, Value)], name: &str, v: Value) {
        if let Some(f) = rec.iter_mut().find(|(n, _)| n == name) {
            f.1 = v;
        }
    }

    #[test]
    fn what_the_sink_does_not_write_is_refused_on_read() {
        let bad_status = raw(MANIFEST_SCHEMA, |r| set(r, "status", Value::Int(3)));
        assert!(read_manifest(&bad_status).is_err());
        let delete_list = raw(LIST_SCHEMA, |r| set(r, "content", Value::Int(1)));
        assert!(read_manifest_list(&delete_list).is_err());
        let orc = raw(MANIFEST_SCHEMA, |r| {
            if let Some((_, Value::Record(df))) = r.iter_mut().find(|(n, _)| n == "data_file") {
                set(df, "file_format", Value::String("ORC".into()));
            }
        });
        assert!(read_manifest(&orc).is_err());
        let deletes = raw(MANIFEST_SCHEMA, |r| {
            if let Some((_, Value::Record(df))) = r.iter_mut().find(|(n, _)| n == "data_file") {
                set(df, "content", Value::Int(1));
            }
        });
        assert!(read_manifest(&deletes).is_err());
        let negative = raw(MANIFEST_SCHEMA, |r| {
            if let Some((_, Value::Record(df))) = r.iter_mut().find(|(n, _)| n == "data_file") {
                set(df, "record_count", Value::Long(-1));
            }
        });
        assert!(read_manifest(&negative).is_err());
        assert!(read_manifest(b"not avro").is_err());
        assert!(read_manifest_list(b"not avro").is_err());
    }

    #[test]
    fn counts_beyond_a_long_are_refused_on_write() {
        let mut e = entries();
        e[0].file.records = u64::MAX;
        assert!(write_manifest("{}", &e).is_err());
    }
}
