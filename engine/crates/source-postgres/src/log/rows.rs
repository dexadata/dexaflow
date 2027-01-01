//! Rows of one table waiting to become a batch.
//!
//! The log carries each value in the binary form of its type, the bytes a
//! binary COPY carries. The rows are kept as a binary COPY stream and
//! decoded by the decoder of the scheduled read ([`CopyDecoder`]), so a
//! captured column has the type and the value the scheduled read of the
//! same table gives.

use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use bytes::{BufMut, Bytes, BytesMut};
use dexaflow_engine_core::{Error, LogTable, OP, Op, UNCHANGED};

use super::pgoutput::Cell;
use crate::decode::{BatchLimits, CopyDecoder, DecodeColumn, SIGNATURE};
use crate::types::Decoder;

/// A captured table: how its rows decode and what the driver is told.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Shape {
    /// What the driver is told.
    pub(crate) table: LogTable,
    /// The columns, in the order of the log's rows.
    pub(crate) columns: Vec<DecodeColumn>,
    /// Positions of the key columns in `columns`, in key order.
    pub(crate) key: Vec<usize>,
    /// Schema of a batch: the columns, all nullable, then the operation
    /// and the unchanged list.
    batch: SchemaRef,
}

impl Shape {
    /// A shape for `table` with these columns and key column names.
    ///
    /// # Errors
    ///
    /// [`Error::Invalid`] when a key column is not a column.
    pub(crate) fn new(
        table: &str,
        columns: Vec<DecodeColumn>,
        key_names: &[String],
    ) -> Result<Self, Error> {
        let mut key = Vec::with_capacity(key_names.len());
        for name in key_names {
            let at = columns
                .iter()
                .position(|c| &c.name == name)
                .ok_or_else(|| {
                    Error::Invalid(format!("key column {name} of {table} is not in the log"))
                })?;
            key.push(at);
        }
        let mut fields: Vec<Field> = Vec::with_capacity(columns.len() + 2);
        let mut source: Vec<Field> = Vec::with_capacity(columns.len());
        for (i, c) in columns.iter().enumerate() {
            let field = c.decoder.field(&c.name);
            // A key column is never null at the source. The others are
            // null in a delete row that carries only the key.
            source.push(field.clone().with_nullable(!key.contains(&i)));
            fields.push(field);
        }
        fields.push(Field::new(OP, DataType::Utf8, false));
        fields.push(Field::new(UNCHANGED, DataType::Utf8, true));
        Ok(Self {
            table: LogTable {
                table: table.to_owned(),
                schema: Arc::new(Schema::new(source)),
                key: key_names.to_vec(),
            },
            columns,
            key,
            batch: Arc::new(Schema::new(fields)),
        })
    }
}

/// The rows of one table not yet handed to the driver.
#[derive(Debug, Default)]
pub(crate) struct Buffer {
    /// A binary COPY stream without its trailer.
    raw: BytesMut,
    ops: Vec<Op>,
    unchanged: Vec<Option<String>>,
}

impl Buffer {
    /// Rows held.
    pub(crate) fn rows(&self) -> usize {
        self.ops.len()
    }

    /// Whether the rows held make a full batch.
    pub(crate) fn is_full(&self, limits: BatchLimits) -> bool {
        self.rows() >= limits.rows || self.raw.len() >= limits.bytes
    }

    /// Adds one row.
    ///
    /// # Errors
    ///
    /// [`Error::Invalid`] when the row does not have the table's columns,
    /// or a value arrives as text for a type the engine reads in binary.
    pub(crate) fn push(&mut self, shape: &Shape, op: Op, cells: &[Cell]) -> Result<(), Error> {
        let table = &shape.table.table;
        if cells.len() != shape.columns.len() {
            return Err(Error::Invalid(format!(
                "a row of {table} has {} values for {} columns",
                cells.len(),
                shape.columns.len()
            )));
        }
        // Checked before the first byte is written, so a refused row leaves
        // the buffer as it was.
        let mut unchanged: Vec<&str> = Vec::new();
        for (cell, column) in cells.iter().zip(&shape.columns) {
            match cell {
                Cell::Unchanged => unchanged.push(&column.name),
                Cell::Text(_) if !matches!(column.decoder, Decoder::Text | Decoder::Json) => {
                    return Err(Error::Invalid(format!(
                        "column {} of {table} arrived as text, which its type is not read from",
                        column.name
                    )));
                }
                Cell::Binary(v) | Cell::Text(v) if i32::try_from(v.len()).is_err() => {
                    return Err(Error::Invalid(format!(
                        "a value of column {} of {table} is too large",
                        column.name
                    )));
                }
                _ => {}
            }
        }
        let count = i16::try_from(cells.len())
            .map_err(|_| Error::Invalid(format!("{table} has too many columns")))?;
        if self.raw.is_empty() {
            self.raw.put_slice(SIGNATURE);
            self.raw.put_u32(0);
            self.raw.put_u32(0);
        }
        self.raw.put_i16(count);
        for cell in cells {
            match cell {
                Cell::Null | Cell::Unchanged => self.raw.put_i32(-1),
                Cell::Binary(v) | Cell::Text(v) => {
                    // The length was checked above.
                    self.raw.put_i32(i32::try_from(v.len()).unwrap_or(i32::MAX));
                    self.raw.put_slice(v);
                }
            }
        }
        self.ops.push(op);
        self.unchanged.push(if unchanged.is_empty() {
            None
        } else {
            Some(serde_json::Value::from(unchanged).to_string())
        });
        Ok(())
    }

    /// The rows held as one batch, `None` when there are none. The buffer
    /// is empty afterwards.
    ///
    /// # Errors
    ///
    /// [`Error::Invalid`] when a value is not one its column holds.
    pub(crate) fn finish(
        &mut self,
        shape: &Shape,
        limits: BatchLimits,
    ) -> Result<Option<RecordBatch>, Error> {
        let rows = self.rows();
        if rows == 0 {
            return Ok(None);
        }
        let raw = std::mem::take(&mut self.raw);
        let ops = std::mem::take(&mut self.ops);
        let unchanged = std::mem::take(&mut self.unchanged);
        let ops = ops.iter().map(|op| op.as_str());
        shape
            .batch_of(raw.freeze(), rows, ops, unchanged, limits)
            .map(Some)
    }
}

impl Shape {
    /// The batch of a binary COPY stream of `rows` rows of this shape,
    /// with the operation and the unchanged list of each row.
    fn batch_of<'a>(
        &self,
        raw: Bytes,
        rows: usize,
        ops: impl Iterator<Item = &'a str>,
        unchanged: Vec<Option<String>>,
        limits: BatchLimits,
    ) -> Result<RecordBatch, Error> {
        let table = &self.table.table;
        let refused = |e: crate::Error| Error::Invalid(format!("{table}: {e}"));
        let mut decoder = CopyDecoder::new(
            &self.columns,
            BatchLimits {
                rows,
                bytes: usize::MAX,
                max_value_bytes: limits.max_value_bytes,
            },
        )
        .map_err(refused)?;
        decoder.feed(raw);
        let batch = decoder.finish().map_err(refused)?.ok_or_else(|| {
            Error::Invalid(format!("{table}: the rows of the log decoded to nothing"))
        })?;
        let mut columns: Vec<ArrayRef> = batch.columns().to_vec();
        columns.push(Arc::new(StringArray::from_iter_values(ops)));
        columns.push(Arc::new(StringArray::from(unchanged)));
        RecordBatch::try_new(Arc::clone(&self.batch), columns)
            .map_err(|e| Error::Invalid(format!("{table}: {e}")))
    }

    /// The batch of a binary COPY stream the server sent for a read of at
    /// most `rows` rows of the table: every row a read, none with a value
    /// left out.
    ///
    /// # Errors
    ///
    /// [`Error::Invalid`] when a value is not one its column holds.
    pub(crate) fn read_batch(
        &self,
        raw: Bytes,
        rows: usize,
        limits: BatchLimits,
    ) -> Result<RecordBatch, Error> {
        let table = &self.table.table;
        let refused = |e: crate::Error| Error::Invalid(format!("{table}: {e}"));
        let mut decoder = CopyDecoder::new(
            &self.columns,
            BatchLimits {
                rows: rows.max(1),
                bytes: usize::MAX,
                max_value_bytes: limits.max_value_bytes,
            },
        )
        .map_err(refused)?;
        decoder.feed(raw);
        let Some(batch) = decoder.finish().map_err(refused)? else {
            return Ok(RecordBatch::new_empty(Arc::clone(&self.batch)));
        };
        let count = batch.num_rows();
        let mut columns: Vec<ArrayRef> = batch.columns().to_vec();
        columns.push(Arc::new(StringArray::from(vec![Op::Read.as_str(); count])));
        columns.push(Arc::new(StringArray::from(vec![None::<&str>; count])));
        RecordBatch::try_new(Arc::clone(&self.batch), columns)
            .map_err(|e| Error::Invalid(format!("{table}: {e}")))
    }
}

#[cfg(test)]
mod tests {
    use arrow_array::cast::AsArray;
    use arrow_array::types::{Int32Type, Int64Type};
    use arrow_array::{Array, RecordBatch};
    use bytes::Bytes;
    use dexaflow_engine_core::{Error, OP, Op, UNCHANGED};

    use super::{Buffer, Shape};
    use crate::decode::{BatchLimits, DecodeColumn};
    use crate::log::pgoutput::Cell;
    use crate::log::pgoutput::tests::binary;
    use crate::types::Decoder;

    fn shape() -> Shape {
        let column = |name: &str, decoder| DecodeColumn {
            name: name.into(),
            decoder,
        };
        Shape::new(
            "public.orders",
            vec![
                column("id", Decoder::Int64),
                column("note", Decoder::Text),
                column("qty", Decoder::Int32),
            ],
            &["id".to_owned()],
        )
        .unwrap()
    }

    fn text(batch: &RecordBatch, name: &str) -> Vec<Option<String>> {
        let a = batch.column_by_name(name).unwrap().as_string::<i32>();
        (0..a.len())
            .map(|i| (!a.is_null(i)).then(|| a.value(i).to_owned()))
            .collect()
    }

    #[test]
    fn a_shape_tells_the_driver_the_columns_and_the_key() {
        let s = shape();
        assert_eq!(s.table.table, "public.orders");
        assert_eq!(s.table.key, vec!["id"]);
        assert_eq!(s.key, vec![0]);
        let nullable: Vec<bool> = s
            .table
            .schema
            .fields()
            .iter()
            .map(|f| f.is_nullable())
            .collect();
        assert_eq!(nullable, vec![false, true, true]);
        let err = Shape::new("t", vec![], &["id".to_owned()]).unwrap_err();
        assert!(matches!(err, Error::Invalid(m) if m.contains("key column id")));
    }

    #[test]
    fn rows_decode_to_the_types_of_the_scheduled_read() {
        let s = shape();
        let mut b = Buffer::default();
        b.push(
            &s,
            Op::Insert,
            &[
                binary(&7i64.to_be_bytes()),
                Cell::Text(Bytes::from_static(b"first")),
                binary(&3i32.to_be_bytes()),
            ],
        )
        .unwrap();
        b.push(
            &s,
            Op::Update,
            &[
                binary(&7i64.to_be_bytes()),
                Cell::Unchanged,
                Cell::Unchanged,
            ],
        )
        .unwrap();
        b.push(
            &s,
            Op::Delete,
            &[binary(&7i64.to_be_bytes()), Cell::Null, Cell::Null],
        )
        .unwrap();
        assert_eq!(b.rows(), 3);
        let batch = b.finish(&s, BatchLimits::default()).unwrap().unwrap();
        assert_eq!(b.rows(), 0);
        assert!(b.finish(&s, BatchLimits::default()).unwrap().is_none());

        let names: Vec<&str> = batch
            .schema_ref()
            .fields()
            .iter()
            .map(|f| f.name().as_str())
            .collect();
        assert_eq!(names, vec!["id", "note", "qty", OP, UNCHANGED]);
        let ids = batch.column(0).as_primitive::<Int64Type>();
        assert_eq!(ids.values(), &[7, 7, 7]);
        assert_eq!(
            text(&batch, "note"),
            vec![Some("first".to_owned()), None, None]
        );
        let qty = batch.column(2).as_primitive::<Int32Type>();
        assert_eq!(
            (qty.value(0), qty.is_null(1), qty.is_null(2)),
            (3, true, true)
        );
        assert_eq!(
            text(&batch, OP),
            vec![
                Some("insert".to_owned()),
                Some("update".to_owned()),
                Some("delete".to_owned())
            ]
        );
        assert_eq!(
            text(&batch, UNCHANGED),
            vec![None, Some(r#"["note","qty"]"#.to_owned()), None]
        );
    }

    #[test]
    fn a_second_batch_starts_a_new_stream() {
        let s = shape();
        let mut b = Buffer::default();
        for id in [1i64, 2] {
            b.push(
                &s,
                Op::Insert,
                &[binary(&id.to_be_bytes()), Cell::Null, Cell::Null],
            )
            .unwrap();
            let batch = b.finish(&s, BatchLimits::default()).unwrap().unwrap();
            assert_eq!(batch.column(0).as_primitive::<Int64Type>().values(), &[id]);
        }
    }

    #[test]
    fn a_batch_is_full_by_rows_or_by_bytes() {
        let s = shape();
        let row = [binary(&1i64.to_be_bytes()), Cell::Null, Cell::Null];
        let limits = |rows, bytes| BatchLimits {
            rows,
            bytes,
            max_value_bytes: usize::MAX,
        };
        let mut b = Buffer::default();
        assert!(!b.is_full(limits(1, 1)));
        b.push(&s, Op::Insert, &row).unwrap();
        // The header is 19 bytes and the row 22.
        assert!(b.is_full(limits(1, usize::MAX)));
        assert!(!b.is_full(limits(2, usize::MAX)));
        assert!(b.is_full(limits(usize::MAX, 41)));
        assert!(!b.is_full(limits(usize::MAX, 42)));
    }

    #[test]
    fn a_row_the_table_cannot_hold_is_refused_and_leaves_the_buffer_alone() {
        let s = shape();
        let mut b = Buffer::default();
        let short = b.push(&s, Op::Insert, &[Cell::Null]).unwrap_err();
        assert!(matches!(short, Error::Invalid(m) if m.contains("1 values for 3 columns")));
        let as_text = b
            .push(
                &s,
                Op::Insert,
                &[Cell::Text(Bytes::from_static(b"7")), Cell::Null, Cell::Null],
            )
            .unwrap_err();
        assert!(matches!(as_text, Error::Invalid(m) if m.contains("column id")));
        assert_eq!(b.rows(), 0);
        assert!(b.finish(&s, BatchLimits::default()).unwrap().is_none());
    }

    #[test]
    fn a_value_its_column_cannot_decode_names_the_table() {
        let s = shape();
        let mut b = Buffer::default();
        b.push(
            &s,
            Op::Insert,
            &[binary(&[1, 2, 3]), Cell::Null, Cell::Null],
        )
        .unwrap();
        let err = b.finish(&s, BatchLimits::default()).unwrap_err();
        assert!(matches!(err, Error::Invalid(m) if m.starts_with("public.orders: ")));
    }

    #[test]
    fn a_value_past_the_largest_allowed_fails_the_batch() {
        let s = shape();
        let mut b = Buffer::default();
        b.push(
            &s,
            Op::Insert,
            &[
                binary(&1i64.to_be_bytes()),
                Cell::Text(Bytes::from_static(b"four")),
                Cell::Null,
            ],
        )
        .unwrap();
        let limits = BatchLimits {
            max_value_bytes: 3,
            ..BatchLimits::default()
        };
        assert!(b.finish(&s, limits).is_err());
    }
}
