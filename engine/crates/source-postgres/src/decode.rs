//! The binary COPY decoder: bytes from the server straight into Arrow
//! builders, with no row object in between (ADR 0129 item 4).
//!
//! # Data structures and cost
//!
//! - One Arrow builder per column, filled column by column as each tuple is
//!   parsed. A batch is closed when it reaches `batch_rows` rows or
//!   `batch_bytes` bytes of wire data, whichever comes first, so a wide or
//!   large valued table still yields bounded batches.
//! - Input arrives as reference counted chunks (`Bytes`). Postgres sends one
//!   message per tuple, so a tuple almost never spans chunks and the decoder
//!   reads each chunk in place, without copying. Only a tuple cut across
//!   chunks is copied into a carry buffer, so every byte is copied at most
//!   once and the carry holds at most one tuple plus one chunk.
//! - Each tuple is scanned twice: once to check that all its fields are
//!   buffered (reading only the 4 byte lengths), then once to append the
//!   values. The first pass makes a partial tuple impossible to append, so
//!   the builders never need a rollback. Both passes are O(fields).
//! - A value its column cannot hold leaves a null in its column. Without a
//!   rescue column the read then fails naming the column and row; with one
//!   (ADR 0128 item 6, amendment of 2026-12-30) the row is kept and the
//!   value's text goes to `_rescued_data`, one JSON object per row.
//! - Total time is O(bytes), memory is O(batch) plus the carry.
//!
//! The decoder is pull based: the caller feeds a chunk, then asks for batches
//! until none is ready. Nothing is decoded ahead of the consumer, which is
//! how backpressure reaches the socket.

use std::fmt::Write as _;
use std::sync::Arc;

use arrow_array::builder::{
    BinaryBuilder, BooleanBuilder, Date32Builder, Decimal128Builder, Decimal256Builder,
    FixedSizeBinaryBuilder, Float32Builder, Float64Builder, Int16Builder, Int32Builder,
    Int64Builder, IntervalMonthDayNanoBuilder, StringBuilder, Time64MicrosecondBuilder,
    TimestampMicrosecondBuilder, UInt32Builder,
};
use arrow_array::types::IntervalMonthDayNano;
use arrow_array::{ArrayRef, ListArray, RecordBatch, RecordBatchOptions};
use arrow_buffer::{NullBufferBuilder, OffsetBuffer, ScalarBuffer, i256};
use arrow_schema::{DataType, Field, FieldRef, Schema, SchemaRef};
use bytes::Bytes;

use crate::error::{Error, Result};
use crate::numeric;
use crate::types::Decoder;

/// The 11 byte signature that starts every binary COPY stream.
pub const SIGNATURE: &[u8; 11] = b"PGCOPY\n\xff\r\n\0";

/// Signature, flags and header extension length.
const HEADER_FIXED_LEN: usize = 19;

/// Flag bit 16: the stream carries OIDs. The source never asks for them.
const FLAG_HAS_OIDS: u32 = 1 << 16;
/// Bits 17 to 31 are critical: a reader must refuse a stream that sets one it
/// does not know.
const FLAG_CRITICAL_UNKNOWN: u32 = 0xfffe_0000;

/// Microseconds between 1970-01-01 and 2000-01-01, the Postgres epoch.
const PG_EPOCH_MICROS: i64 = 946_684_800_000_000;
/// Days between 1970-01-01 and 2000-01-01.
const PG_EPOCH_DAYS: i32 = 10_957;

/// One column of the stream: its name and how to decode it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecodeColumn {
    /// Column name, also the Arrow field name.
    pub name: String,
    /// The decoder the plan chose.
    pub decoder: Decoder,
}

/// Limits of one batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BatchLimits {
    /// Most rows in one batch.
    pub rows: usize,
    /// Wire bytes after which a batch is closed. A single tuple larger than
    /// this still makes one batch of one row.
    pub bytes: usize,
    /// Wire bytes of the largest value a column may hold. A larger one
    /// fails the read with its column and row, where it would otherwise
    /// take the memory of the task.
    pub max_value_bytes: usize,
}

impl Default for BatchLimits {
    fn default() -> Self {
        Self {
            rows: 65_536,
            bytes: 16 << 20,
            max_value_bytes: usize::MAX,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum State {
    Header,
    Tuples,
    Done,
}

/// Decodes one binary COPY stream into Arrow record batches.
pub struct CopyDecoder {
    schema: SchemaRef,
    names: Vec<String>,
    decoders: Vec<Decoder>,
    builders: Vec<ColumnBuilder>,
    limits: BatchLimits,
    state: State,
    /// A chunk not decoded yet, read in place from `offset`.
    pending: Option<(Bytes, usize)>,
    /// Bytes of a tuple cut across chunks, decoded from `carry_off`.
    carry: Vec<u8>,
    carry_off: usize,
    batch_rows: usize,
    batch_bytes: usize,
    rows_total: u64,
    /// The rescue column, when the stream keeps rows with a bad value.
    rescue: Option<StringBuilder>,
    /// Values rescued so far, per column.
    rescued: Vec<u64>,
}

impl std::fmt::Debug for CopyDecoder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CopyDecoder")
            .field("columns", &self.names)
            .field("state", &self.state)
            .field("rows_total", &self.rows_total)
            .finish_non_exhaustive()
    }
}

impl CopyDecoder {
    /// Gives the batches `schema`, the plan's, so they carry its field
    /// metadata. It must have the decoder's fields, types and nullability.
    ///
    /// # Errors
    ///
    /// Fails when `schema` has other fields.
    pub fn with_schema(mut self, schema: SchemaRef) -> Result<Self> {
        let same = schema.fields().len() == self.schema.fields().len()
            && schema
                .fields()
                .iter()
                .zip(self.schema.fields())
                .all(|(a, b)| {
                    a.name() == b.name()
                        && a.data_type() == b.data_type()
                        && a.is_nullable() == b.is_nullable()
                });
        if !same {
            return Err(Error::InvalidRequest(format!(
                "schema {schema:?} is not the decoder's {:?}",
                self.schema
            )));
        }
        self.schema = schema;
        Ok(self)
    }

    /// A decoder for a stream with these columns, in this order.
    ///
    /// # Errors
    ///
    /// Fails when a limit is zero or a decimal decoder carries a precision
    /// Arrow refuses.
    pub fn new(columns: &[DecodeColumn], limits: BatchLimits) -> Result<Self> {
        if limits.rows == 0 || limits.bytes == 0 {
            return Err(Error::InvalidRequest(
                "batch limits must be above zero".into(),
            ));
        }
        let fields: Vec<_> = columns.iter().map(|c| c.decoder.field(&c.name)).collect();
        let builders = columns
            .iter()
            .map(|c| ColumnBuilder::new(&c.decoder, limits.rows, INITIAL_VALUE_BYTES))
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(Error::InvalidRequest)?;
        Ok(Self {
            schema: Arc::new(Schema::new(fields)),
            names: columns.iter().map(|c| c.name.clone()).collect(),
            decoders: columns.iter().map(|c| c.decoder.clone()).collect(),
            builders,
            limits,
            state: State::Header,
            pending: None,
            carry: Vec::new(),
            carry_off: 0,
            batch_rows: 0,
            batch_bytes: 0,
            rows_total: 0,
            rescue: None,
            rescued: vec![0; columns.len()],
        })
    }

    /// Keeps a row whose value its column cannot hold: the column is null
    /// and the batch's last column, `_rescued_data`, holds a JSON object of
    /// column name to the value's text.
    #[must_use]
    pub fn with_rescue(mut self) -> Self {
        let mut fields: Vec<FieldRef> = self.schema.fields().iter().cloned().collect();
        fields.push(Arc::new(Field::new(RESCUED_DATA, DataType::Utf8, true)));
        self.schema = Arc::new(Schema::new(fields));
        self.rescue = Some(StringBuilder::with_capacity(self.limits.rows, 0));
        self
    }

    /// Values rescued so far, by column, for the columns that had any.
    #[must_use]
    pub fn rescued(&self) -> Vec<(String, u64)> {
        self.names
            .iter()
            .zip(&self.rescued)
            .filter(|(_, n)| **n > 0)
            .map(|(name, n)| (name.clone(), *n))
            .collect()
    }

    /// The Arrow schema of every batch.
    #[must_use]
    pub fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    /// Rows decoded so far, across batches.
    #[must_use]
    pub fn rows(&self) -> u64 {
        self.rows_total
    }

    /// Hands the decoder the next chunk of the stream. Call it only after
    /// [`Self::next_batch`] returned `None`; a chunk fed earlier is kept and
    /// decoded first.
    pub fn feed(&mut self, chunk: Bytes) {
        if let Some((prev, off)) = self.pending.take() {
            self.carry.extend_from_slice(&prev[off..]);
        }
        if self.carry.is_empty() {
            self.pending = Some((chunk, 0));
        } else {
            self.carry.extend_from_slice(&chunk);
        }
    }

    /// Decodes what was fed until a batch is full. Returns `None` when more
    /// input is needed or the stream is over.
    ///
    /// # Errors
    ///
    /// Fails on a malformed stream or a value its column cannot hold.
    pub fn next_batch(&mut self) -> Result<Option<RecordBatch>> {
        loop {
            if self.batch_full() {
                return self.flush().map(Some);
            }
            let progressed = if self.carry.is_empty() {
                match self.pending.take() {
                    None => false,
                    Some((chunk, off)) => {
                        // What is left, whole tuples or a cut one, stays in
                        // place; `feed` moves a cut tuple to the carry.
                        let used = self.step(&chunk[off..])?;
                        self.pending = Some((chunk, off + used));
                        used > 0
                    }
                }
            } else {
                // Decode from an offset and compact once at the end, so a
                // carry holding many tuples is not shifted once per tuple.
                let carry = std::mem::take(&mut self.carry);
                let used = self.step(&carry[self.carry_off..]);
                self.carry = carry;
                let used = used?;
                self.carry_off += used;
                if self.carry_off == self.carry.len() {
                    self.carry.clear();
                    self.carry_off = 0;
                }
                used > 0
            };
            if !progressed {
                self.compact();
                return Ok(None);
            }
        }
    }

    /// Drops the decoded front of the carry.
    fn compact(&mut self) {
        self.carry.drain(..self.carry_off);
        self.carry_off = 0;
    }

    /// Ends the stream: returns the batches still buffered, one per call,
    /// then `None`. Call it after the last chunk until it returns `None`.
    ///
    /// # Errors
    ///
    /// Fails if the stream stopped before its trailer, or bytes follow it.
    pub fn finish(&mut self) -> Result<Option<RecordBatch>> {
        if let Some(b) = self.next_batch()? {
            return Ok(Some(b));
        }
        if self.state != State::Done {
            return Err(Error::Protocol(
                "stream ended before its end of data marker".into(),
            ));
        }
        if self.batch_rows == 0 {
            return Ok(None);
        }
        self.flush().map(Some)
    }

    fn batch_full(&self) -> bool {
        self.batch_rows >= self.limits.rows || self.batch_bytes >= self.limits.bytes
    }

    /// Consumes one unit (the header, one tuple or the trailer) from `buf`.
    /// Returns the bytes used, 0 when `buf` holds no complete unit.
    fn step(&mut self, buf: &[u8]) -> Result<usize> {
        match self.state {
            State::Header => self.header(buf),
            State::Tuples => self.tuple(buf),
            State::Done => {
                if buf.is_empty() {
                    Ok(0)
                } else {
                    Err(Error::Protocol(format!(
                        "{} bytes after the end of data marker",
                        buf.len()
                    )))
                }
            }
        }
    }

    fn header(&mut self, buf: &[u8]) -> Result<usize> {
        let check = buf.len().min(SIGNATURE.len());
        if buf[..check] != SIGNATURE[..check] {
            return Err(Error::Protocol("missing PGCOPY signature".into()));
        }
        let Some(fixed) = buf.get(..HEADER_FIXED_LEN) else {
            return Ok(0);
        };
        let flags = be_u32(&fixed[11..15]);
        if flags & FLAG_HAS_OIDS != 0 {
            return Err(Error::Protocol("stream carries OIDs".into()));
        }
        if flags & FLAG_CRITICAL_UNKNOWN != 0 {
            return Err(Error::Protocol(format!(
                "unknown critical header flags {flags:#010x}"
            )));
        }
        let ext = usize::try_from(be_u32(&fixed[15..19]))
            .map_err(|_| Error::Protocol("header extension too large".into()))?;
        let total = HEADER_FIXED_LEN + ext;
        if buf.get(..total).is_none() {
            return Ok(0);
        }
        self.state = State::Tuples;
        Ok(total)
    }

    fn tuple(&mut self, buf: &[u8]) -> Result<usize> {
        if buf.len() < 2 {
            return Ok(0);
        }
        let count = i16::from_be_bytes([buf[0], buf[1]]);
        if count == -1 {
            self.state = State::Done;
            return Ok(2);
        }
        if usize::try_from(count).ok() != Some(self.builders.len()) {
            return Err(Error::Protocol(format!(
                "tuple has {count} fields, the plan has {}",
                self.builders.len()
            )));
        }
        // First pass: is the whole tuple here?
        let mut p = 2usize;
        for i in 0..self.builders.len() {
            let Some(len_bytes) = buf.get(p..p + 4) else {
                return Ok(0);
            };
            p += 4;
            let len = i32::from_be_bytes([len_bytes[0], len_bytes[1], len_bytes[2], len_bytes[3]]);
            match usize::try_from(len) {
                Ok(n) if n > self.limits.max_value_bytes => {
                    return Err(Error::Value {
                        column: self.names[i].clone(),
                        row: self.rows_total,
                        reason: format!(
                            "a value of {n} bytes is over the {} bytes one value may take of this task's memory",
                            self.limits.max_value_bytes
                        ),
                    });
                }
                Ok(n) => p += n,
                Err(_) if len == -1 => {}
                Err(_) => return Err(Error::Protocol(format!("field length {len}"))),
            }
            if p > buf.len() {
                return Ok(0);
            }
        }
        // Second pass: append the values.
        let mut p = 2usize;
        let mut rescued = serde_json::Map::new();
        for (i, builder) in self.builders.iter_mut().enumerate() {
            let len = i32::from_be_bytes([buf[p], buf[p + 1], buf[p + 2], buf[p + 3]]);
            p += 4;
            // The first pass checked every length: -1 or a size in bounds.
            let Ok(n) = usize::try_from(len) else {
                builder.append_null();
                continue;
            };
            let end = p + n;
            let raw = &buf[p..end];
            if let Err(reason) = builder.append(raw) {
                if self.rescue.is_none() {
                    return Err(Error::Value {
                        column: self.names[i].clone(),
                        row: self.rows_total,
                        reason,
                    });
                }
                self.rescued[i] += 1;
                rescued.insert(
                    self.names[i].clone(),
                    rescue_text(&self.decoders[i], raw).into(),
                );
            }
            p = end;
        }
        if let Some(r) = &mut self.rescue {
            if rescued.is_empty() {
                r.append_null();
            } else {
                r.append_value(serde_json::Value::Object(rescued).to_string());
            }
        }
        self.batch_rows += 1;
        self.batch_bytes += p;
        self.rows_total += 1;
        Ok(p)
    }

    fn flush(&mut self) -> Result<RecordBatch> {
        // A finished Arrow builder starts over with no capacity. The next
        // batch is sized like this one, so each builder is made again with
        // its room reserved, and filling it never reallocates on the way.
        let rows = self.batch_rows;
        let mut arrays: Vec<ArrayRef> = Vec::with_capacity(self.builders.len());
        for (builder, decoder) in self.builders.iter_mut().zip(&self.decoders) {
            let bytes = builder.value_bytes();
            arrays.push(
                builder
                    .finish()
                    .map_err(|e| Error::Protocol(format!("building a batch: {e}")))?,
            );
            *builder = ColumnBuilder::new(decoder, rows, bytes).map_err(Error::InvalidRequest)?;
        }
        if let Some(r) = &mut self.rescue {
            use arrow_array::builder::ArrayBuilder;
            arrays.push(ArrayBuilder::finish(r));
        }
        let options = RecordBatchOptions::new().with_row_count(Some(self.batch_rows));
        let batch = RecordBatch::try_new_with_options(self.schema(), arrays, &options)
            .map_err(|e| Error::Protocol(format!("building a batch: {e}")))?;
        self.batch_rows = 0;
        self.batch_bytes = 0;
        Ok(batch)
    }
}

fn be_u32(b: &[u8]) -> u32 {
    u32::from_be_bytes([b[0], b[1], b[2], b[3]])
}

fn fixed<const N: usize>(raw: &[u8]) -> std::result::Result<[u8; N], String> {
    raw.try_into()
        .map_err(|_| format!("value of {} bytes, the type has {N}", raw.len()))
}

fn utf8(raw: &[u8]) -> std::result::Result<&str, String> {
    std::str::from_utf8(raw).map_err(|e| format!("text is not valid UTF-8: {e}"))
}

/// Builder of one column.
enum ColumnBuilder {
    Bool(BooleanBuilder),
    Int16(Int16Builder),
    Int32(Int32Builder),
    Int64(Int64Builder),
    Oid(UInt32Builder),
    Float32(Float32Builder),
    Float64(Float64Builder),
    Decimal128(Decimal128Builder, u8, i8),
    Decimal256(Decimal256Builder, u8, i8),
    Text(StringBuilder),
    Jsonb(StringBuilder),
    Bytea(BinaryBuilder),
    Uuid(FixedSizeBinaryBuilder),
    Date(Date32Builder),
    Timestamp(TimestampMicrosecondBuilder),
    Time(Time64MicrosecondBuilder),
    Interval(IntervalMonthDayNanoBuilder),
    List(Box<ListColumn>),
}

/// A one dimensional array column: offsets, validity and the element column.
struct ListColumn {
    field: FieldRef,
    element_oid: u32,
    offsets: Vec<i32>,
    validity: NullBufferBuilder,
    elements: ColumnBuilder,
    element_count: i32,
}

/// Room for variable length values a builder reserves before it has seen a
/// batch: the Arrow default.
const INITIAL_VALUE_BYTES: usize = 1024;

impl ColumnBuilder {
    /// A builder with room for `rows` values and, for variable length types,
    /// `value_bytes` bytes of them.
    fn new(
        decoder: &Decoder,
        rows: usize,
        value_bytes: usize,
    ) -> std::result::Result<Self, String> {
        Ok(match decoder {
            Decoder::Bool => Self::Bool(BooleanBuilder::with_capacity(rows)),
            Decoder::Int16 => Self::Int16(Int16Builder::with_capacity(rows)),
            Decoder::Int32 => Self::Int32(Int32Builder::with_capacity(rows)),
            Decoder::Int64 => Self::Int64(Int64Builder::with_capacity(rows)),
            Decoder::Oid => Self::Oid(UInt32Builder::with_capacity(rows)),
            Decoder::Float32 => Self::Float32(Float32Builder::with_capacity(rows)),
            Decoder::Float64 => Self::Float64(Float64Builder::with_capacity(rows)),
            Decoder::Decimal128 { precision, scale } => Self::Decimal128(
                Decimal128Builder::with_capacity(rows)
                    .with_precision_and_scale(*precision, *scale)
                    .map_err(|e| e.to_string())?,
                *precision,
                *scale,
            ),
            Decoder::Decimal256 { precision, scale } => Self::Decimal256(
                Decimal256Builder::with_capacity(rows)
                    .with_precision_and_scale(*precision, *scale)
                    .map_err(|e| e.to_string())?,
                *precision,
                *scale,
            ),
            Decoder::Text | Decoder::Json => {
                Self::Text(StringBuilder::with_capacity(rows, value_bytes))
            }
            Decoder::Jsonb => Self::Jsonb(StringBuilder::with_capacity(rows, value_bytes)),
            Decoder::Bytea => Self::Bytea(BinaryBuilder::with_capacity(rows, value_bytes)),
            Decoder::Uuid => Self::Uuid(FixedSizeBinaryBuilder::with_capacity(rows, 16)),
            Decoder::Date => Self::Date(Date32Builder::with_capacity(rows)),
            Decoder::Timestamp => Self::Timestamp(TimestampMicrosecondBuilder::with_capacity(rows)),
            Decoder::TimestampTz => Self::Timestamp(
                TimestampMicrosecondBuilder::with_capacity(rows).with_timezone("UTC"),
            ),
            Decoder::Time => Self::Time(Time64MicrosecondBuilder::with_capacity(rows)),
            Decoder::Interval => Self::Interval(IntervalMonthDayNanoBuilder::with_capacity(rows)),
            Decoder::Array {
                element,
                element_oid,
            } => Self::List(Box::new(ListColumn {
                field: Arc::new(element.field("item")),
                element_oid: *element_oid,
                offsets: vec![0],
                validity: NullBufferBuilder::new(rows),
                elements: Self::new(element, rows, INITIAL_VALUE_BYTES)?,
                element_count: 0,
            })),
        })
    }

    fn append_null(&mut self) {
        match self {
            Self::Bool(b) => b.append_null(),
            Self::Int16(b) => b.append_null(),
            Self::Int32(b) => b.append_null(),
            Self::Int64(b) => b.append_null(),
            Self::Oid(b) => b.append_null(),
            Self::Float32(b) => b.append_null(),
            Self::Float64(b) => b.append_null(),
            Self::Decimal128(b, ..) => b.append_null(),
            Self::Decimal256(b, ..) => b.append_null(),
            Self::Text(b) | Self::Jsonb(b) => b.append_null(),
            Self::Bytea(b) => b.append_null(),
            Self::Uuid(b) => b.append_null(),
            Self::Date(b) => b.append_null(),
            Self::Timestamp(b) => b.append_null(),
            Self::Time(b) => b.append_null(),
            Self::Interval(b) => b.append_null(),
            Self::List(l) => {
                l.offsets.push(l.element_count);
                l.validity.append_null();
            }
        }
    }

    /// Appends the value `raw`, or a null when it fails: a failed value
    /// still takes its row, so the columns stay aligned.
    fn append(&mut self, raw: &[u8]) -> std::result::Result<(), String> {
        let appended = self.append_value(raw);
        if appended.is_err() && !matches!(self, Self::List(_)) {
            // A scalar that fails appends nothing; a list closes its own
            // slot as null.
            self.append_null();
        }
        appended
    }

    fn append_value(&mut self, raw: &[u8]) -> std::result::Result<(), String> {
        match self {
            Self::Bool(b) => b.append_value(fixed::<1>(raw)?[0] != 0),
            Self::Int16(b) => b.append_value(i16::from_be_bytes(fixed(raw)?)),
            Self::Int32(b) => b.append_value(i32::from_be_bytes(fixed(raw)?)),
            Self::Int64(b) => b.append_value(i64::from_be_bytes(fixed(raw)?)),
            Self::Oid(b) => b.append_value(u32::from_be_bytes(fixed(raw)?)),
            Self::Float32(b) => b.append_value(f32::from_be_bytes(fixed(raw)?)),
            Self::Float64(b) => b.append_value(f64::from_be_bytes(fixed(raw)?)),
            Self::Decimal128(b, p, s) => b.append_value(numeric::decode::<i128>(raw, *p, *s)?),
            Self::Decimal256(b, p, s) => b.append_value(numeric::decode::<i256>(raw, *p, *s)?),
            Self::Text(b) => b.append_value(utf8(raw)?),
            Self::Jsonb(b) => match raw.split_first() {
                Some((1, text)) => b.append_value(utf8(text)?),
                Some((v, _)) => return Err(format!("jsonb format version {v} is unknown")),
                None => return Err("jsonb value is empty".into()),
            },
            Self::Bytea(b) => b.append_value(raw),
            Self::Uuid(b) => b
                .append_value(fixed::<16>(raw)?)
                .map_err(|e| e.to_string())?,
            Self::Date(b) => b.append_value(date(raw)?),
            Self::Timestamp(b) => b.append_value(timestamp(raw)?),
            Self::Time(b) => b.append_value(i64::from_be_bytes(fixed(raw)?)),
            Self::Interval(b) => b.append_value(interval(raw)?),
            Self::List(l) => l.append(raw)?,
        }
        Ok(())
    }

    /// Bytes of variable length values appended so far; 0 for other types.
    fn value_bytes(&self) -> usize {
        match self {
            Self::Text(b) | Self::Jsonb(b) => b.values_slice().len(),
            Self::Bytea(b) => b.values_slice().len(),
            _ => 0,
        }
    }

    fn finish(&mut self) -> std::result::Result<ArrayRef, arrow_schema::ArrowError> {
        use arrow_array::builder::ArrayBuilder;
        Ok(match self {
            Self::Bool(b) => ArrayBuilder::finish(b),
            Self::Int16(b) => ArrayBuilder::finish(b),
            Self::Int32(b) => ArrayBuilder::finish(b),
            Self::Int64(b) => ArrayBuilder::finish(b),
            Self::Oid(b) => ArrayBuilder::finish(b),
            Self::Float32(b) => ArrayBuilder::finish(b),
            Self::Float64(b) => ArrayBuilder::finish(b),
            Self::Decimal128(b, ..) => ArrayBuilder::finish(b),
            Self::Decimal256(b, ..) => ArrayBuilder::finish(b),
            Self::Text(b) | Self::Jsonb(b) => ArrayBuilder::finish(b),
            Self::Bytea(b) => ArrayBuilder::finish(b),
            Self::Uuid(b) => ArrayBuilder::finish(b),
            Self::Date(b) => ArrayBuilder::finish(b),
            Self::Timestamp(b) => ArrayBuilder::finish(b),
            Self::Time(b) => ArrayBuilder::finish(b),
            Self::Interval(b) => ArrayBuilder::finish(b),
            Self::List(l) => l.finish()?,
        })
    }
}

impl ListColumn {
    /// Appends the array `raw`, or a null slot when it fails. Elements
    /// appended before the failure stay in the element column, inside the
    /// null slot, where no reader looks.
    fn append(&mut self, raw: &[u8]) -> std::result::Result<(), String> {
        let mut added = 0usize;
        let appended = self.append_elements(raw, &mut added);
        if appended.is_err() {
            let added = i32::try_from(added).unwrap_or(i32::MAX);
            self.element_count = self.element_count.saturating_add(added);
            self.offsets.push(self.element_count);
            self.validity.append_null();
        }
        appended
    }

    fn append_elements(
        &mut self,
        raw: &[u8],
        added: &mut usize,
    ) -> std::result::Result<(), String> {
        if raw.len() < 12 {
            return Err(format!("array header of {} bytes is truncated", raw.len()));
        }
        let ndim = i32::from_be_bytes(fixed(&raw[0..4])?);
        // raw[4..8] is the has-nulls flag; each element says it on its own.
        let oid = u32::from_be_bytes(fixed(&raw[8..12])?);
        if oid != self.element_oid {
            return Err(format!(
                "array elements have type OID {oid}, the plan has {}",
                self.element_oid
            ));
        }
        let mut p = 12usize;
        let mut count = 0usize;
        match ndim {
            0 => {}
            1 => {
                let dims = raw
                    .get(12..20)
                    .ok_or_else(|| "array dimension is truncated".to_string())?;
                let len = i32::from_be_bytes(fixed(&dims[0..4])?);
                let lower = i32::from_be_bytes(fixed(&dims[4..8])?);
                if lower != 1 {
                    return Err(format!(
                        "array lower bound {lower} has no Arrow list equivalent; cast to text"
                    ));
                }
                count = usize::try_from(len).map_err(|_| format!("array length {len}"))?;
                p = 20;
            }
            n => {
                return Err(format!(
                    "array of {n} dimensions has no Arrow mapping; cast to text"
                ));
            }
        }
        for _ in 0..count {
            let len_bytes = raw
                .get(p..p + 4)
                .ok_or_else(|| "array element is truncated".to_string())?;
            let len = i32::from_be_bytes(fixed(len_bytes)?);
            p += 4;
            let n = match usize::try_from(len) {
                Ok(n) => n,
                Err(_) if len == -1 => {
                    self.elements.append_null();
                    *added += 1;
                    continue;
                }
                Err(_) => return Err(format!("array element length {len}")),
            };
            let end = p + n;
            let value = raw
                .get(p..end)
                .ok_or_else(|| "array element is truncated".to_string())?;
            let element = self.elements.append(value);
            // A failed element still took its place, as a null.
            *added += 1;
            element.map_err(|e| format!("array element: {e}"))?;
            p = end;
        }
        if p != raw.len() {
            return Err(format!(
                "array value has {} bytes after its elements",
                raw.len() - p
            ));
        }
        let added = i32::try_from(count).map_err(|_| "array too long".to_string())?;
        self.element_count = self
            .element_count
            .checked_add(added)
            .ok_or_else(|| "more than 2^31 array elements in one batch".to_string())?;
        self.offsets.push(self.element_count);
        self.validity.append_non_null();
        Ok(())
    }

    fn finish(&mut self) -> std::result::Result<ArrayRef, arrow_schema::ArrowError> {
        let offsets = std::mem::replace(&mut self.offsets, vec![0]);
        self.element_count = 0;
        let values = self.elements.finish()?;
        let nulls = self.validity.finish();
        let list = ListArray::try_new(
            Arc::clone(&self.field),
            OffsetBuffer::new(ScalarBuffer::from(offsets)),
            values,
            nulls,
        )?;
        Ok(Arc::new(list))
    }
}

/// The name of the rescue column.
pub const RESCUED_DATA: &str = "_rescued_data";

/// The text of a value its column cannot hold, as Postgres prints it where
/// the source knows how (infinities, `NaN`, numbers too wide for their
/// column, text in another encoding), else its bytes as `\x` and hex, the
/// way Postgres prints a `bytea`.
fn rescue_text(decoder: &Decoder, raw: &[u8]) -> String {
    let infinity = |positive: bool| if positive { "infinity" } else { "-infinity" }.to_owned();
    let known = match decoder {
        Decoder::Date => fixed::<4>(raw)
            .ok()
            .map(i32::from_be_bytes)
            .and_then(|d| (d == i32::MAX || d == i32::MIN).then(|| infinity(d == i32::MAX))),
        Decoder::Timestamp | Decoder::TimestampTz => fixed::<8>(raw)
            .ok()
            .map(i64::from_be_bytes)
            .and_then(|t| (t == i64::MAX || t == i64::MIN).then(|| infinity(t == i64::MAX))),
        Decoder::Interval => fixed::<16>(raw).ok().and_then(|b| {
            let months = i32::from_be_bytes([b[12], b[13], b[14], b[15]]);
            (months == i32::MAX || months == i32::MIN).then(|| infinity(months == i32::MAX))
        }),
        Decoder::Decimal128 { .. } | Decoder::Decimal256 { .. } => numeric::to_text(raw),
        Decoder::Text | Decoder::Json => Some(String::from_utf8_lossy(raw).into_owned()),
        Decoder::Jsonb => raw
            .split_first()
            .map(|(_, text)| String::from_utf8_lossy(text).into_owned()),
        _ => None,
    };
    known.unwrap_or_else(|| {
        let mut hex = String::with_capacity(2 + 2 * raw.len());
        hex.push_str("\\x");
        for b in raw {
            let _ = write!(hex, "{b:02x}");
        }
        hex
    })
}

fn date(raw: &[u8]) -> std::result::Result<i32, String> {
    let days = i32::from_be_bytes(fixed(raw)?);
    if days == i32::MAX || days == i32::MIN {
        return Err("infinite date has no Arrow value; cast to text".into());
    }
    days.checked_add(PG_EPOCH_DAYS)
        .ok_or_else(|| format!("date {days} days from 2000-01-01 is out of the Arrow range"))
}

fn timestamp(raw: &[u8]) -> std::result::Result<i64, String> {
    let micros = i64::from_be_bytes(fixed(raw)?);
    if micros == i64::MAX || micros == i64::MIN {
        return Err("infinite timestamp has no Arrow value; cast to text".into());
    }
    micros
        .checked_add(PG_EPOCH_MICROS)
        .ok_or_else(|| format!("timestamp {micros} us from 2000-01-01 is out of the Arrow range"))
}

fn interval(raw: &[u8]) -> std::result::Result<IntervalMonthDayNano, String> {
    let b: [u8; 16] = fixed(raw)?;
    let micros = i64::from_be_bytes([b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7]]);
    let days = i32::from_be_bytes([b[8], b[9], b[10], b[11]]);
    let months = i32::from_be_bytes([b[12], b[13], b[14], b[15]]);
    let infinite = (months == i32::MAX && days == i32::MAX && micros == i64::MAX)
        || (months == i32::MIN && days == i32::MIN && micros == i64::MIN);
    if infinite {
        return Err("infinite interval has no Arrow value; cast to text".into());
    }
    let nanos = micros
        .checked_mul(1000)
        .ok_or_else(|| "interval time part exceeds the Arrow nanosecond range".to_string())?;
    Ok(IntervalMonthDayNano::new(months, days, nanos))
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use arrow_array::cast::AsArray;
    use arrow_array::types::{
        Date32Type, Decimal128Type, Decimal256Type, Float32Type, Float64Type, Int16Type, Int32Type,
        Int64Type, IntervalMonthDayNanoType, Time64MicrosecondType, TimestampMicrosecondType,
        UInt32Type,
    };
    use arrow_array::{Array, StringArray};

    /// Builds a binary COPY stream the way the server writes it.
    #[derive(Default)]
    pub(crate) struct Stream {
        pub(crate) bytes: Vec<u8>,
    }

    impl Stream {
        pub(crate) fn new() -> Self {
            let mut s = Self::default();
            s.bytes.extend_from_slice(SIGNATURE);
            s.bytes.extend_from_slice(&0u32.to_be_bytes());
            s.bytes.extend_from_slice(&0u32.to_be_bytes());
            s
        }
        pub(crate) fn row(&mut self, fields: &[Option<&[u8]>]) -> &mut Self {
            self.bytes
                .extend_from_slice(&i16::try_from(fields.len()).unwrap().to_be_bytes());
            for f in fields {
                match f {
                    None => self.bytes.extend_from_slice(&(-1i32).to_be_bytes()),
                    Some(v) => {
                        self.bytes
                            .extend_from_slice(&i32::try_from(v.len()).unwrap().to_be_bytes());
                        self.bytes.extend_from_slice(v);
                    }
                }
            }
            self
        }
        pub(crate) fn end(&mut self) -> Vec<u8> {
            self.bytes.extend_from_slice(&(-1i16).to_be_bytes());
            std::mem::take(&mut self.bytes)
        }
    }

    fn col(name: &str, decoder: Decoder) -> DecodeColumn {
        DecodeColumn {
            name: name.into(),
            decoder,
        }
    }

    /// Decodes `stream` fed in chunks of `chunk` bytes.
    pub(crate) fn decode_chunked(
        columns: &[DecodeColumn],
        limits: BatchLimits,
        stream: &[u8],
        chunk: usize,
    ) -> Result<Vec<RecordBatch>> {
        let mut d = CopyDecoder::new(columns, limits)?;
        let mut out = Vec::new();
        for c in stream.chunks(chunk.max(1)) {
            d.feed(Bytes::copy_from_slice(c));
            while let Some(b) = d.next_batch()? {
                out.push(b);
            }
        }
        while let Some(b) = d.finish()? {
            out.push(b);
        }
        Ok(out)
    }

    fn decode_all(columns: &[DecodeColumn], stream: &[u8]) -> Result<Vec<RecordBatch>> {
        decode_chunked(columns, BatchLimits::default(), stream, stream.len())
    }

    fn array_value(elem_oid: u32, lower: i32, elems: &[Option<&[u8]>]) -> Vec<u8> {
        let mut v = Vec::new();
        v.extend_from_slice(&1i32.to_be_bytes());
        v.extend_from_slice(&i32::from(elems.iter().any(Option::is_none)).to_be_bytes());
        v.extend_from_slice(&elem_oid.to_be_bytes());
        v.extend_from_slice(&i32::try_from(elems.len()).unwrap().to_be_bytes());
        v.extend_from_slice(&lower.to_be_bytes());
        for e in elems {
            match e {
                None => v.extend_from_slice(&(-1i32).to_be_bytes()),
                Some(x) => {
                    v.extend_from_slice(&i32::try_from(x.len()).unwrap().to_be_bytes());
                    v.extend_from_slice(x);
                }
            }
        }
        v
    }

    #[test]
    #[allow(clippy::too_many_lines)]
    fn decodes_every_scalar_type_and_nulls() {
        let columns = vec![
            col("b", Decoder::Bool),
            col("i2", Decoder::Int16),
            col("i4", Decoder::Int32),
            col("i8", Decoder::Int64),
            col("o", Decoder::Oid),
            col("f4", Decoder::Float32),
            col("f8", Decoder::Float64),
            col(
                "n",
                Decoder::Decimal128 {
                    precision: 10,
                    scale: 2,
                },
            ),
            col(
                "n256",
                Decoder::Decimal256 {
                    precision: 50,
                    scale: 0,
                },
            ),
            col("t", Decoder::Text),
            col("j", Decoder::Json),
            col("jb", Decoder::Jsonb),
            col("by", Decoder::Bytea),
            col("u", Decoder::Uuid),
            col("d", Decoder::Date),
            col("ts", Decoder::Timestamp),
            col("tz", Decoder::TimestampTz),
            col("tm", Decoder::Time),
            col("iv", Decoder::Interval),
        ];
        let uuid = [7u8; 16];
        let mut interval = Vec::new();
        interval.extend_from_slice(&3_600_000_001i64.to_be_bytes());
        interval.extend_from_slice(&2i32.to_be_bytes());
        interval.extend_from_slice(&(-14i32).to_be_bytes());
        let n = crate::numeric::tests::encode("-123.45");
        let big = crate::numeric::tests::encode("12345678901234567890123456789012345678901");
        let mut s = Stream::new();
        s.row(&[
            Some(&[1]),
            Some(&(-2i16).to_be_bytes()),
            Some(&i32::MIN.to_be_bytes()),
            Some(&i64::MAX.to_be_bytes()),
            Some(&u32::MAX.to_be_bytes()),
            Some(&f32::NAN.to_be_bytes()),
            Some(&f64::NEG_INFINITY.to_be_bytes()),
            Some(&n),
            Some(&big),
            Some("héllo".as_bytes()),
            Some(br#"{"a": 1}"#),
            Some(b"\x01{\"a\": 1}"),
            Some(&[0, 255, 10]),
            Some(&uuid),
            Some(&0i32.to_be_bytes()),
            Some(&0i64.to_be_bytes()),
            Some(&(-1i64).to_be_bytes()),
            Some(&86_399_999_999i64.to_be_bytes()),
            Some(&interval),
        ]);
        s.row(&[None; 19]);
        let batches = decode_all(&columns, &s.end()).unwrap();
        assert_eq!(batches.len(), 1);
        let b = &batches[0];
        assert_eq!(b.num_rows(), 2);
        for c in b.columns() {
            assert!(c.is_null(1), "{:?}", c.data_type());
            assert!(c.is_valid(0), "{:?}", c.data_type());
        }
        assert!(b.column(0).as_boolean().value(0));
        assert_eq!(b.column(1).as_primitive::<Int16Type>().value(0), -2);
        assert_eq!(b.column(2).as_primitive::<Int32Type>().value(0), i32::MIN);
        assert_eq!(b.column(3).as_primitive::<Int64Type>().value(0), i64::MAX);
        assert_eq!(b.column(4).as_primitive::<UInt32Type>().value(0), u32::MAX);
        assert!(b.column(5).as_primitive::<Float32Type>().value(0).is_nan());
        assert_eq!(
            b.column(6).as_primitive::<Float64Type>().value(0),
            f64::NEG_INFINITY
        );
        assert_eq!(
            b.column(7).as_primitive::<Decimal128Type>().value(0),
            -12_345
        );
        assert_eq!(
            b.column(8).as_primitive::<Decimal256Type>().value(0),
            i256::from_string("12345678901234567890123456789012345678901").unwrap()
        );
        assert_eq!(b.column(9).as_string::<i32>().value(0), "héllo");
        assert_eq!(b.column(10).as_string::<i32>().value(0), r#"{"a": 1}"#);
        assert_eq!(b.column(11).as_string::<i32>().value(0), r#"{"a": 1}"#);
        assert_eq!(b.column(12).as_binary::<i32>().value(0), &[0, 255, 10]);
        assert_eq!(b.column(13).as_fixed_size_binary().value(0), &uuid);
        assert_eq!(b.column(14).as_primitive::<Date32Type>().value(0), 10_957);
        assert_eq!(
            b.column(15)
                .as_primitive::<TimestampMicrosecondType>()
                .value(0),
            946_684_800_000_000
        );
        assert_eq!(
            b.column(16)
                .as_primitive::<TimestampMicrosecondType>()
                .value(0),
            946_684_799_999_999
        );
        assert_eq!(
            b.column(17)
                .as_primitive::<Time64MicrosecondType>()
                .value(0),
            86_399_999_999
        );
        assert_eq!(
            b.column(18)
                .as_primitive::<IntervalMonthDayNanoType>()
                .value(0),
            IntervalMonthDayNano::new(-14, 2, 3_600_000_001_000)
        );
        assert_eq!(
            b.schema().field(16).data_type(),
            &Decoder::TimestampTz.data_type()
        );
    }

    #[test]
    fn false_is_any_zero_byte() {
        let mut s = Stream::new();
        s.row(&[Some(&[0])]).row(&[Some(&[2])]);
        let b = &decode_all(&[col("b", Decoder::Bool)], &s.end()).unwrap()[0];
        assert!(!b.column(0).as_boolean().value(0));
        assert!(b.column(0).as_boolean().value(1));
    }

    #[test]
    fn every_chunk_boundary_gives_the_same_batches() {
        let columns = vec![
            col("id", Decoder::Int64),
            col("name", Decoder::Text),
            col(
                "tags",
                Decoder::Array {
                    element: Box::new(Decoder::Text),
                    element_oid: 25,
                },
            ),
        ];
        let mut s = Stream::new();
        for i in 0..7i64 {
            let name = format!("row {i}");
            let tags = array_value(25, 1, &[Some(b"x"), None, Some(name.as_bytes())]);
            s.row(&[Some(&i.to_be_bytes()), Some(name.as_bytes()), Some(&tags)]);
        }
        let stream = s.end();
        let limits = BatchLimits {
            rows: 3,
            bytes: 1 << 20,
            max_value_bytes: usize::MAX,
        };
        let want = decode_chunked(&columns, limits, &stream, stream.len()).unwrap();
        assert_eq!(
            want.iter().map(RecordBatch::num_rows).collect::<Vec<_>>(),
            vec![3, 3, 1]
        );
        for chunk in 1..stream.len() {
            let got = decode_chunked(&columns, limits, &stream, chunk).unwrap();
            assert_eq!(got, want, "chunk size {chunk}");
        }
    }

    #[test]
    fn a_batch_closes_at_its_byte_limit() {
        let mut s = Stream::new();
        let big = vec![b'a'; 1000];
        for _ in 0..5 {
            s.row(&[Some(&big)]);
        }
        let stream = s.end();
        // Each tuple is 2 + 4 + 1000 = 1006 bytes: the second reaches 2012,
        // which closes the batch at a limit of 2012 and of 2011.
        let limits = BatchLimits {
            rows: 100,
            bytes: 2012,
            max_value_bytes: usize::MAX,
        };
        let got = decode_chunked(&[col("t", Decoder::Text)], limits, &stream, 64).unwrap();
        assert_eq!(
            got.iter().map(RecordBatch::num_rows).collect::<Vec<_>>(),
            vec![2, 2, 1]
        );
        let limits = BatchLimits {
            rows: 100,
            bytes: 2011,
            max_value_bytes: usize::MAX,
        };
        let got = decode_chunked(&[col("t", Decoder::Text)], limits, &stream, 64).unwrap();
        assert_eq!(
            got.iter().map(RecordBatch::num_rows).collect::<Vec<_>>(),
            vec![2, 2, 1]
        );
        let limits = BatchLimits {
            rows: 100,
            bytes: 1,
            max_value_bytes: usize::MAX,
        };
        let got = decode_chunked(&[col("t", Decoder::Text)], limits, &stream, 64).unwrap();
        assert_eq!(got.len(), 5, "a tuple larger than the limit is a batch");
    }

    #[test]
    fn a_value_over_the_limit_fails_with_its_column_and_row_before_it_is_buffered() {
        let mut s = Stream::new();
        let (small, fits, over) = (vec![b'a'; 10], vec![b'b'; 1000], vec![b'b'; 1001]);
        s.row(&[Some(&small), Some(&fits)]);
        s.row(&[Some(&small), Some(&over)]);
        let stream = s.end();
        let cols = [col("small", Decoder::Text), col("big", Decoder::Text)];
        let limits = |max_value_bytes| BatchLimits {
            rows: 100,
            bytes: 1 << 20,
            max_value_bytes,
        };
        // At the limit a value passes.
        let got = decode_chunked(&cols, limits(1001), &stream, 64).unwrap();
        assert_eq!(got.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);
        let err = decode_chunked(&cols, limits(1000), &stream, 64).unwrap_err();
        assert!(
            matches!(&err, Error::Value { column, row: 1, reason }
                if column == "big" && reason.contains("1001 bytes") && reason.contains("1000 bytes")),
            "{err}"
        );
        // The length prefix is enough: the decoder refuses the value when
        // only its first bytes arrived.
        let mut d = CopyDecoder::new(&cols, limits(1000)).unwrap();
        let cut = stream.len() - 900;
        d.feed(Bytes::copy_from_slice(&stream[..cut]));
        let mut seen = None;
        loop {
            match d.next_batch() {
                Ok(Some(_)) => {}
                Ok(None) => break,
                Err(e) => {
                    seen = Some(e);
                    break;
                }
            }
        }
        assert!(matches!(seen, Some(Error::Value { .. })), "{seen:?}");
    }

    #[test]
    fn empty_streams_give_no_batch_and_zero_columns_give_rows() {
        let stream = Stream::new().end();
        assert_eq!(
            decode_all(&[col("a", Decoder::Int32)], &stream)
                .unwrap()
                .len(),
            0
        );
        let mut s = Stream::new();
        s.row(&[]).row(&[]);
        let b = decode_all(&[], &s.end()).unwrap();
        assert_eq!(b.len(), 1);
        assert_eq!(b[0].num_rows(), 2);
        assert_eq!(b[0].num_columns(), 0);
    }

    #[test]
    fn rows_count_across_batches() {
        let mut s = Stream::new();
        for i in 0..5i32 {
            s.row(&[Some(&i.to_be_bytes())]);
        }
        let stream = s.end();
        let mut d = CopyDecoder::new(
            &[col("a", Decoder::Int32)],
            BatchLimits {
                rows: 2,
                bytes: 1 << 20,
                max_value_bytes: usize::MAX,
            },
        )
        .unwrap();
        d.feed(Bytes::from(stream));
        let mut n = 0;
        while let Some(b) = d.next_batch().unwrap() {
            n += b.num_rows();
        }
        while let Some(b) = d.finish().unwrap() {
            n += b.num_rows();
        }
        assert_eq!(n, 5);
        assert_eq!(d.rows(), 5);
        assert!(format!("{d:?}").contains("rows_total: 5"));
        assert_eq!(d.schema().field(0).name(), "a");
    }

    #[test]
    fn finish_drains_every_batch_then_checks_the_trailer() {
        let limits = BatchLimits {
            rows: 2,
            bytes: 1 << 20,
            max_value_bytes: usize::MAX,
        };
        let mut s = Stream::new();
        s.row(&[Some(&1i32.to_be_bytes())])
            .row(&[Some(&2i32.to_be_bytes())])
            .row(&[Some(&3i32.to_be_bytes())]);
        let mut d = CopyDecoder::new(&[col("a", Decoder::Int32)], limits).unwrap();
        d.feed(Bytes::from(s.end()));
        assert_eq!(d.finish().unwrap().unwrap().num_rows(), 2);
        assert_eq!(d.finish().unwrap().unwrap().num_rows(), 1);
        assert!(d.finish().unwrap().is_none());
        assert!(d.finish().unwrap().is_none());
        // Without the trailer, the error comes once the batches are out.
        let mut s = Stream::new();
        s.row(&[Some(&1i32.to_be_bytes())])
            .row(&[Some(&2i32.to_be_bytes())])
            .row(&[Some(&3i32.to_be_bytes())]);
        let mut d = CopyDecoder::new(&[col("a", Decoder::Int32)], limits).unwrap();
        d.feed(Bytes::from(s.bytes));
        assert_eq!(d.finish().unwrap().unwrap().num_rows(), 2);
        assert!(d.finish().is_err());
    }

    #[test]
    fn a_header_arriving_in_pieces_waits_for_its_extension() {
        let mut v = SIGNATURE.to_vec();
        v.extend_from_slice(&0u32.to_be_bytes());
        v.extend_from_slice(&2u32.to_be_bytes());
        let mut d = CopyDecoder::new(&[col("a", Decoder::Int32)], BatchLimits::default()).unwrap();
        // Exactly the fixed header: the extension is still missing.
        d.feed(Bytes::from(v));
        assert!(d.next_batch().unwrap().is_none());
        assert_eq!(d.state, State::Header);
        d.feed(Bytes::from_static(b"x"));
        assert!(d.next_batch().unwrap().is_none());
        assert_eq!(d.state, State::Header);
        d.feed(Bytes::from_static(b"y"));
        assert!(d.next_batch().unwrap().is_none());
        assert_eq!(d.state, State::Tuples);
        // Exactly 19 bytes with no extension is a complete header.
        let mut v = SIGNATURE.to_vec();
        v.extend_from_slice(&[0; 8]);
        let mut d = CopyDecoder::new(&[], BatchLimits::default()).unwrap();
        d.feed(Bytes::from(v));
        assert!(d.next_batch().unwrap().is_none());
        assert_eq!(d.state, State::Tuples);
    }

    #[test]
    fn a_cut_tuple_followed_by_many_is_decoded_without_loss() {
        // The first chunk ends inside a tuple, the second holds the rest of
        // it and many more: they all go through the carry.
        let mut s = Stream::new();
        for i in 0..1000i32 {
            s.row(&[Some(&i.to_be_bytes())]);
        }
        let stream = s.end();
        let cut = HEADER_FIXED_LEN + 5;
        let mut d = CopyDecoder::new(&[col("a", Decoder::Int32)], BatchLimits::default()).unwrap();
        d.feed(Bytes::copy_from_slice(&stream[..cut]));
        assert!(d.next_batch().unwrap().is_none());
        // The cut tuple waits in place until more input comes.
        assert_eq!(d.pending.as_ref().map(|(c, off)| c.len() - off), Some(5));
        assert_eq!(d.carry.len(), 0);
        // The second chunk ends 3 bytes into another tuple: once the
        // decoder needs more input, the carry holds only those 3 bytes.
        let cut2 = stream.len() - 2 - 10 + 3;
        d.feed(Bytes::copy_from_slice(&stream[cut..cut2]));
        assert_eq!(d.carry.len(), cut2 - HEADER_FIXED_LEN);
        assert!(d.next_batch().unwrap().is_none());
        assert_eq!((d.carry.len(), d.carry_off), (3, 0));
        d.feed(Bytes::copy_from_slice(&stream[cut2..]));
        assert!(d.next_batch().unwrap().is_none());
        assert_eq!((d.carry.len(), d.carry_off), (0, 0));
        let b = d.finish().unwrap().unwrap();
        let a = b.column(0).as_primitive::<Int32Type>();
        assert_eq!(a.len(), 1000);
        assert!(a.values().iter().copied().eq(0..1000));
    }

    #[test]
    fn the_next_batch_reserves_the_value_bytes_of_the_last() {
        // Only variable length builders count value bytes: they size the
        // builders of the next batch.
        let mut text = ColumnBuilder::new(&Decoder::Text, 4, 0).unwrap();
        let mut jsonb = ColumnBuilder::new(&Decoder::Jsonb, 4, 0).unwrap();
        let mut bytea = ColumnBuilder::new(&Decoder::Bytea, 4, 0).unwrap();
        let mut int = ColumnBuilder::new(&Decoder::Int32, 4, 0).unwrap();
        for b in [&mut text, &mut bytea] {
            b.append(b"abc").unwrap();
            b.append(b"de").unwrap();
        }
        jsonb.append(b"\x01{}").unwrap();
        int.append(&7i32.to_be_bytes()).unwrap();
        assert_eq!(text.value_bytes(), 5);
        assert_eq!(bytea.value_bytes(), 5);
        assert_eq!(jsonb.value_bytes(), 2);
        assert_eq!(int.value_bytes(), 0);
    }

    #[test]
    fn a_chunk_ending_on_a_tuple_boundary_closes_the_batch() {
        let mut s = Stream::new();
        s.row(&[Some(&7i32.to_be_bytes())]);
        let stream = s.end();
        let limits = BatchLimits {
            rows: 1,
            ..BatchLimits::default()
        };
        let mut d = CopyDecoder::new(&[col("a", Decoder::Int32)], limits).unwrap();
        // Header plus one whole tuple: 2 count bytes, 4 length bytes, 4 value bytes.
        d.feed(Bytes::copy_from_slice(&stream[..HEADER_FIXED_LEN + 10]));
        let b = d.next_batch().unwrap().unwrap();
        assert_eq!(b.num_rows(), 1);
    }

    #[test]
    fn malformed_streams_are_protocol_errors() {
        let one = [col("a", Decoder::Int32)];
        let cases: Vec<(Vec<u8>, &str)> = vec![
            (b"PGCOPX\n\xff\r\n\0\0\0\0\0\0\0\0\0".to_vec(), "signature"),
            (
                {
                    let mut v = SIGNATURE.to_vec();
                    v.extend_from_slice(&FLAG_HAS_OIDS.to_be_bytes());
                    v.extend_from_slice(&0u32.to_be_bytes());
                    v
                },
                "OIDs",
            ),
            (
                {
                    let mut v = SIGNATURE.to_vec();
                    v.extend_from_slice(&(1u32 << 20).to_be_bytes());
                    v.extend_from_slice(&0u32.to_be_bytes());
                    v
                },
                "critical",
            ),
            (
                {
                    let mut s = Stream::new();
                    s.row(&[Some(&1i32.to_be_bytes()), None]);
                    s.end()
                },
                "2 fields",
            ),
            (
                {
                    let mut s = Stream::new();
                    s.bytes.extend_from_slice(&1i16.to_be_bytes());
                    s.bytes.extend_from_slice(&(-2i32).to_be_bytes());
                    s.end()
                },
                "field length -2",
            ),
            (
                {
                    let mut s = Stream::new();
                    s.row(&[Some(&1i32.to_be_bytes())]);
                    s.bytes
                },
                "before its end",
            ),
            (Stream::new().bytes, "before its end"),
            (b"PGC".to_vec(), "before its end"),
            (
                {
                    let mut v = Stream::new().end();
                    v.push(0);
                    v
                },
                "after the end",
            ),
        ];
        for (stream, want) in cases {
            for chunk in [1, 3, stream.len().max(1)] {
                let err = decode_chunked(&one, BatchLimits::default(), &stream, chunk).unwrap_err();
                assert!(
                    matches!(err, Error::Protocol(_)),
                    "{want}: {err:?} at chunk {chunk}"
                );
                assert!(err.to_string().contains(want), "{want}: {err}");
            }
        }
    }

    #[test]
    fn the_header_extension_is_skipped_and_flags_below_16_ignored() {
        let mut v = SIGNATURE.to_vec();
        v.extend_from_slice(&0x0000_ffffu32.to_be_bytes());
        v.extend_from_slice(&3u32.to_be_bytes());
        v.extend_from_slice(b"xyz");
        let mut s = Stream { bytes: v };
        s.row(&[Some(&5i32.to_be_bytes())]);
        let stream = s.end();
        for chunk in 1..stream.len() {
            let b = decode_chunked(
                &[col("a", Decoder::Int32)],
                BatchLimits::default(),
                &stream,
                chunk,
            )
            .unwrap();
            assert_eq!(b[0].column(0).as_primitive::<Int32Type>().value(0), 5);
        }
    }

    fn one_value_error(decoder: Decoder, raw: &[u8]) -> String {
        let mut s = Stream::new();
        s.row(&[Some(&0i32.to_be_bytes()), None]);
        s.row(&[Some(&1i32.to_be_bytes()), Some(raw)]);
        let err = decode_all(&[col("k", Decoder::Int32), col("v", decoder)], &s.end()).unwrap_err();
        match err {
            Error::Value {
                column,
                row,
                reason,
            } => {
                assert_eq!(column, "v");
                assert_eq!(row, 1);
                reason
            }
            other => panic!("not a value error: {other:?}"),
        }
    }

    #[test]
    fn values_the_type_cannot_hold_name_the_column_and_row() {
        let cases: Vec<(Decoder, Vec<u8>, &str)> = vec![
            (Decoder::Int32, vec![0, 1], "2 bytes, the type has 4"),
            (Decoder::Bool, vec![], "0 bytes, the type has 1"),
            (Decoder::Text, vec![0xff, 0xfe], "not valid UTF-8"),
            (Decoder::Json, vec![0xc3], "not valid UTF-8"),
            (Decoder::Jsonb, vec![2, b'{', b'}'], "version 2"),
            (Decoder::Jsonb, vec![], "empty"),
            (Decoder::Jsonb, vec![1, 0xff], "not valid UTF-8"),
            (Decoder::Uuid, vec![1; 15], "15 bytes"),
            (
                Decoder::Date,
                i32::MAX.to_be_bytes().to_vec(),
                "infinite date",
            ),
            (
                Decoder::Date,
                i32::MIN.to_be_bytes().to_vec(),
                "infinite date",
            ),
            (
                Decoder::Date,
                (i32::MAX - 1).to_be_bytes().to_vec(),
                "out of the Arrow range",
            ),
            (
                Decoder::Timestamp,
                i64::MAX.to_be_bytes().to_vec(),
                "infinite timestamp",
            ),
            (
                Decoder::TimestampTz,
                i64::MIN.to_be_bytes().to_vec(),
                "infinite timestamp",
            ),
            (
                Decoder::Timestamp,
                (i64::MAX - 1).to_be_bytes().to_vec(),
                "out of the Arrow range",
            ),
            (
                Decoder::Decimal128 {
                    precision: 4,
                    scale: 0,
                },
                crate::numeric::tests::encode("12345"),
                "more than the 4 digits",
            ),
            (
                Decoder::Decimal256 {
                    precision: 40,
                    scale: 0,
                },
                crate::numeric::tests::encode("1.5"),
                "fractional digits",
            ),
        ];
        for (decoder, raw, want) in cases {
            let reason = one_value_error(decoder.clone(), &raw);
            assert!(reason.contains(want), "{decoder:?}: {reason}");
        }
    }

    #[test]
    fn interval_edges() {
        let enc = |micros: i64, days: i32, months: i32| {
            let mut v = micros.to_be_bytes().to_vec();
            v.extend_from_slice(&days.to_be_bytes());
            v.extend_from_slice(&months.to_be_bytes());
            v
        };
        assert!(
            one_value_error(Decoder::Interval, &enc(i64::MAX, i32::MAX, i32::MAX))
                .contains("infinite interval")
        );
        assert!(
            one_value_error(Decoder::Interval, &enc(i64::MIN, i32::MIN, i32::MIN))
                .contains("infinite interval")
        );
        assert!(one_value_error(Decoder::Interval, &enc(i64::MAX, 0, 0)).contains("nanosecond"));
        assert!(one_value_error(Decoder::Interval, &[0; 15]).contains("15 bytes"));
        // Only one of the three at its extreme is a finite interval.
        let mut s = Stream::new();
        s.row(&[Some(&enc(0, i32::MAX, i32::MAX))])
            .row(&[Some(&enc(0, i32::MIN, 0))])
            .row(&[Some(&enc(1, i32::MIN, i32::MIN))]);
        let b = &decode_all(&[col("i", Decoder::Interval)], &s.end()).unwrap()[0];
        let a = b.column(0).as_primitive::<IntervalMonthDayNanoType>();
        assert_eq!(a.value(0), IntervalMonthDayNano::new(i32::MAX, i32::MAX, 0));
        assert_eq!(a.value(1), IntervalMonthDayNano::new(0, i32::MIN, 0));
        assert_eq!(
            a.value(2),
            IntervalMonthDayNano::new(i32::MIN, i32::MIN, 1000)
        );
    }

    /// Decodes `stream` with a rescue column, in chunks of 7 bytes.
    fn decode_rescued(
        columns: &[DecodeColumn],
        stream: &[u8],
    ) -> (RecordBatch, Vec<(String, u64)>) {
        let mut d = CopyDecoder::new(columns, BatchLimits::default())
            .unwrap()
            .with_rescue();
        let mut out = Vec::new();
        for c in stream.chunks(7) {
            d.feed(Bytes::copy_from_slice(c));
            while let Some(b) = d.next_batch().unwrap() {
                out.push(b);
            }
        }
        while let Some(b) = d.finish().unwrap() {
            out.push(b);
        }
        // Few rows: one batch.
        assert_eq!(out.len(), 1);
        (out.remove(0), d.rescued())
    }

    #[test]
    fn a_rescued_value_leaves_a_null_and_its_text() {
        let cases: Vec<(Decoder, Vec<u8>, &str)> = vec![
            (Decoder::Date, i32::MAX.to_be_bytes().to_vec(), "infinity"),
            (Decoder::Date, i32::MIN.to_be_bytes().to_vec(), "-infinity"),
            (
                Decoder::Date,
                (i32::MAX - 1).to_be_bytes().to_vec(),
                r"\x7ffffffe",
            ),
            (
                Decoder::Timestamp,
                i64::MAX.to_be_bytes().to_vec(),
                "infinity",
            ),
            (
                Decoder::TimestampTz,
                i64::MIN.to_be_bytes().to_vec(),
                "-infinity",
            ),
            (
                Decoder::Timestamp,
                (i64::MAX - 1).to_be_bytes().to_vec(),
                r"\x7ffffffffffffffe",
            ),
            (
                Decoder::Interval,
                [
                    i64::MAX.to_be_bytes().as_slice(),
                    &i32::MAX.to_be_bytes(),
                    &i32::MAX.to_be_bytes(),
                ]
                .concat(),
                "infinity",
            ),
            (
                Decoder::Interval,
                [
                    i64::MIN.to_be_bytes().as_slice(),
                    &i32::MIN.to_be_bytes(),
                    &i32::MIN.to_be_bytes(),
                ]
                .concat(),
                "-infinity",
            ),
            (Decoder::Interval, vec![1, 2], r"\x0102"),
            (
                Decoder::Decimal128 {
                    precision: 4,
                    scale: 0,
                },
                crate::numeric::tests::encode("12345"),
                "12345",
            ),
            (
                Decoder::Decimal256 {
                    precision: 40,
                    scale: 0,
                },
                crate::numeric::tests::encode("1.5"),
                "1.5",
            ),
            (Decoder::Text, vec![b'a', 0xff], "a\u{fffd}"),
            (Decoder::Json, vec![0xc3], "\u{fffd}"),
            (Decoder::Jsonb, vec![2, b'{', b'}'], "{}"),
            (Decoder::Jsonb, vec![], r"\x"),
            (Decoder::Uuid, vec![0xab; 3], r"\xababab"),
            (Decoder::Int32, vec![0, 1], r"\x0001"),
        ];
        for (decoder, raw, want) in cases {
            let mut s = Stream::new();
            s.row(&[Some(&0i32.to_be_bytes()), Some(&raw)]);
            s.row(&[Some(&1i32.to_be_bytes()), None]);
            let columns = [col("k", Decoder::Int32), col("v", decoder.clone())];
            let (b, counts) = decode_rescued(&columns, &s.end());
            assert_eq!(b.num_rows(), 2, "{decoder:?}");
            assert_eq!(b.schema().field(2).name(), RESCUED_DATA);
            assert!(
                b.column(1).is_null(0) && b.column(1).is_null(1),
                "{decoder:?}"
            );
            let rescued = b.column(2).as_string::<i32>();
            let json: serde_json::Value = serde_json::from_str(rescued.value(0)).unwrap();
            assert_eq!(json, serde_json::json!({"v": want}), "{decoder:?}");
            assert!(
                rescued.is_null(1),
                "a row with no bad value rescues nothing"
            );
            assert_eq!(counts, vec![("v".to_owned(), 1)]);
        }
    }

    #[test]
    fn a_rescued_array_is_a_null_slot_and_the_next_rows_stay_aligned() {
        let one = 1i32.to_be_bytes();
        let two = 2i32.to_be_bytes();
        let mut s = Stream::new();
        s.row(&[Some(&array_value(23, 1, &[Some(&one)]))]);
        // The second element fails after the first was appended.
        s.row(&[Some(&array_value(
            23,
            1,
            &[Some(&one), Some(&[0, 1]), Some(&two)],
        ))]);
        s.row(&[Some(&array_value(23, 1, &[Some(&two), None]))]);
        // A header the list refuses before any element.
        s.row(&[Some(&array_value(23, 0, &[Some(&one)]))]);
        // A null element, then one that fails, then a good row.
        s.row(&[Some(&array_value(23, 1, &[None, Some(&[0, 1])]))]);
        s.row(&[Some(&array_value(23, 1, &[Some(&one), Some(&two)]))]);
        let (b, counts) = decode_rescued(&list_column(), &s.end());
        let list = b.column(0).as_list::<i32>();
        assert_eq!(list.len(), 6);
        let values = |i: usize| -> Vec<Option<i32>> {
            list.value(i).as_primitive::<Int32Type>().iter().collect()
        };
        assert_eq!(values(0), vec![Some(1)]);
        assert!(list.is_null(1) && list.is_null(3));
        assert_eq!(values(2), vec![Some(2), None]);
        assert!(list.is_null(4));
        assert_eq!(values(5), vec![Some(1), Some(2)]);
        let rescued = b.column(1).as_string::<i32>();
        assert!(rescued.is_null(0) && rescued.is_null(2));
        assert!(
            rescued.value(1).starts_with(r#"{"a":"\\x"#),
            "{}",
            rescued.value(1)
        );
        assert_eq!(counts, vec![("a".to_owned(), 3)]);
    }

    fn list_column() -> Vec<DecodeColumn> {
        vec![col(
            "a",
            Decoder::Array {
                element: Box::new(Decoder::Int32),
                element_oid: 23,
            },
        )]
    }

    #[test]
    fn arrays_become_lists_with_nulls_at_both_levels() {
        let one = 1i32.to_be_bytes();
        let two = 2i32.to_be_bytes();
        let mut empty = Vec::new();
        empty.extend_from_slice(&0i32.to_be_bytes());
        empty.extend_from_slice(&0i32.to_be_bytes());
        empty.extend_from_slice(&23u32.to_be_bytes());
        let mut s = Stream::new();
        s.row(&[Some(&array_value(23, 1, &[Some(&one), None, Some(&two)]))])
            .row(&[None])
            .row(&[Some(&empty)])
            .row(&[Some(&array_value(23, 1, &[Some(&two)]))]);
        let stream = s.end();
        let batches = decode_chunked(
            &list_column(),
            BatchLimits {
                rows: 2,
                bytes: 1 << 20,
                max_value_bytes: usize::MAX,
            },
            &stream,
            7,
        )
        .unwrap();
        assert_eq!(batches.len(), 2);
        let first = batches[0].column(0).as_list::<i32>();
        assert_eq!(first.value_offsets(), &[0, 3, 3]);
        assert!(first.is_null(1));
        let items = first.value(0);
        let items = items.as_primitive::<Int32Type>();
        assert_eq!(items.len(), 3);
        assert_eq!(items.value(0), 1);
        assert!(items.is_null(1));
        assert_eq!(items.value(2), 2);
        // Offsets restart in the second batch.
        let second = batches[1].column(0).as_list::<i32>();
        assert_eq!(second.value_offsets(), &[0, 0, 1]);
        assert!(second.is_valid(0));
        assert_eq!(second.value(0).len(), 0);
        assert_eq!(second.value(1).as_primitive::<Int32Type>().value(0), 2);
    }

    #[test]
    fn text_arrays_keep_their_values() {
        let cols = vec![col(
            "a",
            Decoder::Array {
                element: Box::new(Decoder::Text),
                element_oid: 25,
            },
        )];
        let mut s = Stream::new();
        s.row(&[Some(&array_value(
            25,
            1,
            &[Some(b"x"), Some(b""), None, Some(b"yz")],
        ))]);
        let b = &decode_all(&cols, &s.end()).unwrap()[0];
        let l = b.column(0).as_list::<i32>();
        let v = l.value(0);
        let v: &StringArray = v.as_string::<i32>();
        assert_eq!(v.value(0), "x");
        assert!(v.is_valid(1), "an empty string element is not null");
        assert_eq!(v.value(1), "");
        assert!(v.is_null(2));
        assert_eq!(v.value(3), "yz");
    }

    #[test]
    fn arrays_arrow_cannot_hold_are_value_errors() {
        let elem = 1i32.to_be_bytes();
        let cases: Vec<(Vec<u8>, &str)> = vec![
            (array_value(23, 0, &[Some(&elem)]), "lower bound 0"),
            (array_value(20, 1, &[Some(&elem)]), "type OID 20"),
            (
                {
                    let mut v = array_value(23, 1, &[Some(&elem)]);
                    v[0..4].copy_from_slice(&2i32.to_be_bytes());
                    v
                },
                "2 dimensions",
            ),
            (vec![0; 8], "truncated"),
            (
                {
                    let mut v = array_value(23, 1, &[]);
                    v.truncate(16);
                    v
                },
                "dimension is truncated",
            ),
            (
                {
                    let mut v = array_value(23, 1, &[Some(&elem)]);
                    v.truncate(v.len() - 1);
                    v
                },
                "element is truncated",
            ),
            (
                {
                    let mut v = array_value(23, 1, &[Some(&elem)]);
                    v[12..16].copy_from_slice(&2i32.to_be_bytes());
                    v
                },
                "element is truncated",
            ),
            (
                {
                    let mut v = array_value(23, 1, &[Some(&elem)]);
                    v.push(0);
                    v
                },
                "1 bytes after its elements",
            ),
            (
                {
                    let mut v = array_value(23, 1, &[]);
                    v[12..16].copy_from_slice(&(-1i32).to_be_bytes());
                    v
                },
                "array length -1",
            ),
            (
                array_value(23, 1, &[Some(&[0, 0])]),
                "array element: value of 2 bytes",
            ),
            (
                {
                    let mut v = array_value(23, 1, &[Some(&elem)]);
                    v[20..24].copy_from_slice(&(-2i32).to_be_bytes());
                    v
                },
                "array element length -2",
            ),
        ];
        for (raw, want) in cases {
            let reason = one_value_error(list_column()[0].decoder.clone(), &raw);
            assert!(reason.contains(want), "{want}: {reason}");
        }
    }

    #[test]
    fn a_schema_with_the_same_fields_replaces_the_decoders() {
        use arrow_schema::{DataType, Field};
        let d = || CopyDecoder::new(&[col("a", Decoder::Int32)], BatchLimits::default()).unwrap();
        let tagged = Field::new("a", DataType::Int32, true)
            .with_metadata(std::collections::HashMap::from([("k".into(), "v".into())]));
        let ok = d()
            .with_schema(Arc::new(Schema::new(vec![tagged])))
            .unwrap();
        assert_eq!(ok.schema.field(0).metadata()["k"], "v");
        for other in [
            vec![Field::new("b", DataType::Int32, true)],
            vec![Field::new("a", DataType::Int64, true)],
            vec![Field::new("a", DataType::Int32, false)],
            vec![],
        ] {
            assert!(d().with_schema(Arc::new(Schema::new(other))).is_err());
        }
    }

    #[test]
    fn zero_limits_are_refused() {
        assert!(
            CopyDecoder::new(
                &[],
                BatchLimits {
                    rows: 0,
                    bytes: 1,
                    max_value_bytes: usize::MAX
                }
            )
            .is_err()
        );
        assert!(
            CopyDecoder::new(
                &[],
                BatchLimits {
                    rows: 1,
                    bytes: 0,
                    max_value_bytes: usize::MAX
                }
            )
            .is_err()
        );
        assert!(
            CopyDecoder::new(
                &[col(
                    "n",
                    Decoder::Decimal128 {
                        precision: 0,
                        scale: 0
                    }
                )],
                BatchLimits::default()
            )
            .is_err()
        );
    }

    #[test]
    fn a_chunk_fed_before_draining_is_decoded_in_order() {
        let mut s = Stream::new();
        s.row(&[Some(&1i32.to_be_bytes())])
            .row(&[Some(&2i32.to_be_bytes())])
            .row(&[Some(&3i32.to_be_bytes())]);
        let stream = s.end();
        let (a, b) = stream.split_at(stream.len() / 2 + 3);
        let mut d = CopyDecoder::new(
            &[col("a", Decoder::Int32)],
            BatchLimits {
                rows: 1,
                bytes: 1 << 20,
                max_value_bytes: usize::MAX,
            },
        )
        .unwrap();
        d.feed(Bytes::copy_from_slice(a));
        // Feed the second half before asking for any batch.
        d.feed(Bytes::copy_from_slice(b));
        let mut got = Vec::new();
        while let Some(batch) = d.next_batch().unwrap() {
            got.push(batch.column(0).as_primitive::<Int32Type>().value(0));
        }
        assert!(d.finish().unwrap().is_none());
        assert_eq!(got, vec![1, 2, 3]);
    }
}
