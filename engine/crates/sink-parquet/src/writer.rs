//! The writer of one data task attempt: Parquet files rolled at a target
//! size, uploaded in parts with bounded concurrency, each one checksummed
//! as its bytes go out, and a done marker as the last act.

use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use bytes::Bytes;
use dexaflow_engine_core::{
    Attempt, DoneMarker, Error, FORMAT, Generation, StagedFile, StagedWriter, Step, StepObserver,
    StreamRef, schema_fingerprint,
};
use futures::future::BoxFuture;
use object_store::{ObjectStore, ObjectStoreExt, PutMode, PutOptions, WriteMultipart};
use parquet::arrow::AsyncArrowWriter;
use parquet::arrow::async_writer::AsyncFileWriter;
use parquet::basic::{Compression, ZstdLevel};
use parquet::errors::ParquetError;
use parquet::file::properties::WriterProperties;

use crate::iceberg::{schema::TableSchema, stats};
use crate::layout::Layout;

/// The compression codec of written files.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Codec {
    /// Snappy: the cheapest CPU among codecs every Parquet reader supports.
    Snappy,
    /// Zstandard at a level: smaller files for more CPU.
    Zstd(i32),
    /// No compression.
    None,
}

/// How a data task writes its files.
///
/// The defaults favor CPU over file size (ADR 0126 measurements): Snappy,
/// large files, and row groups capped in bytes so the memory one writer
/// holds stays bounded whatever the row width.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WriterOptions {
    /// A file is finished once it reaches this many bytes (row groups are
    /// never split, so a file may pass it by up to one row group).
    pub target_file_bytes: u64,
    /// Upper bound of one row group in memory before it is flushed.
    pub max_row_group_bytes: usize,
    /// Compression codec.
    pub codec: Codec,
    /// Size of one upload part.
    pub upload_part_bytes: usize,
    /// Upload parts in flight at once per file.
    pub upload_concurrency: usize,
}

impl Default for WriterOptions {
    fn default() -> Self {
        Self {
            target_file_bytes: 256 * 1024 * 1024,
            max_row_group_bytes: 64 * 1024 * 1024,
            codec: Codec::Snappy,
            upload_part_bytes: 8 * 1024 * 1024,
            upload_concurrency: 4,
        }
    }
}

impl WriterOptions {
    /// The upper bound, in bytes, of what one writer holds in memory: one
    /// row group being built plus the upload parts in flight and the one
    /// being filled.
    #[must_use]
    pub fn memory_bound(&self) -> u64 {
        let parts = self
            .upload_part_bytes
            .saturating_mul(self.upload_concurrency.saturating_add(1));
        u64::try_from(self.max_row_group_bytes.saturating_add(parts)).unwrap_or(u64::MAX)
    }

    pub(crate) fn properties(&self) -> Result<WriterProperties, Error> {
        let compression = match self.codec {
            Codec::Snappy => Compression::SNAPPY,
            Codec::None => Compression::UNCOMPRESSED,
            Codec::Zstd(level) => Compression::ZSTD(
                ZstdLevel::try_new(level)
                    .map_err(|e| Error::Invalid(format!("zstd level: {e}")))?,
            ),
        };
        Ok(WriterProperties::builder()
            .set_compression(compression)
            .set_max_row_group_bytes(Some(self.max_row_group_bytes))
            .set_created_by(format!("dexaflow-engine {}", env!("CARGO_PKG_VERSION")))
            .build())
    }
}

fn external(e: object_store::Error) -> ParquetError {
    ParquetError::External(Box::new(e))
}

/// An upload that hashes and counts the bytes it sends.
struct HashingUpload {
    upload: Option<WriteMultipart>,
    crc: u32,
    bytes: u64,
    concurrency: usize,
}

impl HashingUpload {
    async fn abort(&mut self) {
        if let Some(u) = self.upload.take() {
            // Best effort: an upload left behind expires by bucket lifecycle
            // (ADR 0127 item 12).
            let _ = u.abort().await;
        }
    }
}

impl AsyncFileWriter for HashingUpload {
    fn write(&mut self, bs: Bytes) -> BoxFuture<'_, parquet::errors::Result<()>> {
        Box::pin(async move {
            let concurrency = self.concurrency;
            let upload = self
                .upload
                .as_mut()
                .ok_or_else(|| ParquetError::General("write after complete".to_owned()))?;
            upload
                .wait_for_capacity(concurrency)
                .await
                .map_err(external)?;
            self.crc = crc32c::crc32c_append(self.crc, &bs);
            self.bytes += bs.len() as u64;
            upload.put(bs);
            Ok(())
        })
    }

    fn complete(&mut self) -> BoxFuture<'_, parquet::errors::Result<()>> {
        Box::pin(async move {
            let upload = self
                .upload
                .take()
                .ok_or_else(|| ParquetError::General("complete called twice".to_owned()))?;
            upload.finish().await.map_err(external)?;
            Ok(())
        })
    }
}

struct Current {
    writer: AsyncArrowWriter<HashingUpload>,
    rel: String,
    rows: u64,
}

/// The [`StagedWriter`] of the Parquet sink.
pub struct ParquetWriter {
    store: Arc<dyn ObjectStore>,
    layout: Layout,
    options: WriterOptions,
    properties: WriterProperties,
    observer: Arc<dyn StepObserver>,
    stream: StreamRef,
    generation: Generation,
    attempt: Attempt,
    dir: String,
    schema: SchemaRef,
    stamped: SchemaRef,
    table: TableSchema,
    table_json: String,
    fingerprint: String,
    current: Option<Current>,
    files: Vec<StagedFile>,
    batches: u64,
}

pub(crate) struct WriterParts {
    pub(crate) store: Arc<dyn ObjectStore>,
    pub(crate) layout: Layout,
    pub(crate) options: WriterOptions,
    pub(crate) observer: Arc<dyn StepObserver>,
}

impl ParquetWriter {
    pub(crate) fn new(
        parts: WriterParts,
        stream: &StreamRef,
        generation: &Generation,
        attempt: &Attempt,
        schema: SchemaRef,
    ) -> Result<Self, Error> {
        let properties = parts.options.properties()?;
        let (table, stamped) = TableSchema::of(&schema)?;
        let table_json = table.to_json()?;
        Ok(Self {
            store: parts.store,
            layout: parts.layout,
            properties,
            options: parts.options,
            observer: parts.observer,
            stream: stream.clone(),
            generation: generation.clone(),
            attempt: attempt.clone(),
            dir: Layout::attempt_dir(generation, attempt),
            fingerprint: schema_fingerprint(&schema),
            schema,
            stamped,
            table,
            table_json,
            current: None,
            files: Vec::new(),
            batches: 0,
        })
    }

    async fn start_file(&mut self) -> Result<Current, Error> {
        let rel = Layout::part(&self.dir, self.files.len());
        let upload = self
            .store
            .put_multipart(&self.layout.abs(&rel)?)
            .await
            .map_err(Error::store)?;
        let sink = HashingUpload {
            upload: Some(WriteMultipart::new_with_chunk_size(
                upload,
                self.options.upload_part_bytes,
            )),
            crc: 0,
            bytes: 0,
            concurrency: self.options.upload_concurrency,
        };
        let writer = AsyncArrowWriter::try_new(
            sink,
            Arc::clone(&self.stamped),
            Some(self.properties.clone()),
        )
        .map_err(Error::store)?;
        Ok(Current {
            writer,
            rel,
            rows: 0,
        })
    }

    async fn finish_file(&mut self) -> Result<(), Error> {
        let Some(mut cur) = self.current.take() else {
            return Ok(());
        };
        let meta = cur.writer.finish().await.map_err(Error::store)?;
        let upload = cur.writer.into_inner();
        self.files.push(StagedFile {
            path: cur.rel,
            rows: cur.rows,
            bytes: upload.bytes,
            crc32c: upload.crc,
            columns: stats::of(&meta, &self.table),
        });
        self.observer
            .reached(Step::FileFinished(self.files.len() as u64 - 1));
        Ok(())
    }
}

impl StagedWriter for ParquetWriter {
    async fn write(&mut self, batch: &RecordBatch) -> Result<(), Error> {
        if batch.schema().fields() != self.schema.fields() {
            return Err(Error::SchemaMismatch(format!(
                "batch has fields {:?}, the plan fixed {:?}",
                batch.schema().fields(),
                self.schema.fields()
            )));
        }
        if batch.num_rows() == 0 {
            return Ok(());
        }
        let mut cur = match self.current.take() {
            Some(c) => c,
            None => self.start_file().await?,
        };
        let stamped = widen(&self.stamped, batch)?;
        cur.writer.write(&stamped).await.map_err(Error::store)?;
        cur.rows += batch.num_rows() as u64;
        let size = cur.writer.bytes_written() as u64 + cur.writer.in_progress_size() as u64;
        self.current = Some(cur);
        self.observer.reached(Step::BatchWritten(self.batches));
        self.batches += 1;
        if size >= self.options.target_file_bytes {
            self.finish_file().await?;
        }
        Ok(())
    }

    async fn prepare(mut self) -> Result<String, Error> {
        self.finish_file().await?;
        let marker = DoneMarker {
            format: FORMAT,
            stream: self.stream.clone(),
            generation: self.generation.clone(),
            attempt: self.attempt.clone(),
            schema: self.fingerprint.clone(),
            table_schema: self.table_json.clone(),
            files: std::mem::take(&mut self.files),
        };
        let body = serde_json::to_vec(&marker).map_err(|e| Error::Invalid(e.to_string()))?;
        let rel = Layout::marker(&self.dir);
        self.store
            .put_opts(
                &self.layout.abs(&rel)?,
                body.into(),
                PutOptions::from(PutMode::Create),
            )
            .await
            .map_err(Error::store)?;
        self.observer.reached(Step::MarkerWritten);
        Ok(rel)
    }

    async fn abort(mut self) {
        if let Some(cur) = self.current.take() {
            let mut upload = cur.writer.into_inner();
            upload.abort().await;
        }
        for f in std::mem::take(&mut self.files) {
            if let Ok(p) = self.layout.abs(&f.path) {
                let _ = self.store.delete(&p).await;
            }
        }
    }
}

/// The options of the widening cast: checked, so a value the wider type
/// cannot hold is an error, never a null.
fn checked_cast() -> arrow_cast::CastOptions<'static> {
    arrow_cast::CastOptions {
        safe: false,
        ..arrow_cast::CastOptions::default()
    }
}

/// `batch` as the sink writes it: each column cast to its field's type in
/// `stamped` where the sink widens it. The cast is checked: a value the
/// wider type cannot hold fails the write instead of wrapping or turning
/// into a null (none can, for the widenings of the type table).
fn widen(stamped: &SchemaRef, batch: &RecordBatch) -> Result<RecordBatch, Error> {
    let options = checked_cast();
    let columns = batch
        .columns()
        .iter()
        .zip(stamped.fields())
        .map(|(c, f)| {
            if c.data_type() == f.data_type() {
                Ok(Arc::clone(c))
            } else {
                arrow_cast::cast_with_options(c, f.data_type(), &options).map_err(|e| {
                    Error::SchemaMismatch(format!(
                        "column {}: {} does not widen to {}: {e}",
                        f.name(),
                        c.data_type(),
                        f.data_type()
                    ))
                })
            }
        })
        .collect::<Result<Vec<_>, _>>()?;
    RecordBatch::try_new(Arc::clone(stamped), columns)
        .map_err(|e| Error::SchemaMismatch(e.to_string()))
}

#[cfg(test)]
mod cast_tests {
    /// The widenings of the type table hold every value, so no test of a
    /// real batch can tell a checked cast from a lax one; the options say
    /// it, for a future widening that could overflow.
    #[test]
    fn the_widening_cast_is_checked() {
        assert!(!super::checked_cast().safe);
    }
}
