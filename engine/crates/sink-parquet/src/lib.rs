//! The first sink of Dexa Engine: Parquet files on object storage,
//! published as an Apache Iceberg table, format version 2 (ADR 0127
//! consequences, ADR 0129 item 8).
//!
//! Its class is *idempotent* for every load mode: each data task attempt
//! writes under its own prefix, the publish is one manifest per generation
//! written create only, and the table metadata version that names the new
//! snapshot is created only if absent. Iceberg readers given the table
//! location or its current metadata file see exactly the published
//! generations. A reader that lists the prefix sees orphans and files of
//! unpublished generations as well.
//!
//! The sink writes the subset of Iceberg it needs itself: unpartitioned
//! tables of primitive columns, append and full replace, snapshot expiry
//! and manifest merge.

mod iceberg;
mod layout;
mod pointer;
mod sink;
mod writer;

pub use sink::{Clock, DEFAULT_RETENTION, MIN_RETENTION, ParquetSink, TableFile};
pub use writer::{Codec, ParquetWriter, WriterOptions};
