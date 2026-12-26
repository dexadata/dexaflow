//! The first sink of Dexa Engine: Parquet files on object storage
//! (ADR 0127 consequences, ADR 0129 item 8).
//!
//! Its class is *idempotent* for every load mode: each data task attempt
//! writes under its own prefix, the publish is one manifest per generation
//! written create only, and the log entry that points to it is created only
//! if absent. Readers that follow the log ([`ParquetSink::visible_files`])
//! see exactly the published generations. A reader that lists the prefix
//! sees orphans and files of unpublished generations as well.

mod layout;
mod sink;
mod writer;

pub use sink::{Clock, DEFAULT_RETENTION, MIN_RETENTION, ParquetSink};
pub use writer::{Codec, ParquetWriter, WriterOptions};
