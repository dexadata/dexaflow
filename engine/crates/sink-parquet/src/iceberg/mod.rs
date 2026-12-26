//! The Iceberg table (format version 2) the sink publishes: its schema,
//! the statistics of its files, its Avro manifests and its metadata.

pub(crate) mod avro;
pub(crate) mod metadata;
pub(crate) mod schema;
pub(crate) mod stats;
