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
//!
//! # Readers
//!
//! - A reader given the table location reads `metadata/version-hint.text`.
//!   The hint is written after each publish and may lag one when a commit
//!   is killed in between; the next status check, commit or plan of the
//!   stream repairs it, so it never stays behind past the next run.
//! - A reader given the current metadata file sees exactly that snapshot.
//! - A reader pinned to one metadata file, such as an external table
//!   created from a file path, must be repointed after every publish, and
//!   breaks once the sweep removes that file (after the retention).
//! - A reader that opens tables through an Iceberg REST catalog sees each
//!   publish as soon as it commits, when the sink is given that catalog
//!   ([`ParquetSink::with_catalog`]): the catalog is then the only
//!   pointer, and the sink writes neither metadata files nor the hint.

mod catalog;
mod iceberg;
mod layout;
mod pointer;
mod profile;
mod sigv4;
mod sink;
mod staging;
mod stream_head;
mod vended;
mod writer;

pub use catalog::{CatalogAuth, CatalogConfig, Maintenance, TableLocation};
pub use profile::{AuthKind, CatalogKind, DeleteKind, IdentifierCase, LocationRule, Profile};
pub use sink::{Clock, DEFAULT_RETENTION, EndpointCheck, MIN_RETENTION, ParquetSink, TableFile};
pub use staging::ParquetStaging;
pub use stream_head::ObjectStreamHead;
pub use writer::{Codec, ParquetWriter, WriterOptions};
