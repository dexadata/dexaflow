//! The BigQuery source of Dexa Engine (ADR 0128, ADR 0129).
//!
//! It reads a table through the BigQuery Storage Read API, in Arrow, over
//! gRPC:
//!
//! - **One snapshot per plan.** The plan task creates one read session at a
//!   fixed snapshot time, with the stream's columns and its window pushed
//!   down as the session's selected fields and row restriction. The
//!   session's streams are the splits, so every data task and every retry
//!   reads the same rows ([`dexaflow_engine_core::ViewKind::BoundedWindow`])
//!   and the splits may spread over data tasks.
//! - **A retry rereads its stream.** A data task's retry reads its streams
//!   again from offset 0. A transient failure inside a stream reopens it at
//!   the row offset reached, up to [`MAX_STREAM_RETRIES`] times. A session
//!   expires six hours after the plan made it: a data task that opens it
//!   with less than [`Limits::min_session_left`] left, or reads it after,
//!   fails, and the next run plans again from the stored cursor, which did
//!   not move.
//! - **Incremental reads by time.** An incremental stream names a
//!   `TIMESTAMP` or `DATE` cursor column. A run reads the rows above the
//!   stored bound and at or below the snapshot time minus the safety lag
//!   (for a date: the last day that had ended by then), so no query runs to
//!   find the bound. A row written later with a cursor value at or below a
//!   bound already stored is never read: the lag must cover how late rows
//!   arrive. Updates are seen only when they move the cursor, deletes never;
//!   change history (APPENDS, CHANGES) is the change source for those.
//!   Rows whose cursor is NULL are never read incrementally.
//! - **Types.** See [`types`]: the types every sink writes pass through,
//!   the others become text unless the stream refuses them.
//! - **Cost.** A read session bills the bytes it scans, which the plan's
//!   estimate carries: US$ 1.10 per TiB on demand, after 300 TiB per month
//!   free per billing account. Reading from a region to another or out of
//!   Google Cloud adds transfer charges; the Arrow buffers come compressed
//!   with ZSTD. [`ReadStats`] counts what each session read.
//! - **Credentials.** The connection's Google credentials, the same
//!   provider the Cloud Storage client and the BigQuery sink use.
//! - **Memory.** The service decides how many rows a response carries, up
//!   to 128 MiB, and no field of the API asks for smaller ones, so a data
//!   task's read memory is shared out by [`ReadMemory`]: at most its
//!   `reads` streams at once, and a response larger than a read holds, as
//!   sent or once decoded, fails with its size before it is decompressed.
//!
//! The stream dispatch of the engine reads it for a Google Cloud
//! connection. Experimental, like the engine.
#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used, clippy::panic))]

mod client;
mod contract;
mod error;
mod ipc;
mod proto;
mod source;
mod table;
pub mod types;

pub use client::{ApiFuture, DEFAULT_ENDPOINT, GrpcReadApi, ReadApi, RowsStream};
pub use contract::{
    CursorKind, CursorValue, DECODED_COPIES, Limits, MAX_DECODED_BYTES, MAX_MESSAGE_BYTES, Mode,
    OnSchemaChange, Plan, PlanRequest, ReadMemory, Split, Window,
};
/// The connector contract of the engine core, which this crate implements.
pub use dexaflow_engine_core::{NameFold, Session, Source, SourcePlan};
pub use error::{Error, Result};
pub use proto::storage as messages;
pub use source::{BigQuerySession, BigQuerySource, Clock, MAX_STREAM_RETRIES, ReadStats};
pub use table::TableRef;
pub use types::{PlannedColumn, UnknownTypes};
