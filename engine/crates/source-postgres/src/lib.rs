//! The Postgres source of Dexa Engine (ADR 0128, ADR 0129).
//!
//! It reads a relation with binary COPY and decodes the bytes straight into
//! Arrow record batches ([`decode`]), plans reads that every split and retry
//! agree on ([`contract::Plan`]), maps every type by a written table
//! ([`types`]), and reports the CPU the server spent where the role may read
//! it.
//!
//! # Incremental reads
//!
//! An incremental stream names a cursor column: an integer, a `timestamp`
//! or a `timestamptz`. Each run reads the rows above the bound the sink
//! stored and at or below a new bound (ADR 0128 item 3):
//!
//! - A time cursor's new bound is the smaller of its highest value and the
//!   server clock minus the safety lag, so a row whose transaction stayed
//!   open up to the lag is read by the next run rather than never. The next
//!   window starts at the stored bound and rereads nothing.
//! - An integer cursor's new bound is its highest value, read after every
//!   transaction then writing to the table (or one of its partitions or
//!   inheritance children) has ended. The plan waits up to the safety lag
//!   for them (not at all for a zero lag) and fails with
//!   [`Error::OpenTransactions`] past it; it never moves the bound over a
//!   value it may not see. An integer cursor is refused on a view, a
//!   materialized view or a foreign table, and on a standby, where those
//!   writers cannot be seen.
//!
//!   The rule holds only when the insert itself takes the value, in
//!   increasing order: an identity column, or a column defaulting to
//!   `nextval()` of a sequence with a cache of 1 (the default). A value
//!   taken by an earlier statement, as most ORMs do (`nextval()` first, then
//!   the insert), or from a block of values (a sequence cache above 1, an
//!   ORM's pooled allocation) can commit below a bound already stored and
//!   is skipped. Tables written that way need a time cursor.
//! - A new bound at or below the stored one plans nothing: the stored
//!   cursor never moves backward.
//! - Updates are seen only when they move the cursor, and deletes are never
//!   seen.
//!
//! [`CursorValue::to_cursor`] is the text the sink stores.
//!
//! Experimental: the stream mode of `dexaflow-engine` calls it, behind the
//! experimental engine switch.
#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used, clippy::panic))]

pub mod connection;
pub mod contract;
mod cost;
pub mod decode;
pub mod error;
pub mod log;
mod numeric;
mod plan;
pub mod source;
pub mod sql;
pub mod types;

pub use connection::{CostMode, Tls, config, connect, tls};
pub use contract::{
    ConnectionLimits, CursorValue, Mode, OnBadValue, OnSchemaChange, Plan, PlanRequest, SourceCost,
    Split, UnknownTypes, ViewKind,
};
/// The connector contract of the engine core, which this crate implements.
pub use dexaflow_engine_core::{Session, Source, SourcePlan};
pub use error::{Error, Result};
pub use log::{Connect, LogOptions, PostgresLogReader, PostgresLogSource};
pub use source::{PostgresSession, PostgresSource, SplitReader};
pub use sql::TableRef;
