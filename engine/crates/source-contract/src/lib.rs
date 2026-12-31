//! What the sources of Dexa Engine share beside the connector contract of
//! the core crate (`Source`, `Session`, `SourcePlan`, ADR 0129 item 1): the
//! values a plan records, the pure decisions every source makes the same
//! way (ADR 0128 items 2, 3 and 7), and calendar arithmetic.
//!
//! A source keeps what only it knows: its split type, its column type
//! table and how it gathers statistics. Everything here is serializable,
//! because the plan task writes the plan to the stream's manifest and the
//! data task reads it back.
//!
//! Experimental: nothing in Dexaflow calls it yet.
#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used, clippy::panic))]

pub mod civil;
mod decide;
mod schema;
mod values;

pub use decide::{
    choose_view, estimate_seconds, lower_bound, reader_connections, split_count, task_connections,
    upper_bound,
};
pub use schema::{
    PlanColumn, SchemaChange, check_fold, first_difference, reconcile_names, reconcile_schema,
};
pub use values::{BatchLimits, ConnectionLimits, CursorValue, Mode, OnSchemaChange, Window};
