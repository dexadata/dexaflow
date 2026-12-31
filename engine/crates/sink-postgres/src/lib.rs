//! The Postgres sink of Dexa Engine (ADR 0127, *transactional*).
//!
//! A data task attempt copies its rows with binary `COPY` into an unlogged
//! stage table of its own, beside the target, and records its done marker
//! in the sink's marker table. The commit task then checks that every
//! stage the markers list holds its rows and, in one transaction, locks
//! the head row, publishes the rows into the target (`replace` deletes
//! what was there, `append` inserts, `merge` upserts by `unique_key`),
//! moves the head (commit id, cursor, stream identity) and appends the
//! commit to the log. A commit whose id the log holds changes nothing, so
//! a retried or replayed commit task publishes once.
//!
//! The head, the log and the markers are tables of their own in the
//! target's schema, named after the target with a hash of its full name:
//! `_dexaflow_<table>_<hash>_head`, `_log` and `_marker`, and each stage
//! `_dexaflow_<hash>_s_<attempt hash>`. They are created on first use; the
//! role needs `CREATE` on the schema.

mod copy;
mod names;
mod sink;
mod sql;
mod types;

pub use copy::encode;
pub use names::Tables;
pub use sink::{DEFAULT_RETENTION, MAX_PUBLISH_RUNS, MIN_RETENTION, PostgresSink, PostgresWriter};
pub use types::{check_writable, column_type};
