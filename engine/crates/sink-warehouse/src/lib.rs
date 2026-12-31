//! The commit protocol of a warehouse sink (ADR 0127, ADR 0129), shared by
//! every warehouse that loads staged Parquet and publishes in a
//! transaction: BigQuery first, then Snowflake, Databricks and Redshift.
//!
//! Data tasks stage Parquet files on object storage, as for the Parquet
//! sink. The commit task loads the generation's files into a stage table
//! of its commit id under a statement id derived from the commit id and the
//! commit task's try, then publishes in one transaction that checks the
//! precondition on the target's head row, changes the target, moves the
//! head and appends the commit id to the target's log. A statement whose
//! answer was lost is asked about again under the same id before a new one
//! starts, and the log is asked before a failed publish is retried, so a
//! publish never runs twice.
//!
//! What differs per warehouse lives behind [`Warehouse`]: table names,
//! statement ids, the target's layout (partitioning, clustering) and the
//! SQL itself.
//!
//! Experimental: nothing in Dexaflow calls it yet except the `BigQuery`
//! sink.
#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used, clippy::panic))]

mod sink;
mod warehouse;

pub use sink::{MAX_PUBLISH_RUNS, WarehouseSink};
pub use warehouse::{Column, Publish, PublishOutcome, TableName, Tables, Warehouse};
