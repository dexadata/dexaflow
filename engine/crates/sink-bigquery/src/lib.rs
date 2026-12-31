//! The BigQuery sink of Dexa Engine (ADR 0127, ADR 0129).
//!
//! Data tasks stage Parquet files on object storage (Cloud Storage), exactly
//! as for the Parquet sink. The commit task loads the generation's files into
//! a stage table with a load job whose id is derived from the commit id and
//! the commit task's try, then publishes in one multi statement transaction
//! that checks the precondition on the target's head row, changes the
//! target, moves the head and appends the commit id to the target's log.
//! The class is *transactional* for every load mode (ADR 0127 item 7):
//!
//! - append: the stage's rows are inserted into the target;
//! - replace: the target's rows are deleted and the stage's inserted, in
//!   the same transaction, so a reader sees the old rows or the new ones.
//!
//! Each target `t` gets two tables of its own beside it,
//! `_dexaflow_t_head` (one row: last commit id, stored cursor and the identity
//! of the stream that published, ADR 0127 amendment of 2026-12-30) and
//! `_dexaflow_t_log` (one row per published commit), so publishes to
//! different targets never contend. The stage table of a commit expires on
//! its own after seven days, and the commit task drops it once published.
//!
//! A log capture stream publishes each table's changelog the same way, as
//! an append whose cursor is the table's log head, and keeps the stream's
//! own head in one row of a table of its own ([`BigQueryStreamHeads`]),
//! written last with a conditional write in one transaction.
//!
//! # Types
//!
//! The target's schema is the one BigQuery gives the first stage it loads
//! from Parquet; later loads must match it. How Arrow types reach BigQuery
//! through the staged Parquet files:
//!
//! | Arrow (staged Parquet) | BigQuery |
//! |---|---|
//! | Boolean | BOOL |
//! | Int8, Int16, Int32, Int64 | INT64 |
//! | Float32, Float64 | FLOAT64 (NaN and infinities kept) |
//! | Decimal128(p, s), p <= 38 | NUMERIC when p - s <= 29 and s <= 9, BIGNUMERIC otherwise |
//! | Utf8, LargeUtf8 | STRING |
//! | Binary, LargeBinary, FixedSizeBinary(n) | BYTES |
//! | Date32 | DATE |
//! | Time64(us) | TIME |
//! | Timestamp(us, UTC) | TIMESTAMP |
//! | Timestamp(us, no zone) | DATETIME |
//!
//! Nested types, unsigned integers, timestamps in other units and decimals
//! wider than 38 digits are refused by the staging writer. JSON arrives as
//! STRING.
//! The live test (`tests/live.rs`) loads one column of each and checks the
//! table BigQuery made.
//!
//! Experimental: nothing in Dexaflow calls it yet.
#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used, clippy::panic))]

mod names;
mod rest;
mod sink;
mod sql;
mod stream_head;
mod warehouse;

pub use names::{TableId, check_job_id, quote_column};
pub use rest::{DEFAULT_ENDPOINT, DEFAULT_JOB_TIMEOUT, RestWarehouse, TokenSource};
pub use sink::{BigQuerySink, MAX_CLUSTER_COLUMNS, MAX_PUBLISH_RUNS, MERGED_UNPRUNED, PartitionBy};
pub use stream_head::BigQueryStreamHeads;
pub use warehouse::{
    Granularity, HeadWrite, JobCost, Layout, MergeBy, Partition, Publish, PublishOutcome,
    StoredHead, Tables, TimeType, Warehouse,
};
