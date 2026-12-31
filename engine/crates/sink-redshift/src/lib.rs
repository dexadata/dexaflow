//! Dexa Engine sink: Amazon Redshift.
//!
//! Data tasks stage Parquet files on S3, as for the Parquet sink. The
//! commit task replaces a stage table of its commit id with the
//! generation's files, one `COPY` per file, then publishes in one Data API
//! batch, which runs as one transaction: it locks the head, checks the log
//! and the precondition on the head row, changes the target, moves the
//! head and appends the commit id to the log (ADR 0127). The protocol
//! itself is [`dexaflow_sink_warehouse`]; this crate is the Redshift names,
//! SQL and Data API client.
//!
//! | Stream | Redshift |
//! |---|---|
//! | `schema.table` | folded to lower case, in the connection's database |
//! | column `Order_Id` | `"order_id"` |
//! | head, log, stage | `_dexaflow_<table>_head`, `_log`, `_stage_<commit id>` beside the target |
//! | statement id | a client token derived from the commit id and the commit task's try |
//!
//! Every batch that changes data goes out with a client token, so a batch
//! whose answer was lost is asked about again and never runs twice; the
//! rest are safe to run twice. Requests are signed with `SigV4` over
//! `object_store`'s AWS credential chain.
//!
//! Known limits: `enable_case_sensitive_identifier` is not supported; a
//! target that already exists keeps its sort key; new columns are not
//! added yet; column types are compared by name only; a `COPY` names one
//! file as an S3 prefix, so a staged key that is a prefix of another would
//! load both (the staging never writes such keys); nested types are
//! refused.
//!
//! Experimental (ADR 0135 item 3): the tests run against hand-written Data
//! API answers, not a recorded session, so nothing here has run against a
//! real cluster or workgroup yet.
#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used, clippy::panic))]

mod api;
mod names;
mod sql;
mod warehouse;

pub use api::{DataApi, MAX_REQUESTS, MAX_STATEMENT_WAIT, Rows, Target};
pub use names::{
    MAX_IDENTIFIER_BYTES, MAX_SORT_COLUMNS, RedshiftTable, quote_column, statement_id,
};
pub use sql::MAX_BATCH;
pub use warehouse::{Layout, LayoutSpec, Redshift};

/// The Redshift sink: the shared warehouse driver over [`Redshift`].
pub type RedshiftSink = dexaflow_sink_warehouse::WarehouseSink<Redshift>;
