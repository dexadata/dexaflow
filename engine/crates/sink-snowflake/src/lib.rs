//! Dexa Engine sink: Snowflake.
//!
//! Data tasks stage Parquet files on object storage, as for the Parquet
//! sink. The commit task loads a generation's files into a transient stage
//! table of its commit id with `COPY INTO` through an external stage, then
//! publishes in one Snowflake Scripting block that checks the precondition
//! on the target's head row, changes the target, moves the head and
//! appends the commit id to the log, inside one transaction (ADR 0127).
//! The protocol itself is [`dexaflow_sink_warehouse`]; this crate is the
//! Snowflake names, SQL and SQL API client.
//!
//! | Stream | Snowflake |
//! |---|---|
//! | `database.schema.table` | folded to upper case unless quoted (Spec 0002) |
//! | column `order_id` | `"ORDER_ID"` |
//! | head, log, stage | `_dexaflow_<TABLE>_head`, `_log`, `_stage_<commit id>` beside the target |
//! | statement id | a UUID derived from the commit id and the commit task's try, sent as `requestId` |
//!
//! Every statement goes through the SQL API v2 with `retry=true`, so a
//! request whose answer was lost is asked about again under the same id
//! and never runs twice. Credentials come from
//! [`dexaflow_engine_credentials`]: key pair JWT, OAuth or a programmatic
//! access token.
//!
//! Known limits: a target that already exists keeps its clustering (the
//! sink does not check or change it); new columns are not added yet
//! (`add_columns` answers unsupported); the plan time check compares
//! column names (folded) but not types, until a live run pins the types
//! `INFER_SCHEMA` gives; `published_columns` returns the names as
//! Snowflake stores them, upper case, and the plan does not map them
//! through `Sink::stored_name` yet, so a schema policy other than the
//! sink's own check reads every column as new.
//!
//! Experimental (ADR 0135 item 3): the tests run against hand-written
//! SQL API answers, not a recorded session, so nothing here has run
//! against a real account yet.
#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used, clippy::panic))]

mod api;
mod names;
mod sql;
mod warehouse;

pub use api::{Context, MAX_REQUESTS, Rows, STATEMENT_TIMEOUT_SECS, SqlApi};
pub use names::{MAX_IDENTIFIER, SnowflakeTable, quote_column, statement_id};
pub use warehouse::{Layout, LayoutSpec, Snowflake};

/// The Snowflake sink: the shared warehouse driver over [`Snowflake`].
pub type SnowflakeSink<F> = dexaflow_sink_warehouse::WarehouseSink<Snowflake<F>>;
