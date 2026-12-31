//! Dexa Engine sink: Databricks.
//!
//! Data tasks stage Parquet files on object storage, as for the Parquet
//! sink. The commit task replaces a stage table of its commit id with the
//! generation's files read through `read_files`, then publishes in one
//! `BEGIN ATOMIC` block that checks the log and the precondition on the
//! target's head row, changes the target, moves the head and appends the
//! commit id to the log (ADR 0127). The protocol itself is
//! [`dexaflow_sink_warehouse`]; this crate is the Unity Catalog names, SQL
//! and Statement Execution API client.
//!
//! | Stream | Databricks |
//! |---|---|
//! | `catalog.schema.table` | folded to lower case, as Unity Catalog stores it |
//! | column `Order_Id` | `` `Order_Id` `` (Delta keeps the case) |
//! | head, log, stage | `_dexaflow_<table>_head`, `_log`, `_stage_<commit id>` beside the target |
//! | statement id | named in a comment of the statement, for the query history |
//!
//! The Statement Execution API takes no id of the client's, so a request
//! whose answer was lost is sent again; every statement is idempotent by
//! itself: the publish checks the log inside its transaction, the load
//! replaces the stage in one statement, and the head is created with its
//! row in one statement.
//!
//! Requirements: a SQL warehouse on a release with `BEGIN ATOMIC`, and
//! every table the publish writes (target, head, log) a Unity Catalog
//! managed table with catalog commits. The sink creates its tables with
//! catalog commits, and a target that exists without them is refused at
//! plan time, naming the `ALTER TABLE` that turns them on.
//!
//! Known limits: a target that already exists keeps its clustering; new
//! columns are not added yet; column types are compared by name only; the
//! load keeps the staged files by `_metadata.file_path`, which must spell
//! the URI as the staging does (`s3://`, `gs://`; `abfss://` URIs with `@`
//! are refused for now).
//!
//! Experimental (ADR 0135 item 3): the tests run against hand-written API
//! answers, not a recorded session, so nothing here has run against a real
//! workspace yet.
#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used, clippy::panic))]

mod api;
mod names;
mod sql;
mod warehouse;

pub use api::{MAX_REQUESTS, MAX_STATEMENT_WAIT, Rows, StatementApi, WAIT_TIMEOUT};
pub use names::{DatabricksTable, MAX_CLUSTER_COLUMNS, MAX_IDENTIFIER, quote_column, statement_id};
pub use warehouse::{Databricks, Layout, LayoutSpec};

/// The Databricks sink: the shared warehouse driver over [`Databricks`].
pub type DatabricksSink<F> = dexaflow_sink_warehouse::WarehouseSink<Databricks<F>>;
