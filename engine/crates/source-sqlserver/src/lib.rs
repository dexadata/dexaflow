//! The SQL Server source of Dexa Engine (ADR 0128, ADR 0129).
//!
//! It reads a table or view over TDS with `tiberius-ng`, decodes each
//! value straight into Arrow record batches ([`decode`]), plans reads that
//! every split and retry agree on ([`source::Plan`]), maps every type by a
//! written table ([`types`]), and reports the CPU the server spent on each
//! connection's session.
//!
//! A full refresh reads one `SNAPSHOT` isolation transaction; an
//! incremental stream reads a cursor window, best on a `rowversion` column,
//! whose bound needs no safety lag ([`source`]). Connections always encrypt
//! the whole session and verify the server's certificate ([`conn`]).
//!
//! # The driver
//!
//! `tiberius-ng` is the maintained continuation of `tiberius`, whose
//! upstream stopped. It has one maintainer. The exit plan, if it stops too:
//! vendor the crate (MIT or Apache 2.0) into this workspace, pinned at the
//! last release, and keep only the TDS 7.4 and 8 code paths this source
//! uses.
//!
//! Experimental: nothing in Dexaflow calls it yet.
#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used, clippy::panic))]

pub mod conn;
pub mod decode;
pub mod error;
mod plan;
pub mod source;
pub mod sql;
pub mod types;

pub use conn::{Auth, Config, Encrypt};
/// The connector contract of the engine core, which this crate implements.
pub use dexaflow_engine_core::{Estimate, Session, Source, SourceCost, SourcePlan, ViewKind};
pub use dexaflow_source_contract::{
    BatchLimits, ConnectionLimits, CursorValue, Mode, OnSchemaChange, Window,
};
pub use error::{Error, Result};
pub use plan::Split;
pub use source::{Plan, PlanRequest, Relation, SplitReader, SqlServerSession, SqlServerSource};
pub use sql::TableRef;
pub use types::UnknownTypes;
