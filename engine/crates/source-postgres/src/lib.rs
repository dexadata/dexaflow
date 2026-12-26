//! The Postgres source of Dexa Engine (ADR 0128, ADR 0129).
//!
//! It reads a relation with binary COPY and decodes the bytes straight into
//! Arrow record batches ([`decode`]), plans reads that every split and retry
//! agree on ([`contract::Plan`]), maps every type by a written table
//! ([`types`]), and reports the CPU the server spent where the role may read
//! it.
//!
//! Experimental: nothing in Dexaflow calls it yet.
#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used, clippy::panic))]

pub mod connection;
pub mod contract;
mod cost;
pub mod decode;
pub mod error;
mod numeric;
mod plan;
pub mod source;
pub mod sql;
pub mod types;

pub use connection::{CostMode, Tls, config, tls};
pub use contract::{
    ConnectionLimits, CursorValue, Mode, OnSchemaChange, Plan, PlanRequest, SourceCost, Split,
    ViewKind,
};
/// The connector contract of the engine core, which this crate implements.
pub use dexaflow_engine_core::{Session, Source, SourcePlan};
pub use error::{Error, Result};
pub use source::{PostgresSession, PostgresSource, SplitReader};
pub use sql::TableRef;
