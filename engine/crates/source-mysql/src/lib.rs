//! The MySQL source of Dexa Engine (ADR 0128, ADR 0129).
//!
//! It speaks the MySQL client protocol itself ([`wire`] module, with the
//! packet structures and authentication of `mysql_common`), streams the
//! rows of a prepared statement in the binary protocol and decodes them
//! straight into Arrow record batches ([`decode`]), plans reads that every
//! split and retry agree on ([`source::Plan`]), maps every type by a written
//! table ([`types`]), and reports the CPU the server spent where the
//! Performance Schema counts it.
//!
//! Connections use TLS and verify the server unless the connection says
//! `ssl-mode=DISABLED` ([`tls`]); the password never travels in clear.
//!
//! Experimental: nothing in Dexaflow calls it yet.
#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used, clippy::panic))]

mod cost;
pub mod decode;
pub mod error;
pub mod log;
mod plan;
pub mod source;
pub mod sql;
pub mod tls;
pub mod types;
pub mod wire;

pub use cost::CostMode;
/// The connector contract of the engine core, which this crate implements.
pub use dexaflow_engine_core::{Estimate, Session, Source, SourceCost, SourcePlan, ViewKind};
pub use dexaflow_source_contract::{
    BatchLimits, ConnectionLimits, CursorValue, Mode, OnSchemaChange, Window,
};
pub use error::{Error, Result};
pub use plan::Split;
pub use source::{MySqlSession, MySqlSource, Plan, PlanRequest, Relation, SplitReader};
pub use sql::TableRef;
pub use tls::Tls;
pub use wire::{Config, Conn};
