//! The MongoDB source of Dexa Engine (ADR 0128, ADR 0129).
//!
//! It reads a collection through the official Rust driver, takes each
//! document as the raw BSON the server sent and decodes it straight into
//! Arrow builders ([`decode`]), fixes a schema from a declaration or a
//! sample ([`types`]), and plans `_id` range splits that every data task
//! reads at one cluster time ([`plan`], [`source`]).
//!
//! It needs a replica set (a single member one is enough) or a sharded
//! cluster: a standalone server has no snapshot reads. Connections use TLS
//! and verify the server unless the connection turns TLS off
//! ([`connection`]).
//!
//! Experimental: nothing in Dexaflow calls it yet.
#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used, clippy::panic))]

pub mod connection;
pub mod decode;
pub mod error;
pub mod plan;
pub mod source;
pub mod types;

pub use connection::Config;
pub use decode::OnBadValue;
/// The connector contract of the engine core, which this crate implements.
pub use dexaflow_engine_core::{Estimate, Session, Source, SourceCost, SourcePlan, ViewKind};
pub use dexaflow_source_contract::{
    BatchLimits, ConnectionLimits, CursorValue, Mode, OnSchemaChange, Window,
};
pub use error::{Error, Result};
pub use plan::{IdBound, ReadAt, Split};
pub use source::{
    ClusterTime, CollectionRef, DeclaredField, MongoSession, MongoSource, Plan, PlanRequest,
    Relation, SplitReader, UnknownTypes,
};
pub use types::{Kind, PlannedColumn, published};
