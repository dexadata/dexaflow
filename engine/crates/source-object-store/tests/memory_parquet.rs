//! Peak memory of a Parquet read under the declared budget (ADR 0129 item
//! 7). The binary counts every allocation, so it holds one test only.

#![allow(
    clippy::panic,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::print_stderr
)]

mod common;
mod membound;

use std::alloc::System;

use cap::Cap;
use common::Fixture;
use dexaflow_source_object_store::{Format, PlanRequest};

/// Counts the process's heap and enforces a hard limit once set.
#[global_allocator]
static ALLOC: Cap<System> = Cap::new(System, usize::MAX);

#[tokio::test(flavor = "multi_thread")]
async fn parquet_peak_memory_stays_under_the_declared_budget() {
    let f = Fixture::local();
    membound::write_parquet(&f);
    let source = membound::source(&f);
    membound::read_under_budget(&ALLOC, &source, &PlanRequest::full("p", Format::Parquet)).await;
}
