//! Peak memory of a CSV read under the declared budget (ADR 0129 item 7).
//! The binary counts every allocation, so it holds one test only.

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
use dexaflow_source_object_store::{CsvOptions, CsvType, Format, PlanRequest};

/// Counts the process's heap and enforces a hard limit once set.
#[global_allocator]
static ALLOC: Cap<System> = Cap::new(System, usize::MAX);

#[tokio::test(flavor = "multi_thread")]
async fn csv_peak_memory_stays_under_the_declared_budget() {
    let f = Fixture::local();
    membound::write_csv(&f);
    let source = membound::source(&f);
    let csv = Format::Csv(CsvOptions {
        columns: vec![
            ("id".into(), CsvType::Int64),
            ("a".into(), CsvType::Float64),
        ],
        ..CsvOptions::default()
    });
    membound::read_under_budget(&ALLOC, &source, &PlanRequest::full("c", csv)).await;
}
