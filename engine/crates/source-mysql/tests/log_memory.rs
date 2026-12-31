//! The memory of log capture (#3188): one large transaction costs one
//! batch, whatever its size, because its rows leave the reader as their
//! batches fill. A compressed transaction costs its compressed bytes on
//! top, since the server sends it as one event. This test binary counts
//! every allocation of the process, so it holds one test only.
//!
//! `DEXAFLOW_TEST_LOG_TX_MB` sets the size of the transaction (64 MiB by
//! default; the README of the branch gives the 1 GiB run).

#![allow(
    clippy::panic,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::print_stderr
)]

mod common;

use std::alloc::System;
use std::time::{Duration, Instant};

use cap::Cap;
use common::Db;
use dexaflow_engine_core::{LogEvent, LogReader, LogSource};
use dexaflow_source_mysql::BatchLimits;
use dexaflow_source_mysql::log::MySqlLogSource;

#[global_allocator]
static ALLOC: Cap<System> = Cap::new(System, usize::MAX);

/// The most a plain transaction may cost over the batch limit: the
/// runtime, the connection buffers and one binlog event.
const SLACK: usize = 8 << 20;

/// Reads one transaction; its rows and the peak memory over `base`.
async fn read_one(src: &MySqlLogSource, from: &str, table: &str) -> (usize, usize) {
    let mut reader = src.open(from, &[table.to_string()]).await.unwrap();
    let base = ALLOC.allocated();
    let peak_before = ALLOC.max_allocated();
    let mut peak = 0;
    let mut rows = 0;
    loop {
        let e = tokio::time::timeout(Duration::from_secs(120), reader.next())
            .await
            .expect("the reader sent nothing for 120 s")
            .unwrap();
        peak = peak.max(ALLOC.allocated().saturating_sub(base));
        match e {
            LogEvent::Rows { batch, .. } => rows += batch.num_rows(),
            LogEvent::Commit { .. } => break,
            _ => {}
        }
    }
    let max = ALLOC.max_allocated();
    if max > peak_before {
        peak = peak.max(max - base);
    }
    (rows, peak)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_large_transaction_costs_one_batch() {
    let Some(mut db) = Db::new().await else {
        return;
    };
    let mb: usize = std::env::var("DEXAFLOW_TEST_LOG_TX_MB")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(64);
    // Rows of 1 KiB: a key and 1,016 bytes of text.
    let n = mb * 1024;
    db.exec(
        "CREATE TABLE big0 (id bigint PRIMARY KEY, v varchar(1100) NOT NULL);
         CREATE TABLE big1 LIKE big0",
    )
    .await;
    let limits = BatchLimits {
        rows: 65_536,
        bytes: 4 << 20,
        ..BatchLimits::default()
    };
    let src = MySqlLogSource::new(db.config.clone(), &format!("{}_mem", db.name))
        .with_heartbeat(Duration::from_secs(1))
        .with_limits(limits);
    for compressed in [false, true] {
        let table = format!("{}.big{}", db.name, u8::from(compressed));
        let from = src.start_position().await.unwrap();
        let write = Instant::now();
        db.exec(&format!(
            "SET SESSION cte_max_recursion_depth = {n};
             SET SESSION binlog_transaction_compression = {};
             INSERT INTO {table} WITH RECURSIVE r(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM r WHERE i < {n})
               SELECT i, CONCAT(LPAD(i, 8, '0'), REPEAT(SHA2(i, 256), 15), RPAD(MD5(i), 48, 'x')) FROM r",
            if compressed { "ON" } else { "OFF" }
        ))
        .await;
        let write_time = write.elapsed();
        let read = Instant::now();
        let (rows, peak) = read_one(&src, &from, &table).await;
        eprintln!(
            "{} transaction of {mb} MiB ({n} rows): written in {:.1} s, read in {:.1} s, peak {} KiB over a batch limit of {} KiB",
            if compressed { "compressed" } else { "plain" },
            write_time.as_secs_f64(),
            read.elapsed().as_secs_f64(),
            peak >> 10,
            limits.bytes >> 10
        );
        assert_eq!(rows, n);
        if !compressed {
            assert!(
                peak <= limits.bytes * 2 + SLACK,
                "a plain transaction of {mb} MiB peaked at {peak} bytes"
            );
        }
    }
    db.drop().await;
}
