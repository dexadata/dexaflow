//! Bounds of the conformance kit (ADR 0129 item 7): a read's peak memory
//! stays under the budget the source declares, whatever the size of the
//! relation. This test binary counts every allocation of the process and
//! compares its highest point with the budget, so it holds one test only.
//!
//! The allocator's limit is never changed: changing it takes two steps
//! inside the allocator, and an allocation of a background thread between
//! them records a highest point that never existed.

#![allow(
    clippy::panic,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::print_stderr
)]

mod common;

use std::alloc::System;
use std::sync::Arc;

use cap::Cap;
use common::{Db, full};
use dexaflow_source_postgres::contract::ConnectionLimits;
use dexaflow_source_postgres::decode::BatchLimits;
use dexaflow_source_postgres::{Source, ViewKind};

/// Counts the process's heap and records its highest point.
#[global_allocator]
static ALLOC: Cap<System> = Cap::new(System, usize::MAX);

/// Memory the test harness and the runtime may allocate beside the read:
/// connection buffers of the driver and the tasks of the runtime.
const SLACK: usize = 4 << 20;

#[tokio::test(flavor = "multi_thread")]
async fn peak_memory_stays_under_the_declared_budget() {
    let Some(db) = Db::new().await else { return };
    db.exec(
        "CREATE TABLE m (id int8, a float8, b text, c timestamptz);
         INSERT INTO m SELECT g, g * 1.5, repeat(md5(g::text), 4), now()
           FROM generate_series(1, 400000) g;
         ANALYZE m;",
    )
    .await;
    let source = db
        .source(ConnectionLimits {
            max_connections: 4,
            target_split_bytes: 16 << 20,
            ..ConnectionLimits::default()
        })
        .with_batch_limits(BatchLimits {
            rows: 65_536,
            bytes: 512 << 10,
            max_value_bytes: usize::MAX,
        });
    let plan = source.plan(&full(db.table("m"))).await.unwrap();
    assert_eq!(plan.view, ViewKind::SessionSnapshot);
    assert_eq!(plan.splits.len(), 3, "{}", plan.split_reason);
    let budget = usize::try_from(source.declared_memory_bytes(&plan)).unwrap();
    assert_eq!(budget, 3 * 4 * (512 << 10));

    let session = Arc::new(source.open(&plan).await.unwrap());
    let base = ALLOC.allocated();
    let peak_before = ALLOC.max_allocated();
    let mut handles = Vec::new();
    for split in plan.splits.clone() {
        let s = Arc::clone(&session);
        handles.push(tokio::spawn(async move {
            let mut r = s.read(&split).await.unwrap();
            let mut rows = 0usize;
            while let Some(b) = r.next_batch().await.unwrap() {
                rows += b.num_rows();
                // A slow consumer: the reader must not run ahead of it.
                tokio::time::sleep(std::time::Duration::from_millis(2)).await;
            }
            rows
        }));
    }
    let mut rows = 0;
    for h in handles {
        rows += h.await.unwrap();
    }
    // The peak of the whole process so far; it is above the read's own peak
    // only if something before the read went higher, which the first
    // assertion rules out.
    assert!(
        peak_before < base + budget,
        "the setup alone used {peak_before}"
    );
    let peak = ALLOC.max_allocated().saturating_sub(base);
    eprintln!(
        "read {rows} rows ({} MB on disk): peak {} KiB over a budget of {} KiB plus {} KiB slack",
        plan.estimate.bytes >> 20,
        peak >> 10,
        budget >> 10,
        SLACK >> 10
    );
    assert_eq!(rows, 400_000);
    assert!(
        peak <= budget + SLACK,
        "peak {peak} over {budget} + {SLACK}"
    );
    Arc::into_inner(session).unwrap().close().await.unwrap();
    db.drop().await;
}
