//! The memory bound of the conformance kit (ADR 0129 item 7), shared by
//! the two test binaries that count their allocations: one per format, so
//! each process's peak belongs to one read.

#![allow(
    dead_code,
    unreachable_pub,
    clippy::panic,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::print_stderr,
    clippy::cast_precision_loss
)]

use std::alloc::System;
use std::sync::Arc;

use crate::common::Fixture;
use arrow_array::{ArrayRef, Float64Array, Int64Array, RecordBatch, StringArray};
use cap::Cap;
use dexaflow_source_object_store::{
    BatchLimits, ConnectionLimits, ObjectStoreSource, PlanRequest, Source,
};
use futures_util::TryStreamExt;
use parquet::arrow::ArrowWriter;
use parquet::file::properties::WriterProperties;

/// Memory the test harness and the runtime may allocate beside the reads.
const SLACK: usize = 4 << 20;

/// Rows of every dataset.
pub const ROWS: i64 = 400_000;
const FILES: i64 = 4;

fn rows(from: i64, to: i64) -> RecordBatch {
    let ids: Vec<i64> = (from..to).collect();
    let cols: Vec<(&str, ArrayRef)> = vec![
        ("id", Arc::new(Int64Array::from(ids.clone()))),
        (
            "a",
            Arc::new(Float64Array::from(
                ids.iter().map(|i| *i as f64 * 1.5).collect::<Vec<_>>(),
            )),
        ),
        (
            "b",
            Arc::new(StringArray::from(
                ids.iter().map(|i| format!("{i:0128}")).collect::<Vec<_>>(),
            )),
        ),
    ];
    RecordBatch::try_from_iter(cols).unwrap()
}

/// Reads every split at once under a hard limit of the declared budget.
pub async fn read_under_budget(
    alloc: &Cap<System>,
    source: &ObjectStoreSource,
    request: &PlanRequest,
) {
    let plan = source.plan(request).await.unwrap();
    assert!(plan.splits.len() > 1, "{:?}", plan.splits.len());
    let budget = usize::try_from(source.declared_memory_bytes(&plan)).unwrap();
    let session = Arc::new(source.open(&plan).await.unwrap());
    let base = alloc.allocated();
    let peak_before = alloc.max_allocated();
    assert!(
        peak_before < base + budget,
        "the setup alone used {peak_before}"
    );
    alloc.set_limit(base + budget + SLACK).unwrap();
    let mut handles = Vec::new();
    for split in plan.splits.clone() {
        let s = Arc::clone(&session);
        handles.push(tokio::spawn(async move {
            let mut r = s.read(&split).await.unwrap();
            let mut n = 0usize;
            while let Some(b) = r.try_next().await.unwrap() {
                n += b.num_rows();
                // A slow consumer: the reader must not run ahead of it.
                tokio::time::sleep(std::time::Duration::from_millis(2)).await;
            }
            n
        }));
    }
    let mut n = 0;
    for h in handles {
        n += h.await.unwrap();
    }
    alloc.set_limit(usize::MAX).unwrap();
    let peak = alloc.max_allocated() - base;
    eprintln!(
        "{}: read {n} rows ({} MB in the store) in {} splits: peak {} KiB over a budget of {} KiB plus {} KiB slack",
        plan.dataset,
        plan.estimate.bytes >> 20,
        plan.splits.len(),
        peak >> 10,
        budget >> 10,
        SLACK >> 10
    );
    assert_eq!(n, usize::try_from(ROWS).unwrap());
    assert!(
        peak <= budget + SLACK,
        "peak {peak} over {budget} + {SLACK}"
    );
    Arc::into_inner(session).unwrap().close().await.unwrap();
}

/// A source over the fixture with small splits and batches.
pub fn source(f: &Fixture) -> ObjectStoreSource {
    ObjectStoreSource::new(
        Arc::clone(&f.store),
        ConnectionLimits {
            max_connections: 4,
            target_split_bytes: 4 << 20,
            ..ConnectionLimits::default()
        },
    )
    .with_batch_limits(BatchLimits {
        rows: 65_536,
        bytes: 512 << 10,
        ..BatchLimits::default()
    })
}

/// Writes the Parquet files straight to the fixture's folder, a slice at a
/// time, so the setup's own peak stays small.
pub fn write_parquet(f: &Fixture) {
    let dir = f.dir.as_ref().unwrap().join("p");
    std::fs::create_dir_all(&dir).unwrap();
    let per = ROWS / FILES;
    for i in 0..FILES {
        let file = std::fs::File::create(dir.join(format!("{i}.parquet"))).unwrap();
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(50_000))
            .build();
        let mut w = ArrowWriter::try_new(file, rows(0, 1).schema(), Some(props)).unwrap();
        for start in (i * per..(i + 1) * per).step_by(10_000) {
            w.write(&rows(start, start + 10_000)).unwrap();
        }
        w.close().unwrap();
    }
}

/// Writes the CSV files straight to the fixture's folder.
pub fn write_csv(f: &Fixture) {
    use std::io::Write;
    let dir = f.dir.as_ref().unwrap().join("c");
    std::fs::create_dir_all(&dir).unwrap();
    let per = ROWS / FILES;
    for i in 0..FILES {
        let file = std::fs::File::create(dir.join(format!("{i}.csv"))).unwrap();
        let mut w = std::io::BufWriter::new(file);
        writeln!(w, "id,a,b").unwrap();
        for r in i * per..(i + 1) * per {
            writeln!(w, "{r},{},{r:0128}", r as f64 * 1.5).unwrap();
        }
        w.flush().unwrap();
    }
}
