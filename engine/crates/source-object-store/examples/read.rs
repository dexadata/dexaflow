//! Reads a whole dataset of a local folder through the object storage
//! source and drops the batches: the source side of the cost check of the
//! conformance kit (ADR 0129 item 7). Run it under `/usr/bin/time -v` to
//! read its CPU and peak memory, next to a reference tool reading the same
//! files into Arrow.
//!
//! ```sh
//! cargo run --release --example read -- /data trips parquet 4
//! cargo run --release --example read -- /data trips_csv csv 4 id:int64,fare:decimal(10,2)
//! ```

#![allow(clippy::print_stdout, clippy::print_stderr)]

use std::process::ExitCode;
use std::sync::Arc;
use std::time::Instant;

use dexaflow_source_object_store::object_store::local::LocalFileSystem;
use dexaflow_source_object_store::{
    ConnectionLimits, CsvOptions, CsvType, Format, ObjectStoreSource, PlanRequest, Source,
};
use futures_util::TryStreamExt;

#[tokio::main]
async fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let [root, dataset, format, rest @ ..] = args.as_slice() else {
        eprintln!("usage: read <folder> <dataset> <parquet|csv> [max connections] [col:type,...]");
        return ExitCode::from(2);
    };
    let max_connections = rest.first().and_then(|n| n.parse().ok()).unwrap_or(1);
    let format = match format.as_str() {
        "parquet" => Format::Parquet,
        "csv" => {
            let mut columns = Vec::new();
            for decl in rest.get(1).map_or("", String::as_str).split(';') {
                let Some((name, t)) = decl.split_once(':') else {
                    continue;
                };
                match CsvType::parse(t) {
                    Ok(t) => columns.push((name.to_owned(), t)),
                    Err(e) => {
                        eprintln!("{e}");
                        return ExitCode::from(2);
                    }
                }
            }
            Format::Csv(CsvOptions {
                columns,
                ..CsvOptions::default()
            })
        }
        other => {
            eprintln!("unknown format {other}");
            return ExitCode::from(2);
        }
    };
    match run(root, dataset, format, max_connections).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("{e}");
            ExitCode::FAILURE
        }
    }
}

async fn run(
    root: &str,
    dataset: &str,
    format: Format,
    max_connections: usize,
) -> dexaflow_source_object_store::Result<()> {
    let start = Instant::now();
    let store = LocalFileSystem::new_with_prefix(root)?;
    let limits = ConnectionLimits {
        max_connections,
        target_split_bytes: 128 << 20,
        ..ConnectionLimits::default()
    };
    let source = ObjectStoreSource::new(Arc::new(store), limits);
    let plan = source.plan(&PlanRequest::full(dataset, format)).await?;
    let session = Arc::new(source.open(&plan).await?);
    let (tx, rx) = std::sync::mpsc::channel();
    let splits = Arc::new(std::sync::Mutex::new(plan.splits.clone()));
    let mut handles = Vec::new();
    for _ in 0..plan.connections {
        let (s, splits, tx) = (Arc::clone(&session), Arc::clone(&splits), tx.clone());
        handles.push(tokio::spawn(async move {
            loop {
                let next = splits.lock().map_or(None, |mut v| v.pop());
                let Some(split) = next else { break };
                let mut r = s.read(&split).await?;
                let (mut rows, mut bytes) = (0u64, 0u64);
                while let Some(b) = r.try_next().await? {
                    rows += b.num_rows() as u64;
                    bytes += b.get_array_memory_size() as u64;
                }
                let _ = tx.send((rows, bytes));
            }
            Ok::<(), dexaflow_source_object_store::Error>(())
        }));
    }
    drop(tx);
    for h in handles {
        h.await
            .map_err(|e| dexaflow_source_object_store::Error::InvalidRequest(e.to_string()))??;
    }
    let (rows, bytes) = rx.iter().fold((0, 0), |(r, b), (r2, b2)| (r + r2, b + b2));
    let cost =
        Arc::into_inner(session).map(dexaflow_source_object_store::ObjectStoreSession::close);
    if let Some(c) = cost {
        let c = c.await?;
        println!(
            "rows={rows} files={} splits={} readers={} arrow_mb={} elapsed={:.2}s requests={}",
            plan.objects.len(),
            plan.splits.len(),
            plan.connections,
            bytes >> 20,
            start.elapsed().as_secs_f64(),
            c.statements
        );
    }
    Ok(())
}
