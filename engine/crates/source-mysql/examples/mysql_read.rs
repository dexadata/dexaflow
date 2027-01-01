//! Reads a whole table through the MySQL source and drops the batches: the
//! source side of the cost check of the conformance kit (ADR 0129 item 7).
//! Run it under `/usr/bin/time -v` to read its CPU and peak memory, next to
//! a reference tool reading the same table into Arrow.
//!
//! ```sh
//! cargo run --release -p dexaflow-source-mysql --example mysql_read -- mysql://root:root@127.0.0.1:3306 bench trips 4
//! ```

#![allow(clippy::print_stdout, clippy::print_stderr)]

use std::process::ExitCode;
use std::sync::Arc;
use std::time::Instant;

use dexaflow_source_mysql::{Config, ConnectionLimits, MySqlSource, PlanRequest, Source, TableRef};
use futures_util::TryStreamExt;

#[tokio::main]
async fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let [url, database, table, rest @ ..] = args.as_slice() else {
        eprintln!("usage: read <mysql://...> <database> <table> [max connections]");
        return ExitCode::from(2);
    };
    let max_connections = rest.first().and_then(|n| n.parse().ok()).unwrap_or(1);
    match run(url, database, table, max_connections).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("{e}");
            ExitCode::FAILURE
        }
    }
}

async fn run(
    url: &str,
    database: &str,
    table: &str,
    max_connections: usize,
) -> Result<(), Box<dyn std::error::Error>> {
    let started = Instant::now();
    let source = MySqlSource::new(
        Config::from_url(url)?,
        ConnectionLimits {
            max_connections,
            target_split_bytes: 64 << 20,
            ..ConnectionLimits::default()
        },
    )
    .with_synchronized_snapshot(max_connections > 1);
    let plan = source
        .plan(&PlanRequest::full(TableRef::new(database, table)))
        .await?;
    let session = Arc::new(source.open(&plan).await?);
    let mut tasks = Vec::new();
    for split in plan.splits.clone() {
        let session = Arc::clone(&session);
        tasks.push(tokio::spawn(async move {
            let mut reader = session.read(&split).await?;
            let mut bytes = 0usize;
            while let Some(batch) = reader.try_next().await? {
                bytes += batch.get_array_memory_size();
            }
            Ok::<_, dexaflow_source_mysql::Error>((reader.rows(), bytes))
        }));
    }
    let (mut rows, mut bytes) = (0u64, 0usize);
    for t in tasks {
        let (r, b) = t.await??;
        rows += r;
        bytes += b;
    }
    let session = Arc::into_inner(session).ok_or("session still shared")?;
    let readers = session.readers();
    let cost = session.close().await?;
    println!(
        "rows={rows} splits={} readers={readers} arrow_mb={} elapsed_s={:.2} source_cpu_s={:.2} unmeasured={}",
        plan.splits.len(),
        bytes >> 20,
        started.elapsed().as_secs_f64(),
        cost.user_seconds,
        cost.unmeasured_connections
    );
    Ok(())
}
