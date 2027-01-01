//! Reads a whole relation through the Postgres source and drops the batches:
//! the source side of the cost check of the conformance kit (ADR 0129 item
//! 7). Run it under `/usr/bin/time -v` to read its CPU and peak memory, next
//! to a reference tool reading the same relation into Arrow.
//!
//! ```sh
//! cargo run --release --example read -- "host=127.0.0.1 user=postgres dbname=postgres sslmode=disable" public trips 4
//! ```

#![allow(clippy::print_stdout, clippy::print_stderr)]

use std::process::ExitCode;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Instant;

use dexaflow_source_postgres::contract::{ConnectionLimits, Mode, PlanRequest};
use dexaflow_source_postgres::{CostMode, OnSchemaChange, PostgresSource, Source, TableRef};

#[tokio::main]
async fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let [conn, schema, table, rest @ ..] = args.as_slice() else {
        eprintln!("usage: read <connection string> <schema> <table> [max connections]");
        return ExitCode::from(2);
    };
    let max_connections = rest.first().and_then(|n| n.parse().ok()).unwrap_or(1);
    match run(conn, schema, table, max_connections).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("{e}");
            ExitCode::FAILURE
        }
    }
}

async fn run(
    conn: &str,
    schema: &str,
    table: &str,
    max_connections: usize,
) -> Result<(), Box<dyn std::error::Error>> {
    let started = Instant::now();
    let config = tokio_postgres::Config::from_str(conn)?;
    let source = PostgresSource::new(
        config,
        ConnectionLimits {
            max_connections,
            target_split_bytes: 64 << 20,
            ..ConnectionLimits::default()
        },
    )
    .with_cost_mode(CostMode::Measure);
    let plan = source
        .plan(&PlanRequest {
            table: TableRef::new(schema, table),
            columns: None,
            casts: std::collections::BTreeMap::new(),
            mode: Mode::FullRefresh,
            on_schema_change: OnSchemaChange::Fail,
            previous_schema: None,
            previous_columns: None,
            split_key: None,
            spread: false,
            unknown_types: dexaflow_source_postgres::UnknownTypes::default(),
            text_columns: std::collections::BTreeSet::new(),
            on_bad_value: dexaflow_source_postgres::OnBadValue::Fail,
            name_fold: dexaflow_engine_core::NameFold::Exact,
            query: None,
        })
        .await?;
    let session = Arc::new(source.open(&plan).await?);
    let mut tasks = Vec::new();
    for split in plan.splits.clone() {
        let session = Arc::clone(&session);
        tasks.push(tokio::spawn(async move {
            let mut reader = session.read(&split).await?;
            let mut bytes = 0usize;
            while let Some(batch) = reader.next_batch().await? {
                bytes += batch.get_array_memory_size();
            }
            Ok::<_, dexaflow_source_postgres::Error>((reader.rows(), bytes))
        }));
    }
    let (mut rows, mut bytes) = (0u64, 0usize);
    for t in tasks {
        let (r, b) = t.await??;
        rows += r;
        bytes += b;
    }
    let cost = Arc::into_inner(session)
        .ok_or("session still shared")?
        .close()
        .await?;
    println!(
        "rows={rows} splits={} arrow_mb={} elapsed_s={:.2} source_cpu_s={:.2} unmeasured={}",
        plan.splits.len(),
        bytes >> 20,
        started.elapsed().as_secs_f64(),
        cost.user_seconds + cost.system_seconds,
        cost.unmeasured_connections
    );
    Ok(())
}
