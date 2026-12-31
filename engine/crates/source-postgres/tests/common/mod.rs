//! A real Postgres for the conformance kit (ADR 0129 item 7).
//!
//! `DEXAFLOW_ENGINE_TEST_PG` holds a connection string to a server where the
//! user may create schemas and roles. Each test works in a schema of its own
//! and drops it at the end. Without the variable the tests skip, except
//! under CI, where a missing server fails them instead of hiding them.

#![allow(
    dead_code,
    clippy::panic,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::print_stderr
)]

use std::str::FromStr;
use std::sync::atomic::{AtomicU32, Ordering};

use arrow_array::RecordBatch;
use dexaflow_source_postgres::contract::{ConnectionLimits, Mode, PlanRequest};
use dexaflow_source_postgres::{CostMode, OnSchemaChange, Plan, PostgresSource, Source, TableRef};
use tokio_postgres::{Client, Config, NoTls};

/// Environment variable with the test server's connection string.
pub(crate) const ENV: &str = "DEXAFLOW_ENGINE_TEST_PG";

static NEXT: AtomicU32 = AtomicU32::new(0);

/// A schema of its own on the test server.
pub(crate) struct Db {
    pub(crate) config: Config,
    pub(crate) client: Client,
    pub(crate) schema: String,
}

impl Db {
    /// Connects, or returns `None` to skip outside CI.
    pub(crate) async fn new() -> Option<Self> {
        let Ok(url) = std::env::var(ENV) else {
            assert!(
                std::env::var_os("CI").is_none(),
                "{ENV} is not set: the conformance kit needs a Postgres server in CI"
            );
            eprintln!("{ENV} is not set: skipping");
            return None;
        };
        let config = Config::from_str(&url).expect("connection string");
        let client = connect(&config).await;
        let schema = format!(
            "conf_{}_{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        );
        client
            .batch_execute(&format!(
                "DROP SCHEMA IF EXISTS {schema} CASCADE; CREATE SCHEMA {schema}"
            ))
            .await
            .unwrap();
        Some(Self {
            config,
            client,
            schema,
        })
    }

    /// Runs statements with the schema first on the search path.
    pub(crate) async fn exec(&self, sql: &str) {
        self.client
            .batch_execute(&format!("SET search_path = {}, public; {sql}", self.schema))
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }

    /// A relation of the test schema.
    pub(crate) fn table(&self, name: &str) -> TableRef {
        TableRef::new(self.schema.clone(), name)
    }

    /// A source with these limits.
    pub(crate) fn source(&self, limits: ConnectionLimits) -> PostgresSource {
        PostgresSource::new(self.config.clone(), limits).with_cost_mode(CostMode::Measure)
    }

    /// A new connection, for writers that run beside a read.
    pub(crate) async fn other(&self) -> Client {
        let c = connect(&self.config).await;
        c.batch_execute(&format!("SET search_path = {}, public", self.schema))
            .await
            .unwrap();
        c
    }

    /// Drops the schema.
    pub(crate) async fn drop(self) {
        self.client
            .batch_execute(&format!("DROP SCHEMA {} CASCADE", self.schema))
            .await
            .unwrap();
    }
}

async fn connect(config: &Config) -> Client {
    let (client, conn) = config
        .connect(NoTls)
        .await
        .expect("connect to the test server");
    tokio::spawn(async move {
        let _ = conn.await;
    });
    client
}

/// A full refresh of every column.
pub(crate) fn full(table: TableRef) -> PlanRequest {
    PlanRequest {
        table,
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
    }
}

/// Reads every split of a plan, one after the other, and returns the
/// batches in split order.
pub(crate) async fn read_all(source: &PostgresSource, plan: &Plan) -> Vec<RecordBatch> {
    let session = source.open(plan).await.unwrap();
    let mut out = Vec::new();
    for split in &plan.splits {
        let mut r = session.read(split).await.unwrap();
        while let Some(b) = r.next_batch().await.unwrap() {
            out.push(b);
        }
    }
    session.close().await.unwrap();
    out
}

/// Total rows of batches.
pub(crate) fn rows(batches: &[RecordBatch]) -> usize {
    batches.iter().map(RecordBatch::num_rows).sum()
}
