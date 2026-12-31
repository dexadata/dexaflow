//! A Postgres the tests may write to, named by `DEXAFLOW_ENGINE_TEST_PG`
//! (a libpq key value string, for example
//! `host=127.0.0.1 port=5432 user=postgres dbname=postgres sslmode=disable`).
//! Each fixture writes in a schema of its own and drops it at the end.
//! Without the variable every test returns early and says why.

#![allow(
    dead_code,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::print_stderr,
    unreachable_pub,
    reason = "test support shared by several test binaries"
)]

use std::str::FromStr as _;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};

use arrow_array::{Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use dexaflow_engine_commit::{AssumeLive, CommitReport, DataTask, run_commit_task, run_data_task};
use dexaflow_engine_core::{
    Attempt, Capture, CommitPlan, Cursor, Error, Expected, Generation, LoadMode, NoObserver,
    StreamRef,
};
use dexaflow_sink_postgres::PostgresSink;
use dexaflow_source_postgres::{TableRef, Tls};
use tokio_postgres::Config;

pub const ENV: &str = "DEXAFLOW_ENGINE_TEST_PG";

static NEXT: AtomicU32 = AtomicU32::new(0);

pub struct Pg {
    pub config: Config,
    pub schema: String,
    pub client: tokio_postgres::Client,
}

impl Pg {
    /// A fresh schema, or `None` when no Postgres is named.
    pub async fn new() -> Option<Self> {
        let Ok(raw) = std::env::var(ENV) else {
            eprintln!("{ENV} is not set: skipping");
            return None;
        };
        let config = Config::from_str(&raw).unwrap();
        let schema = format!(
            "dexaflow_sink_{}_{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        );
        let client = dexaflow_source_postgres::connect(&config, &Tls::disabled())
            .await
            .unwrap();
        client
            .batch_execute(&format!(
                "DROP SCHEMA IF EXISTS {schema} CASCADE; CREATE SCHEMA {schema}"
            ))
            .await
            .unwrap();
        Some(Self {
            config,
            schema,
            client,
        })
    }

    pub fn target(&self) -> TableRef {
        TableRef::new(self.schema.clone(), "orders")
    }

    pub fn sink(&self) -> PostgresSink {
        PostgresSink::new(self.config.clone(), Tls::disabled(), self.target()).unwrap()
    }

    /// Every row of `sql` as text.
    pub async fn rows(&self, sql: &str) -> Vec<Vec<Option<String>>> {
        let rows = self.client.simple_query(sql).await.unwrap();
        rows.into_iter()
            .filter_map(|m| match m {
                tokio_postgres::SimpleQueryMessage::Row(r) => {
                    Some((0..r.len()).map(|i| r.get(i).map(str::to_owned)).collect())
                }
                _ => None,
            })
            .collect()
    }

    /// The target's `id, name` in id order.
    pub async fn orders(&self) -> Vec<(i64, Option<String>)> {
        self.rows(&format!(
            "SELECT id, name FROM {} ORDER BY id",
            self.target().sql()
        ))
        .await
        .into_iter()
        .map(|r| (r[0].as_ref().unwrap().parse().unwrap(), r[1].clone()))
        .collect()
    }

    /// The stage tables of the fixture's schema.
    pub async fn stages(&self) -> Vec<String> {
        self.tables_like("")
            .await
            .into_iter()
            .filter(|t| {
                let parts: Vec<&str> = t.split('_').collect();
                parts.len() == 5 && parts[1] == "dexaflow" && parts[3] == "s"
            })
            .collect()
    }

    /// Whether the target does not exist.
    pub async fn orders_missing(&self) -> bool {
        !self.tables_like("").await.iter().any(|t| t == "orders")
    }

    /// The tables of the fixture's schema whose name starts with `prefix`.
    pub async fn tables_like(&self, prefix: &str) -> Vec<String> {
        self.rows(&format!(
            "SELECT tablename FROM pg_tables WHERE schemaname = '{}' AND tablename LIKE '{prefix}%' ORDER BY 1",
            self.schema
        ))
        .await
        .into_iter()
        .map(|r| r[0].clone().unwrap())
        .collect()
    }

    /// The fixture on a new session, once the server answers again (after
    /// a restart), for up to a minute.
    pub async fn reconnected(self) -> Self {
        for _ in 0..120 {
            if let Ok(client) =
                dexaflow_source_postgres::connect(&self.config, &Tls::disabled()).await
            {
                return Self { client, ..self };
            }
            tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        }
        panic!("the server did not come back");
    }

    pub async fn drop(self) {
        self.client
            .batch_execute(&format!("DROP SCHEMA IF EXISTS {} CASCADE", self.schema))
            .await
            .unwrap();
    }
}

pub fn stream() -> StreamRef {
    StreamRef::new("t", "d", "orders").unwrap()
}

pub fn generation(run: &str) -> Generation {
    Generation {
        run_id: run.into(),
        plan_try: 1,
        plan_epoch: 1,
    }
}

pub fn schema(key_nullable: bool) -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, key_nullable),
        Field::new("name", DataType::Utf8, true),
    ]))
}

pub fn batch(ids: &[i64], name: &str) -> RecordBatch {
    RecordBatch::try_new(
        schema(false),
        vec![
            Arc::new(Int64Array::from(ids.to_vec())),
            Arc::new(StringArray::from(vec![name; ids.len()])),
        ],
    )
    .unwrap()
}

/// Runs data task `task` of `g` over `batches` and returns its marker.
pub async fn stage(
    sink: &PostgresSink,
    g: &Generation,
    task: &str,
    batches: Vec<RecordBatch>,
) -> String {
    let schema = batches
        .first()
        .map_or_else(|| schema(false), RecordBatch::schema);
    run_data_task(
        sink,
        &DataTask {
            stream: stream(),
            generation: g.clone(),
            attempt: Attempt::new(task, 1, 1).unwrap(),
            schema,
        },
        futures::stream::iter(batches.into_iter().map(Ok)),
        futures::future::pending(),
        &NoObserver,
    )
    .await
    .unwrap()
}

pub fn plan(g: &Generation, mode: LoadMode, expected: Expected, to: Option<&str>) -> CommitPlan {
    CommitPlan {
        stream: stream(),
        generation: g.clone(),
        mode,
        expected,
        cursor_to: to.map(|c| Cursor(c.into())),
        cursor_column: to.map(|_| "id".to_owned()),
        capture: Capture::Cursor,
        unique_key: if mode == LoadMode::Merge {
            vec!["id".into()]
        } else {
            Vec::new()
        },
    }
}

pub async fn commit(
    sink: &PostgresSink,
    plan: CommitPlan,
    markers: &[String],
) -> Result<CommitReport, Error> {
    run_commit_task(sink, plan, markers, &AssumeLive, &NoObserver).await
}

pub fn cursor(c: &str) -> Expected {
    Expected::Cursor(Some(Cursor(c.into())))
}
