//! A real MySQL for the conformance kit (ADR 0129 item 7).
//!
//! `DEXAFLOW_ENGINE_TEST_MYSQL` holds `mysql://user:password@host:port` of a
//! server where the user may create databases and users (root of a
//! throwaway instance). Each test works in a database of its own and drops
//! it at the end. Without the variable the tests skip, except under CI,
//! where a missing server fails them instead of hiding them, unless the
//! job started none on purpose (`DEXAFLOW_ENGINE_TEST_MYSQL_SKIP`).

#![allow(
    dead_code,
    unreachable_pub,
    clippy::panic,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::print_stderr
)]

use std::sync::atomic::{AtomicU32, Ordering};

use arrow_array::RecordBatch;
use dexaflow_source_mysql::{
    Config, Conn, ConnectionLimits, MySqlSource, Plan, PlanRequest, Source, TableRef,
};
use futures_util::TryStreamExt;

/// Environment variable with the test server's URL.
pub const ENV: &str = "DEXAFLOW_ENGINE_TEST_MYSQL";

static NEXT: AtomicU32 = AtomicU32::new(0);

/// A database of its own on the test server.
pub struct Db {
    pub config: Config,
    pub conn: Conn,
    pub name: String,
}

impl Db {
    /// Connects, or returns `None` to skip outside CI.
    pub async fn new() -> Option<Self> {
        let Ok(url) = std::env::var(ENV) else {
            assert!(
                std::env::var_os("CI").is_none()
                    || std::env::var_os("DEXAFLOW_ENGINE_TEST_MYSQL_SKIP").is_some(),
                "{ENV} is not set: the conformance kit needs a MySQL server in CI"
            );
            eprintln!("{ENV} is not set: skipping");
            return None;
        };
        let mut config = Config::from_url(&url).expect("server URL");
        // A read that hangs fails the test instead, well inside the
        // mutation limit of 60 s per mutant.
        config.read_timeout = std::time::Duration::from_secs(10);
        let mut conn = Conn::connect(&config)
            .await
            .expect("connect to the test server");
        let name = format!(
            "conf_{}_{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        );
        conn.exec(&format!("DROP DATABASE IF EXISTS {name}"))
            .await
            .unwrap();
        conn.exec(&format!("CREATE DATABASE {name}")).await.unwrap();
        conn.exec(&format!("USE {name}")).await.unwrap();
        conn.exec("SET SESSION cte_max_recursion_depth = 10000000")
            .await
            .unwrap();
        Some(Self { config, conn, name })
    }

    /// Runs statements, one per `;`-terminated line.
    pub async fn exec(&mut self, sql: &str) {
        for stmt in sql.split(";\n").map(str::trim).filter(|s| !s.is_empty()) {
            let stmt = stmt.trim_end_matches(';');
            self.conn
                .exec(stmt)
                .await
                .unwrap_or_else(|e| panic!("{stmt}: {e}"));
        }
    }

    /// One text query.
    pub async fn query(&mut self, sql: &str) -> Vec<Vec<Option<String>>> {
        self.conn
            .query(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"))
    }

    /// A table of the test database.
    pub fn table(&self, name: &str) -> TableRef {
        TableRef::new(self.name.clone(), name)
    }

    /// A source with these limits.
    pub fn source(&self, limits: ConnectionLimits) -> MySqlSource {
        MySqlSource::new(self.config.clone(), limits)
    }

    /// A new connection in the test database, for writers that run beside a
    /// read.
    pub async fn other(&self) -> Conn {
        let mut c = Conn::connect(&self.config).await.unwrap();
        c.exec(&format!("USE {}", self.name)).await.unwrap();
        c
    }

    /// A user that may only read the test database, with these privileges
    /// on it.
    pub async fn reader_user(&mut self, user: &str, privileges: &str) -> Config {
        self.exec(&format!(
            "DROP USER IF EXISTS '{user}'@'%';\nCREATE USER '{user}'@'%' IDENTIFIED BY 'pw';\nGRANT {privileges} ON {}.* TO '{user}'@'%'",
            self.name
        ))
        .await;
        Config {
            user: user.into(),
            password: "pw".into(),
            ..self.config.clone()
        }
    }

    /// Drops the database.
    pub async fn drop(mut self) {
        self.conn
            .exec(&format!("DROP DATABASE {}", self.name))
            .await
            .unwrap();
    }
}

/// One connection, for tests that pin the reads.
pub fn one_conn() -> ConnectionLimits {
    ConnectionLimits {
        max_connections: 1,
        ..ConnectionLimits::default()
    }
}

/// Reads every split of a plan, one after the other, and returns the
/// batches in split order.
pub async fn read_all(source: &MySqlSource, plan: &Plan) -> Vec<RecordBatch> {
    let session = source.open(plan).await.unwrap();
    let mut out = Vec::new();
    for split in &plan.splits {
        let mut r = session.read(split).await.unwrap();
        while let Some(b) = r.try_next().await.unwrap() {
            out.push(b);
        }
    }
    session.close().await.unwrap();
    out
}

/// Total rows of batches.
pub fn rows(batches: &[RecordBatch]) -> usize {
    batches.iter().map(RecordBatch::num_rows).sum()
}

/// A full refresh of `table`.
pub fn full(table: TableRef) -> PlanRequest {
    PlanRequest::full(table)
}
