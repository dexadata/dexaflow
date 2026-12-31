//! A real SQL Server for the conformance kit (ADR 0129 item 7).
//!
//! `DEXAFLOW_ENGINE_TEST_SQLSERVER` holds `key=value` pairs separated by
//! `;`: `host`, `port`, `user`, `password`, and any connection extra
//! (`server_ca`, `host_name_in_certificate`, `encrypt`). The login must be
//! able to create databases and logins (`sa` of a throwaway instance).
//! Each test works in a database of its own and drops it at the end.
//! Without the variable the tests skip, except under CI, where a missing
//! server fails them instead of hiding them. CI sets it to `skip` when
//! neither this source nor the contract it implements changed, and starts
//! no server then.

#![allow(
    dead_code,
    unreachable_pub,
    clippy::panic,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::print_stderr,
    clippy::unused_self
)]

use std::time::Duration;

use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};

use arrow_array::RecordBatch;
use dexaflow_source_sqlserver::conn::{SqlClient, connect, exec, query_text};
use dexaflow_source_sqlserver::{
    Config, ConnectionLimits, Plan, PlanRequest, Source, SqlServerSource, TableRef,
};
use futures_util::TryStreamExt;
use serde_json::{Map, Value};

/// Environment variable with the test server's settings.
pub const ENV: &str = "DEXAFLOW_ENGINE_TEST_SQLSERVER";

static NEXT: AtomicU32 = AtomicU32::new(0);

/// The settings of the test server, as a host, port, user, password and
/// connection extras.
pub struct Server {
    pub host: String,
    pub port: u16,
    pub user: String,
    pub password: String,
    pub extras: Map<String, Value>,
}

impl Server {
    /// The settings, or `None` to skip outside CI.
    pub fn from_env() -> Option<Self> {
        let Ok(spec) = std::env::var(ENV) else {
            assert!(
                std::env::var_os("CI").is_none(),
                "{ENV} is not set: the conformance kit needs a SQL Server in CI"
            );
            eprintln!("{ENV} is not set: skipping");
            return None;
        };
        if spec == "skip" {
            eprintln!("{ENV} is skip: neither this source nor its contract changed");
            return None;
        }
        let mut s = Self {
            host: "127.0.0.1".into(),
            port: 1433,
            user: "sa".into(),
            password: String::new(),
            extras: Map::new(),
        };
        for pair in spec.split(';').map(str::trim).filter(|p| !p.is_empty()) {
            let (k, v) = pair.split_once('=').expect("key=value");
            match k {
                "host" => s.host = v.into(),
                "port" => s.port = v.parse().expect("port"),
                "user" => s.user = v.into(),
                "password" => s.password = v.into(),
                other => {
                    s.extras.insert(other.into(), Value::String(v.into()));
                }
            }
        }
        Some(s)
    }

    /// A configuration for `database` with these extras on top.
    pub fn config(&self, database: Option<&str>, user: &str, password: &str) -> Config {
        Config::from_connection(
            Some(&self.host),
            Some(self.port),
            database,
            Some(user),
            Some(password),
            &self.extras,
        )
        .expect("test server settings")
    }
}

/// Whether this process dropped the databases dead test processes left.
static SWEPT: AtomicBool = AtomicBool::new(false);

/// Drops the databases of test processes that are gone: a test that fails
/// never reaches its own drop, and a mutation run fails many, which would
/// fill the server's disk. A process tells another's database by the pid
/// in its name; where `/proc` is missing nothing is dropped.
pub async fn sweep_dead_databases(c: &mut SqlClient) {
    if !std::path::Path::new("/proc/self").exists() {
        return;
    }
    let Ok(rows) = query_text(
        c,
        "SELECT name FROM sys.databases WHERE name LIKE 'conf[_]%'",
    )
    .await
    else {
        return;
    };
    for name in rows
        .into_iter()
        .filter_map(|r| r.into_iter().next().flatten())
    {
        let pid = name.split('_').nth(1).unwrap_or_default();
        if pid.is_empty() || std::path::Path::new(&format!("/proc/{pid}")).exists() {
            continue;
        }
        let _ = exec(
            c,
            &format!(
                "ALTER DATABASE [{name}] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE [{name}]"
            ),
        )
        .await;
    }
}

/// A database of its own on the test server.
pub struct Db {
    pub server: Server,
    pub config: Config,
    pub conn: SqlClient,
    pub name: String,
}

impl Db {
    /// Connects, or returns `None` to skip outside CI. The database allows
    /// snapshot isolation, as a full refresh needs.
    pub async fn new() -> Option<Self> {
        Self::with_snapshot(true).await
    }

    /// A database with snapshot isolation allowed or not.
    pub async fn with_snapshot(snapshot: bool) -> Option<Self> {
        let server = Server::from_env()?;
        let admin = server.config(None, &server.user, &server.password);
        let mut c = connect(&admin).await.expect("connect to the test server");
        if !SWEPT.swap(true, Ordering::Relaxed) {
            sweep_dead_databases(&mut c).await;
        }
        let name = format!(
            "conf_{}_{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        );
        exec(
            &mut c,
            &format!(
                "IF DB_ID('{name}') IS NOT NULL BEGIN ALTER DATABASE [{name}] SET SINGLE_USER \
                 WITH ROLLBACK IMMEDIATE; DROP DATABASE [{name}] END; CREATE DATABASE [{name}]"
            ),
        )
        .await
        .unwrap();
        if snapshot {
            exec(
                &mut c,
                &format!("ALTER DATABASE [{name}] SET ALLOW_SNAPSHOT_ISOLATION ON"),
            )
            .await
            .unwrap();
        }
        c.close().await.unwrap();
        let mut config = server.config(Some(&name), &server.user, &server.password);
        // A plan a broken build blocks fails the test instead of hanging it.
        config.plan_timeout = Duration::from_secs(20);
        let conn = connect(&config).await.unwrap();
        Some(Self {
            server,
            config,
            conn,
            name,
        })
    }

    /// Runs a batch of statements.
    pub async fn exec(&mut self, sql: &str) {
        exec(&mut self.conn, sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }

    /// One text query.
    pub async fn query(&mut self, sql: &str) -> Vec<Vec<Option<String>>> {
        query_text(&mut self.conn, sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"))
    }

    /// A table of the test database, in `dbo`.
    pub fn table(&self, name: &str) -> TableRef {
        TableRef::new("dbo", name)
    }

    /// A source with these limits.
    pub fn source(&self, limits: ConnectionLimits) -> SqlServerSource {
        SqlServerSource::new(self.config.clone(), limits)
    }

    /// A source whose plans may take at most `plan_timeout`.
    pub fn source_timed(
        &self,
        limits: ConnectionLimits,
        plan_timeout: Duration,
    ) -> SqlServerSource {
        let mut config = self.config.clone();
        config.plan_timeout = plan_timeout;
        SqlServerSource::new(config, limits)
    }

    /// A new connection in the test database, for writers that run beside a
    /// read.
    pub async fn other(&self) -> SqlClient {
        connect(&self.config).await.unwrap()
    }

    /// A login and user that may only read the test database: `db_datareader`
    /// and nothing else.
    pub async fn reader_login(&mut self, login: &str) -> Config {
        let pw = "Read_Only_pw1";
        self.exec(&format!(
            "IF SUSER_ID('{login}') IS NOT NULL DROP LOGIN [{login}]; \
             CREATE LOGIN [{login}] WITH PASSWORD = '{pw}', CHECK_POLICY = OFF; \
             CREATE USER [{login}] FOR LOGIN [{login}]; \
             ALTER ROLE db_datareader ADD MEMBER [{login}]"
        ))
        .await;
        self.server.config(Some(&self.name), login, pw)
    }

    /// Drops the database.
    pub async fn drop(self) {
        let Self {
            server, conn, name, ..
        } = self;
        conn.close().await.unwrap();
        let admin = server.config(None, &server.user, &server.password);
        let mut c = connect(&admin).await.unwrap();
        exec(
            &mut c,
            &format!(
                "ALTER DATABASE [{name}] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE [{name}]"
            ),
        )
        .await
        .unwrap();
        c.close().await.unwrap();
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
pub async fn read_all(source: &SqlServerSource, plan: &Plan) -> Vec<RecordBatch> {
    let session = source.open(plan).await.unwrap();
    let mut out = Vec::new();
    for split in &plan.splits {
        let mut r = dexaflow_source_sqlserver::Session::read(&session, split)
            .await
            .unwrap();
        while let Some(b) = r.try_next().await.unwrap() {
            out.push(b);
        }
    }
    dexaflow_source_sqlserver::Session::close(session)
        .await
        .unwrap();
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

/// Rows `1..=n` of one column `i`, by a cross join of `sys.all_objects`
/// (about 2000 rows a side), for `INSERT ... SELECT`.
pub fn numbers(n: u64) -> String {
    format!(
        "SELECT TOP ({n}) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS i \
         FROM sys.all_objects a CROSS JOIN sys.all_objects b"
    )
}
