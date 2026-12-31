//! A MySQL table to Parquet through the real binary, the plan, data and
//! commit tasks chained by their return values the way the agent hands
//! them over (ADR 0127): a full refresh with a killed and retried data task,
//! and an incremental stream fanned out over data tasks across runs.
//!
//! The tests need a MySQL server where the user may create databases, in
//! `DEXAFLOW_ENGINE_TEST_MYSQL` (as for the MySQL source's conformance kit).
//! Without it they skip locally and fail under CI.

#![allow(clippy::panic, clippy::unwrap_used, reason = "test fixtures")]

use std::path::PathBuf;
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};

use dexaflow_sink_parquet::{ParquetSink, WriterOptions};
use dexaflow_source_mysql::{Config, Conn};
use object_store::ObjectStore;
use object_store::path::Path as StorePath;
use serde_json::{Value, json};

const ROWS: i64 = 20_000;

fn server() -> Option<Config> {
    match std::env::var("DEXAFLOW_ENGINE_TEST_MYSQL") {
        Ok(v) if !v.is_empty() => Some(Config::from_url(&v).unwrap()),
        _ => {
            assert!(
                std::env::var_os("CI").is_none()
                    || std::env::var_os("DEXAFLOW_ENGINE_TEST_MYSQL_SKIP").is_some(),
                "DEXAFLOW_ENGINE_TEST_MYSQL is required under CI"
            );
            None
        }
    }
}

fn exec(config: &Config, sql: &[&str]) {
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let mut c = Conn::connect(config).await.unwrap();
        c.exec("SET SESSION cte_max_recursion_depth = 10000000")
            .await
            .unwrap();
        for s in sql {
            c.exec(s).await.unwrap();
        }
        c.quit().await.unwrap();
    });
}

struct Fixture {
    dir: PathBuf,
    database: String,
    config: Config,
    data_tasks: Option<u32>,
    cursor: Option<&'static str>,
}

impl Fixture {
    fn new(config: Config) -> Self {
        static NEXT: AtomicU32 = AtomicU32::new(0);
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let id = format!("{}_{n}", std::process::id());
        let dir = std::env::temp_dir().join(format!("dexaflow-engine-etl-mysql-{id}"));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(dir.join("lake")).unwrap();
        let database = format!("etl_{id}");
        exec(
            &config,
            &[
                &format!("DROP DATABASE IF EXISTS {database}"),
                &format!("CREATE DATABASE {database}"),
                &format!(
                    "CREATE TABLE {database}.orders (id bigint PRIMARY KEY, amount decimal(12,2), \
                     note varchar(40), at datetime(6))"
                ),
            ],
        );
        let fx = Self {
            dir,
            database,
            config,
            data_tasks: None,
            cursor: None,
        };
        fx.add_orders(1, ROWS);
        fx
    }

    /// Adds the orders `from..=to`, as a writer would after a run.
    fn add_orders(&self, from: i64, to: i64) {
        exec(
            &self.config,
            &[
                &format!(
                    "INSERT INTO {}.orders WITH RECURSIVE n(i) AS \
                     (SELECT {from} UNION ALL SELECT i + 1 FROM n WHERE i < {to}) \
                     SELECT i, i * 1.5, CONCAT('order ', i), \
                     TIMESTAMP('2026-01-01') + INTERVAL i MINUTE FROM n",
                    self.database
                ),
                &format!("ANALYZE TABLE {}.orders", self.database),
            ],
        );
    }

    fn lake(&self) -> PathBuf {
        self.dir.join("lake")
    }

    fn connections(&self) -> Value {
        json!({"connections": {
            "my": {
                "conn_type": "mysql",
                "host": self.config.host,
                "port": self.config.port,
                "database": self.database,
                "user": self.config.user,
                "secret": self.config.password,
                "extras": {"ssl-mode": "DISABLED"}
            },
            "lake": {"conn_type": "fs", "extras": {"path": self.lake().to_string_lossy()}}
        }})
    }

    fn stream(&self, role: &str, mode: &str) -> Value {
        let mut s = json!({
            "name": "orders", "role": role, "mode": mode,
            "source": {"conn_id": "my", "table": "orders"},
            "sink": {"conn_id": "lake", "path": "raw/orders"}
        });
        if let Some(n) = self.data_tasks {
            s["data_tasks"] = json!(n);
        }
        if let Some(column) = self.cursor {
            s["cursor_column"] = json!(column);
            s["safety_lag_seconds"] = json!(0);
        }
        s
    }

    fn visible_rows(&self) -> u64 {
        let dir = self.lake().join("raw/orders");
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::local::LocalFileSystem::new());
        let sink = ParquetSink::new(
            store,
            StorePath::from_filesystem_path(&dir).unwrap(),
            &dir.to_string_lossy(),
            WriterOptions::default(),
        );
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(sink.visible_files())
            .unwrap()
            .iter()
            .map(|f| f.rows)
            .sum()
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
        exec(
            &self.config,
            &[&format!("DROP DATABASE IF EXISTS {}", self.database)],
        );
    }
}

/// One attempt of a stream task, as the agent would start it.
struct Attempt<'a> {
    fx: &'a Fixture,
    run: &'a str,
    role: &'a str,
    mode: &'a str,
    try_number: u32,
    epoch: u64,
    upstream: Vec<(String, Value)>,
    index: Option<u32>,
}

fn attempt<'a>(fx: &'a Fixture, run: &'a str, role: &'a str, mode: &'a str) -> Attempt<'a> {
    Attempt {
        fx,
        run,
        role,
        mode,
        try_number: 1,
        epoch: 1,
        upstream: Vec::new(),
        index: None,
    }
}

impl Attempt<'_> {
    fn command(&self) -> (Command, PathBuf) {
        let task_id = match self.index {
            Some(i) => format!("orders.{}_{i}", self.role),
            None => format!("orders.{}", self.role),
        };
        let tag = format!(
            "{}-{}-{}-{}",
            self.run, task_id, self.try_number, self.epoch
        );
        let mut stream = self.fx.stream(self.role, self.mode);
        if let Some(i) = self.index {
            stream["index"] = json!(i);
        }
        let task = self.fx.dir.join(format!("{tag}.task.json"));
        let conns = self.fx.dir.join(format!("{tag}.conns.json"));
        let result = self.fx.dir.join(format!("{tag}.result.json"));
        let upstream: serde_json::Map<String, Value> = self.upstream.iter().cloned().collect();
        let body = json!({
            "version": 1,
            "task": {
                "tenant_id": "default", "dag_id": "lake_load", "dag_version": "v1",
                "run_id": self.run, "task_id": task_id,
                "try_number": self.try_number, "attempt_epoch": self.epoch
            },
            "stream": stream,
            "upstream": upstream,
        });
        std::fs::write(&task, body.to_string()).unwrap();
        std::fs::write(&conns, self.fx.connections().to_string()).unwrap();
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_dexaflow-engine"));
        cmd.arg("stream")
            .env("DEXAFLOW_STREAM_TASK_FILE", &task)
            .env("DEXAFLOW_STREAM_CONNECTIONS_FILE", &conns)
            .env("DEXAFLOW_STREAM_RESULT_FILE", &result)
            .env(
                "DEXAFLOW_STREAM_SKIP_FILE",
                self.fx.dir.join(format!("{tag}.skip")),
            );
        (cmd, result)
    }

    /// Runs the attempt; its return value, or `None` when it skipped.
    fn run(&self) -> Option<Value> {
        self.run_logged().0
    }

    /// Runs the attempt; its return value (or `None` when it skipped) and
    /// its task log.
    fn run_logged(&self) -> (Option<Value>, String) {
        let (mut cmd, result) = self.command();
        let out = cmd.output().unwrap();
        let stderr = String::from_utf8_lossy(&out.stderr).into_owned();
        match out.status.code() {
            Some(0) => (
                Some(serde_json::from_slice(&std::fs::read(result).unwrap()).unwrap()),
                stderr,
            ),
            Some(99) => (None, stderr),
            other => panic!("exit {other:?}: {stderr}"),
        }
    }

    fn ok(&self) -> Value {
        self.run().unwrap()
    }

    fn killed(&self) {
        let (mut cmd, result) = self.command();
        let mut child = cmd.spawn().unwrap();
        let _ = child.kill();
        let _ = child.wait();
        let _ = std::fs::remove_file(result);
    }
}

/// The plan's "stream planned" line of the task log on stderr.
fn planned_line(stderr: &str) -> Value {
    stderr
        .lines()
        .filter_map(|l| serde_json::from_str::<Value>(l).ok())
        .find(|v| v["msg"] == "stream planned")
        .unwrap_or_else(|| panic!("no plan line in {stderr}"))
}

/// One run: the plan, every data task (each killed once, then retried) and
/// the commit. Returns the plan value and the commit's value, or `None`
/// when the run had nothing to publish.
fn whole_run(fx: &Fixture, run: &str, mode: &str) -> (Value, Option<Value>) {
    let plan = attempt(fx, run, "plan", mode).ok();
    let mut upstream = vec![("orders.plan".to_owned(), plan.clone())];
    for i in 0..fx.data_tasks.unwrap_or(1) {
        let mut d = attempt(fx, run, "data", mode);
        d.index = fx.data_tasks.map(|_| i);
        d.upstream = vec![("orders.plan".to_owned(), plan.clone())];
        d.killed();
        d.try_number = 2;
        d.epoch = 2;
        if let Some(v) = d.run() {
            let id = match d.index {
                Some(i) => format!("orders.data_{i}"),
                None => "orders.data".to_owned(),
            };
            upstream.push((id, v));
        }
    }
    let mut c = attempt(fx, run, "commit", mode);
    c.upstream = upstream;
    (plan, c.run())
}

#[test]
fn a_mysql_table_loads_every_row_once_through_a_killed_data_task() {
    let Some(config) = server() else { return };
    let fx = Fixture::new(config);
    let (plan, done) = whole_run(&fx, "run1", "replace");
    assert_eq!(plan["dexaflow_stream"], "plan");
    assert_eq!(plan["source"]["view"], "session_snapshot", "{plan}");
    // MySQL reads no column as its text: every type it plans is mapped.
    assert!(plan.get("text_columns").is_none(), "{plan}");
    let done = done.unwrap();
    assert_eq!(done["outcome"], "applied", "{done}");
    assert_eq!(done["rows"], ROWS);
    assert_eq!(fx.visible_rows(), ROWS as u64);
    // A second full refresh replaces the rows: still each one once.
    let (_, done) = whole_run(&fx, "run2", "replace");
    assert_eq!(done.unwrap()["outcome"], "applied");
    assert_eq!(fx.visible_rows(), ROWS as u64);
}

#[test]
fn an_incremental_mysql_stream_fans_out_and_appends_each_row_once_across_runs() {
    let Some(config) = server() else { return };
    let mut fx = Fixture::new(config);
    fx.data_tasks = Some(3);
    fx.cursor = Some("id");

    // The plan logs why it has its splits.
    let (value, log) = attempt(&fx, "run0", "plan", "append").run_logged();
    let line = planned_line(&log);
    let reason = line["split_reason"].as_str().unwrap();
    assert!(!reason.is_empty(), "{line}");
    assert_eq!(reason, value.unwrap()["source"]["split_reason"], "{line}");

    let (plan1, done1) = whole_run(&fx, "run1", "append");
    // Spread over data tasks: a bounded window, which any data task may
    // read. A window this small is one split, so one task reads and the
    // other two skip; the conformance kit checks the cuts of a larger one.
    assert_eq!(plan1["source"]["view"], "bounded_window", "{plan1}");
    assert_eq!(plan1["assignment"], json!([[0], [], []]), "{plan1}");
    assert_eq!(done1.unwrap()["rows"], ROWS);
    assert_eq!(fx.visible_rows(), ROWS as u64);

    // The next run reads only the rows past the stored cursor.
    fx.add_orders(ROWS + 1, ROWS + 250);
    let (plan2, done2) = whole_run(&fx, "run2", "append");
    assert_eq!(plan2["expected"], json!({"cursor": plan1["cursor_to"]}));
    assert_eq!(done2.unwrap()["rows"], 250);
    assert_eq!(fx.visible_rows(), ROWS as u64 + 250);

    // Nothing new: the plan keeps the cursor and the other tasks skip.
    let (plan3, done3) = whole_run(&fx, "run3", "append");
    assert_eq!(plan3["publish"], false, "{plan3}");
    assert_eq!(plan3["cursor_to"], plan2["cursor_to"]);
    assert!(done3.is_none());
    assert_eq!(fx.visible_rows(), ROWS as u64 + 250);
}
