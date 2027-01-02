//! The stream mode end to end through the real binary: a Postgres table to
//! Parquet on a local directory, the plan, data and commit tasks chained by
//! their return values the way the agent hands them over (ADR 0127), with a
//! killed and retried data task, a rerun commit and a rerun plan.
//!
//! The tests need a Postgres server where the user may create schemas, in
//! `DEXAFLOW_ENGINE_TEST_PG` (as for the Postgres source's conformance
//! kit). Without it they skip locally and fail under CI.

#![allow(clippy::panic, clippy::unwrap_used, reason = "test fixtures")]

mod common;

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};

use dexaflow_sink_parquet::{ParquetSink, WriterOptions};
use object_store::ObjectStore;
use object_store::path::Path as StorePath;
use serde_json::{Value, json};

const ROWS: i64 = 20_000;

fn pg() -> Option<String> {
    match std::env::var("DEXAFLOW_ENGINE_TEST_PG") {
        Ok(v) if !v.is_empty() => Some(v),
        _ => {
            assert!(
                std::env::var_os("CI").is_none(),
                "DEXAFLOW_ENGINE_TEST_PG is required under CI"
            );
            None
        }
    }
}

/// The libpq style `key=value` fields of the test server.
fn fields(conn: &str) -> BTreeMap<String, String> {
    conn.split_whitespace()
        .filter_map(|kv| kv.split_once('='))
        .map(|(k, v)| (k.to_owned(), v.to_owned()))
        .collect()
}

fn psql(conn: &str, sql: &str) {
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let (client, connection) = tokio_postgres::connect(conn, tokio_postgres::NoTls)
            .await
            .unwrap();
        tokio::spawn(connection);
        client.batch_execute(sql).await.unwrap();
    });
}

struct Fixture {
    dir: PathBuf,
    schema: String,
    conn: String,
    /// A bucket sink instead of the local directory: its connection, and
    /// the store and root the test reads the table through.
    remote: Option<(Value, Arc<dyn ObjectStore>, StorePath, String)>,
    /// The stream's transform SQL.
    transform: Option<String>,
    /// The stream's data task count, when it fans out.
    data_tasks: Option<u32>,
    /// The cursor column of an incremental stream, and its safety lag.
    cursor: Option<(&'static str, Option<u64>)>,
    /// The stream's `on_schema_change`, when it sets one.
    policy: Option<&'static str>,
    /// The stream's unknown type setting, when it names one.
    unknown_types: Option<&'static str>,
    /// The stream's bad value setting, when it names one.
    on_bad_value: Option<&'static str>,
    /// An Iceberg REST catalog the sink publishes through: its connection
    /// and the catalog table's namespace and name.
    catalog: Option<(Value, String, String)>,
    /// A Postgres sink: the stream loads `<schema>.orders_copy` on the
    /// test server instead of Parquet files.
    pg_sink: bool,
    /// Another sink and its connection, in place of the local directory.
    other_sink: Option<(Value, Value)>,
    /// The operator's connection limit, which the task file carries under
    /// `limits` (version 2), as the Local edition sets it.
    max_connections: Option<u32>,
}

impl Fixture {
    fn new(conn: &str) -> Self {
        static NEXT: AtomicU32 = AtomicU32::new(0);
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let id = format!("{}_{n}", std::process::id());
        let dir = std::env::temp_dir().join(format!("dexaflow-engine-etl-{id}"));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(dir.join("lake")).unwrap();
        let schema = format!("etl_{id}");
        psql(
            conn,
            &format!(
                "DROP SCHEMA IF EXISTS {schema} CASCADE; CREATE SCHEMA {schema};
                 CREATE TABLE {schema}.orders (id bigint PRIMARY KEY, amount numeric(12,2), note text, at timestamptz);
                 INSERT INTO {schema}.orders
                   SELECT g, g * 1.5, 'order ' || g, '2026-01-01'::timestamptz + g * interval '1 minute'
                   FROM generate_series(1, {ROWS}) g;
                 ANALYZE {schema}.orders;"
            ),
        );
        Self {
            dir,
            schema,
            conn: conn.to_owned(),
            remote: None,
            transform: None,
            data_tasks: None,
            cursor: None,
            policy: None,
            unknown_types: None,
            on_bad_value: None,
            catalog: None,
            pg_sink: false,
            other_sink: None,
            max_connections: None,
        }
    }

    /// Changes the source table, as its owner would between two runs.
    fn alter_orders(&self, change: &str) {
        psql(
            &self.conn,
            &format!("ALTER TABLE {}.orders {change}", self.schema),
        );
    }

    /// Adds the orders `from..=to`, as a writer would after a run.
    fn add_orders(&self, from: i64, to: i64) {
        psql(
            &self.conn,
            &format!(
                "INSERT INTO {}.orders
                   SELECT g, g * 1.5, 'order ' || g, '2026-01-01'::timestamptz + g * interval '1 minute'
                   FROM generate_series({from}, {to}) g",
                self.schema
            ),
        );
    }

    fn lake(&self) -> PathBuf {
        self.dir.join("lake")
    }

    fn connections(&self) -> Value {
        let mut all = self.connections_of_sources();
        if self.pg_sink {
            all["connections"]["lake"] = all["connections"]["pg"].clone();
        }
        if let Some((_, conn)) = &self.other_sink {
            all["connections"]["lake"] = conn.clone();
        }
        all
    }

    fn connections_of_sources(&self) -> Value {
        let f = fields(&self.conn);
        let mut v = json!({"connections": {
            "pg": {
                "conn_type": "postgres",
                "host": f.get("host").cloned().unwrap_or_else(|| "127.0.0.1".into()),
                "port": f.get("port").map_or(5432, |p| p.parse::<u16>().unwrap()),
                "database": f.get("dbname").cloned().unwrap_or_else(|| "postgres".into()),
                "user": f.get("user").cloned().unwrap_or_else(|| "postgres".into()),
                "secret": f.get("password").cloned().unwrap_or_default(),
                "extras": {"sslmode": "disable"}
            },
            "lake": self.remote.as_ref().map_or_else(
                || json!({"conn_type": "fs", "extras": {"path": self.lake().to_string_lossy()}}),
                |(c, _, _, _)| c.clone(),
            ),
        }});
        if let Some((c, _, _)) = &self.catalog {
            v["connections"]["cat"] = c.clone();
        }
        v
    }

    fn stream(&self, role: &str, mode: &str) -> Value {
        let mut s = json!({
            "name": "orders", "role": role, "mode": mode,
            "source": {"conn_id": "pg", "table": format!("{}.orders", self.schema)},
            "sink": {"conn_id": "lake", "path": "raw/orders"}
        });
        if self.pg_sink {
            s["sink"] = json!({
                "conn_id": "lake", "format": "postgres",
                "table": format!("{}.orders_copy", self.schema),
            });
        }
        if let Some((sink, _)) = &self.other_sink {
            s["sink"] = sink.clone();
        }
        if mode == "merge" {
            s["key"] = json!(["id"]);
        }
        if let Some(sql) = &self.transform {
            s["transform"] = json!({"sql": sql});
        }
        if let Some((_, namespace, table)) = &self.catalog {
            s["sink"]["catalog"] =
                json!({"conn_id": "cat", "namespace": [namespace], "table": table});
        }
        if let Some(n) = self.data_tasks {
            s["data_tasks"] = json!(n);
        }
        if let Some(policy) = self.policy {
            s["on_schema_change"] = json!(policy);
        }
        if let Some(u) = self.unknown_types {
            s["unknown_types"] = json!(u);
        }
        if let Some(b) = self.on_bad_value {
            s["on_bad_value"] = json!(b);
        }
        if let Some((column, lag)) = self.cursor {
            s["cursor_column"] = json!(column);
            if let Some(lag) = lag {
                s["safety_lag_seconds"] = json!(lag);
            }
        }
        s
    }

    fn sink(&self) -> ParquetSink {
        if let Some((_, store, root, location)) = &self.remote {
            let sink = ParquetSink::new(
                Arc::clone(store),
                StorePath::from(format!("{root}/raw/orders")),
                &format!("{location}/raw/orders"),
                WriterOptions::default(),
            );
            let Some((c, namespace, table)) = &self.catalog else {
                return sink;
            };
            let mut config = dexaflow_sink_parquet::CatalogConfig::new(
                c["host"].as_str().unwrap(),
                vec![namespace.clone()],
                table,
            );
            config.warehouse = c["extras"]["warehouse"].as_str().map(str::to_owned);
            if c["extras"]["location"] == "catalog" {
                config.location = dexaflow_sink_parquet::TableLocation::Catalog;
            }
            config.vended_credentials = c["extras"]["credentials"] == "vended";
            return sink.with_catalog(config).unwrap();
        }
        let dir = self.lake().join("raw/orders");
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::local::LocalFileSystem::new());
        ParquetSink::new(
            store,
            StorePath::from_filesystem_path(&dir).unwrap(),
            &dir.to_string_lossy(),
            WriterOptions::default(),
        )
    }

    /// Runs `sql` on the test server and returns its rows as text.
    fn query(&self, sql: &str) -> Vec<Vec<Option<String>>> {
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            let (client, connection) = tokio_postgres::connect(&self.conn, tokio_postgres::NoTls)
                .await
                .unwrap();
            tokio::spawn(connection);
            client
                .simple_query(sql)
                .await
                .unwrap()
                .into_iter()
                .filter_map(|m| match m {
                    tokio_postgres::SimpleQueryMessage::Row(r) => {
                        Some((0..r.len()).map(|i| r.get(i).map(str::to_owned)).collect())
                    }
                    _ => None,
                })
                .collect()
        })
    }

    fn visible_rows(&self) -> u64 {
        if self.pg_sink {
            let table = format!("{}.orders_copy", self.schema);
            let found = self.query(&format!("SELECT to_regclass('{table}') IS NOT NULL"));
            if found[0][0].as_deref() != Some("t") {
                return 0;
            }
            let rows = self.query(&format!("SELECT count(*) FROM {table}"));
            return rows[0][0].as_deref().unwrap().parse().unwrap();
        }
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            let sink = self.sink();
            // A table the plan has not created yet has no rows.
            match sink.at_catalog_table().await {
                Ok(s) => s.visible_files().await,
                Err(_) => Ok(Vec::new()),
            }
        })
        .unwrap()
        .iter()
        .map(|f| f.rows)
        .sum()
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
        psql(
            &self.conn,
            &format!("DROP SCHEMA IF EXISTS {} CASCADE", self.schema),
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
    upstream: Vec<(&'a str, Value)>,
    /// The data task's index in a fanned out stream.
    index: Option<u32>,
}

impl Attempt<'_> {
    fn command(&self) -> (Command, PathBuf, PathBuf) {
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
        let metrics = self.fx.dir.join(format!("{tag}.metrics.json"));
        let upstream: serde_json::Map<String, Value> = self
            .upstream
            .iter()
            .map(|(k, v)| ((*k).to_owned(), v.clone()))
            .collect();
        let mut body = json!({
            "version": 1,
            "task": {
                "tenant_id": "default", "dag_id": "lake_load", "dag_version": "v1",
                "run_id": self.run, "task_id": task_id,
                "try_number": self.try_number, "attempt_epoch": self.epoch
            },
            "stream": stream,
            "upstream": upstream,
        });
        if let Some(n) = self.fx.max_connections {
            body["version"] = json!(2);
            body["limits"] = json!({"max_connections": n});
        }
        std::fs::write(&task, body.to_string()).unwrap();
        std::fs::write(&conns, self.fx.connections().to_string()).unwrap();
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_dexaflow-engine"));
        cmd.arg("stream")
            .env("DEXAFLOW_STREAM_TASK_FILE", &task)
            .env("DEXAFLOW_STREAM_CONNECTIONS_FILE", &conns)
            .env("DEXAFLOW_STREAM_RESULT_FILE", &result)
            .env("DEXAFLOW_TASK_METRICS_PATH", &metrics);
        (cmd, result, metrics)
    }

    /// Runs the attempt to its end and returns its return value.
    fn ok(&self) -> Value {
        self.ok_logged().0
    }

    /// Runs the attempt to its end and returns its return value and log.
    fn ok_logged(&self) -> (Value, String) {
        let (mut cmd, result, _) = self.command();
        let out = cmd.output().unwrap();
        let stderr = String::from_utf8_lossy(&out.stderr).into_owned();
        assert_eq!(out.status.code(), Some(0), "{stderr}");
        assert!(!stderr.contains("hunter2"));
        let value = serde_json::from_slice(&std::fs::read(result).unwrap()).unwrap();
        (value, stderr)
    }

    /// Runs the attempt to its end with the extra variables `env`.
    fn ok_with(&self, env: &[(&str, &str)]) {
        let (mut cmd, _, _) = self.command();
        // No parent: the task's span is a root, sampled by the default
        // sampler. A TRACEPARENT inherited from the runner could say not
        // sampled, and the children would follow it.
        cmd.env_remove("TRACEPARENT").envs(env.iter().copied());
        let out = cmd.output().unwrap();
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert_eq!(out.status.code(), Some(0), "{stderr}");
    }

    /// Starts the attempt and kills it with SIGKILL at once.
    fn killed(&self) {
        let (mut cmd, result, _) = self.command();
        let mut child = cmd.spawn().unwrap();
        let _ = child.kill();
        let _ = child.wait();
        let _ = std::fs::remove_file(result);
    }

    /// Runs the attempt to its end and returns its task log.
    fn log(&self) -> String {
        let (mut cmd, _, _) = self.command();
        let out = cmd.output().unwrap();
        let stderr = String::from_utf8_lossy(&out.stderr).into_owned();
        assert_eq!(out.status.code(), Some(0), "{stderr}");
        stderr
    }

    fn metrics(&self) -> Value {
        let (_, _, metrics) = self.command();
        serde_json::from_slice(&std::fs::read(metrics).unwrap()).unwrap()
    }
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

/// Runs `a` to its end and returns its exit code and log.
/// The plan's "stream planned" line of the task log on stderr.
fn planned_line(stderr: &str) -> Value {
    stderr
        .lines()
        .filter_map(|l| serde_json::from_str::<Value>(l).ok())
        .find(|v| v["msg"] == "stream planned")
        .unwrap_or_else(|| panic!("no plan line in {stderr}"))
}

fn failed(a: &Attempt<'_>) -> (Option<i32>, String) {
    let (mut cmd, _, _) = a.command();
    let out = cmd.output().unwrap();
    (
        out.status.code(),
        String::from_utf8_lossy(&out.stderr).into_owned(),
    )
}

#[test]
fn a_fanned_out_stream_reads_a_session_snapshot_on_its_first_data_task() {
    let Some(conn) = pg() else { return };
    let mut fx = Fixture::new(&conn);
    fx.data_tasks = Some(3);
    let plan = attempt(&fx, "run1", "plan", "replace").ok();
    // A full refresh of Postgres reads under one session snapshot, which
    // cannot cross pods (ADR 0128 item 1): every split on data task 0.
    let shares = plan["assignment"].as_array().unwrap();
    assert_eq!(shares.len(), 3, "{plan}");
    assert_eq!(
        u64::try_from(shares[0].as_array().unwrap().len()).unwrap(),
        plan["splits"].as_u64().unwrap()
    );
    assert_eq!((&shares[1], &shares[2]), (&json!([]), &json!([])));
    let data = |index: u32| {
        let mut d = attempt(&fx, "run1", "data", "replace");
        d.index = Some(index);
        d.upstream = vec![("orders.plan", plan.clone())];
        d
    };
    let first = data(0).ok();
    assert_eq!(
        (first["index"].as_u64(), first["rows"].as_u64()),
        (Some(0), Some(ROWS as u64))
    );

    // Data task 1 skips: the reason in the skip file, the agent's skip code.
    let skip_file = fx.dir.join("skip-1.txt");
    let d1 = data(1);
    let (mut cmd, result, _) = d1.command();
    let out = cmd
        .env("DEXAFLOW_STREAM_SKIP_FILE", &skip_file)
        .output()
        .unwrap();
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(99), "{stderr}");
    assert!(stderr.contains("stream task skipped"), "{stderr}");
    assert_eq!(
        std::fs::read_to_string(&skip_file).ok().as_deref(),
        Some("stream orders: data task 1 of 3 has no split")
    );
    assert!(!result.exists(), "a skipped data task returns no value");
    // Without the skip file the agent would read 99 as a failure: the
    // engine fails instead, with the contract code.
    let (code, stderr) = failed(&data(2));
    assert_eq!(code, Some(3), "{stderr}");
    assert!(
        stderr.contains("DEXAFLOW_STREAM_SKIP_FILE is not set"),
        "{stderr}"
    );

    // The commit refuses a missing marker and a marker the plan gave no
    // split, before publishing anything.
    let commit = |upstream: Vec<(&'static str, Value)>| {
        let mut c = attempt(&fx, "run1", "commit", "replace");
        c.upstream = upstream;
        c
    };
    let mut stray = first.clone();
    stray["index"] = json!(1);
    let (code, stderr) = failed(&commit(vec![
        ("orders.plan", plan.clone()),
        ("orders.data_1", stray),
    ]));
    assert_eq!(code, Some(3), "{stderr}");
    assert!(
        stderr.contains("data task 0 got splits from the plan but returned no done marker"),
        "{stderr}"
    );
    let mut stray = first.clone();
    stray["index"] = json!(2);
    let (code, stderr) = failed(&commit(vec![
        ("orders.plan", plan.clone()),
        ("orders.data_0", first.clone()),
        ("orders.data_2", stray),
    ]));
    assert_eq!(code, Some(3), "{stderr}");
    assert!(
        stderr.contains("data task 2 returned a done marker but the plan gave it no split"),
        "{stderr}"
    );
    assert!(!Path::new(&fx.lake().join("raw/orders/metadata")).exists());

    let done = commit(vec![
        ("orders.plan", plan.clone()),
        ("orders.data_0", first),
    ])
    .ok();
    assert_eq!(done["outcome"], "applied");
    assert_eq!(fx.visible_rows(), ROWS as u64);
}

#[test]
fn the_plan_logs_why_it_has_its_splits() {
    let Some(conn) = pg() else { return };
    let fx = Fixture::new(&conn);
    let plan = attempt(&fx, "run1", "plan", "replace");
    let line = planned_line(&plan.log());
    let value = plan.ok();
    let reason = line["split_reason"].as_str().unwrap();
    assert!(!reason.is_empty(), "{line}");
    assert_eq!(reason, value["source"]["split_reason"], "{line}");
}

#[test]
fn a_data_task_of_another_fan_out_than_its_plan_is_a_contract_error() {
    let Some(conn) = pg() else { return };
    let mut fx = Fixture::new(&conn);
    fx.data_tasks = Some(2);
    let plan = attempt(&fx, "run1", "plan", "replace").ok();
    // The DAG was redeployed with another data_tasks under the same plan.
    fx.data_tasks = Some(3);
    let mut d = attempt(&fx, "run1", "data", "replace");
    d.index = Some(0);
    d.upstream = vec![("orders.plan", plan)];
    let (code, stderr) = failed(&d);
    assert_eq!(code, Some(3), "{stderr}");
    assert!(
        stderr.contains("spread its splits over 2 data tasks"),
        "{stderr}"
    );
}

#[test]
fn a_replace_stream_loads_every_row_once_through_kills_retries_and_reruns() {
    let Some(conn) = pg() else { return };
    let fx = Fixture::new(&conn);

    let plan = attempt(&fx, "run1", "plan", "replace").ok();
    assert_eq!(plan["dexaflow_stream"], "plan");
    assert_eq!(plan["stream"], "orders");
    assert!(plan["splits"].as_u64().unwrap() >= 1, "{plan}");

    // The first data attempt dies; its retry is the live attempt, and only
    // its marker reaches the commit, as the control plane records only the
    // live attempt's return value.
    let mut data = attempt(&fx, "run1", "data", "replace");
    data.upstream = vec![("orders.plan", plan.clone())];
    data.killed();
    data.try_number = 2;
    data.epoch = 2;
    let staged = data.ok();
    assert_eq!(staged["dexaflow_stream"], "data");
    assert_eq!(staged["rows"], ROWS);
    let metrics = data.metrics();
    assert_eq!(metrics["rows_read"], ROWS);
    assert_eq!(metrics["rows_written"], ROWS);
    assert!(metrics["bytes_written"].as_u64().unwrap() > 0);
    assert_eq!(fx.visible_rows(), 0, "nothing is visible before the commit");

    let mut commit = attempt(&fx, "run1", "commit", "replace");
    commit.upstream = vec![
        ("orders.plan", plan.clone()),
        ("orders.data", staged.clone()),
    ];
    let done = commit.ok();
    assert_eq!(done["outcome"], "applied", "{done}");
    assert_eq!(done["rows"], ROWS);
    assert_eq!(fx.visible_rows(), ROWS as u64);

    // A rerun commit (a clear of the commit task) finds its id applied.
    commit.try_number = 2;
    commit.epoch = 2;
    let again = commit.ok();
    assert_eq!(again["outcome"], "already_applied", "{again}");
    assert_eq!(again["commit_id"], done["commit_id"]);
    assert_eq!(fx.visible_rows(), ROWS as u64);

    // A rerun plan is a new generation; replace swaps the data, so the
    // table still holds every row once.
    let mut plan2 = attempt(&fx, "run1", "plan", "replace");
    plan2.try_number = 2;
    plan2.epoch = 3;
    let plan2 = plan2.ok();
    assert_ne!(plan2["generation"], plan["generation"]);
    let mut data2 = attempt(&fx, "run1", "data", "replace");
    data2.upstream = vec![("orders.plan", plan2.clone())];
    let staged2 = data2.ok();
    let mut commit2 = attempt(&fx, "run1", "commit", "replace");
    commit2.upstream = vec![("orders.plan", plan2), ("orders.data", staged2)];
    commit2.try_number = 3;
    commit2.epoch = 4;
    let done2 = commit2.ok();
    assert_eq!(done2["outcome"], "applied", "{done2}");
    assert_ne!(done2["commit_id"], done["commit_id"]);
    assert_eq!(fx.visible_rows(), ROWS as u64);
}

/// Every file under `dir`, at any depth.
fn files_under(dir: &std::path::Path) -> Vec<PathBuf> {
    let mut out = Vec::new();
    let Ok(entries) = std::fs::read_dir(dir) else {
        return out;
    };
    for entry in entries {
        let path = entry.unwrap().path();
        if path.is_dir() {
            out.extend(files_under(&path));
        } else {
            out.push(path);
        }
    }
    out
}

/// Runs the commit `a` to its end and returns its log.
fn commit_log(a: &Attempt<'_>) -> String {
    let (mut cmd, _, _) = a.command();
    let out = cmd.output().unwrap();
    let stderr = String::from_utf8_lossy(&out.stderr).into_owned();
    assert_eq!(out.status.code(), Some(0), "{stderr}");
    stderr
}

/// Plans and stages `run`, and returns its commit attempt.
fn staged_run<'a>(fx: &'a Fixture, run: &'a str) -> Attempt<'a> {
    let plan = attempt(fx, run, "plan", "replace").ok();
    let mut data = attempt(fx, run, "data", "replace");
    data.upstream = vec![("orders.plan", plan.clone())];
    let staged = data.ok();
    let mut commit = attempt(fx, run, "commit", "replace");
    commit.upstream = vec![("orders.plan", plan), ("orders.data", staged)];
    commit
}

#[test]
fn a_commit_sweeps_what_aged_out_of_the_sink_and_not_again_within_the_interval() {
    let Some(conn) = pg() else { return };
    let fx = Fixture::new(&conn);
    let table = fx.lake().join("raw/orders");

    // A run that staged its rows and never committed, longer ago than the
    // sink's retention of a week.
    let _abandoned = staged_run(&fx, "run0");
    let orphans = files_under(&table);
    assert!(orphans.len() >= 2, "a part and its marker: {orphans:?}");
    let long_ago = std::time::SystemTime::now() - std::time::Duration::from_hours(8 * 24);
    for f in &orphans {
        std::fs::File::options()
            .write(true)
            .open(f)
            .unwrap()
            .set_modified(long_ago)
            .unwrap();
    }

    let log = commit_log(&staged_run(&fx, "run1"));
    let swept: Value = log
        .lines()
        .filter_map(|l| serde_json::from_str::<Value>(l).ok())
        .find(|l| l["msg"] == "sink swept")
        .unwrap_or_else(|| panic!("the commit did not sweep: {log}"));
    assert_eq!(swept["deleted"], orphans.len(), "{log}");
    for f in &orphans {
        assert!(!f.exists(), "{} survived the sweep", f.display());
    }
    assert_eq!(fx.visible_rows(), ROWS as u64);

    // The next commit is within the interval: it lists nothing.
    let log = commit_log(&staged_run(&fx, "run2"));
    assert!(!log.contains("sink swept"), "{log}");
    assert_eq!(fx.visible_rows(), ROWS as u64);
}

#[test]
fn a_commit_of_an_old_plan_after_a_newer_publish_fails_without_publishing() {
    let Some(conn) = pg() else { return };
    let fx = Fixture::new(&conn);
    let run = |name: &'static str, epoch: u64| {
        let mut p = attempt(&fx, name, "plan", "replace");
        p.epoch = epoch;
        let plan = p.ok();
        let mut d = attempt(&fx, name, "data", "replace");
        d.upstream = vec![("orders.plan", plan.clone())];
        (plan, d.ok())
    };
    let (old_plan, old_data) = run("run_a", 1);
    let (new_plan, new_data) = run("run_b", 1);
    let mut c = attempt(&fx, "run_b", "commit", "replace");
    c.upstream = vec![("orders.plan", new_plan), ("orders.data", new_data)];
    assert_eq!(c.ok()["outcome"], "applied");
    // Both plans read an empty sink; the newer one published first, so the
    // older commit's precondition no longer holds (ADR 0127 item 6).
    let mut c = attempt(&fx, "run_a", "commit", "replace");
    c.upstream = vec![("orders.plan", old_plan), ("orders.data", old_data)];
    let (mut cmd, _, _) = c.command();
    let out = cmd.output().unwrap();
    let stderr = String::from_utf8_lossy(&out.stderr);
    // A retry gets the same answer: a contract error, not a retryable one.
    assert_eq!(out.status.code(), Some(3), "{stderr}");
    assert!(
        stderr.contains("another generation published first"),
        "{stderr}"
    );
    assert_eq!(fx.visible_rows(), ROWS as u64);
}

#[test]
fn an_append_stream_without_a_cursor_is_refused_before_it_reads() {
    // It would add the whole table on every run and every cleared plan.
    let Some(conn) = pg() else { return };
    let fx = Fixture::new(&conn);
    let (code, stderr) = failed(&attempt(&fx, "run1", "plan", "append"));
    assert_eq!(code, Some(4), "{stderr}");
    assert!(
        stderr.contains("mode append needs cursor_column"),
        "{stderr}"
    );
    assert!(!Path::new(&fx.lake().join("raw/orders/metadata")).exists());
}

#[test]
fn a_merge_stream_to_bigquery_is_refused_before_it_reads() {
    // The BigQuery merge comes in its own change; until then a merge must
    // not run as an append.
    let Some(conn) = pg() else { return };
    let mut fx = Fixture::new(&conn);
    fx.other_sink = Some((
        json!({"conn_id": "lake", "path": "staging/orders", "format": "bigquery", "table": "lake.orders"}),
        json!({"conn_type": "google_cloud_platform", "extras": {"project": "p", "path": "gs://b/p"}}),
    ));
    let (code, stderr) = failed(&attempt(&fx, "run1", "plan", "merge"));
    assert_eq!(code, Some(4), "{stderr}");
    assert!(
        stderr.contains("mode merge has no BigQuery sink"),
        "{stderr}"
    );
    // Any other mode goes on to the BigQuery sink (and fails here only
    // because the test has no Google credentials).
    let (_, stderr) = failed(&attempt(&fx, "run2", "plan", "replace"));
    assert!(!stderr.contains("has no BigQuery sink"), "{stderr}");
}

#[test]
fn a_data_task_without_its_plan_value_is_a_contract_error() {
    let Some(conn) = pg() else { return };
    let fx = Fixture::new(&conn);
    let (mut cmd, _, _) = attempt(&fx, "run1", "data", "replace").command();
    let out = cmd.output().unwrap();
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(3), "{stderr}");
    assert!(
        stderr.contains("no plan value of stream orders"),
        "{stderr}"
    );
    assert!(!Path::new(&fx.lake().join("raw/orders/metadata")).exists());
}

#[test]
fn a_traced_data_task_exports_a_client_span_per_split_under_its_own() {
    let Some(conn) = pg() else { return };
    let fx = Fixture::new(&conn);
    let plan = attempt(&fx, "r1", "plan", "replace").ok();
    let (endpoint, bodies) = common::collector();
    let mut data = attempt(&fx, "r1", "data", "replace");
    data.upstream = vec![("orders.plan", plan)];
    data.ok_with(&[
        ("OTEL_EXPORTER_OTLP_ENDPOINT", &endpoint),
        ("OTEL_EXPORTER_OTLP_PROTOCOL", "http/protobuf"),
    ]);
    let mut all = Vec::new();
    while let Ok((_, body)) = bodies.recv_timeout(std::time::Duration::from_secs(2)) {
        all.extend(body);
    }
    for name in [
        "engine.data",
        "source.open",
        "sink.stage",
        "source.read",
        "db.system.name",
        "postgresql",
        "server.address",
        "dexaflow.rows",
        "db.response.returned_rows",
        "dexaflow.split",
    ] {
        assert!(
            common::contains(&all, name.as_bytes()),
            "{name} not exported"
        );
    }
    assert!(
        !common::contains(&all, b"hunter2"),
        "no credential in a span"
    );
}

/// The S3 compatible store of `DEXAFLOW_ENGINE_TEST_S3`
/// (`http://key:secret@host:port/bucket`), optional locally and required
/// under CI like the Postgres server.
fn bucket_env(name: &str) -> Option<url::Url> {
    match std::env::var(name) {
        Ok(v) if !v.is_empty() => Some(url::Url::parse(&v).unwrap()),
        _ => {
            // CI starts the catalog only when the catalog code changed.
            let gated = name.starts_with("DEXAFLOW_ENGINE_TEST_ICEBERG_REST")
                && std::env::var_os("DEXAFLOW_ENGINE_TEST_ICEBERG_REST_OFF").is_some();
            assert!(
                std::env::var_os("CI").is_none() || gated,
                "{name} is required under CI"
            );
            None
        }
    }
}

/// The replace stream of the first test, with its kill and reruns, on a
/// bucket sink.
fn kill_retry_rerun_on(fx: &Fixture) {
    let plan = attempt(fx, "run1", "plan", "replace").ok();
    let mut data = attempt(fx, "run1", "data", "replace");
    data.upstream = vec![("orders.plan", plan.clone())];
    data.killed();
    data.try_number = 2;
    data.epoch = 2;
    let staged = data.ok();
    assert_eq!(staged["rows"], ROWS);
    assert_eq!(fx.visible_rows(), 0, "nothing is visible before the commit");
    let mut commit = attempt(fx, "run1", "commit", "replace");
    commit.upstream = vec![("orders.plan", plan), ("orders.data", staged)];
    let done = commit.ok();
    assert_eq!(done["outcome"], "applied", "{done}");
    assert_eq!(fx.visible_rows(), ROWS as u64);
    commit.try_number = 2;
    commit.epoch = 2;
    let again = commit.ok();
    assert_eq!(again["outcome"], "already_applied", "{again}");
    assert_eq!(fx.visible_rows(), ROWS as u64);
}

#[test]
fn a_stream_publishes_once_to_an_s3_bucket() {
    let Some(conn) = pg() else { return };
    let Some(url) = bucket_env("DEXAFLOW_ENGINE_TEST_S3") else {
        return;
    };
    let mut fx = Fixture::new(&conn);
    let bucket = url.path().trim_matches('/').to_owned();
    let endpoint = format!("{}://{}", url.scheme(), url.host_str().unwrap())
        + &url.port().map_or_else(String::new, |p| format!(":{p}"));
    let prefix = fx.schema.clone();
    let store = object_store::aws::AmazonS3Builder::new()
        .with_bucket_name(&bucket)
        .with_endpoint(&endpoint)
        .with_allow_http(true)
        .with_region("us-east-1")
        .with_access_key_id(url.username())
        .with_secret_access_key(url.password().unwrap())
        .build()
        .unwrap();
    fx.remote = Some((
        json!({
            "conn_type": "aws",
            "user": url.username(),
            "secret": url.password().unwrap(),
            "extras": {
                "path": format!("s3://{bucket}/{prefix}"),
                "endpoint_url": endpoint,
                "region_name": "us-east-1",
            }
        }),
        Arc::new(store),
        StorePath::from(prefix.as_str()),
        format!("s3://{bucket}/{prefix}"),
    ));
    kill_retry_rerun_on(&fx);
}

/// The catalog of `DEXAFLOW_ENGINE_TEST_ICEBERG_REST`, such as
/// `http://localhost:8181/catalog?warehouse=lake&prefix=wh`: the catalog's
/// base URI, its warehouse, and the key prefix the warehouse allows tables
/// under in the bucket of `DEXAFLOW_ENGINE_TEST_S3`.
#[test]
fn a_stream_publishes_once_through_an_iceberg_rest_catalog() {
    rest_catalog_kill_retry_rerun("DEXAFLOW_ENGINE_TEST_ICEBERG_REST", &[]);
}

/// The same through a warehouse that places the table itself and vends
/// short lived keys (`DEXAFLOW_ENGINE_TEST_ICEBERG_REST_VENDED`): no task
/// after the plan uses the sink connection's keys.
#[test]
fn a_stream_publishes_once_where_the_catalog_places_it_with_vended_keys() {
    rest_catalog_kill_retry_rerun(
        "DEXAFLOW_ENGINE_TEST_ICEBERG_REST_VENDED",
        &[("location", "catalog"), ("credentials", "vended")],
    );
}

/// The same where the catalog places the table in the sink connection's
/// bucket, written with the connection's own keys.
#[test]
fn a_stream_publishes_once_where_the_catalog_places_it_in_the_sink_bucket() {
    rest_catalog_kill_retry_rerun(
        "DEXAFLOW_ENGINE_TEST_ICEBERG_REST",
        &[("location", "catalog")],
    );
}

fn rest_catalog_kill_retry_rerun(catalog_env: &str, more: &[(&str, &str)]) {
    let Some(conn) = pg() else { return };
    let Some((fx, uri, query)) = rest_fixture(&conn, catalog_env, more) else {
        return;
    };
    kill_retry_rerun_on(&fx);
    // The catalog lists the table and serves one snapshot: the kill, the
    // retried data task and the rerun commit published once.
    let listed = catalog_get(&uri, &query, &format!("namespaces/{}/tables", fx.schema));
    assert_eq!(listed["identifiers"][0]["name"], "orders", "{listed}");
    let table = catalog_get(
        &uri,
        &query,
        &format!("namespaces/{}/tables/orders", fx.schema),
    );
    assert_eq!(
        table["metadata"]["snapshots"].as_array().unwrap().len(),
        1,
        "{table}"
    );
    // Every file the snapshot names is under the location the catalog
    // records, wherever that location came from.
    let location = table["metadata"]["location"].as_str().unwrap();
    let list = table["metadata"]["snapshots"][0]["manifest-list"]
        .as_str()
        .unwrap();
    assert!(
        list.starts_with(&format!("{}/", location.trim_end_matches('/'))),
        "{list} is outside {location}"
    );
}

#[test]
fn add_columns_adds_a_new_source_column_to_the_catalog_table() {
    let Some(conn) = pg() else { return };
    let Some((mut fx, uri, query)) = rest_fixture(&conn, "DEXAFLOW_ENGINE_TEST_ICEBERG_REST", &[])
    else {
        return;
    };
    fx.policy = Some("add_columns");
    assert_eq!(replace_run(&fx, "run1")["outcome"], "applied");
    fx.alter_orders("ADD COLUMN extra int DEFAULT 7");
    fx.add_orders(ROWS + 1, ROWS + 10);
    let done = replace_run(&fx, "run2");
    assert_eq!(done["outcome"], "applied", "{done}");
    assert_eq!(fx.visible_rows(), ROWS as u64 + 10);
    let md = &catalog_get(
        &uri,
        &query,
        &format!("namespaces/{}/tables/orders", fx.schema),
    )["metadata"];
    assert_eq!(md["current-schema-id"], 1, "{md}");
    let current = md["schemas"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["schema-id"] == 1)
        .unwrap();
    let names: Vec<&str> = current["fields"]
        .as_array()
        .unwrap()
        .iter()
        .map(|f| f["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, ["id", "amount", "note", "at", "extra"], "{md}");
}

/// The JSON the catalog at `uri` answers for `path` under its prefix.
fn catalog_get(uri: &str, query: &BTreeMap<String, String>, path: &str) -> Value {
    let config = reqwest_blocking_get(&format!(
        "{uri}/v1/config{}",
        query
            .get("warehouse")
            .map_or_else(String::new, |w| format!("?warehouse={w}"))
    ));
    let prefix = config["overrides"]["prefix"]
        .as_str()
        .or_else(|| config["defaults"]["prefix"].as_str())
        .map_or_else(String::new, |p| format!("/{p}"));
    reqwest_blocking_get(&format!("{uri}/v1{prefix}/{path}"))
}

/// A fixture whose sink publishes through the catalog of `catalog_env`
/// into the bucket of `DEXAFLOW_ENGINE_TEST_S3`, with the catalog URI and
/// the query of `catalog_env`; `None` when either is unset.
fn rest_fixture(
    conn: &str,
    catalog_env: &str,
    more: &[(&str, &str)],
) -> Option<(Fixture, String, BTreeMap<String, String>)> {
    let url = bucket_env("DEXAFLOW_ENGINE_TEST_S3")?;
    let cat = bucket_env(catalog_env)?;
    let query: BTreeMap<String, String> = cat.query_pairs().into_owned().collect();
    let mut base = cat.clone();
    base.set_query(None);
    let uri = base.as_str().trim_end_matches('/').to_owned();
    let mut fx = Fixture::new(conn);
    let bucket = url.path().trim_matches('/').to_owned();
    let endpoint = format!("{}://{}", url.scheme(), url.host_str().unwrap())
        + &url.port().map_or_else(String::new, |p| format!(":{p}"));
    let prefix = match query.get("prefix") {
        Some(p) => format!("{}/{}", p.trim_matches('/'), fx.schema),
        None => fx.schema.clone(),
    };
    let store = object_store::aws::AmazonS3Builder::new()
        .with_bucket_name(&bucket)
        .with_endpoint(&endpoint)
        .with_allow_http(true)
        .with_region("us-east-1")
        .with_access_key_id(url.username())
        .with_secret_access_key(url.password().unwrap())
        .build()
        .unwrap();
    fx.remote = Some((
        json!({
            "conn_type": "aws",
            "user": url.username(),
            "secret": url.password().unwrap(),
            "extras": {
                "path": format!("s3://{bucket}/{prefix}"),
                "endpoint_url": endpoint,
                "region_name": "us-east-1",
            }
        }),
        Arc::new(store),
        StorePath::from(prefix.as_str()),
        format!("s3://{bucket}/{prefix}"),
    ));
    let mut extras = serde_json::Map::new();
    if let Some(w) = query.get("warehouse") {
        extras.insert("warehouse".into(), json!(w));
    }
    for (k, v) in more {
        extras.insert((*k).into(), json!(v));
    }
    fx.catalog = Some((
        json!({"conn_type": "iceberg_rest", "host": uri, "extras": extras}),
        fx.schema.clone(),
        "orders".to_owned(),
    ));
    Some((fx, uri, query))
}

/// The JSON a GET of `url` answers, with no credential.
fn reqwest_blocking_get(url: &str) -> Value {
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let body = reqwest::get(url).await.unwrap().bytes().await.unwrap();
        serde_json::from_slice(&body).unwrap()
    })
}

#[test]
fn a_stream_publishes_once_to_a_gcs_bucket() {
    // A real bucket: the emulators do not serve the XML multipart upload
    // the writer uses. The test reads the bucket with the machine's
    // application default credentials, and the engine gets the same key
    // through the connection's key_path, or none on GKE, where the metadata
    // server answers for the pod.
    let Ok(url) = std::env::var("DEXAFLOW_ENGINE_TEST_GCS") else {
        return;
    };
    let Some(conn) = pg() else { return };
    let mut fx = Fixture::new(&conn);
    let rest = url.trim_start_matches("gs://");
    let (bucket, base) = rest.split_once('/').unwrap_or((rest, ""));
    let prefix = format!("{}/{}", base.trim_matches('/'), fx.schema)
        .trim_start_matches('/')
        .to_owned();
    let key = std::env::var("DEXAFLOW_ENGINE_TEST_GCS_KEY").ok();
    let mut builder = object_store::gcp::GoogleCloudStorageBuilder::new().with_bucket_name(bucket);
    if let Some(k) = &key {
        builder = builder.with_service_account_path(k);
    }
    let mut extras = json!({"path": format!("gs://{bucket}/{prefix}")});
    if let Some(k) = &key {
        extras["key_path"] = json!(k);
    }
    fx.remote = Some((
        json!({"conn_type": "google_cloud_platform", "extras": extras}),
        Arc::new(builder.build().unwrap()),
        StorePath::from(prefix.as_str()),
        format!("gs://{bucket}/{prefix}"),
    ));
    kill_retry_rerun_on(&fx);
}

#[test]
fn a_stream_publishes_once_into_a_postgres_table() {
    let Some(conn) = pg() else { return };
    let mut fx = Fixture::new(&conn);
    fx.pg_sink = true;
    kill_retry_rerun_on(&fx);
    // The stages of the run are gone; the head, log and marker tables stay.
    let left = fx.query(&format!(
        "SELECT count(*) FROM pg_tables WHERE schemaname = '{}' AND tablename LIKE '%\\_s\\_%'",
        fx.schema
    ));
    assert_eq!(left[0][0].as_deref(), Some("0"));
}

#[test]
fn a_merge_stream_upserts_into_a_postgres_table_by_its_key() {
    let Some(conn) = pg() else { return };
    let mut fx = Fixture::new(&conn);
    fx.pg_sink = true;
    let run = |run: &str| {
        let plan = attempt(&fx, run, "plan", "merge").ok();
        let mut data = attempt(&fx, run, "data", "merge");
        data.upstream = vec![("orders.plan", plan.clone())];
        let staged = data.ok();
        let mut commit = attempt(&fx, run, "commit", "merge");
        commit.upstream = vec![("orders.plan", plan), ("orders.data", staged)];
        commit.ok()
    };
    let done = run("run1");
    assert_eq!(done["outcome"], "applied", "{done}");
    assert_eq!(fx.visible_rows(), ROWS as u64);

    // The owner changes ten rows and adds five: the next merge updates the
    // ten in place and inserts the five, with no row twice.
    psql(
        &conn,
        &format!(
            "UPDATE {0}.orders SET note = 'changed' WHERE id <= 10;
             INSERT INTO {0}.orders VALUES (1000001, 1, 'new', now()), (1000002, 1, 'new', now()),
               (1000003, 1, 'new', now()), (1000004, 1, 'new', now()), (1000005, 1, 'new', now());",
            fx.schema
        ),
    );
    let done = run("run2");
    assert_eq!(done["outcome"], "applied", "{done}");
    assert_eq!(fx.visible_rows(), ROWS as u64 + 5);
    let notes = fx.query(&format!(
        "SELECT note, count(*) FROM {}.orders_copy WHERE note IN ('changed', 'new') GROUP BY note ORDER BY note",
        fx.schema
    ));
    assert_eq!(
        notes,
        vec![
            vec![Some("changed".into()), Some("10".into())],
            vec![Some("new".into()), Some("5".into())],
        ]
    );
}

#[test]
fn a_transform_filters_and_computes_the_rows_the_commit_publishes() {
    let Some(conn) = pg() else { return };
    let mut fx = Fixture::new(&conn);
    fx.transform = Some(
        "SELECT id, amount * 2 AS doubled, upper(note) AS note FROM source WHERE id % 2 = 0".into(),
    );
    let plan = attempt(&fx, "run1", "plan", "replace").ok();
    let mut data = attempt(&fx, "run1", "data", "replace");
    data.upstream = vec![("orders.plan", plan.clone())];
    let staged = data.ok();
    assert_eq!(staged["rows"], ROWS / 2, "{staged}");
    let metrics = data.metrics();
    assert_eq!(metrics["rows_read"], ROWS);
    assert_eq!(metrics["rows_written"], ROWS / 2);
    let mut commit = attempt(&fx, "run1", "commit", "replace");
    commit.upstream = vec![("orders.plan", plan), ("orders.data", staged)];
    let done = commit.ok();
    assert_eq!(done["rows"], ROWS / 2, "{done}");
    assert_eq!(fx.visible_rows(), (ROWS / 2) as u64);
    let rt = tokio::runtime::Runtime::new().unwrap();
    let files = rt.block_on(fx.sink().visible_files()).unwrap();
    let file = std::fs::File::open(fx.lake().join("raw/orders").join(&files[0].path)).unwrap();
    let reader = parquet::file::reader::SerializedFileReader::new(file).unwrap();
    let names: Vec<String> = parquet::file::reader::FileReader::metadata(&reader)
        .file_metadata()
        .schema_descr()
        .columns()
        .iter()
        .map(|c| c.name().to_owned())
        .collect();
    assert_eq!(names, ["id", "doubled", "note"]);
}

#[test]
fn a_column_the_sink_cannot_write_fails_the_plan_before_any_read() {
    let Some(conn) = pg() else { return };
    let mut fx = Fixture::new(&conn);
    // Types the source maps but the sink has no Iceberg type for.
    psql(
        &conn,
        &format!(
            "ALTER TABLE {s}.orders ADD COLUMN d interval DEFAULT '1 day', \
             ADD COLUMN tags int[] DEFAULT '{{1,2}}', ADD COLUMN big numeric(50,2) DEFAULT 1",
            s = fx.schema
        ),
    );
    // The strict mode refuses them; the default reads them as text.
    fx.unknown_types = Some("fail");
    let (code, stderr) = failed(&attempt(&fx, "run1", "plan", "replace"));
    assert_eq!(code, Some(3), "{stderr}");
    for says in [
        "the sink cannot write 3 of the stream's columns",
        "column d: Interval(MonthDayNano)",
        "column tags: List(",
        "column big: Decimal256(50, 2)",
        "cast it to text",
        "precision 38 or less",
    ] {
        assert!(stderr.contains(says), "{says}: {stderr}");
    }
    // Nothing was staged or published.
    assert!(!fx.lake().join("raw/orders").exists() || fx.visible_rows() == 0);
    // A stream that selects only the columns the sink writes still plans
    // and loads.
    fx.transform = Some("SELECT id, note FROM source".into());
    let plan = attempt(&fx, "run2", "plan", "replace").ok();
    let mut data = attempt(&fx, "run2", "data", "replace");
    data.upstream = vec![("orders.plan", plan.clone())];
    let staged = data.ok();
    let mut commit = attempt(&fx, "run2", "commit", "replace");
    commit.upstream = vec![("orders.plan", plan), ("orders.data", staged)];
    assert_eq!(commit.ok()["rows"], ROWS);
    assert_eq!(fx.visible_rows(), ROWS as u64);
}

#[test]
fn types_with_no_mapping_load_as_the_sources_own_text() {
    let Some(conn) = pg() else { return };
    let fx = Fixture::new(&conn);
    // inet and money have no source mapping; interval, int[] and
    // numeric(50,2) have one the sink cannot hold. All load as text.
    psql(
        &conn,
        &format!(
            "ALTER TABLE {s}.orders ADD COLUMN ip inet DEFAULT '10.0.0.1/8', \
             ADD COLUMN m money DEFAULT 12.34, ADD COLUMN d interval DEFAULT '1 day 02:00', \
             ADD COLUMN tags int[] DEFAULT '{{1,2}}', ADD COLUMN big numeric(50,2) DEFAULT 1",
            s = fx.schema
        ),
    );
    let (plan, log) = attempt(&fx, "run1", "plan", "replace").ok_logged();
    // The plan says which columns it reads as text, in its value and in
    // one warning line.
    let said = [
        "ip (inet)",
        "m (money)",
        "d (interval)",
        "tags (integer[])",
        "big (numeric(50,2))",
    ];
    assert_eq!(plan["text_columns"], json!(said), "{plan}");
    let warning = log
        .lines()
        .map(|l| serde_json::from_str::<Value>(l).unwrap())
        .find(|l| l["msg"] == "columns read as text")
        .unwrap();
    assert_eq!(warning["level"], "WARN");
    assert_eq!(warning["columns"], json!(said));
    let mut data = attempt(&fx, "run1", "data", "replace");
    data.upstream = vec![("orders.plan", plan.clone())];
    let staged = data.ok();
    let mut commit = attempt(&fx, "run1", "commit", "replace");
    commit.upstream = vec![("orders.plan", plan), ("orders.data", staged)];
    assert_eq!(commit.ok()["rows"], ROWS);
    // A stream with only mapped types plans with no warning.
    let quiet = Fixture::new(&conn);
    let (quiet_plan, quiet_log) = attempt(&quiet, "run1", "plan", "replace").ok_logged();
    assert!(quiet_plan.get("text_columns").is_none());
    assert!(!quiet_log.contains("columns read as text"));
    let table = fx.lake().join("raw/orders");
    let rt = tokio::runtime::Runtime::new().unwrap();
    let files = rt.block_on(fx.sink().visible_files()).unwrap();
    let file = std::fs::File::open(table.join(&files[0].path)).unwrap();
    let reader = parquet::file::reader::SerializedFileReader::new(file).unwrap();
    let row = parquet::file::reader::FileReader::get_row_iter(&reader, None)
        .unwrap()
        .next()
        .unwrap()
        .unwrap();
    let text: std::collections::HashMap<String, String> = row
        .get_column_iter()
        .filter_map(|(name, field)| match field {
            parquet::record::Field::Str(v) => Some((name.clone(), v.clone())),
            _ => None,
        })
        .collect();
    assert_eq!(text["ip"], "10.0.0.1/8");
    assert_eq!(text["m"], "$12.34");
    assert_eq!(text["d"], "1 day 02:00:00");
    assert_eq!(text["tags"], "{1,2}");
    assert_eq!(text["big"], "1.00");
    // Each records the source's type, which a reader sees as its doc.
    let docs = iceberg_docs(&table);
    for (column, ty) in [
        ("ip", "inet"),
        ("m", "money"),
        ("d", "interval"),
        ("tags", "integer[]"),
        ("big", "numeric(50,2)"),
    ] {
        assert_eq!(
            docs.get(column).map(String::as_str),
            Some(format!("dexaflow: source_type={ty}").as_str()),
            "{column}: {docs:?}"
        );
    }
    assert_eq!(docs.get("note"), None, "a mapped column has no doc");
}

#[test]
fn a_value_no_column_holds_fails_the_data_task_unless_the_stream_rescues_it() {
    let Some(conn) = pg() else { return };
    let mut fx = Fixture::new(&conn);
    // A stream that rescues but meets no bad value says nothing of it.
    fx.on_bad_value = Some("rescue");
    let plan = attempt(&fx, "run0", "plan", "replace").ok();
    let mut data = attempt(&fx, "run0", "data", "replace");
    data.upstream = vec![("orders.plan", plan)];
    let (staged, log) = data.ok_logged();
    assert!(staged.get("rescued").is_none(), "{staged}");
    assert!(data.metrics().get("values_rescued").is_none());
    assert!(!log.contains("values rescued"));
    fx.on_bad_value = None;
    psql(
        &conn,
        &format!(
            "ALTER TABLE {s}.orders ADD COLUMN due date DEFAULT '2026-02-01'; \
             UPDATE {s}.orders SET due = 'infinity', amount = 'NaN' WHERE id = 7",
            s = fx.schema
        ),
    );
    // Postgres fails by default, and the failure is one no retry fixes.
    let plan = attempt(&fx, "run1", "plan", "replace").ok();
    let mut data = attempt(&fx, "run1", "data", "replace");
    data.upstream = vec![("orders.plan", plan)];
    let (code, stderr) = failed(&data);
    assert_eq!(code, Some(3), "{stderr}");
    assert!(
        stderr.contains("infinite date") || stderr.contains("NaN"),
        "{stderr}"
    );
    // A stream that asks keeps every row and says what it rescued.
    fx.on_bad_value = Some("rescue");
    let plan = attempt(&fx, "run2", "plan", "replace").ok();
    let mut data = attempt(&fx, "run2", "data", "replace");
    data.upstream = vec![("orders.plan", plan.clone())];
    let (staged, log) = data.ok_logged();
    assert_eq!(staged["rows"], ROWS, "{staged}");
    assert_eq!(staged["rescued"], json!({"amount": 1, "due": 1}));
    assert_eq!(data.metrics()["values_rescued"], 2);
    let warning = log
        .lines()
        .map(|l| serde_json::from_str::<Value>(l).unwrap())
        .find(|l| l["msg"] == "values rescued")
        .unwrap();
    assert_eq!(warning["level"], "WARN");
    assert_eq!(warning["values_rescued"], 2);
    let mut commit = attempt(&fx, "run2", "commit", "replace");
    commit.upstream = vec![("orders.plan", plan), ("orders.data", staged)];
    assert_eq!(commit.ok()["rows"], ROWS);
    assert_eq!(fx.visible_rows(), ROWS as u64);
    let rt = tokio::runtime::Runtime::new().unwrap();
    let table = fx.lake().join("raw/orders");
    let files = rt.block_on(fx.sink().visible_files()).unwrap();
    let file = std::fs::File::open(table.join(&files[0].path)).unwrap();
    let reader = parquet::file::reader::SerializedFileReader::new(file).unwrap();
    let rescued: Vec<String> = parquet::file::reader::FileReader::get_row_iter(&reader, None)
        .unwrap()
        .filter_map(|r| {
            let r = r.unwrap();
            r.get_column_iter()
                .find(|(n, _)| n.as_str() == "_rescued_data")
                .and_then(|(_, f)| match f {
                    parquet::record::Field::Str(v) => Some(v.clone()),
                    _ => None,
                })
        })
        .collect();
    assert_eq!(rescued.len(), 1, "{rescued:?}");
    let row: Value = serde_json::from_str(&rescued[0]).unwrap();
    assert_eq!(row, json!({"amount": "NaN", "due": "infinity"}));
}

#[test]
fn rescue_on_a_table_published_without_it_fails_the_plan_and_names_the_way_out() {
    let Some(conn) = pg() else { return };
    let mut fx = Fixture::new(&conn);
    assert_eq!(replace_run(&fx, "run1")["outcome"], "applied");
    let before = objects(&fx);
    // The rescue column would be a new column of a published table.
    fx.on_bad_value = Some("rescue");
    let (code, log) = failed(&attempt(&fx, "run2", "plan", "replace"));
    assert_eq!(code, Some(3), "{log}");
    assert!(
        log.contains("on_bad_value: rescue adds the column _rescued_data"),
        "{log}"
    );
    assert!(log.contains("new sink path"), "{log}");
    assert_eq!(objects(&fx), before, "the plan wrote nothing");
    // A table published with it keeps it: leaving rescue drops the column.
    let mut fx = Fixture::new(&conn);
    fx.on_bad_value = Some("rescue");
    assert_eq!(replace_run(&fx, "run1")["outcome"], "applied");
    assert_eq!(replace_run(&fx, "run2")["outcome"], "applied");
    fx.on_bad_value = None;
    let (code, log) = failed(&attempt(&fx, "run3", "plan", "replace"));
    assert_eq!(code, Some(3), "{log}");
    assert!(log.contains("on_bad_value: rescue"), "{log}");
    assert_eq!(fx.visible_rows(), ROWS as u64);
}

/// The doc of each field of the newest schema of the table at `table`, by
/// name.
fn iceberg_docs(table: &std::path::Path) -> std::collections::HashMap<String, String> {
    let meta_dir = table.join("metadata");
    let newest = std::fs::read_dir(&meta_dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|n| n.ends_with(".metadata.json"))
        .max_by_key(|n| {
            n.trim_start_matches('v')
                .split('.')
                .next()
                .unwrap()
                .parse::<u32>()
                .unwrap()
        })
        .unwrap();
    let meta: Value =
        serde_json::from_slice(&std::fs::read(meta_dir.join(newest)).unwrap()).unwrap();
    meta["schemas"].as_array().unwrap().last().unwrap()["fields"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|f| {
            Some((
                f["name"].as_str()?.to_owned(),
                f["doc"].as_str()?.to_owned(),
            ))
        })
        .collect()
}

#[test]
fn a_transform_over_many_rows_fails_the_plan_as_a_contract_error() {
    let Some(conn) = pg() else { return };
    let mut fx = Fixture::new(&conn);
    fx.transform = Some("SELECT note, count(*) AS n FROM source GROUP BY note".into());
    let (mut cmd, _, _) = attempt(&fx, "run1", "plan", "replace").command();
    let out = cmd.output().unwrap();
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(3), "{stderr}");
    assert!(stderr.contains("row by row"), "{stderr}");
}

/// Starts `a` with a skip file and returns its exit code, log and the
/// reason it wrote there.
fn skipped(a: &Attempt<'_>, name: &str) -> (Option<i32>, String, Option<String>) {
    let (mut cmd, result, _) = a.command();
    let skip_file = a.fx.dir.join(name);
    let out = cmd
        .env("DEXAFLOW_STREAM_SKIP_FILE", &skip_file)
        .output()
        .unwrap();
    assert!(!result.exists(), "a skipped task returns no value");
    (
        out.status.code(),
        String::from_utf8_lossy(&out.stderr).into_owned(),
        std::fs::read_to_string(&skip_file).ok(),
    )
}

/// One whole run of an append stream: plan, data and commit, the data task
/// killed once and retried. Returns the plan value and the commit value.
fn append_run(fx: &Fixture, run: &str) -> (Value, Value) {
    let plan = attempt(fx, run, "plan", "append").ok();
    let mut data = attempt(fx, run, "data", "append");
    data.upstream = vec![("orders.plan", plan.clone())];
    data.killed();
    data.try_number = 2;
    data.epoch = 2;
    let staged = data.ok();
    let mut commit = attempt(fx, run, "commit", "append");
    commit.upstream = vec![("orders.plan", plan.clone()), ("orders.data", staged)];
    (plan, commit.ok())
}

#[test]
fn an_incremental_stream_appends_each_row_once_across_runs_kills_and_a_cleared_plan() {
    let Some(conn) = pg() else { return };
    let mut fx = Fixture::new(&conn);
    // An identity like integer cursor; no writer is open, so a zero lag
    // takes the highest value at once.
    fx.cursor = Some(("id", Some(0)));

    let (plan1, done1) = append_run(&fx, "run1");
    assert_eq!(plan1["publish"], true, "{plan1}");
    assert_eq!(plan1["expected"], json!({"cursor": null}), "{plan1}");
    assert_eq!(done1["outcome"], "applied", "{done1}");
    assert_eq!(done1["rows"], ROWS);
    assert_eq!(fx.visible_rows(), ROWS as u64);

    // The next run reads only the rows past the stored cursor.
    fx.add_orders(ROWS + 1, ROWS + 250);
    let (plan2, done2) = append_run(&fx, "run2");
    assert_eq!(
        plan2["expected"],
        json!({"cursor": plan1["cursor_to"]}),
        "{plan2}"
    );
    assert_ne!(plan2["cursor_to"], plan1["cursor_to"]);
    assert_eq!(done2["rows"], 250, "{done2}");
    assert_eq!(fx.visible_rows(), ROWS as u64 + 250);

    // A cleared plan of a run that published starts from the new cursor:
    // nothing is past it, so its data and commit tasks skip and the table
    // keeps every row once.
    let mut again = attempt(&fx, "run2", "plan", "append");
    again.try_number = 2;
    again.epoch = 3;
    let plan3 = again.ok();
    assert_eq!(plan3["publish"], false, "{plan3}");
    assert_eq!(plan3["cursor_to"], plan2["cursor_to"], "the cursor stays");
    let mut data = attempt(&fx, "run2", "data", "append");
    data.upstream = vec![("orders.plan", plan3.clone())];
    data.try_number = 3;
    data.epoch = 3;
    let (code, stderr, reason) = skipped(&data, "skip-data.txt");
    assert_eq!(code, Some(99), "{stderr}");
    assert!(
        reason
            .as_deref()
            .is_some_and(|r| r.contains("nothing past the stored cursor")),
        "{reason:?}"
    );
    let mut commit = attempt(&fx, "run2", "commit", "append");
    commit.upstream = vec![("orders.plan", plan3)];
    commit.try_number = 2;
    commit.epoch = 3;
    let (code, stderr, _) = skipped(&commit, "skip-commit.txt");
    assert_eq!(code, Some(99), "{stderr}");
    assert_eq!(fx.visible_rows(), ROWS as u64 + 250);
}

#[test]
fn a_commit_of_an_incremental_plan_whose_cursor_moved_fails_without_publishing() {
    let Some(conn) = pg() else { return };
    let mut fx = Fixture::new(&conn);
    fx.cursor = Some(("id", Some(0)));
    append_run(&fx, "run1");
    fx.add_orders(ROWS + 1, ROWS + 10);
    // Two plans past the same cursor: the second to commit would read the
    // same rows again, so its precondition refuses it (ADR 0127 item 6).
    let staged = |run: &'static str| {
        let plan = attempt(&fx, run, "plan", "append").ok();
        let mut d = attempt(&fx, run, "data", "append");
        d.upstream = vec![("orders.plan", plan.clone())];
        (plan, d.ok())
    };
    let (plan_a, data_a) = staged("run_a");
    let (plan_b, data_b) = staged("run_b");
    let mut c = attempt(&fx, "run_b", "commit", "append");
    c.upstream = vec![("orders.plan", plan_b), ("orders.data", data_b)];
    assert_eq!(c.ok()["rows"], 10);
    let mut c = attempt(&fx, "run_a", "commit", "append");
    c.upstream = vec![("orders.plan", plan_a), ("orders.data", data_a)];
    let (code, stderr) = failed(&c);
    assert_eq!(code, Some(3), "{stderr}");
    assert_eq!(fx.visible_rows(), ROWS as u64 + 10);
}

#[test]
fn a_time_cursor_without_a_lag_holds_back_by_the_default_one() {
    let Some(conn) = pg() else { return };
    let mut fx = Fixture::new(&conn);
    fx.cursor = Some(("at", None));
    let (plan, done) = append_run(&fx, "run1");
    // Every order is far older than the default lag, so the window ends at
    // the newest one: every row is read.
    assert_eq!(done["rows"], ROWS, "{done} {plan}");
    let (_, stderr) = {
        let a = attempt(&fx, "run2", "plan", "append");
        let (mut cmd, _, _) = a.command();
        let out = cmd.output().unwrap();
        (
            out.status.code(),
            String::from_utf8_lossy(&out.stderr).into_owned(),
        )
    };
    assert!(stderr.contains("\"publish\":false"), "{stderr}");
}

#[test]
fn a_cursor_in_replace_mode_is_a_contract_error() {
    let Some(conn) = pg() else { return };
    let mut fx = Fixture::new(&conn);
    fx.cursor = Some(("id", None));
    let (code, stderr) = failed(&attempt(&fx, "run1", "plan", "replace"));
    assert_eq!(code, Some(3), "{stderr}");
    assert!(
        stderr.contains("cursor_column needs mode append or merge"),
        "{stderr}"
    );
}

#[test]
fn a_single_task_incremental_stream_keeps_the_snapshot_view() {
    let Some(conn) = pg() else { return };
    let mut fx = Fixture::new(&conn);
    fx.cursor = Some(("id", Some(0)));
    let plan = attempt(&fx, "run1", "plan", "append").ok();
    // One data task has no pods to share a window with, so the small
    // table reads in one snapshot.
    assert_eq!(plan["source"]["view"], "session_snapshot", "{plan}");
}

#[test]
fn a_fanned_out_incremental_stream_plans_a_window_its_data_tasks_can_share() {
    let Some(conn) = pg() else { return };
    let mut fx = Fixture::new(&conn);
    fx.cursor = Some(("id", Some(0)));
    fx.data_tasks = Some(3);
    let plan = attempt(&fx, "run1", "plan", "append").ok();
    // A snapshot cannot cross pods; a window on the cursor can.
    assert_eq!(plan["source"]["view"], "bounded_window", "{plan}");
    // The table is far below one split's size: one data task reads, and
    // the others skip.
    assert_eq!(plan["assignment"], json!([[0], [], []]), "{plan}");
    let mut data0 = attempt(&fx, "run1", "data", "append");
    data0.index = Some(0);
    data0.upstream = vec![("orders.plan", plan.clone())];
    let staged = data0.ok();
    let mut data1 = attempt(&fx, "run1", "data", "append");
    data1.index = Some(1);
    data1.upstream = vec![("orders.plan", plan.clone())];
    let (code, stderr, _) = skipped(&data1, "skip-1.txt");
    assert_eq!(code, Some(99), "{stderr}");
    let mut commit = attempt(&fx, "run1", "commit", "append");
    commit.upstream = vec![("orders.plan", plan), ("orders.data_0", staged)];
    assert_eq!(commit.ok()["rows"], ROWS);
    assert_eq!(fx.visible_rows(), ROWS as u64);
}

/// One whole replace run: plan, data, commit.
fn replace_run(fx: &Fixture, run: &str) -> Value {
    let plan = attempt(fx, run, "plan", "replace").ok();
    let mut data = attempt(fx, run, "data", "replace");
    data.upstream = vec![("orders.plan", plan.clone())];
    let staged = data.ok();
    let mut commit = attempt(fx, run, "commit", "replace");
    commit.upstream = vec![("orders.plan", plan), ("orders.data", staged)];
    commit.ok()
}

/// The lake's staged and published data files, to tell a plan that failed
/// before any read from one that failed after.
fn objects(fx: &Fixture) -> usize {
    fn walk(dir: &std::path::Path, n: &mut usize) {
        for e in std::fs::read_dir(dir).into_iter().flatten().flatten() {
            let p = e.path();
            if p.is_dir() {
                walk(&p, n);
            } else {
                *n += 1;
            }
        }
    }
    let mut n = 0;
    walk(&fx.lake(), &mut n);
    n
}

#[test]
fn a_new_source_column_fails_the_plan_under_the_default_policy() {
    let Some(conn) = pg() else { return };
    let fx = Fixture::new(&conn);
    assert_eq!(replace_run(&fx, "run1")["outcome"], "applied");
    fx.alter_orders("ADD COLUMN extra int DEFAULT 7");
    let before = objects(&fx);

    let (code, log) = failed(&attempt(&fx, "run2", "plan", "replace"));
    assert_eq!(code, Some(3), "{log}");
    assert!(log.contains("extra"), "{log}");
    assert!(log.contains("on_schema_change"), "{log}");
    assert_eq!(objects(&fx), before, "the plan wrote nothing");
    assert_eq!(fx.visible_rows(), ROWS as u64);
}

#[test]
fn ignore_new_loads_the_published_columns_and_leaves_the_new_one_out() {
    let Some(conn) = pg() else { return };
    let mut fx = Fixture::new(&conn);
    fx.policy = Some("ignore_new");
    assert_eq!(replace_run(&fx, "run1")["outcome"], "applied");
    fx.alter_orders("ADD COLUMN extra int DEFAULT 7");
    fx.add_orders(ROWS + 1, ROWS + 10);

    let done = replace_run(&fx, "run2");
    assert_eq!(done["outcome"], "applied", "{done}");
    assert_eq!(fx.visible_rows(), ROWS as u64 + 10);
    let rt = tokio::runtime::Runtime::new().unwrap();
    let columns = rt
        .block_on(dexaflow_engine_core::Sink::published_columns(&fx.sink()))
        .unwrap()
        .unwrap();
    assert_eq!(columns, ["id", "amount", "note", "at"]);
}

#[test]
fn add_columns_adds_a_new_source_column_to_the_table() {
    let Some(conn) = pg() else { return };
    let mut fx = Fixture::new(&conn);
    fx.policy = Some("add_columns");
    fx.cursor = Some(("id", Some(0)));
    assert_eq!(append_run(&fx, "run1").1["outcome"], "applied");
    fx.alter_orders("ADD COLUMN extra int DEFAULT 7");
    fx.add_orders(ROWS + 1, ROWS + 10);

    let (_, done) = append_run(&fx, "run2");
    assert_eq!(done["outcome"], "applied", "{done}");
    assert_eq!(fx.visible_rows(), ROWS as u64 + 10);
    let rt = tokio::runtime::Runtime::new().unwrap();
    let columns = rt
        .block_on(dexaflow_engine_core::Sink::published_columns(&fx.sink()))
        .unwrap()
        .unwrap();
    assert_eq!(columns, ["id", "amount", "note", "at", "extra"]);
}

#[test]
fn ignore_new_after_add_columns_keeps_the_added_column() {
    let Some(conn) = pg() else { return };
    let mut fx = Fixture::new(&conn);
    fx.policy = Some("add_columns");
    assert_eq!(replace_run(&fx, "run1")["outcome"], "applied");
    fx.alter_orders("ADD COLUMN extra int DEFAULT 7");
    assert_eq!(replace_run(&fx, "run2")["outcome"], "applied");
    // The column is in the table now, so it is not new: ignore_new reads
    // it like any published column, and nothing drops it.
    fx.policy = Some("ignore_new");
    fx.add_orders(ROWS + 1, ROWS + 10);
    assert_eq!(replace_run(&fx, "run3")["outcome"], "applied");
    let rt = tokio::runtime::Runtime::new().unwrap();
    let columns = rt
        .block_on(dexaflow_engine_core::Sink::published_columns(&fx.sink()))
        .unwrap()
        .unwrap();
    assert_eq!(columns, ["id", "amount", "note", "at", "extra"]);
    assert_eq!(fx.visible_rows(), ROWS as u64 + 10);
}

#[test]
fn a_dropped_or_retyped_source_column_fails_the_plan_under_every_policy() {
    let Some(conn) = pg() else { return };
    for policy in ["fail", "ignore_new", "add_columns"] {
        let mut fx = Fixture::new(&conn);
        fx.policy = Some(policy);
        assert_eq!(replace_run(&fx, "run1")["outcome"], "applied");

        fx.alter_orders("ALTER COLUMN amount TYPE double precision");
        let (code, log) = failed(&attempt(&fx, "run2", "plan", "replace"));
        assert_eq!(code, Some(3), "{policy}: {log}");
        assert!(log.contains("of another type: amount"), "{policy}: {log}");

        fx.alter_orders("DROP COLUMN note");
        let (code, log) = failed(&attempt(&fx, "run3", "plan", "replace"));
        assert_eq!(code, Some(3), "{policy}: {log}");
        assert!(log.contains("note"), "{policy}: {log}");
        assert_eq!(fx.visible_rows(), ROWS as u64, "{policy}");
    }
}

#[test]
fn a_transform_whose_columns_changed_fails_the_plan_not_the_commit() {
    let Some(conn) = pg() else { return };
    let mut fx = Fixture::new(&conn);
    fx.transform = Some("SELECT id, note FROM source".into());
    assert_eq!(replace_run(&fx, "run1")["outcome"], "applied");
    // A new source column the SELECT list does not name changes nothing.
    fx.alter_orders("ADD COLUMN extra int DEFAULT 7");
    assert_eq!(replace_run(&fx, "run2")["outcome"], "applied");

    fx.transform = Some("SELECT id, note, extra FROM source".into());
    let (code, log) = failed(&attempt(&fx, "run3", "plan", "replace"));
    assert_eq!(code, Some(3), "{log}");
    assert!(log.contains("new: extra"), "{log}");
    assert!(log.contains("add_columns"), "{log}");
    // add_columns lets the column the SELECT list names in.
    fx.policy = Some("add_columns");
    assert_eq!(replace_run(&fx, "run4")["outcome"], "applied");
}

#[cfg(all(target_os = "linux", target_env = "gnu"))]
#[test]
fn a_stream_task_runs_with_the_allocator_setting_its_budget_counts_on() {
    let Some(conn) = pg() else { return };
    let fx = Fixture::new(&conn);
    let plan = attempt(&fx, "run1", "plan", "replace").ok();
    let mut data = attempt(&fx, "run1", "data", "replace");
    data.upstream = vec![("orders.plan", plan)];
    // The test starts the engine without the setting; the engine starts
    // itself again with it, and the data task logs what it runs with.
    let (mut cmd, _, _) = data.command();
    let out = cmd.env_remove("MALLOC_MMAP_THRESHOLD_").output().unwrap();
    let log = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(0), "{log}");
    let line = log
        .lines()
        .find(|l| l.contains("\"memory budget\""))
        .unwrap_or_else(|| panic!("{log}"));
    let line: Value = serde_json::from_str(line).unwrap();
    assert_eq!(line["malloc_mmap_threshold"], "1048576", "{line}");
}

/// How many backends of the test server run a query that contains `text`.
fn running(conn: &str, text: &str) -> i64 {
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let (client, connection) = tokio_postgres::connect(conn, tokio_postgres::NoTls)
            .await
            .unwrap();
        tokio::spawn(connection);
        let row = client
            .query_one(
                "SELECT count(*) FROM pg_stat_activity
                 WHERE state = 'active' AND pid <> pg_backend_pid() AND query LIKE '%' || $1 || '%'",
                &[&text],
            )
            .await
            .unwrap();
        row.get::<_, i64>(0)
    })
}

#[test]
fn a_stopped_data_task_cancels_its_query_on_the_server() {
    let Some(conn) = pg() else { return };
    let fx = Fixture::new(&conn);
    // The read waits a minute on the server before its first row, the
    // shape of a long scan that sends nothing yet.
    psql(
        &conn,
        &format!(
            "ALTER TABLE {s}.orders RENAME TO orders_base;
             CREATE VIEW {s}.orders AS SELECT * FROM {s}.orders_base
               WHERE (SELECT true FROM pg_sleep(60));",
            s = fx.schema
        ),
    );
    let plan = attempt(&fx, "r1", "plan", "replace").ok();
    let mut data = attempt(&fx, "r1", "data", "replace");
    data.upstream = vec![("orders.plan", plan)];
    let (mut cmd, _, _) = data.command();
    let mut child = cmd.spawn().unwrap();
    let marker = fx.schema.clone();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
    while running(&conn, &marker) == 0 {
        assert!(
            std::time::Instant::now() < deadline,
            "the read never started"
        );
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
    let killed = std::process::Command::new("kill")
        .args(["-TERM", &child.id().to_string()])
        .status()
        .unwrap();
    assert!(killed.success());
    let status = child.wait().unwrap();
    assert!(!status.success(), "a stopped task does not succeed");
    ends_on_the_server(&conn, &marker);
}

/// Holds an exclusive lock on `table` from a session of its own until it is
/// dropped.
struct TableLock {
    free: Option<tokio::sync::oneshot::Sender<()>>,
    session: Option<std::thread::JoinHandle<()>>,
}

impl TableLock {
    fn take(conn: &str, table: &str) -> Self {
        let (free, wait) = tokio::sync::oneshot::channel::<()>();
        let (locked, ready) = std::sync::mpsc::channel::<()>();
        let sql = format!("BEGIN; LOCK TABLE {table} IN ACCESS EXCLUSIVE MODE");
        let conn = conn.to_owned();
        let session = std::thread::spawn(move || {
            let rt = tokio::runtime::Runtime::new().unwrap();
            rt.block_on(async {
                let (client, connection) = tokio_postgres::connect(&conn, tokio_postgres::NoTls)
                    .await
                    .unwrap();
                tokio::spawn(connection);
                client.batch_execute(&sql).await.unwrap();
                locked.send(()).unwrap();
                let _ = wait.await;
                client.batch_execute("ROLLBACK").await.unwrap();
            });
        });
        ready.recv().unwrap();
        Self {
            free: Some(free),
            session: Some(session),
        }
    }
}

impl Drop for TableLock {
    fn drop(&mut self) {
        drop(self.free.take());
        if let Some(s) = self.session.take() {
            let _ = s.join();
        }
    }
}

/// Waits for the queries that name `marker` to end: a server acts on a
/// cancel a moment after it took the request.
fn ends_on_the_server(conn: &str, marker: &str) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while running(conn, marker) > 0 {
        assert!(
            std::time::Instant::now() < deadline,
            "the query still runs on the server after the task stopped"
        );
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
}

/// Sends SIGTERM to `child` once a query that names `marker` runs.
fn stop_once_running(conn: &str, marker: &str, child: &std::process::Child) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
    while running(conn, marker) == 0 {
        assert!(
            std::time::Instant::now() < deadline,
            "the query never started"
        );
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
    let killed = std::process::Command::new("kill")
        .args(["-TERM", &child.id().to_string()])
        .status()
        .unwrap();
    assert!(killed.success());
}

#[test]
fn a_stop_while_the_snapshot_waits_on_a_lock_cancels_the_wait() {
    let Some(conn) = pg() else { return };
    let fx = Fixture::new(&conn);
    let plan = attempt(&fx, "r1", "plan", "replace").ok();
    let mut data = attempt(&fx, "r1", "data", "replace");
    data.upstream = vec![("orders.plan", plan)];
    let (mut cmd, _, _) = data.command();
    let _lock = TableLock::take(&conn, &format!("{}.orders", fx.schema));
    let mut child = cmd.spawn().unwrap();
    stop_once_running(&conn, &fx.schema, &child);
    let status = child.wait().unwrap();
    assert_eq!(status.code(), Some(1), "the task ends as stopped: {status}");
    ends_on_the_server(&conn, &fx.schema);
}

#[test]
fn a_stopped_commit_task_runs_on_and_publishes() {
    let Some(conn) = pg() else { return };
    let mut fx = Fixture::new(&conn);
    fx.pg_sink = true;
    let commit = |run: &'static str| {
        let plan = attempt(&fx, run, "plan", "replace").ok();
        let mut data = attempt(&fx, run, "data", "replace");
        data.upstream = vec![("orders.plan", plan.clone())];
        let marker = data.ok();
        let mut commit = attempt(&fx, run, "commit", "replace");
        commit.upstream = vec![("orders.plan", plan), ("orders.data", marker)];
        commit
    };
    commit("r1").ok();
    fx.add_orders(ROWS + 1, ROWS + 1);
    let second = commit("r2");
    let (mut cmd, _, _) = second.command();
    let lock = TableLock::take(&conn, &format!("{}.orders_copy", fx.schema));
    let mut child = cmd.spawn().unwrap();
    stop_once_running(&conn, &fx.schema, &child);
    std::thread::sleep(std::time::Duration::from_millis(500));
    drop(lock);
    let status = child.wait().unwrap();
    assert!(status.success(), "a commit task runs on: {status}");
    assert_eq!(fx.visible_rows(), ROWS as u64 + 1);
}

/// The fields of the first log line of `log` whose message is `msg`.
fn logged(log: &str, msg: &str) -> Value {
    log.lines()
        .filter_map(|l| serde_json::from_str::<Value>(l).ok())
        .find(|v| v["msg"] == msg)
        .unwrap_or_else(|| panic!("no {msg:?} line in:\n{log}"))
}

#[test]
fn the_operators_connection_limit_bounds_what_the_plan_and_its_data_task_open() {
    let Some(conn) = pg() else { return };
    let run = |limit: Option<u32>| {
        let mut fx = Fixture::new(&conn);
        fx.max_connections = limit;
        let (plan, log) = attempt(&fx, "run1", "plan", "replace").ok_logged();
        let planned = logged(&log, "stream planned")["connections"]
            .as_u64()
            .unwrap();
        let mut d = attempt(&fx, "run1", "data", "replace");
        d.upstream = vec![("orders.plan", plan.clone())];
        let (data, log) = d.ok_logged();
        let width = logged(&log, "memory budget")["read_width"]
            .as_u64()
            .unwrap();
        assert_eq!(data["rows"].as_u64(), Some(ROWS as u64));
        (planned, width)
    };
    let (default_planned, _) = run(None);
    let (planned, width) = run(Some(1));
    assert_eq!(planned, 1, "a limit of 1 plans one connection");
    assert!(width <= 1, "read width {width} under a limit of 1");
    // The default plans a snapshot holder and a reader, so the limit is what
    // brought it down to one.
    assert!(default_planned > planned, "{default_planned} <= {planned}");
}
