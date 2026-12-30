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
        }
    }

    fn lake(&self) -> PathBuf {
        self.dir.join("lake")
    }

    fn connections(&self) -> Value {
        let f = fields(&self.conn);
        json!({"connections": {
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
            )
        }})
    }

    fn stream(&self, role: &str, mode: &str) -> Value {
        let mut s = json!({
            "name": "orders", "role": role, "mode": mode,
            "source": {"conn_id": "pg", "table": format!("{}.orders", self.schema)},
            "sink": {"conn_id": "lake", "path": "raw/orders"}
        });
        if let Some(sql) = &self.transform {
            s["transform"] = json!({"sql": sql});
        }
        s
    }

    fn sink(&self) -> ParquetSink {
        if let Some((_, store, root, location)) = &self.remote {
            return ParquetSink::new(
                Arc::clone(store),
                StorePath::from(format!("{root}/raw/orders")),
                &format!("{location}/raw/orders"),
                WriterOptions::default(),
            );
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

    fn visible_rows(&self) -> u64 {
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(self.sink().visible_files())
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
}

impl Attempt<'_> {
    fn command(&self) -> (Command, PathBuf, PathBuf) {
        let tag = format!(
            "{}-{}-{}-{}",
            self.run, self.role, self.try_number, self.epoch
        );
        let task = self.fx.dir.join(format!("{tag}.task.json"));
        let conns = self.fx.dir.join(format!("{tag}.conns.json"));
        let result = self.fx.dir.join(format!("{tag}.result.json"));
        let metrics = self.fx.dir.join(format!("{tag}.metrics.json"));
        let upstream: serde_json::Map<String, Value> = self
            .upstream
            .iter()
            .map(|(k, v)| ((*k).to_owned(), v.clone()))
            .collect();
        let body = json!({
            "version": 1,
            "task": {
                "tenant_id": "default", "dag_id": "lake_load", "dag_version": "v1",
                "run_id": self.run, "task_id": format!("orders.{}", self.role),
                "try_number": self.try_number, "attempt_epoch": self.epoch
            },
            "stream": self.fx.stream(self.role, self.mode),
            "upstream": upstream,
        });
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
        let (mut cmd, result, _) = self.command();
        let out = cmd.output().unwrap();
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert_eq!(out.status.code(), Some(0), "{stderr}");
        assert!(!stderr.contains("hunter2"));
        serde_json::from_slice(&std::fs::read(result).unwrap()).unwrap()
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
    }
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
    assert_eq!(out.status.code(), Some(1), "{stderr}");
    assert!(
        stderr.contains("another generation published first"),
        "{stderr}"
    );
    assert_eq!(fx.visible_rows(), ROWS as u64);
}

#[test]
fn an_append_stream_adds_each_generation() {
    let Some(conn) = pg() else { return };
    let fx = Fixture::new(&conn);
    for (n, run) in ["run1", "run2"].into_iter().enumerate() {
        let plan = attempt(&fx, run, "plan", "append").ok();
        let mut d = attempt(&fx, run, "data", "append");
        d.upstream = vec![("orders.plan", plan.clone())];
        let staged = d.ok();
        let mut c = attempt(&fx, run, "commit", "append");
        c.upstream = vec![("orders.plan", plan), ("orders.data", staged)];
        assert_eq!(c.ok()["outcome"], "applied");
        assert_eq!(fx.visible_rows(), ROWS as u64 * (n as u64 + 1));
    }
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
            assert!(
                std::env::var_os("CI").is_none(),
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
