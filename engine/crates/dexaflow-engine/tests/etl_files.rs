//! Parquet and CSV files in a folder to Parquet through the real binary,
//! the plan, data and commit tasks chained by their return values the way
//! the agent hands them over (ADR 0127): a full refresh spread over data
//! tasks with a killed and retried one, and an incremental stream by the
//! files' last modified time across runs. A folder needs no server, so
//! these always run; the object storage kit covers S3.

#![allow(clippy::panic, clippy::unwrap_used, reason = "test fixtures")]

use std::path::PathBuf;
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use dexaflow_sink_parquet::{ParquetSink, WriterOptions};
use object_store::ObjectStore;
use object_store::path::Path as StorePath;
use parquet::arrow::ArrowWriter;
use parquet::file::properties::WriterProperties;
use serde_json::{Value, json};

const ROWS_PER_FILE: i64 = 5_000;

struct Fixture {
    dir: PathBuf,
    data_tasks: Option<u32>,
    cursor: Option<&'static str>,
}

impl Fixture {
    fn new() -> Self {
        static NEXT: AtomicU32 = AtomicU32::new(0);
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "dexaflow-engine-etl-files-{}_{n}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(dir.join("lake")).unwrap();
        std::fs::create_dir_all(dir.join("in/orders")).unwrap();
        Self {
            dir,
            data_tasks: None,
            cursor: None,
        }
    }

    /// Writes file `n` of the orders: ids `n * ROWS_PER_FILE ..`, in row
    /// groups of 1,000, as an upstream job would drop it.
    fn add_file(&self, n: i64) {
        let ids: Vec<i64> = (n * ROWS_PER_FILE..(n + 1) * ROWS_PER_FILE).collect();
        let notes: Vec<String> = ids.iter().map(|i| format!("order {i}")).collect();
        let batch = RecordBatch::try_from_iter([
            ("id", Arc::new(Int64Array::from(ids)) as ArrayRef),
            ("note", Arc::new(StringArray::from(notes)) as ArrayRef),
        ])
        .unwrap();
        let path = self.dir.join(format!("in/orders/part-{n:03}.parquet"));
        let tmp = self.dir.join(format!("in/.part-{n:03}.parquet"));
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(1_000))
            .build();
        let mut w = ArrowWriter::try_new(
            std::fs::File::create(&tmp).unwrap(),
            batch.schema(),
            Some(props),
        )
        .unwrap();
        w.write(&batch).unwrap();
        w.close().unwrap();
        // Whole files appear at once, as an upload does.
        std::fs::rename(tmp, path).unwrap();
    }

    fn lake(&self) -> PathBuf {
        self.dir.join("lake")
    }

    fn connections(&self) -> Value {
        json!({"connections": {
            "files": {"conn_type": "fs", "extras": {"path": self.dir.join("in").to_string_lossy()}},
            "lake": {"conn_type": "fs", "extras": {"path": self.lake().to_string_lossy()}}
        }})
    }

    fn stream(&self, role: &str, mode: &str) -> Value {
        let mut s = json!({
            "name": "orders", "role": role, "mode": mode,
            "source": {"conn_id": "files", "table": "orders"},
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
        let (mut cmd, result) = self.command();
        let out = cmd.output().unwrap();
        let stderr = String::from_utf8_lossy(&out.stderr);
        match out.status.code() {
            Some(0) => Some(serde_json::from_slice(&std::fs::read(result).unwrap()).unwrap()),
            Some(99) => None,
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
fn files_load_every_row_once_spread_over_data_tasks_through_a_killed_one() {
    let mut fx = Fixture::new();
    fx.data_tasks = Some(2);
    for n in 0..4 {
        fx.add_file(n);
    }
    // The plan logs why it has its splits.
    let (mut cmd, _) = attempt(&fx, "run0", "plan", "replace").command();
    let out = cmd.output().unwrap();
    let stderr = String::from_utf8_lossy(&out.stderr);
    let line = stderr
        .lines()
        .filter_map(|l| serde_json::from_str::<Value>(l).ok())
        .find(|v| v["msg"] == "stream planned")
        .unwrap_or_else(|| panic!("no plan line in {stderr}"));
    assert_eq!(
        line["split_reason"], "row groups and files packed to the split size",
        "{line}"
    );
    let (plan, done) = whole_run(&fx, "run1", "replace");
    // The listed versions are an immutable input, which data tasks in
    // separate pods may share.
    assert_eq!(plan["source"]["view"], "immutable", "{plan}");
    assert_eq!(
        plan["source"]["format"],
        json!({"format": "parquet"}),
        "{plan}"
    );
    let done = done.unwrap();
    assert_eq!(done["outcome"], "applied", "{done}");
    assert_eq!(done["rows"], 4 * ROWS_PER_FILE);
    assert_eq!(fx.visible_rows(), 4 * ROWS_PER_FILE as u64);
    // A second full refresh replaces the rows: still each one once.
    let (_, done) = whole_run(&fx, "run2", "replace");
    assert_eq!(done.unwrap()["outcome"], "applied");
    assert_eq!(fx.visible_rows(), 4 * ROWS_PER_FILE as u64);
}

#[test]
fn an_incremental_file_stream_appends_each_new_file_once_across_runs() {
    let mut fx = Fixture::new();
    fx.data_tasks = Some(2);
    fx.cursor = Some("_last_modified");
    fx.add_file(0);
    fx.add_file(1);

    let (plan1, done1) = whole_run(&fx, "run1", "append");
    assert_eq!(done1.unwrap()["rows"], 2 * ROWS_PER_FILE);
    let cursor: Value = serde_json::from_str(plan1["cursor_to"].as_str().unwrap()).unwrap();
    assert_eq!(cursor["bound"]["type"], "timestamp_tz", "{cursor}");

    // The next run reads only the file written after the stored cursor.
    std::thread::sleep(std::time::Duration::from_millis(20));
    fx.add_file(2);
    let (plan2, done2) = whole_run(&fx, "run2", "append");
    assert_eq!(plan2["expected"], json!({"cursor": plan1["cursor_to"]}));
    let paths: Vec<&str> = plan2["source"]["objects"]
        .as_array()
        .unwrap()
        .iter()
        .map(|o| o["path"].as_str().unwrap())
        .collect();
    assert_eq!(paths.len(), 1, "{paths:?}");
    assert!(paths[0].ends_with("part-002.parquet"), "{paths:?}");
    assert_eq!(done2.unwrap()["rows"], ROWS_PER_FILE);
    assert_eq!(fx.visible_rows(), 3 * ROWS_PER_FILE as u64);

    // Nothing new: the plan keeps the cursor and the other tasks skip.
    let (plan3, done3) = whole_run(&fx, "run3", "append");
    assert_eq!(plan3["publish"], false, "{plan3}");
    assert_eq!(plan3["cursor_to"], plan2["cursor_to"]);
    assert!(done3.is_none());
    assert_eq!(fx.visible_rows(), 3 * ROWS_PER_FILE as u64);
}
