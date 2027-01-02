//! Tests of the stream mode's side of the agent contract (ADR 0126 item 3,
//! ADR 0129 item 5).

// A test that cannot load its fixture has nothing to assert on.
#![allow(clippy::panic)]

use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, Ordering};

use super::{
    CONNECTIONS_FILE_ENV, ContractError, EXIT_CONTRACT, EXIT_SKIP, EXIT_UNSUPPORTED,
    FINAL_FAILURE_FILE_ENV, Invocation, Limits, MAX_CONNECTIONS, Mode, Role, SKIP_FILE_ENV,
    SchemaChange, TASK_FILE_ENV, final_failure, run, skip,
};

const SECRET: &str = "s3cr3t-p@ss";

/// A directory of its own under the system temp dir, removed on drop.
struct Scratch(PathBuf);

impl Scratch {
    fn new() -> Self {
        static NEXT: AtomicU32 = AtomicU32::new(0);
        let dir = std::env::temp_dir().join(format!(
            "dexaflow-engine-test-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&dir);
        assert!(
            fs::create_dir_all(&dir).is_ok(),
            "creating {}",
            dir.display()
        );
        Self(dir)
    }

    fn write(&self, name: &str, body: &str) -> String {
        let path = self.0.join(name);
        assert!(fs::write(&path, body).is_ok(), "writing {}", path.display());
        path.display().to_string()
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn task_json(stream: &str) -> String {
    format!(
        r#"{{"version":1,"task":{{"tenant_id":"t1","dag_id":"etl","dag_version":"v7","run_id":"r","airflow_run_id":"manual__x","task_id":"orders.data","try_number":2,"attempt_epoch":3,"logical_date":"2026-12-26T00:00:00Z","a_later_field":true}},"stream":{stream}}}"#
    )
}

const STREAM: &str = r#"{"name":"orders","role":"data","source":{"conn_id":"pg_main","table":"public.orders"},"sink":{"conn_id":"lake","path":"raw/orders"}}"#;

fn connections_json() -> String {
    format!(
        r#"{{"connections":{{"pg_main":{{"conn_type":"postgres","host":"db.internal","port":6432,"database":"sales","user":"loader","secret":"{SECRET}","extras":{{"sslmode":"require"}}}},"lake":{{"conn_type":"aws","user":"AKIA1","secret":"{SECRET}","extras":{{"region_name":"us-east-1","key":"{SECRET}"}}}}}}}}"#
    )
}

fn env_of(scratch: &Scratch, task: &str, conns: &str) -> HashMap<String, String> {
    HashMap::from([
        (TASK_FILE_ENV.to_owned(), scratch.write("task.json", task)),
        (
            CONNECTIONS_FILE_ENV.to_owned(),
            scratch.write("connections.json", conns),
        ),
    ])
}

fn load(env: &HashMap<String, String>) -> Result<Invocation, ContractError> {
    Invocation::load(&|k| env.get(k).cloned())
}

#[test]
fn loads_the_task_and_its_connections() {
    let scratch = Scratch::new();
    let env = env_of(&scratch, &task_json(STREAM), &connections_json());
    let inv = match load(&env) {
        Ok(inv) => inv,
        Err(e) => panic!("load: {e}"),
    };
    assert_eq!(inv.task.dag_id, "etl");
    assert_eq!(inv.task.task_id, "orders.data");
    assert_eq!(inv.task.try_number, 2);
    assert_eq!(inv.task.attempt_epoch, 3);
    assert_eq!(inv.stream.name, "orders");
    assert_eq!(inv.stream.role, Role::Data);
    assert_eq!(inv.stream.mode(), Mode::Replace);
    assert_eq!(inv.stream.on_schema_change(), SchemaChange::Fail);
    assert_eq!(inv.stream.source.table.as_deref(), Some("public.orders"));
    let pg = inv.source_connection();
    assert_eq!(pg.conn_type, "postgres");
    assert_eq!(pg.host.as_deref(), Some("db.internal"));
    assert_eq!(pg.port, Some(6432));
    assert_eq!(pg.database.as_deref(), Some("sales"));
    assert_eq!(pg.user.as_deref(), Some("loader"));
    assert_eq!(pg.secret.as_ref().map(super::Secret::expose), Some(SECRET));
    assert_eq!(
        pg.extras.get("sslmode").and_then(|v| v.as_str()),
        Some("require")
    );
    assert_eq!(inv.sink_connection().conn_type, "aws");
}

#[test]
fn debug_output_never_shows_a_secret_or_an_extra_value() {
    let scratch = Scratch::new();
    let env = env_of(&scratch, &task_json(STREAM), &connections_json());
    let inv = match load(&env) {
        Ok(inv) => inv,
        Err(e) => panic!("load: {e}"),
    };
    let shown = format!("{inv:?} {:#?}", inv.sink_connection());
    assert!(!shown.contains(SECRET), "{shown}");
    assert!(!shown.contains("us-east-1"), "{shown}");
    assert!(
        shown.contains("region_name"),
        "extras keys are shown: {shown}"
    );
    assert!(
        shown.contains("Secret(***)"),
        "a secret shows as redacted: {shown}"
    );
}

#[test]
fn one_connection_as_source_and_sink_is_enough() {
    let scratch = Scratch::new();
    let stream = r#"{"name":"o","role":"plan","source":{"conn_id":"pg_main","query":"select 1"},"sink":{"conn_id":"pg_main","path":"p"}}"#;
    let conns = r#"{"connections":{"pg_main":{"conn_type":"postgres"}}}"#;
    let env = env_of(&scratch, &task_json(stream), conns);
    assert!(load(&env).is_ok());
}

#[test]
fn every_mode_and_schema_setting_reads() {
    for (mode, extra, want) in [
        (
            "append",
            r#","cursor_column":"id","safety_lag_seconds":0"#,
            Mode::Append,
        ),
        (
            "merge",
            r#","key":["id"],"cursor_column":"id""#,
            Mode::Merge,
        ),
        ("replace", "", Mode::Replace),
    ] {
        for (setting, want_change) in [
            ("fail", SchemaChange::Fail),
            ("add_columns", SchemaChange::AddColumns),
            ("ignore", SchemaChange::IgnoreNew),
            ("ignore_new", SchemaChange::IgnoreNew),
        ] {
            let scratch = Scratch::new();
            let stream = format!(
                r#"{{"name":"o","role":"commit","source":{{"conn_id":"pg_main","table":"t"}},"sink":{{"conn_id":"lake","path":"p","format":"parquet"}},"transform":{{"sql":"select 1"}},"mode":"{mode}","on_schema_change":"{setting}"{extra}}}"#
            );
            let env = env_of(&scratch, &task_json(&stream), &connections_json());
            match load(&env) {
                Ok(inv) => {
                    assert_eq!(inv.stream.mode(), want);
                    assert_eq!(inv.stream.on_schema_change(), want_change);
                    assert_eq!(inv.stream.role, Role::Commit);
                }
                Err(e) => panic!("{mode} {setting}: {e}"),
            }
        }
    }
}

fn refusal(task: &str, conns: &str) -> String {
    let scratch = Scratch::new();
    let env = env_of(&scratch, task, conns);
    match load(&env) {
        Ok(_) => panic!("loaded, want a refusal"),
        Err(e) => {
            let text = e.to_string();
            assert!(!text.contains(SECRET), "error shows a secret: {text}");
            text
        }
    }
}

#[test]
fn refuses_a_stream_the_go_side_also_refuses() {
    let bad = [
        (
            r#"{"name":"","role":"data","source":{"conn_id":"a","table":"t"},"sink":{"conn_id":"b","path":"p"}}"#,
            "name",
        ),
        (
            r#"{"name":"o","role":"data","source":{"conn_id":"","table":"t"},"sink":{"conn_id":"b","path":"p"}}"#,
            "source.conn_id",
        ),
        (
            r#"{"name":"o","role":"data","source":{"conn_id":"a"},"sink":{"conn_id":"b","path":"p"}}"#,
            "exactly one of table or query",
        ),
        (
            r#"{"name":"o","role":"data","source":{"conn_id":"a","table":"t","query":"q"},"sink":{"conn_id":"b","path":"p"}}"#,
            "exactly one of table or query",
        ),
        (
            r#"{"name":"o","role":"data","source":{"conn_id":"a","table":"t"},"sink":{"conn_id":"","path":"p"}}"#,
            "sink.conn_id",
        ),
        (
            r#"{"name":"o","role":"data","source":{"conn_id":"a","table":"t"},"sink":{"conn_id":"b","path":""}}"#,
            "sink.path",
        ),
        (
            r#"{"name":"o","role":"data","source":{"conn_id":"a","table":"t"},"sink":{"conn_id":"b","path":"p"},"mode":"merge"}"#,
            "key",
        ),
        (
            r#"{"name":"o","role":"data","source":{"conn_id":"a","table":"t"},"sink":{"conn_id":"b","path":"p"},"key":["id"]}"#,
            "key",
        ),
        (
            r#"{"name":"o","role":"data","source":{"conn_id":"a","table":"t"},"sink":{"conn_id":"b","path":"p"},"mode":"merge","key":[""]}"#,
            "key",
        ),
        (
            r#"{"name":"o","role":"data","source":{"conn_id":"a","table":"t"},"sink":{"conn_id":"b","path":"p"},"cursor_column":"id"}"#,
            "cursor_column",
        ),
        (
            r#"{"name":"o","role":"data","source":{"conn_id":"a","table":"t"},"sink":{"conn_id":"b","path":"p"},"mode":"append","safety_lag_seconds":5}"#,
            "safety_lag_seconds",
        ),
        (
            r#"{"name":"o","role":"data","source":{"conn_id":"a","table":"t"},"sink":{"conn_id":"b","path":"p"},"transform":{"sql":""}}"#,
            "transform.sql",
        ),
        (
            r#"{"name":"o","role":"data","source":{"conn_id":"a","table":"t"},"sink":{"conn_id":"b","path":"p"},"data_tasks":0}"#,
            "data_tasks 0",
        ),
        (
            r#"{"name":"o","role":"data","source":{"conn_id":"a","table":"t"},"sink":{"conn_id":"b","path":"p"},"data_tasks":65}"#,
            "data_tasks 65",
        ),
        (
            r#"{"name":"o","role":"data","index":3,"source":{"conn_id":"a","table":"t"},"sink":{"conn_id":"b","path":"p"},"data_tasks":3}"#,
            "index 3",
        ),
        (
            r#"{"name":"o","role":"data","index":1,"source":{"conn_id":"a","table":"t"},"sink":{"conn_id":"b","path":"p"}}"#,
            "index 1",
        ),
        (
            r#"{"name":"o","role":"plan","index":1,"source":{"conn_id":"a","table":"t"},"sink":{"conn_id":"b","path":"p"},"data_tasks":3}"#,
            "only a data task has an index",
        ),
        (
            r#"{"name":"o","role":"commit","index":2,"source":{"conn_id":"a","table":"t"},"sink":{"conn_id":"b","path":"p"},"data_tasks":3}"#,
            "only a data task has an index",
        ),
    ];
    let conns = r#"{"connections":{"a":{"conn_type":"postgres"},"b":{"conn_type":"aws"}}}"#;
    for (stream, want) in bad {
        let text = refusal(&task_json(stream), conns);
        assert!(text.contains(want), "{stream}: {text} does not name {want}");
    }
}

/// The edges of what a BigQuery sink accepts: both table forms, and as many
/// cluster columns as BigQuery takes.
#[test]
fn accepts_a_bigquery_sink_at_its_limits() {
    for table in ["lake.orders", "acme.lake.orders"] {
        let sink: super::Sink = serde_json::from_value(serde_json::json!({
            "conn_id": "b",
            "path": "p",
            "format": "bigquery",
            "table": table,
            "partition_by": {"field": "at", "granularity": "hour"},
            "cluster_by": ["a", "b", "c", "d"],
        }))
        .unwrap_or_else(|e| panic!("{table}: {e}"));
        assert_eq!(sink.validate(), Ok(()), "{table}");
    }
}

/// A Postgres sink is a `schema.table` on its connection and stages
/// nothing, so it names no path.
#[test]
fn accepts_a_postgres_sink_with_a_table_and_no_path() {
    let sink: super::Sink = serde_json::from_value(serde_json::json!({
        "conn_id": "b",
        "format": "postgres",
        "table": "analytics.orders",
    }))
    .unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(sink.validate(), Ok(()));
    assert_eq!(sink.format(), super::Format::Postgres);
}

#[test]
fn refuses_a_postgres_sink_that_does_not_name_one_table() {
    let bad = [
        (
            r#"{"conn_id":"b","format":"postgres"}"#,
            "sink.table is required",
        ),
        (
            r#"{"conn_id":"b","format":"postgres","table":"orders"}"#,
            "schema.table",
        ),
        (
            r#"{"conn_id":"b","format":"postgres","table":"db.s.orders"}"#,
            "schema.table",
        ),
        (
            r#"{"conn_id":"b","format":"postgres","table":".orders"}"#,
            "schema.table",
        ),
        (
            r#"{"conn_id":"b","format":"postgres","table":"s.t","path":"p"}"#,
            "sink.path",
        ),
        (
            r#"{"conn_id":"b","format":"postgres","table":"s.t","cluster_by":["id"]}"#,
            "only for format bigquery",
        ),
        (
            r#"{"conn_id":"b","format":"parquet"}"#,
            "sink.path is empty",
        ),
        (
            r#"{"conn_id":"b","format":"bigquery","table":"d.t"}"#,
            "sink.path is empty",
        ),
    ];
    for (sink, want) in bad {
        let sink: super::Sink =
            serde_json::from_str(sink).unwrap_or_else(|e| panic!("{sink}: {e}"));
        let Err(text) = sink.validate() else {
            panic!("{sink:?} was accepted");
        };
        assert!(text.contains(want), "{sink:?}: {text} does not name {want}");
    }
}

#[test]
fn refuses_a_sink_table_that_does_not_match_its_format() {
    let bad = [
        (
            r#"{"name":"o","role":"data","source":{"conn_id":"a","table":"t"},"sink":{"conn_id":"b","path":"p","format":"bigquery"}}"#,
            "sink.table",
        ),
        (
            r#"{"name":"o","role":"data","source":{"conn_id":"a","table":"t"},"sink":{"conn_id":"b","path":"p","table":"ds.t"}}"#,
            "sink.table",
        ),
        (
            r#"{"name":"o","role":"data","source":{"conn_id":"a","table":"t"},"sink":{"conn_id":"b","path":"p","format":"parquet","table":"ds.t"}}"#,
            "sink.table",
        ),
        (
            r#"{"name":"o","role":"data","source":{"conn_id":"a","table":"t"},"sink":{"conn_id":"b","path":"p","format":"bigquery","table":"orders"}}"#,
            "sink.table",
        ),
        (
            r#"{"name":"o","role":"data","source":{"conn_id":"a","table":"t"},"sink":{"conn_id":"b","path":"p","format":"bigquery","table":"a.b.c.d"}}"#,
            "sink.table",
        ),
        (
            r#"{"name":"o","role":"data","source":{"conn_id":"a","table":"t"},"sink":{"conn_id":"b","path":"p","format":"bigquery","table":"ds..t"}}"#,
            "sink.table",
        ),
        (
            r#"{"name":"o","role":"data","source":{"conn_id":"a","table":"t"},"sink":{"conn_id":"b","path":"p","cluster_by":["id"]}}"#,
            "only for format bigquery",
        ),
        (
            r#"{"name":"o","role":"data","source":{"conn_id":"a","table":"t"},"sink":{"conn_id":"b","path":"p","partition_by":{"field":"at"}}}"#,
            "only for format bigquery",
        ),
        (
            r#"{"name":"o","role":"data","source":{"conn_id":"a","table":"t"},"sink":{"conn_id":"b","path":"p","format":"bigquery","table":"d.t","cluster_by":["a","b","c","d","e"]}}"#,
            "at most 4",
        ),
        (
            r#"{"name":"o","role":"data","source":{"conn_id":"a","table":"t"},"sink":{"conn_id":"b","path":"p","format":"bigquery","table":"d.t","partition_by":{"field":""}}}"#,
            "no empty column",
        ),
    ];
    let conns = r#"{"connections":{"a":{"conn_type":"postgres"},"b":{"conn_type":"gcp"}}}"#;
    for (stream, want) in bad {
        let text = refusal(&task_json(stream), conns);
        assert!(text.contains(want), "{stream}: {text} does not name {want}");
    }
}

#[test]
fn refuses_unknown_stream_fields_and_values() {
    let conns = r#"{"connections":{"a":{"conn_type":"postgres"},"b":{"conn_type":"aws"}}}"#;
    for stream in [
        r#"{"name":"o","role":"load","source":{"conn_id":"a","table":"t"},"sink":{"conn_id":"b","path":"p"}}"#,
        r#"{"name":"o","role":"data","source":{"conn_id":"a","table":"t"},"sink":{"conn_id":"b","path":"p"},"threads":4}"#,
        r#"{"name":"o","role":"data","source":{"conn_id":"a","table":"t"},"sink":{"conn_id":"b","path":"p","format":"csv"}}"#,
        r#"{"name":"o","role":"data","source":{"conn_id":"a","table":"t"},"sink":{"conn_id":"b","path":"p"},"mode":"upsert"}"#,
    ] {
        let text = refusal(&task_json(stream), conns);
        assert!(text.contains("task file"), "{stream}: {text}");
    }
}

#[test]
fn refuses_a_task_file_of_another_version() {
    let task = task_json(STREAM).replacen(r#""version":1"#, r#""version":2"#, 1);
    let text = refusal(&task, &connections_json());
    assert!(text.contains("version 2"), "{text}");
}

#[test]
fn keeps_other_declared_connections_and_refuses_missing_ones() {
    let scratch = Scratch::new();
    let more = connections_json().replacen(
        r#"{"connections":{"#,
        r#"{"connections":{"catalog":{"conn_type":"http","host":"catalog.internal"},"#,
        1,
    );
    let env = env_of(&scratch, &task_json(STREAM), &more);
    let inv = match load(&env) {
        Ok(inv) => inv,
        Err(e) => panic!("load with a third declared connection: {e}"),
    };
    assert_eq!(
        inv.connection("catalog").and_then(|c| c.host.as_deref()),
        Some("catalog.internal")
    );
    assert_eq!(
        inv.connection("pg_main").map(|c| c.conn_type.as_str()),
        Some("postgres")
    );
    assert!(inv.connection("absent").is_none());
    let missing = r#"{"connections":{"pg_main":{"conn_type":"postgres"}}}"#;
    let text = refusal(&task_json(STREAM), missing);
    assert!(text.contains(r#""lake""#), "{text}");
    assert!(text.contains("declare"), "{text}");
    let no_source = r#"{"connections":{"lake":{"conn_type":"aws"}}}"#;
    assert!(refusal(&task_json(STREAM), no_source).contains(r#""pg_main""#));
}

#[test]
fn a_malformed_connections_file_never_echoes_its_content() {
    let conns =
        format!(r#"{{"connections":{{"pg_main":{{"conn_type":"postgres","port":"{SECRET}"}}}}}}"#);
    let text = refusal(&task_json(STREAM), &conns);
    assert!(text.contains("connections file"), "{text}");
    assert!(text.contains("line 1"), "{text}");
}

#[test]
fn a_missing_variable_or_file_is_named() {
    let empty: HashMap<String, String> = HashMap::new();
    match load(&empty) {
        Err(e) => assert!(e.to_string().contains(TASK_FILE_ENV), "{e}"),
        Ok(_) => panic!("loaded with no environment"),
    }
    let scratch = Scratch::new();
    let mut env = env_of(&scratch, &task_json(STREAM), &connections_json());
    env.remove(CONNECTIONS_FILE_ENV);
    match load(&env) {
        Err(e) => assert!(e.to_string().contains(CONNECTIONS_FILE_ENV), "{e}"),
        Ok(_) => panic!("loaded with no connections file"),
    }
    let gone = Path::new(&scratch.0)
        .join("absent.json")
        .display()
        .to_string();
    env.insert(CONNECTIONS_FILE_ENV.to_owned(), gone.clone());
    match load(&env) {
        Err(e) => assert!(e.to_string().contains(&gone), "{e}"),
        Ok(_) => panic!("loaded from a missing file"),
    }
}

fn run_with(env: &HashMap<String, String>) -> (u8, String) {
    let mut stderr = Vec::new();
    let code = run(&|k| env.get(k).cloned(), &mut stderr).unwrap_or(u8::MAX);
    (code, String::from_utf8_lossy(&stderr).into_owned())
}

#[test]
fn run_reports_a_contract_error_on_stderr_with_its_exit_code() {
    let (code, err) = run_with(&HashMap::new());
    assert_eq!(code, EXIT_CONTRACT);
    assert!(err.starts_with("stream: "), "{err}");
    assert!(err.contains(TASK_FILE_ENV), "{err}");
}

#[test]
fn run_names_the_stream_and_the_connector_it_lacks_and_no_secret() {
    let scratch = Scratch::new();
    let conns = connections_json()
        .replace(r#""sslmode":"require""#, r#""sslmode":"verify-full""#)
        .replace(r#""conn_type":"aws""#, r#""conn_type":"wasb""#);
    let env = env_of(&scratch, &task_json(STREAM), &conns);
    let (code, err) = run_with(&env);
    assert_eq!(code, EXIT_UNSUPPORTED, "{err}");
    let lines: Vec<serde_json::Value> = err
        .lines()
        .map(|l| serde_json::from_str(l).unwrap_or_else(|e| panic!("{e}: {l}")))
        .collect();
    let started = &lines[0];
    assert_eq!(started["msg"], "stream task started", "{err}");
    assert_eq!(started["stream"], "orders");
    assert_eq!(started["role"], "data");
    assert_eq!(started["task_id"], "orders.data");
    assert_eq!(started["try_number"], 2);
    assert_eq!(started["attempt_epoch"], 3);
    assert_eq!(started["dag_id"], "etl");
    assert_eq!(started["run_id"], "r");
    assert_eq!(started["tenant_id"], "t1");
    assert_eq!(started["source_conn_type"], "postgres");
    assert_eq!(started["sink_conn_type"], "wasb");
    let failed = &lines[lines.len() - 1];
    assert_eq!(failed["level"], "ERROR");
    assert_eq!(failed["exit_code"], 4);
    assert!(
        failed["error"]
            .as_str()
            .is_some_and(|e| e.contains("no sink connector for conn_type wasb")),
        "{err}"
    );
    assert!(!err.contains(SECRET), "{err}");
}

#[test]
fn run_fails_when_stderr_is_closed() {
    struct Closed;
    impl std::io::Write for Closed {
        fn write(&mut self, _: &[u8]) -> std::io::Result<usize> {
            Err(std::io::ErrorKind::BrokenPipe.into())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let empty: HashMap<String, String> = HashMap::new();
    assert!(run(&|k| empty.get(k).cloned(), &mut Closed).is_err());
    let scratch = Scratch::new();
    let env = env_of(&scratch, &task_json(STREAM), &connections_json());
    assert!(run(&|k| env.get(k).cloned(), &mut Closed).is_err());
}

#[test]
fn reads_the_fan_out_of_a_data_task() {
    let scratch = Scratch::new();
    let stream = r#"{"name":"orders","role":"data","index":2,"data_tasks":3,"source":{"conn_id":"pg_main","table":"public.orders"},"sink":{"conn_id":"lake","path":"raw/orders"}}"#;
    let env = env_of(&scratch, &task_json(stream), &connections_json());
    let inv = load(&env).unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(inv.stream.index(), 2);
    assert_eq!(inv.stream.data_tasks(), 3);

    // The bound itself is accepted: the last of 64 data tasks.
    let last = r#"{"name":"orders","role":"data","index":63,"data_tasks":64,"source":{"conn_id":"pg_main","table":"public.orders"},"sink":{"conn_id":"lake","path":"raw/orders"}}"#;
    let env = env_of(&scratch, &task_json(last), &connections_json());
    let inv = load(&env).unwrap_or_else(|e| panic!("{e}"));
    assert_eq!((inv.stream.index(), inv.stream.data_tasks()), (63, 64));

    // The fields are left out for one data task and for index 0.
    let env = env_of(&scratch, &task_json(STREAM), &connections_json());
    let inv = load(&env).unwrap_or_else(|e| panic!("{e}"));
    assert_eq!((inv.stream.index(), inv.stream.data_tasks()), (0, 1));
}

#[test]
fn skip_writes_the_reason_to_the_skip_file() {
    let scratch = Scratch::new();
    let path = scratch.0.join("skip.txt").display().to_string();
    let env = HashMap::from([(SKIP_FILE_ENV.to_owned(), path.clone())]);
    assert_eq!(
        skip(&|k| env.get(k).cloned(), "data task 2 of 3 has no split"),
        Ok(())
    );
    assert_eq!(EXIT_SKIP, 99, "the agent's skip code");
    assert_eq!(
        fs::read_to_string(&path).ok().as_deref(),
        Some("data task 2 of 3 has no split")
    );
}

#[test]
fn skip_without_its_file_says_why() {
    // Exit 99 alone is a failure to the agent; an engine that cannot write
    // the file says why and fails instead.
    let err = skip(&|_| None, "no split").err().unwrap_or_default();
    assert!(err.contains(SKIP_FILE_ENV), "{err}");
    let scratch = Scratch::new();
    let env = HashMap::from([(
        SKIP_FILE_ENV.to_owned(),
        scratch
            .0
            .join("missing")
            .join("skip.txt")
            .display()
            .to_string(),
    )]);
    let err = skip(&|k| env.get(k).cloned(), "no split")
        .err()
        .unwrap_or_default();
    assert!(err.contains("cannot write the skip file"), "{err}");
}

#[test]
fn a_contract_error_before_the_task_loads_is_marked_final() {
    let scratch = Scratch::new();
    let path = scratch.0.join("final.txt").display().to_string();
    let env = HashMap::from([(FINAL_FAILURE_FILE_ENV.to_owned(), path.clone())]);
    let (code, err) = run_with(&env);
    assert_eq!(code, EXIT_CONTRACT, "{err}");
    let reason = fs::read_to_string(&path).unwrap_or_default();
    assert!(reason.contains(TASK_FILE_ENV), "{reason}");
}

#[test]
fn a_failure_a_retry_repeats_is_marked_final_with_its_reason_and_no_secret() {
    let scratch = Scratch::new();
    let path = scratch.0.join("final.txt").display().to_string();
    let conns = connections_json()
        .replace(r#""sslmode":"require""#, r#""sslmode":"verify-full""#)
        .replace(r#""conn_type":"aws""#, r#""conn_type":"wasb""#);
    let mut env = env_of(&scratch, &task_json(STREAM), &conns);
    env.insert(FINAL_FAILURE_FILE_ENV.to_owned(), path.clone());
    let (code, err) = run_with(&env);
    assert_eq!(code, EXIT_UNSUPPORTED, "{err}");
    let reason = fs::read_to_string(&path).unwrap_or_default();
    assert!(
        reason.contains("no sink connector for conn_type wasb"),
        "{reason}"
    );
    assert!(!reason.contains(SECRET), "{reason}");
}

#[test]
fn a_final_failure_file_that_cannot_be_written_keeps_the_exit_code_and_warns() {
    let scratch = Scratch::new();
    let conns = connections_json()
        .replace(r#""sslmode":"require""#, r#""sslmode":"verify-full""#)
        .replace(r#""conn_type":"aws""#, r#""conn_type":"wasb""#);
    let mut env = env_of(&scratch, &task_json(STREAM), &conns);
    env.insert(
        FINAL_FAILURE_FILE_ENV.to_owned(),
        scratch
            .0
            .join("missing")
            .join("final.txt")
            .display()
            .to_string(),
    );
    let (code, err) = run_with(&env);
    assert_eq!(code, EXIT_UNSUPPORTED, "{err}");
    assert!(err.contains("marking the failure final failed"), "{err}");
    assert!(err.contains("the failure keeps its retries"), "{err}");
}

#[test]
fn final_failure_without_its_variable_writes_nothing() {
    assert_eq!(final_failure(&|_| None, "why"), Ok(()));
    let env = HashMap::from([(FINAL_FAILURE_FILE_ENV.to_owned(), String::new())]);
    assert_eq!(final_failure(&|k| env.get(k).cloned(), "why"), Ok(()));
}

#[test]
fn a_catalog_namespace_with_an_empty_level_is_refused() {
    for namespace in ["[]", r#"["sales",""]"#, r#"["","sales"]"#] {
        let stream = STREAM.replacen(
            r#""path":"raw/orders"}"#,
            &format!(
                r#""path":"raw/orders","catalog":{{"conn_id":"lake","namespace":{namespace},"table":"orders"}}}}"#
            ),
            1,
        );
        let text = refusal(&task_json(&stream), &connections_json());
        assert!(
            text.contains("sink.catalog.namespace"),
            "{namespace}: {text}"
        );
    }
}

fn task_json_with_limits(limits: &str) -> String {
    format!(
        r#"{{"version":2,"task":{{"task_id":"orders.data"}},"stream":{STREAM},"limits":{limits}}}"#
    )
}

#[test]
fn a_task_file_without_limits_leaves_the_connector_default() {
    let scratch = Scratch::new();
    let env = env_of(&scratch, &task_json(STREAM), &connections_json());
    let inv = load(&env).unwrap_or_else(|e| panic!("load: {e}"));
    assert_eq!(inv.limits, Limits::default());
    assert_eq!(inv.limits.max_connections, None);
}

#[test]
fn reads_the_connection_limit_the_agent_sets() {
    for n in [1, 3, MAX_CONNECTIONS] {
        let scratch = Scratch::new();
        let task = task_json_with_limits(&format!(r#"{{"max_connections":{n}}}"#));
        let env = env_of(&scratch, &task, &connections_json());
        let inv = load(&env).unwrap_or_else(|e| panic!("load {n}: {e}"));
        assert_eq!(inv.limits.max_connections, Some(n));
    }
    let scratch = Scratch::new();
    let env = env_of(&scratch, &task_json_with_limits("{}"), &connections_json());
    let inv = load(&env).unwrap_or_else(|e| panic!("load empty limits: {e}"));
    assert_eq!(inv.limits.max_connections, None);
}

#[test]
fn refuses_a_connection_limit_out_of_range() {
    for n in [0, MAX_CONNECTIONS + 1] {
        let text = refusal(
            &task_json_with_limits(&format!(r#"{{"max_connections":{n}}}"#)),
            &connections_json(),
        );
        assert!(text.contains("limits.max_connections"), "{n}: {text}");
        assert!(text.contains(&MAX_CONNECTIONS.to_string()), "{n}: {text}");
    }
}

#[test]
fn refuses_a_limit_this_engine_cannot_honor() {
    // A limit is behavior: an engine that does not know one must not run as
    // if it were not set.
    for limits in [
        r#"{"max_rows_per_second":10}"#,
        r#"{"max_connections":-1}"#,
        r#""4""#,
    ] {
        let text = refusal(&task_json_with_limits(limits), &connections_json());
        assert!(text.contains("task file"), "{limits}: {text}");
    }
}

#[test]
fn run_logs_the_connection_limit_it_starts_with() {
    let scratch = Scratch::new();
    let env = env_of(
        &scratch,
        &task_json_with_limits(r#"{"max_connections":2}"#),
        &connections_json(),
    );
    let (_, err) = run_with(&env);
    let started: serde_json::Value = serde_json::from_str(err.lines().next().unwrap_or_default())
        .unwrap_or_else(|e| panic!("{e}: {err}"));
    assert_eq!(started["msg"], "stream task started", "{err}");
    assert_eq!(started["max_connections"], 2, "{err}");
    let scratch = Scratch::new();
    let env = env_of(&scratch, &task_json(STREAM), &connections_json());
    let (_, err) = run_with(&env);
    let started: serde_json::Value = serde_json::from_str(err.lines().next().unwrap_or_default())
        .unwrap_or_else(|e| panic!("{e}: {err}"));
    assert_eq!(started["max_connections"], serde_json::Value::Null, "{err}");
}

#[test]
fn limits_need_version_2_and_version_2_needs_limits() {
    // Version 2 is the file with limits: an engine that predates them refuses
    // it instead of running without the bound (version skew in Local, where
    // the binary may come from PATH).
    let v1_with = format!(
        r#"{{"version":1,"task":{{}},"stream":{STREAM},"limits":{{"max_connections":2}}}}"#
    );
    assert!(refusal(&v1_with, &connections_json()).contains("version 1"));
    let v2_without = format!(r#"{{"version":2,"task":{{}},"stream":{STREAM}}}"#);
    assert!(refusal(&v2_without, &connections_json()).contains("version 2"));
    let v3 = format!(r#"{{"version":3,"task":{{}},"stream":{STREAM}}}"#);
    assert!(refusal(&v3, &connections_json()).contains("version 3"));
}

#[test]
fn the_connections_file_is_removed_once_it_is_read() {
    for conns in [connections_json(), format!("{{\"connections\": {SECRET}")] {
        let scratch = Scratch::new();
        let env = env_of(&scratch, &task_json(STREAM), &conns);
        let _ = load(&env);
        assert!(!Path::new(&env[CONNECTIONS_FILE_ENV]).exists());
        assert!(Path::new(&env[TASK_FILE_ENV]).exists());
    }
}

#[test]
fn a_credential_extra_is_read_as_a_secret_and_named_but_not_shown() {
    let conns = connections_json().replace(r#""key":"#, r#""aws_session_token":"#);
    let scratch = Scratch::new();
    let inv = match load(&env_of(&scratch, &task_json(STREAM), &conns)) {
        Ok(inv) => inv,
        Err(e) => panic!("load: {e}"),
    };
    let lake = inv.sink_connection();
    assert_eq!(
        lake.secret_extra("aws_session_token")
            .map(super::Secret::expose),
        Some(SECRET)
    );
    assert!(lake.extras["aws_session_token"].is_null());
    let shown = format!("{lake:?}");
    assert!(shown.contains("aws_session_token") && !shown.contains(SECRET));
}

#[test]
fn a_stream_task_runs_without_core_dumps() {
    let _ = run_with(&HashMap::new());
    let core = rustix::process::getrlimit(rustix::process::Resource::Core);
    assert_eq!((core.current, core.maximum), (Some(0), Some(0)));
    #[cfg(target_os = "linux")]
    assert!(matches!(
        rustix::process::dumpable_behavior(),
        Ok(rustix::process::DumpableBehavior::NotDumpable)
    ));
}

#[test]
fn a_refused_task_leaves_no_connections_file_and_says_when_it_could_not_remove_it() {
    let scratch = Scratch::new();
    let env = env_of(&scratch, "{}", &connections_json());
    let (_, err) = run_with(&env);
    assert!(!Path::new(&env[CONNECTIONS_FILE_ENV]).exists());
    assert!(!err.contains("could not be removed"), "{err}");

    let scratch = Scratch::new();
    let env = env_of(&scratch, "{}", &connections_json());
    std::fs::remove_file(&env[CONNECTIONS_FILE_ENV]).unwrap_or_else(|e| panic!("{e}"));
    std::fs::create_dir(&env[CONNECTIONS_FILE_ENV]).unwrap_or_else(|e| panic!("{e}"));
    let (_, err) = run_with(&env);
    assert!(
        err.contains("the connections file could not be removed"),
        "{err}"
    );
}
