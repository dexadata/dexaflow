//! The binary as a user or the agent runs it. Today it only answers what
//! version it is; every other invocation is a usage error.

// A test that cannot start the binary has nothing to assert on.
#![allow(clippy::panic)]

use std::process::{Command, Output};

fn engine(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_dexaflow-engine"))
        .args(args)
        .output()
        .unwrap_or_else(|e| panic!("cannot run the engine binary: {e}"))
}

#[test]
fn version_flag_prints_name_and_version_and_exits_zero() {
    let out = engine(&["--version"]);
    assert_eq!(out.status.code(), Some(0));
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert_eq!(
        stdout,
        format!("dexaflow-engine {}\n", dexaflow_engine::VERSION)
    );
    assert_eq!(String::from_utf8_lossy(&out.stderr), "");
}

#[test]
fn no_argument_is_a_usage_error() {
    let out = engine(&[]);
    assert_eq!(out.status.code(), Some(2));
    assert_eq!(String::from_utf8_lossy(&out.stdout), "");
    assert!(
        String::from_utf8_lossy(&out.stderr).contains("usage: dexaflow-engine --version | stream")
    );
}

#[test]
fn unknown_argument_is_a_usage_error_that_names_it() {
    let out = engine(&["--run"]);
    assert_eq!(out.status.code(), Some(2));
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("unknown argument: --run"));
    assert!(stderr.contains("usage: dexaflow-engine --version | stream"));
}

#[test]
fn stream_without_its_contract_files_is_a_contract_error() {
    let out = Command::new(env!("CARGO_BIN_EXE_dexaflow-engine"))
        .arg("stream")
        .env_remove("DEXAFLOW_STREAM_TASK_FILE")
        .env_remove("DEXAFLOW_STREAM_CONNECTIONS_FILE")
        .output()
        .unwrap_or_else(|e| panic!("cannot run the engine binary: {e}"));
    assert_eq!(out.status.code(), Some(3));
    assert_eq!(String::from_utf8_lossy(&out.stdout), "");
    assert!(String::from_utf8_lossy(&out.stderr).contains("DEXAFLOW_STREAM_TASK_FILE"));
}

#[test]
fn stream_reads_the_files_the_agent_names() {
    let dir = std::env::temp_dir().join(format!("dexaflow-engine-cli-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap_or_else(|e| panic!("{e}"));
    let task = dir.join("task.json");
    let conns = dir.join("connections.json");
    std::fs::write(
        &task,
        r#"{"version":1,"task":{"dag_id":"etl","task_id":"orders.data","try_number":1,"attempt_epoch":0},"stream":{"name":"orders","role":"data","source":{"conn_id":"pg","table":"t"},"sink":{"conn_id":"lake","path":"p"}}}"#,
    )
    .unwrap_or_else(|e| panic!("{e}"));
    std::fs::write(
        &conns,
        r#"{"connections":{"pg":{"conn_type":"postgres","host":"db","secret":"hunter2"},"lake":{"conn_type":"wasb"}}}"#,
    )
    .unwrap_or_else(|e| panic!("{e}"));
    let out = Command::new(env!("CARGO_BIN_EXE_dexaflow-engine"))
        .arg("stream")
        .env("DEXAFLOW_STREAM_TASK_FILE", &task)
        .env("DEXAFLOW_STREAM_CONNECTIONS_FILE", &conns)
        .output()
        .unwrap_or_else(|e| panic!("cannot run the engine binary: {e}"));
    let _ = std::fs::remove_dir_all(&dir);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(4), "{stderr}");
    assert!(stderr.contains(r#""stream":"orders""#), "{stderr}");
    assert!(
        stderr.contains("no sink connector for conn_type wasb"),
        "{stderr}"
    );
    assert!(!stderr.contains("hunter2"), "{stderr}");
}

#[test]
fn stream_with_an_argument_is_a_usage_error() {
    let out = engine(&["stream", "--now"]);
    assert_eq!(out.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&out.stderr).contains("unknown argument: --now"));
}
