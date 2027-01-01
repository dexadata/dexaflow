//! The engine's spans as a collector receives them: OTLP over HTTP, read from
//! the standard `OTEL_*` variables, in the trace the agent names with
//! `TRACEPARENT`. The collector here is a socket that keeps the body of every
//! request; a span's name, attribute keys and status message are plain bytes
//! in the protobuf, so the test looks for them there.

// A test that cannot start the binary has nothing to assert on.
#![allow(clippy::panic)]

mod common;

use std::process::Command;
use std::time::Duration;

use common::{collector, contains, hex};

const TRACE_ID: &str = "4bf92f3577b34da6a3ce929d0e0e4736";
const PARENT_ID: &str = "00f067aa0ba902b7";

#[test]
fn a_failed_task_exports_its_span_in_the_agents_trace_with_the_error() {
    let (endpoint, bodies) = collector();
    let dir = std::env::temp_dir().join(format!("dexaflow-engine-otel-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap_or_else(|e| panic!("{e}"));
    let task = dir.join("task.json");
    let conns = dir.join("connections.json");
    std::fs::write(
        &task,
        r#"{"version":1,"task":{"dag_id":"etl","run_id":"r1","task_id":"orders.data","try_number":2,"attempt_epoch":0},"stream":{"name":"orders","role":"data","source":{"conn_id":"pg","table":"t"},"sink":{"conn_id":"lake","path":"p"}}}"#,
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
        .env("OTEL_EXPORTER_OTLP_ENDPOINT", &endpoint)
        .env("OTEL_EXPORTER_OTLP_PROTOCOL", "http/protobuf")
        .env("TRACEPARENT", format!("00-{TRACE_ID}-{PARENT_ID}-01"))
        .output()
        .unwrap_or_else(|e| panic!("cannot run the engine binary: {e}"));
    let _ = std::fs::remove_dir_all(&dir);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(4), "{stderr}");

    let (path, body) = bodies
        .recv_timeout(Duration::from_secs(10))
        .unwrap_or_else(|e| panic!("no export reached the collector: {e}\n{stderr}"));
    assert_eq!(path, "/v1/traces");
    assert!(
        contains(&body, b"engine.data"),
        "the span is named engine.<role>"
    );
    assert!(
        contains(&body, &hex(TRACE_ID)),
        "the span is in the agent's trace"
    );
    assert!(
        contains(&body, &hex(PARENT_ID)),
        "the agent's span is its parent"
    );
    for key in [
        "dexaflow.dag_id",
        "dexaflow.run_id",
        "dexaflow.task_id",
        "dexaflow.try_number",
        "dexaflow.stream",
    ] {
        assert!(contains(&body, key.as_bytes()), "attribute {key}");
    }
    assert!(contains(&body, b"error.type"), "the failure is classed");
    assert!(
        contains(&body, b"unsupported"),
        "the class is the span's status message"
    );
    assert!(
        !contains(&body, b"no sink connector for conn_type wasb"),
        "the error text stays in the task log"
    );
    assert!(contains(&body, b"dexaflow-engine"), "service.name");
    assert!(!contains(&body, b"hunter2"), "no credential in a span");
}

#[test]
fn without_an_endpoint_nothing_is_exported_and_the_task_runs_as_before() {
    let dir = std::env::temp_dir().join(format!("dexaflow-engine-nootel-{}", std::process::id()));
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
        r#"{"connections":{"pg":{"conn_type":"postgres","host":"db"},"lake":{"conn_type":"wasb"}}}"#,
    )
    .unwrap_or_else(|e| panic!("{e}"));
    let started = std::time::Instant::now();
    let out = Command::new(env!("CARGO_BIN_EXE_dexaflow-engine"))
        .arg("stream")
        .env("DEXAFLOW_STREAM_TASK_FILE", &task)
        .env("DEXAFLOW_STREAM_CONNECTIONS_FILE", &conns)
        .env_remove("OTEL_EXPORTER_OTLP_ENDPOINT")
        .env_remove("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT")
        .env("TRACEPARENT", format!("00-{TRACE_ID}-{PARENT_ID}-01"))
        .output()
        .unwrap_or_else(|e| panic!("cannot run the engine binary: {e}"));
    let _ = std::fs::remove_dir_all(&dir);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(4), "{stderr}");
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "no exporter waits on exit"
    );
}

#[test]
fn a_parent_that_is_not_sampled_exports_nothing() {
    let (endpoint, bodies) = collector();
    let dir =
        std::env::temp_dir().join(format!("dexaflow-engine-unsampled-{}", std::process::id()));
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
        r#"{"connections":{"pg":{"conn_type":"postgres","host":"db"},"lake":{"conn_type":"wasb"}}}"#,
    )
    .unwrap_or_else(|e| panic!("{e}"));
    let out = Command::new(env!("CARGO_BIN_EXE_dexaflow-engine"))
        .arg("stream")
        .env("DEXAFLOW_STREAM_TASK_FILE", &task)
        .env("DEXAFLOW_STREAM_CONNECTIONS_FILE", &conns)
        .env("OTEL_EXPORTER_OTLP_ENDPOINT", &endpoint)
        .env("TRACEPARENT", format!("00-{TRACE_ID}-{PARENT_ID}-00"))
        .output()
        .unwrap_or_else(|e| panic!("cannot run the engine binary: {e}"));
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(out.status.code(), Some(4));
    if let Ok((_, body)) = bodies.recv_timeout(Duration::from_secs(2)) {
        assert!(
            !contains(&body, b"engine.data"),
            "an unsampled span was exported"
        );
    }
}
