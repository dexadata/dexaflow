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
    assert!(String::from_utf8_lossy(&out.stderr).contains("usage: dexaflow-engine --version"));
}

#[test]
fn unknown_argument_is_a_usage_error_that_names_it() {
    let out = engine(&["--run"]);
    assert_eq!(out.status.code(), Some(2));
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("unknown argument: --run"));
    assert!(stderr.contains("usage: dexaflow-engine --version"));
}
