//! `dexaflow-engine bash` as the agent runs it: a real process whose exit
//! code, streams, pid and signals must be those of the task's own `bash`.
#![cfg(unix)]
// A test that cannot start the binary has nothing to assert on.
#![allow(clippy::panic, clippy::unwrap_used, clippy::expect_used)]

use std::io::{BufRead, BufReader};
use std::process::{Command, Output, Stdio};
use std::time::{Duration, Instant};

fn engine() -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_dexaflow-engine"));
    cmd.env_remove("LEOFLOW_PARAMS")
        .env("LEOFLOW_DS", "2026-03-04")
        .env("LEOFLOW_TS", "2026-03-04T05:06:07Z")
        .env("LEOFLOW_RUN_ID", "manual__1");
    cmd
}

fn run(args: &[&str]) -> Output {
    engine().arg("bash").args(args).output().unwrap()
}

fn text(b: &[u8]) -> String {
    String::from_utf8_lossy(b).into_owned()
}

#[test]
fn a_plain_command_keeps_its_exit_code_and_streams() {
    let out = run(&["echo out; echo err >&2; exit 42"]);
    assert_eq!(out.status.code(), Some(42));
    assert_eq!(text(&out.stdout), "out\n");
    assert_eq!(text(&out.stderr), "err\n");
}

#[test]
fn bash_replaces_the_engine_so_the_pid_is_the_same() {
    let mut child = engine()
        .args(["bash", "echo $$"])
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let pid = child.id();
    let mut line = String::new();
    BufReader::new(child.stdout.take().unwrap())
        .read_line(&mut line)
        .unwrap();
    assert!(child.wait().unwrap().success());
    assert_eq!(line.trim(), pid.to_string());
}

#[test]
fn sigterm_reaches_the_task_and_its_trap_runs() {
    let mut child = engine()
        .args([
            "bash",
            "trap 'echo stopping; exit 7' TERM; echo ready; while true; do sleep 0.05; done",
        ])
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut out = BufReader::new(child.stdout.take().unwrap());
    let mut line = String::new();
    out.read_line(&mut line).unwrap();
    assert_eq!(line, "ready\n");
    let status = Command::new("kill")
        .args(["-TERM", &child.id().to_string()])
        .status()
        .unwrap();
    assert!(status.success());
    let started = Instant::now();
    line.clear();
    out.read_line(&mut line).unwrap();
    assert_eq!(line, "stopping\n");
    assert_eq!(child.wait().unwrap().code(), Some(7));
    assert!(started.elapsed() < Duration::from_secs(5));
}

#[test]
fn a_templated_command_renders_natively_with_the_runtime_notice() {
    let out = engine()
        .env("LEOFLOW_PARAMS", r#"{"who":"a b"}"#)
        .args(["bash", "echo {{ ds }} {{ params.who }}\n"])
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(0));
    assert_eq!(
        text(&out.stdout),
        "[dexaflow] rendered bash command from the run context\n2026-03-04 a b\n"
    );
    assert_eq!(text(&out.stderr), "");
}

#[test]
fn a_rendered_value_is_never_shell_syntax() {
    let out = engine()
        .env("LEOFLOW_PARAMS", r#"{"x":"$(echo pwned); exit 9"}"#)
        .args(["bash", "echo {{ params.x }}"])
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(0));
    assert!(text(&out.stdout).ends_with("\n$(echo pwned); exit 9\n"));
}

#[test]
fn an_unsupported_template_runs_the_fallback() {
    let out = run(&[
        "echo {{ var.value.x }}",
        "--fallback",
        "sh",
        "-c",
        "echo fallback ran; exit 5",
    ]);
    assert_eq!(out.status.code(), Some(5));
    assert_eq!(
        text(&out.stdout),
        "[dexaflow] the template runs on the Python runtime: the name var\nfallback ran\n"
    );
}

#[test]
fn an_unsupported_template_without_a_fallback_runs_nothing() {
    let out = run(&["touch /nonexistent-should-not-run; echo {{ var.value.x }}"]);
    assert_eq!(
        out.status.code(),
        Some(dexaflow_engine::EXIT_UNSUPPORTED.into())
    );
    assert_eq!(text(&out.stdout), "");
    assert!(text(&out.stderr).contains("needs the Python runtime: the name var"));
}

#[test]
fn a_missing_program_exits_like_a_shell() {
    let out = engine()
        .env("PATH", "/nonexistent")
        .args(["bash", "echo hi"])
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(127));
    assert!(text(&out.stderr).contains("cannot run bash"));
}

#[test]
fn bash_without_a_command_is_a_usage_error() {
    let out = run(&[]);
    assert_eq!(out.status.code(), Some(2));
    assert!(text(&out.stderr).contains("bash requires a command"));
}

// The agent's command arrives from a protobuf string, so it is UTF-8; a
// command run by hand may not be. It must run like `bash -c` would run it,
// never crash the engine.
#[test]
fn a_plain_command_that_is_not_utf8_runs_as_bash_would() {
    use std::os::unix::ffi::OsStrExt;
    let cmd = std::ffi::OsStr::from_bytes(b"printf '%s' \xff; exit 6");
    let out = engine().arg("bash").arg(cmd).output().unwrap();
    assert_eq!(out.status.code(), Some(6));
    assert_eq!(out.stdout, b"\xff");
}

#[test]
fn a_templated_command_that_is_not_utf8_runs_the_fallback() {
    use std::os::unix::ffi::OsStrExt;
    let cmd = std::ffi::OsStr::from_bytes(b"echo \xff {{ ds }}");
    let out = engine()
        .arg("bash")
        .arg(cmd)
        .args(["--fallback", "sh", "-c", "exit 5"])
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(5));
    assert_eq!(
        text(&out.stdout),
        "[dexaflow] the template runs on the Python runtime: a command that is not UTF-8\n"
    );
    let out = engine().arg("bash").arg(cmd).output().unwrap();
    assert_eq!(
        out.status.code(),
        Some(dexaflow_engine::EXIT_UNSUPPORTED.into())
    );
}

#[test]
fn a_non_utf8_argument_elsewhere_is_a_usage_error() {
    use std::os::unix::ffi::OsStrExt;
    let out = engine()
        .arg(std::ffi::OsStr::from_bytes(b"\xff"))
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(2));
    assert!(text(&out.stderr).contains("not UTF-8"));
}

const MARKER: &str = "\x1fdexaflow:bash-output-starts\n";

#[test]
fn the_marker_comes_after_the_notice_on_both_streams_when_the_agent_asks() {
    // #2996: the agent counts only the lines after the marker as the task's
    // output, so the notice is never the last line of an empty command.
    let out = engine()
        .env("DEXAFLOW_BASH_OUTPUT_MARKER", "1")
        .args(["bash", "echo {{ ds }}; echo err >&2"])
        .output()
        .unwrap();
    assert!(out.status.success());
    let stdout = text(&out.stdout);
    let (before, after) = stdout.split_once(MARKER).unwrap();
    assert!(before.starts_with("[dexaflow]"), "{stdout:?}");
    assert_eq!(after, "2026-03-04\n");
    assert_eq!(text(&out.stderr), format!("{MARKER}err\n"));
}

#[test]
fn no_marker_unless_the_agent_asks() {
    let out = run(&["echo hi"]);
    assert_eq!(text(&out.stdout), "hi\n");
    assert_eq!(text(&out.stderr), "");
}

#[test]
fn the_fallback_writes_its_own_marker() {
    // The Python runtime marks its own exec; the engine must not mark before
    // the runtime's lines.
    let out = engine()
        .env("DEXAFLOW_BASH_OUTPUT_MARKER", "1")
        .args(["bash", "{{ var.value.x }}", "--fallback", "echo", "runtime"])
        .output()
        .unwrap();
    assert!(out.status.success());
    assert!(
        !text(&out.stdout).contains('\x1f'),
        "{:?}",
        text(&out.stdout)
    );
    assert!(!text(&out.stderr).contains('\x1f'));
}

fn with_spec(spec: &str, command: &str) -> Output {
    engine()
        .env("LEOFLOW_BASH_SPEC", spec)
        .env("DEXAFLOW_BASH_OUTPUT_MARKER", "1")
        .env("AIRFLOW_CTX_DAG_ID", "d")
        .env("KEPT", "k")
        .args(["bash", command])
        .output()
        .unwrap()
}

fn after_marker(b: &[u8]) -> String {
    let all = text(b);
    all.split_once(MARKER)
        .map(|(_, after)| after.to_owned())
        .unwrap_or(all)
}

#[test]
fn env_replaces_the_environment_but_keeps_the_context_and_finds_bash() {
    // No PATH in env: bash is still found with the engine's PATH (bash then
    // sets a default PATH of its own, as on the plain path), and $0 is bash.
    let out = with_spec(
        r#"{"env":{"A":"{{ ds }}"}}"#,
        r#"echo "$0 A=$A ctx=$AIRFLOW_CTX_DAG_ID kept=${KEPT-unset}""#,
    );
    assert_eq!(out.status.code(), Some(0), "{}", text(&out.stderr));
    assert_eq!(
        after_marker(&out.stdout),
        "bash A=2026-03-04 ctx=d kept=unset\n"
    );
}

#[test]
fn append_env_adds_to_the_environment() {
    let out = with_spec(
        r#"{"env":{"KEPT":"new","B":"b"},"append_env":true}"#,
        "echo $KEPT $B",
    );
    assert_eq!(after_marker(&out.stdout), "new b\n");
}

#[test]
fn cwd_is_where_bash_runs_relative_to_the_engine() {
    let base = std::env::temp_dir().join(format!("dexaflow-cwd-{}", std::process::id()));
    std::fs::create_dir_all(base.join("sub dir")).unwrap();
    let out = engine()
        .current_dir(&base)
        .env("LEOFLOW_BASH_SPEC", r#"{"cwd":"sub dir"}"#)
        .args(["bash", "pwd"])
        .output()
        .unwrap();
    let want = std::fs::canonicalize(base.join("sub dir")).unwrap();
    assert_eq!(text(&out.stdout).trim_end(), want.to_str().unwrap());
    std::fs::remove_dir_all(&base).unwrap();
}

#[test]
fn a_missing_cwd_fails_before_the_marker_and_runs_nothing() {
    let out = with_spec(r#"{"cwd":"/dexaflow-no-such-dir"}"#, "echo ran");
    assert_eq!(out.status.code(), Some(1));
    assert_eq!(text(&out.stdout), "");
    assert_eq!(
        text(&out.stderr),
        "Can not find the cwd: /dexaflow-no-such-dir\n"
    );
}

#[test]
fn a_cwd_that_is_a_file_fails_with_airflows_message() {
    let file = env!("CARGO_BIN_EXE_dexaflow-engine");
    let out = with_spec(&format!(r#"{{"cwd":"{file}"}}"#), "echo ran");
    assert_eq!(out.status.code(), Some(1));
    assert_eq!(
        text(&out.stderr),
        format!("The cwd {file} must be a directory\n")
    );
}

#[test]
fn a_field_outside_the_subset_runs_the_fallback_with_the_spec_untouched() {
    let out = engine()
        .env("LEOFLOW_BASH_SPEC", r#"{"env":{"A":"{{ ds | upper }}"}}"#)
        .args([
            "bash",
            "true",
            "--fallback",
            "bash",
            "-c",
            "echo spec=$LEOFLOW_BASH_SPEC",
        ])
        .output()
        .unwrap();
    assert_eq!(
        text(&out.stdout),
        "[dexaflow] the template runs on the Python runtime: the expression {{ ds | upper }}\n\
         spec={\"env\":{\"A\":\"{{ ds | upper }}\"}}\n"
    );
}

#[test]
fn a_spec_it_cannot_read_without_a_fallback_runs_nothing() {
    let out = with_spec("not json", "echo ran");
    assert_eq!(out.status.code(), Some(3));
    assert_eq!(text(&out.stdout), "");
}
