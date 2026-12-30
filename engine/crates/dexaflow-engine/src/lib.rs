//! Dexa Engine, the native runtime of Dexaflow (ADR 0126).
//!
//! The agent launches the engine as a child process, and the contract between
//! the two is files, environment variables and exit codes. This crate is the
//! whole binary behind a function that takes its arguments and its output
//! streams, so every path is tested without starting a process.
//!
//! The engine reports its version, runs the stream mode the agent starts for
//! a `stream` task ([`stream`]), and runs the `bash` pilot (issue #2943),
//! which the agent calls only when its experimental flag is on.

use std::ffi::OsString;
use std::io::Write;

pub mod bash;
pub mod fanout;
pub mod stream;
pub mod telemetry;

/// The version this binary reports.
///
/// A release build sets `DEXAFLOW_VERSION` to the Dexaflow release the engine
/// ships with (one image per release, ADR 0126 item 8). A build without it is
/// a development build and says so.
pub const VERSION: &str = match option_env!("DEXAFLOW_VERSION") {
    Some(v) => v,
    None => "dev",
};

/// Exit code of a successful invocation.
pub const EXIT_OK: u8 = 0;

/// Exit code of an invocation the engine does not understand. The agent
/// treats it like any other failed task; 2 is the conventional usage error.
pub const EXIT_USAGE: u8 = 2;

/// The usage line every usage error prints.
pub const USAGE: &str =
    "usage: dexaflow-engine --version | stream | bash <command> [--fallback <program> <arg>...]";

/// Runs one invocation of the engine and returns its exit code.
///
/// `args` are the command line arguments without the program name. Results go
/// to `stdout` and diagnostics to `stderr`.
///
/// # Errors
///
/// Returns the error of a failed write to `stdout` or `stderr`.
pub fn run<I, S>(args: I, stdout: &mut dyn Write, stderr: &mut dyn Write) -> std::io::Result<u8>
where
    I: IntoIterator<Item = S>,
    S: AsRef<str>,
{
    let mut args = args.into_iter();
    let first = args.next();
    let rest = args.next();
    match (first.as_ref().map(AsRef::as_ref), rest) {
        (Some("--version"), None) => {
            writeln!(stdout, "dexaflow-engine {VERSION}")?;
            Ok(EXIT_OK)
        }
        (Some("stream"), None) => stream::run(&|k| std::env::var(k).ok(), stderr),
        (None, _) => {
            writeln!(stderr, "{USAGE}")?;
            Ok(EXIT_USAGE)
        }
        (Some("--version" | "stream"), Some(extra)) => {
            writeln!(stderr, "unknown argument: {}", extra.as_ref())?;
            writeln!(stderr, "{USAGE}")?;
            Ok(EXIT_USAGE)
        }
        (Some(other), _) => {
            writeln!(stderr, "unknown argument: {other}")?;
            writeln!(stderr, "{USAGE}")?;
            Ok(EXIT_USAGE)
        }
    }
}

/// Exit code of a `bash` task whose template needs the Python runtime when
/// the agent passed no fallback. Nothing ran.
pub const EXIT_UNSUPPORTED: u8 = 3;

/// What the binary does once its arguments are read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Step {
    /// Exit with this code.
    Exit(u8),
    /// Replace the engine process with this program and its arguments, in
    /// the directory and environment the task's Bash spec asks for.
    Exec {
        /// The program and its arguments.
        argv: Vec<OsString>,
        /// `BashOperator`'s env and cwd, applied at exec.
        setup: bash::Setup,
    },
}

/// Exit code of a Bash task whose cwd is missing or not a directory, as on
/// Airflow. Nothing ran.
pub const EXIT_CWD: u8 = 1;

/// Reads one invocation and returns what the binary does next. `bash` plans a
/// Bash task from the environment lookup `env`; every other invocation is
/// [`run`], whose arguments must be UTF-8.
///
/// # Errors
///
/// Returns the error of a failed write to `stdout` or `stderr`.
pub fn dispatch(
    args: &[OsString],
    env: impl Fn(&str) -> Option<String>,
    stdout: &mut dyn Write,
    stderr: &mut dyn Write,
) -> std::io::Result<Step> {
    if let Some((sub, rest)) = args.split_first()
        && sub == "bash"
    {
        let parsed = match bash::parse_args(rest) {
            Ok(parsed) => parsed,
            Err(why) => return usage_error(stderr, &why),
        };
        let mark = env(BASH_OUTPUT_MARKER_ENV).as_deref() == Some("1");
        let spec = bash::Spec::decode(env(bash::SPEC_ENV).as_deref());
        let ctx = bash::Context::from_env(&env);
        let planned = match spec {
            Ok(spec) => bash::plan(&parsed, &ctx, &spec),
            Err(why) => bash::plan_fallback(&parsed, why),
        };
        return match planned {
            bash::Plan::Exec {
                argv,
                notice,
                setup,
            } => {
                if let Some(why) = setup.cwd.as_deref().and_then(bash::cwd_problem) {
                    // Before the marker: the task failed, it never started.
                    writeln!(stderr, "{why}")?;
                    return Ok(Step::Exit(EXIT_CWD));
                }
                // The fallback (the Python runtime) writes its own marker.
                let mark = mark && argv.first().is_some_and(|program| program == "bash");
                exec_after(stdout, stderr, notice, mark, argv, setup)
            }
            bash::Plan::Refuse(why) => refuse(stderr, &why),
        };
    }
    let text: Option<Vec<&str>> = args.iter().map(|a| a.to_str()).collect();
    match text {
        Some(text) => run(text, stdout, stderr).map(Step::Exit),
        None => usage_error(stderr, "an argument is not UTF-8"),
    }
}

/// The variable the agent sets when it keeps the last line of a Bash task's
/// output as the task's return value (#2996).
pub const BASH_OUTPUT_MARKER_ENV: &str = "DEXAFLOW_BASH_OUTPUT_MARKER";

/// The line written to stdout and stderr right before bash replaces the
/// engine, so the agent counts only bash's own lines after it. The agent
/// (`internal/agent/bash.go`) and the Python runtime use the same bytes.
pub const BASH_OUTPUT_MARKER: &str = "\x1fdexaflow:bash-output-starts";

fn exec_after(
    stdout: &mut dyn Write,
    stderr: &mut dyn Write,
    notice: Option<String>,
    mark: bool,
    argv: Vec<OsString>,
    setup: bash::Setup,
) -> std::io::Result<Step> {
    if let Some(line) = notice {
        writeln!(stdout, "{line}")?;
    }
    if mark {
        writeln!(stdout, "{BASH_OUTPUT_MARKER}")?;
        writeln!(stderr, "{BASH_OUTPUT_MARKER}")?;
        stderr.flush()?;
    }
    stdout.flush()?;
    Ok(Step::Exec { argv, setup })
}

fn usage_error(stderr: &mut dyn Write, why: &str) -> std::io::Result<Step> {
    writeln!(stderr, "{why}")?;
    writeln!(stderr, "{USAGE}")?;
    Ok(Step::Exit(EXIT_USAGE))
}

fn refuse(stderr: &mut dyn Write, why: &bash::Unsupported) -> std::io::Result<Step> {
    writeln!(
        stderr,
        "[dexaflow] the template needs the Python runtime: {why}"
    )?;
    Ok(Step::Exit(EXIT_UNSUPPORTED))
}

#[cfg(test)]
mod tests {
    use super::{EXIT_OK, EXIT_USAGE, USAGE, VERSION, run};

    fn call(args: &[&str]) -> (u8, String, String) {
        let (mut out, mut err) = (Vec::new(), Vec::new());
        let code = run(args, &mut out, &mut err).unwrap_or(u8::MAX);
        (
            code,
            String::from_utf8_lossy(&out).into_owned(),
            String::from_utf8_lossy(&err).into_owned(),
        )
    }

    #[test]
    fn version_goes_to_stdout_only() {
        let (code, out, err) = call(&["--version"]);
        assert_eq!(code, EXIT_OK);
        assert_eq!(out, format!("dexaflow-engine {VERSION}\n"));
        assert_eq!(err, "");
    }

    #[test]
    fn version_is_never_empty() {
        assert_ne!(VERSION, "");
    }

    #[test]
    fn no_argument_prints_usage_to_stderr() {
        let (code, out, err) = call(&[]);
        assert_eq!(code, EXIT_USAGE);
        assert_eq!(out, "");
        assert_eq!(err, format!("{USAGE}\n"));
    }

    #[test]
    fn unknown_argument_is_named() {
        let (code, out, err) = call(&["run"]);
        assert_eq!(code, EXIT_USAGE);
        assert_eq!(out, "");
        assert_eq!(err, format!("unknown argument: run\n{USAGE}\n"));
    }

    #[test]
    fn version_with_a_trailing_argument_is_refused_and_names_the_extra() {
        let (code, out, err) = call(&["--version", "--json"]);
        assert_eq!(code, EXIT_USAGE);
        assert_eq!(out, "");
        assert_eq!(err, format!("unknown argument: --json\n{USAGE}\n"));
    }

    #[test]
    fn a_failed_write_is_an_error_not_a_success() {
        struct Closed;
        impl std::io::Write for Closed {
            fn write(&mut self, _: &[u8]) -> std::io::Result<usize> {
                Err(std::io::ErrorKind::BrokenPipe.into())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let mut err = Vec::new();
        assert!(run(["--version"], &mut Closed, &mut err).is_err());
        assert!(run(["nope"], &mut Vec::new(), &mut Closed).is_err());
    }
}
