//! The `dexaflow-engine` binary: arguments in, exit code out. Everything it
//! decides lives in the library so it is tested without a process; this file
//! only performs the step the library returns.

// The engine runs in Linux task pods and on a developer's macOS: exec(2) is
// what keeps a task's pid, signals and exit code its own.
#[cfg(not(unix))]
compile_error!("dexaflow-engine runs on Unix systems only");

use std::io::Write;
use std::process::ExitCode;

use dexaflow_engine::Step;

/// Exit code when the engine cannot write its own output (a closed pipe).
const EXIT_IO: u8 = 1;

/// Exit codes a shell uses when it cannot run a program: found but not
/// executable, and not found.
const EXIT_NOT_EXECUTABLE: u8 = 126;
const EXIT_NOT_FOUND: u8 = 127;

fn main() -> ExitCode {
    let cli: Vec<std::ffi::OsString> = std::env::args_os().skip(1).collect();
    let step = {
        let mut stdout = std::io::stdout().lock();
        let mut stderr = std::io::stderr().lock();
        dexaflow_engine::dispatch(&cli, |k| std::env::var(k).ok(), &mut stdout, &mut stderr)
    };
    match step {
        Ok(Step::Exit(code)) => ExitCode::from(code),
        Ok(Step::Exec(program)) => exec(&program),
        Err(_) => ExitCode::from(EXIT_IO),
    }
}

/// Replaces this process with `argv`, so the program keeps the engine's pid,
/// its signals and its streams, and its exit code is the task's. Returns only
/// when the program cannot start.
fn exec(argv: &[std::ffi::OsString]) -> ExitCode {
    use std::os::unix::process::CommandExt;
    let Some((program, rest)) = argv.split_first() else {
        return ExitCode::from(EXIT_NOT_FOUND);
    };
    let err = std::process::Command::new(program).args(rest).exec();
    let _ = writeln!(
        std::io::stderr(),
        "dexaflow-engine: cannot run {}: {err}",
        program.to_string_lossy()
    );
    if err.kind() == std::io::ErrorKind::NotFound {
        ExitCode::from(EXIT_NOT_FOUND)
    } else {
        ExitCode::from(EXIT_NOT_EXECUTABLE)
    }
}
