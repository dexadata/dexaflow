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
        Ok(Step::Exec { argv, setup }) => exec(&argv, &setup),
        Err(_) => ExitCode::from(EXIT_IO),
    }
}

/// Replaces this process with `argv`, run from the directory and with the
/// environment `setup` names, so the program keeps the engine's pid, its
/// signals and its streams, and its exit code is the task's. Returns only
/// when the program cannot start.
fn exec(argv: &[std::ffi::OsString], setup: &dexaflow_engine::bash::Setup) -> ExitCode {
    use std::os::unix::process::CommandExt;
    let Some((program, rest)) = argv.split_first() else {
        return ExitCode::from(EXIT_NOT_FOUND);
    };
    let mut cmd = match &setup.env {
        // The program is found with the engine's PATH, as on the agent's plain
        // path, not with the one the operator's env may or may not set.
        Some(env) => {
            let path = std::env::var_os("PATH");
            let found = dexaflow_engine::bash::find_program(program, path.as_deref());
            let mut cmd = std::process::Command::new(
                found
                    .as_deref()
                    .map_or(program.as_os_str(), |p| p.as_os_str()),
            );
            cmd.env_clear().envs(env.apply(std::env::vars_os()));
            cmd
        }
        None => std::process::Command::new(program),
    };
    // bash's $0 stays the name it was asked by, as on the plain path.
    cmd.arg0(program).args(rest);
    if let Some(dir) = &setup.cwd {
        cmd.current_dir(dir);
    }
    let err = cmd.exec();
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
