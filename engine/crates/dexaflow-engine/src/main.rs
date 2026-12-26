//! The `dexaflow-engine` binary: arguments in, exit code out. Everything it
//! does lives in the library so it is tested without a process.

use std::process::ExitCode;

/// Exit code when the engine cannot write its own output (a closed pipe).
const EXIT_IO: u8 = 1;

fn main() -> ExitCode {
    let mut stdout = std::io::stdout().lock();
    let mut stderr = std::io::stderr().lock();
    let args = std::env::args().skip(1);
    match dexaflow_engine::run(args, &mut stdout, &mut stderr) {
        Ok(code) => ExitCode::from(code),
        Err(_) => ExitCode::from(EXIT_IO),
    }
}
