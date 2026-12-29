# engine

The Rust workspace of Dexa Engine, the native runtime of Dexaflow for
`stream` and `remote` tasks. The design is in ADR 0126 to ADR 0129 under
`website/content/project/adrs/`.

It is experimental and off by default. The agent starts the binary,
`dexaflow-engine`, as a child process; the contract between the two is files,
environment variables and exit codes, so the engine needs no gRPC client.

## Working here

The toolchain is pinned in `rust-toolchain.toml`; `rustup` installs it on the
first `cargo` command run in this directory.

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo llvm-cov --workspace --locked --fail-under-lines 90
cargo mutants --workspace
cargo deny check
```

These are the checks of `.github/workflows/engine.yaml`, which runs them only
when a pull request touches this directory.

## Subcommands

### `dexaflow-engine --version`

Prints the version. A release build sets `DEXAFLOW_VERSION`.

### `dexaflow-engine bash <command> [--fallback <program> <arg>...]`

The Bash pilot (issue #2943). The agent routes a `bash` task here when its
environment has `DEXAFLOW_ENGINE_BASH=1` and it finds the binary
(`DEXAFLOW_ENGINE_BINARY`, else `dexaflow-engine` on `PATH`). Without the
flag, or when the binary is missing, the agent runs the task as before and
logs why. The task base image (`runtime/Dockerfile`, and so every DAG image
built from it) ships the binary at `/usr/local/bin/dexaflow-engine`, built
from `engine/` at the same commit as the agent (#3046); the build argument
`ENGINE_IMAGE` takes the binary from an image instead, such as the engine
image of the same release, to skip the Rust build.

- A command without `{{` or `{%` runs as `bash -c <command>`.
- A templated command is rendered natively when it only uses
  `{{ ds }}`, `{{ ds_nodash }}`, `{{ ts }}`, `{{ ts_nodash }}`,
  `{{ ts_nodash_with_tz }}`, `{{ run_id }}` and `{{ params.key }}` (a string
  or an integer, nested keys allowed). Each value is shell quoted like the
  Python runtime does (`shlex.quote`), and the runtime's
  `rendered bash command from the run context` line is printed.
- Any other template (statements, filters, `var`, `conn`, `macros`, other
  names or value types) runs the `--fallback` program, which the agent sets
  to the Python runtime's `--bash` mode, after one line naming the reason.
  Without a fallback the engine exits 3 and runs nothing.
- BashOperator's `env`, `append_env` and `cwd` (#2996) arrive as JSON in
  `LEOFLOW_BASH_SPEC` and the engine applies them as the agent's plain path
  and the Python runtime do (#3047): `env` replaces the environment, keeping
  only the `AIRFLOW_CTX_` variables, unless `append_env`; bash is still found
  with the engine's `PATH`. A missing `cwd`, or one that is not a directory,
  fails with Airflow's message and exit 1 before anything runs. An env value
  or a `cwd` with a template is rendered with the same subset, unquoted;
  anything else there runs the fallback, which reads the spec itself.

The engine replaces itself with the program it runs (`exec`), so the task's
pid, signals, streams and exit code are the program's own: SIGTERM and the
stop grace (ADR 0123), the reschedule (75) and skip (99) exit codes and the
output behave as on the current path.

`runtime/python/tests/test_engine_bash_parity.py` renders the templated
commands of the example DAGs, a list of edge cases and generated templates
through both paths and fails on any difference;
`internal/agent/bash_engine_contract_test.go` runs the binary under the
agent's real process runner next to today's path. Both look for the binary in
`DEXAFLOW_ENGINE_CONTRACT_BINARY`, then in `engine/target/`, and skip without
one; with the variable set, a missing binary fails them. The `check` job of
`.github/workflows/engine.yaml` runs both against its release build.

## Rules

The bar is the one the Go code has (ADR 0126 item 7).

- Tests are written first, in their own commit (ADR 0011).
- Mutation testing measures the tests (ADR 0101). A surviving mutant is a
  missing test.
- A pull request that adds or changes a data structure or an algorithm on a
  data path states its time and memory cost in the description, and that
  choice is reviewed before merge.
- `unsafe` is forbidden at the workspace level. A module that needs it says
  why at the top and is reviewed for it.
- Dependencies start on their newest release and stay there; `deny.toml` is
  the policy for advisories, licenses and sources.
