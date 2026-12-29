# engine

The Rust workspace of Dexa Engine, the native runtime of Dexaflow for
`stream` and `remote` tasks. The design is in ADR 0126 to ADR 0129 under
`website/content/project/adrs/`.

It is experimental and off by default. The agent starts the binary,
`dexaflow-engine`, as a child process; the contract between the two is files,
environment variables and exit codes, so the engine needs no gRPC client.

| Crate | What it is |
|---|---|
| `crates/dexaflow-engine` | The binary the agent starts. |
| `crates/source-postgres` | The Postgres source: binary COPY decoded straight into Arrow, read plans, the type mapping table (ADR 0128, ADR 0129). |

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
logs why. No image ships the binary yet: until the engine image work (#2944)
puts it in task images, the flag in a cluster only logs that warning and
keeps today's path. To try it, put the binary in the task image or on the
agent's `PATH` by hand.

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
The conformance kit of a connector runs against a real server. For the
Postgres source, point `DEXAFLOW_ENGINE_TEST_PG` at a server where the user
may create schemas and roles (a superuser of a throwaway instance); without
it those tests skip locally and fail under CI:

```sh
export DEXAFLOW_ENGINE_TEST_PG="host=127.0.0.1 port=5432 user=postgres password=postgres dbname=postgres sslmode=disable"
```

The source requires TLS with `verify-full` unless a connection says
`sslmode=disable`, so the kit's own string says it. Its TLS test reaches the
same server as `localhost` and needs `DEXAFLOW_ENGINE_TEST_PG_TLS_ROOT`, the
path of the PEM root that signed the server's certificate for `localhost`;
CI makes both, as the first step of the check job shows.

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
