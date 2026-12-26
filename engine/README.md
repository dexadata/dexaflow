# engine

The Rust workspace of Dexa Engine, the native runtime of Dexaflow for
`stream` and `remote` tasks. The design is in ADR 0126 to ADR 0129 under
`website/content/project/adrs/`.

It is experimental and off by default. The binary, `dexaflow-engine`,
reports its version (`--version`) and runs the stream mode the agent starts
for a `stream` task (`stream`); no connector is compiled in yet.

## Running it in the Local edition

```sh
cargo build --release --manifest-path engine/Cargo.toml
DEXAFLOW_EXPERIMENTAL_ENGINE=true dexaflow lite --engine-bin engine/target/release/dexaflow-engine dags/orders
```

Lite finds the binary from `--engine-bin`, `DEXAFLOW_ENGINE_BINARY`, beside
the `dexaflow` binary, `~/.dexaflow/bin`, `PATH` or `./bin`, refuses a release
engine of another version than the CLI, runs every task as a subprocess, and
passes `DEXAFLOW_ENGINE_MAX_CONNECTIONS` (`--engine-max-connections`, default 2)
to the agent, which writes it into the task file as `limits.max_connections`.

## Task file versions

The task file ignores unknown top level fields, as it ignores unknown fields
of `task`: a newer agent may add descriptive ones. A field that changes
behavior gets a new version instead, because an engine that ignored it would
run without it. Version 1 has no `limits`; version 2 is the same file with a
`limits` object, so an engine that predates limits refuses it (exit 3)
instead of opening more connections than the operator allowed. The `limits`
object itself refuses unknown fields.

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
