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
| `crates/source-contract` | What every source decides the same way: views, the cursor window with its safety lag, the snapshot budget, the schema policy across plans. |
| `crates/source-mysql` | The MySQL source: its own client of the protocol, binary rows decoded straight into Arrow, TLS verified by default, snapshot or windowed plans. |
| `crates/source-sqlserver` | The SQL Server source: TDS rows decoded straight into Arrow, TLS verified by default, snapshot isolation or windowed plans on rowversion, integer or time cursors. The type table is in `src/types.rs`. |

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
### `dexaflow-engine stream`

Runs one task of a stream (ADR 0126, ADR 0127). The agent writes the task
file, the connections file and names the result file
(`DEXAFLOW_STREAM_TASK_FILE`, `DEXAFLOW_STREAM_CONNECTIONS_FILE`,
`DEXAFLOW_STREAM_RESULT_FILE`); the task file carries the return values of
the task's upstream tasks, so plan, data and commit chain through return
values only:

- **plan** reads the sink's head, plans the source and returns the
  generation, the expected head, the source's plan with its splits and
  which data task reads which split (`assignment`, `src/fanout.rs`).
- **data** reads its share of the splits into attempt scoped staging and
  returns its done marker with the rows, files and bytes. With
  `data_tasks` above one, a data task the plan gave nothing writes the
  reason to `DEXAFLOW_STREAM_SKIP_FILE` and exits 99, which the agent
  reports as skipped. Under a session snapshot (a full refresh)
  every split goes to the first data task, since the snapshot cannot cross
  pods; otherwise they spread over at most the plan's connection count of
  tasks, each opening its share of those connections.
- **commit** checks it has the marker of every data task with work and no
  other, then publishes exactly those markers in one atomic step and
  returns `applied` or `already_applied`.

A stream runs with mode `replace`, or `append` with `cursor_column` (an
append without a cursor would add the whole table again on every run, so it
is refused). An incremental stream's plan reads the sink's head and plans
the rows past its cursor: an integer cursor waits for the writers open on
the table, a time cursor holds back by `safety_lag_seconds` (60 seconds when
unset), and a run with nothing past the cursor publishes nothing, so its
data and commit tasks skip with the skip file. The commit's precondition is
the cursor the plan started from, so two runs past the same cursor never
both publish. With `data_tasks` above 1 the window is a bounded window cut
on an integer cursor, which data tasks in separate pods can share, where a
full refresh stays on one task. It reads Postgres (`postgres`, `postgresql`)
or MySQL (`mysql`: `source.table` is `database.table` or a table of the
connection's database; extras `ssl-mode`, `ssl-ca` and `connect_timeout`,
TLS verified unless `ssl-mode` is `DISABLED`) into Parquet on a local directory
(`fs`, with `extra.path`), a Google Cloud Storage bucket
(`google_cloud_platform`, with `extra.path` as `gs://bucket/prefix`) or an S3
bucket (`aws`, with `extra.path` as `s3://bucket/prefix`). Credentials come
from the connection first (`keyfile_dict` or `key_path` for GCS; the login and
password, `aws_session_token`, `region_name` and `endpoint_url` for S3), else
from the pod's workload identity: the metadata server on GKE, the web identity
token of EKS, the container credentials endpoint or the instance metadata.
`src/stream/store.rs` has the details. A transform is one `SELECT` over the table `source`, planned with the
DataFusion SQL planner and compiled into physical expressions that run on
each batch (`src/stream/transform.rs`); only row by row queries and
immutable functions are accepted (not `random()` or `now()`), so the result
does not depend on the splits or on when a retry runs.
Exit codes: 0 done, 1 failed in a way a retry may pass (storage, a stop, a
lost attempt), 3 failed in a way a retry repeats (the task's inputs, a
broken record, a schema mismatch, another generation published first), 4 a
connector or feature this build lacks, 99 a data task with no split or a
data or commit task of a run with nothing past the cursor (only with the
skip file).

Every line on stderr is a JSON object with the attempt's keys (`tenant_id`,
`dag_id`, `run_id`, `task_id`, `try_number`, plus `stream` and `role`). The
rows and bytes go to `DEXAFLOW_TASK_METRICS_PATH` when it is set.

Traces follow the contract of every component outside the server: the span
`engine.<role>` joins the trace `TRACEPARENT` names (a root without it) and
goes over OTLP/HTTP (protobuf) to the endpoint of
`OTEL_EXPORTER_OTLP_ENDPOINT` or `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT`, with
the other standard `OTEL_*` variables. Its children are `source.plan`,
`source.open` and one `source.read` per split (client spans with the
`db.*` and `server.*` attributes), `sink.stage` and `sink.publish`; the
plan span carries `dexaflow.incremental` and `dexaflow.publish`. Without an endpoint nothing is exported and no exporter
thread starts. The agent passes the trace and exporter variables to the
engine but not `OTEL_EXPORTER_OTLP_*HEADERS`, which usually hold a token.
`tests/etl.rs` runs the binary against `DEXAFLOW_ENGINE_TEST_PG`, with an S3
bucket at `DEXAFLOW_ENGINE_TEST_S3` (`http://key:secret@host:port/bucket`, CI
runs LocalStack) and a real GCS bucket at `DEXAFLOW_ENGINE_TEST_GCS`
(`gs://bucket/prefix`, optional, as the emulators lack the XML multipart
upload the writer uses), `tests/etl_mysql.rs` runs it against
`DEXAFLOW_ENGINE_TEST_MYSQL`, and
`test/e2e/lite-stream.sh` runs a stream on Local with a killed data task,
and one fanned out to three data tasks.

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

The MySQL kit needs `DEXAFLOW_ENGINE_TEST_MYSQL`, the URL of a server where
the user may create databases and users (root of a throwaway instance, 8.4
or newer). The kit connects in plain text (`ssl-mode=DISABLED`); its TLS
test also needs `DEXAFLOW_ENGINE_TEST_MYSQL_TLS_ROOT`, the PEM root that
signed the server's certificate for `localhost`, which the MySQL step of
the engine test environment makes:

```sh
docker run -d -p 3306:3306 -e MYSQL_ROOT_PASSWORD=root mysql:8.4
export DEXAFLOW_ENGINE_TEST_MYSQL="mysql://root:root@127.0.0.1:3306?ssl-mode=DISABLED"
```

The SQL Server kit needs `DEXAFLOW_ENGINE_TEST_SQLSERVER`, a list of
`key=value` pairs separated by `;` that names a server where the login may
create databases and logins (`sa` of a throwaway instance, 2022 or newer).
The source always verifies TLS, so the server needs a certificate for
`localhost` and the kit needs its PEM root in `server_ca`. The SQL Server
step of the engine test environment makes both. The strict mode test (TDS 8)
also needs `DEXAFLOW_ENGINE_TEST_SQLSERVER_STRICT=1`, since SQL Server 2022
on Linux does not speak it and 2025 does. A full refresh needs
`ALLOW_SNAPSHOT_ISOLATION` on the database. A windowed read uses snapshot
isolation where the database allows it and `READ COMMITTED` otherwise,
which waits behind open writers unless the database also has
`READ_COMMITTED_SNAPSHOT` on. The queries of a plan stop after the
connection's `plan_timeout` (300 seconds unless an extra says otherwise), and
the error names the session that blocks them. CI starts the server only when
the source, the contract crates, `Cargo.lock` or the test environment
changed, and sets the variable to `skip` otherwise:

```sh
export DEXAFLOW_ENGINE_TEST_SQLSERVER="host=127.0.0.1;port=1433;user=sa;password=Dexa_test_1;server_ca=/tmp/mssqltls/ca.pem;host_name_in_certificate=localhost"
```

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
