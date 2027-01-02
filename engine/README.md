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
| `crates/sink-warehouse` | The commit protocol every warehouse sink shares: Parquet staged per generation, a stage table per commit, the head precondition and the commit log in one transaction, statement ids asked about again after a lost answer (ADR 0127). BigQuery is its first user. |
| `crates/sink-bigquery` | The BigQuery sink: staged Parquet loaded into a stage table, published with the stream's head and commit log in one multi statement transaction (ADR 0127, ADR 0128). |
| `crates/source-postgres` | The Postgres source: binary COPY decoded straight into Arrow, read plans, the type mapping table (ADR 0128, ADR 0129). |
| `crates/source-contract` | What every source decides the same way: views, the cursor window with its safety lag, the snapshot budget, the schema policy across plans. |
| `crates/source-mysql` | The MySQL source: its own client of the protocol, binary rows decoded straight into Arrow, TLS verified by default, snapshot or windowed plans. |
| `crates/source-object-store` | Parquet and CSV files on S3, GCS, Azure or a local folder: reads pinned to the versions the plan listed, strict CSV types, splits by row groups and files. |

## Running it in the Local edition

```sh
cargo build --release --manifest-path engine/Cargo.toml
DEXAFLOW_EXPERIMENTAL_ENGINE=true dexaflow local --engine-bin engine/target/release/dexaflow-engine dags/orders
```

Local finds the binary from `--engine-bin`, `DEXAFLOW_ENGINE_BINARY`, beside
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
values only. The engine removes the connections file once it has read it,
turns core dumps off and, on Linux, keeps other processes of the same user
out of its memory (`src/stream/secret.rs`); when one of these fails, the
task log has a warning and the task runs on.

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

A failure a retry repeats (exit 3, a contract error, and exit 4, a missing
connector) is also written, with its reason, to the file the agent names in
`DEXAFLOW_STREAM_FINAL_FAILURE_FILE`; the agent then reports the failure as
final and the task's retries are not spent on it. Exit 1 keeps the retries.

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
TLS verified unless `ssl-mode` is `DISABLED`), or Parquet and CSV files
from any store the sink writes to, opened with the sink's credential and
endpoint rules (`source.table` is the prefix of the files under the
connection's path, and their extension names the format; CSV is read with a
header row, every column as text; an incremental stream sets
`cursor_column` to `_last_modified`, the files' own time, and stores with
the bound the versions it read inside the safety lag, so a file listed late
is read once, even with a lag under a second, since stores date objects to
the second and the lookback is at least one; the cursor grows by about 130
bytes per file in the lag, so a sink that keeps cursors inline under 4 KiB
needs a lag that holds fewer than some 30 files; the listed versions are an
immutable input, so the splits
spread over data tasks in any mode) into Parquet on a local directory
(`fs`, with `extra.path`), a Google Cloud Storage bucket
(`google_cloud_platform`, with `extra.path` as `gs://bucket/prefix`) or an S3
bucket (`aws`, with `extra.path` as `s3://bucket/prefix`). Credentials come
from the connection first (`keyfile_dict` or `key_path` for GCS; the login and
password, `aws_session_token`, `region_name` and `endpoint_url` for S3), else
from the pod's workload identity: the metadata server on GKE, the web identity
token of EKS, the container credentials endpoint or the instance metadata.
`src/stream/store.rs` has the details. A connection that names its own
endpoint (`endpoint_url`, `bigquery_endpoint`) follows one rule
(`src/stream/endpoint.rs`): a client that sends a Google account's token
may only point at a loopback address, an emulator; the pod's AWS session
credentials take no custom endpoint; an S3 access key pair or
`"anonymous": true` may point anywhere. The rule holds for every connector
that takes an endpoint from a connection: each one calls that check with
the kind of credentials its client sends.
A sink with `catalog` publishes
through an Iceberg REST catalog instead of its own metadata file (ADR 0127,
amendment of 2026-12-30): `conn_type` `iceberg_rest`, the host as the
catalog's base URI, an OAuth2 client as login and password or a `token`
extra, and the extras `warehouse`, `scope`, `oauth2_server_uri`,
`sslrootcert` and `maintenance` (`src/stream/catalog.rs`). The plan creates
the catalog table before any data task writes, and the commit is the
catalog's commit with `assert-table-uuid` and `assert-ref-snapshot-id`
(`crates/sink-parquet/src/catalog.rs`). The tests against a live catalog
(`crates/sink-parquet/tests/rest_catalog.rs`, and the end to end stream in
`tests/etl.rs`) run when `DEXAFLOW_ICEBERG_REST_URI` and
`DEXAFLOW_ENGINE_TEST_ICEBERG_REST` name one, such as Lakekeeper with an S3
compatible store.

The commit task also runs the sink's retention sweep (ADR 0127 item 9) after
a publish, at most once per interval per table: a 28th of the retention, 6
hours for the default. The sweep deletes what is older than the retention and
no kept snapshot names: the files a replace removed, the staging of attempts
that never published, old manifests and expired metadata. The retention is 7
days, or the sink connection's `retention_hours` extra, 24 at least. A
`replace` stream therefore holds every copy it published within the
retention: an hourly full refresh with `retention_hours: 24` keeps about 25
copies of the table. A sweep that fails is logged as a warning and does not
fail the task; the next commit past the interval tries again.

A data task reads and writes within the memory limit of its pod
(`src/stream/budget.rs`). It reads the limit from its cgroup and sizes its
batches, row groups, upload parts and source connections to fit 85% of it,
with the defaults as the ceiling (four connections, 16 MiB batches, 64 MiB
row groups, from about 650 MiB up); the "memory budget" line of the task log
shows what it chose. Under 111 MiB the task fails with a message before it
reads a row, and a single value larger than a sixteenth of the budget fails
with its column and row, where the kernel would otherwise kill the task with
no message. A stream task also starts itself once more with
`MALLOC_MMAP_THRESHOLD_=1048576` unless the variable is set, so glibc returns
large blocks to the system when they are freed. Measured with the real
binary on 4 cores: 1,000,000 rows of 2 KB load in 7.8 s at a peak of 155 MiB
under a 256 MiB limit and in 14.2 s at 72 MiB under 128 MiB, and rows with
8 MiB values peak at 196 MiB under 256 MiB.

Each split of a data task decodes and transforms on a task of its own
(`src/stream/offload.rs`), one batch ahead of the writer at most, and the
task's own future is left with the Parquet encode, so a data task with N
connections uses up to N + 1 cores. The same load took 14.0 s when decode,
transform and encode shared one future.

A transform is one `SELECT` over the table `source`, planned with the
DataFusion SQL planner and compiled into physical expressions that run on
each batch (`src/stream/transform.rs`); only row by row queries and
immutable functions are accepted (not `random()` or `now()`), so the result
does not depend on the splits or on when a retry runs. The plan also checks
the columns the stream writes (after the transform) against the types the
sink writes, and refuses the stream with every column it cannot write, its
type and a cast that works, before any data task reads a row; a view or a
transform that selects or casts those columns plans.
The plan applies `on_schema_change` before any row is read, against the
columns of the table the sink has published: a column the source lost or
retyped fails the plan under every policy, and a new one fails it under
`fail` (the default) and is left out of the read under `ignore_new`.
`add_columns` fails the plan too while the sink cannot add a column to its
table, with a message that names the column, so the choice today is between
`ignore_new` and a new sink path. With a transform the SELECT list decides
the columns, and the plan fails when they are not the table's.
A sink that stores names in one case (a warehouse that upper cases
unquoted identifiers) says so, and the plan compares the source's names
with the table's in that case, naming a new column as the source spells
it; two source columns the sink would store as one name fail the plan
under every policy, naming both. The MySQL and file sources apply the same
policy to the published table, and they refuse `on_bad_value: rescue`; MySQL
reads no column type it has no mapping for, naming the column and a cast.
Exit codes: 0 done, 1 failed in a way a retry may pass (storage, a stop, a
lost attempt), 3 failed in a way a retry repeats (the task's inputs, a
broken record, a schema mismatch, another generation published first), 4 a
connector or feature this build lacks, 99 a data task with no split or a
data or commit task of a run with nothing past the cursor (only with the
skip file).

On SIGTERM (a stop, ADR 0123) a plan or data task cancels the queries it
runs on the source server within 3 s, records the outcome on its span and
ends as stopped (exit 1, retried); a commit task runs on, since its publish
is short and fenced (ADR 0127). The agent still reports a stopped commit as
failed when it published, and a retry then finds the publish done. Remote work a retry can pick up again, such
as a warehouse job with a deterministic id, is kept unless the stop is
requested or a timeout; the agent does not report the reason yet, so it is
kept for now.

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

The log capture tests of the Postgres source (`tests/log.rs`,
`tests/log_capture.rs`) read a replication slot, so the same server must run
with `wal_level = logical`; on a server without it they skip locally and
fail under CI.

The BigQuery sink runs its protocol and kill suites against a file backed
fake of the warehouse and its REST client against a fake of the jobs API,
so they need nothing. Its live suite needs a project, a dataset and a
bucket in the same location, and application default credentials that may
run jobs and write the bucket; without the variable it skips, locally and
under CI:

```sh
export DEXAFLOW_ENGINE_TEST_BIGQUERY="project=my-project dataset=dexaflow_test bucket=my-bucket location=US"
```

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

The object storage kit always runs on a local folder, and also on an S3
compatible server when `DEXAFLOW_ENGINE_TEST_S3` names a bucket there (the
same variable and LocalStack bucket the stream tests use);
`tests/etl_files.rs` reads files from a local folder with no server:

```sh
docker run -d -p 4566:4566 -e SERVICES=s3 localstack/localstack:4
curl -X PUT http://127.0.0.1:4566/engine-lake
export DEXAFLOW_ENGINE_TEST_S3="http://test:test@127.0.0.1:4566/engine-lake"
```

## Sink type table

Every source maps its types to Arrow (each source documents its own table,
at the top of its `types.rs`); each sink maps Arrow to its own type system
here, one column per sink (ADR 0128 item 6). A sink widens a type it has no
exact match for only when every value fits, and never narrows. A column a
sink cannot write is read as the source's own text by default (ADR 0128
item 6, amendment of 2026-12-30); with `unknown_types: fail` the plan
refuses it instead, with the cast that works. The source's
Arrow type stays what the plan records, so a change of it is a schema change
even when both types widen to the same one (ADR 0128 item 7).

| Arrow type | Parquet sink (Iceberg v2) |
|---|---|
| `Boolean` | `boolean` |
| `Int8`, `Int16`, `Int32` | `int` |
| `UInt8`, `UInt16` | `int`, widened |
| `Int64` | `long` |
| `UInt32` | `long`, widened |
| `UInt64` | `decimal(20, 0)`, widened |
| `Float32` | `float` |
| `Float64` | `double` |
| `Decimal128(p, s)`, p up to 38, s 0 or more | `decimal(p, s)` |
| `Decimal32(p, s)`, `Decimal64(p, s)`, s 0 or more | `decimal(p, s)`, widened |
| `Date32` | `date` |
| `Time64(Microsecond)` | `time` |
| `Time32(Second)`, `Time32(Millisecond)` | `time`, widened |
| `Timestamp(Microsecond)` | `timestamp` |
| `Timestamp(Second)`, `Timestamp(Millisecond)` | `timestamp`, widened |
| `Timestamp(Microsecond, zone)` | `timestamptz` |
| `Timestamp(Second, zone)`, `Timestamp(Millisecond, zone)` | `timestamptz`, widened, zone kept |
| `Utf8`, `LargeUtf8` | `string` |
| `Binary`, `LargeBinary` | `binary` |
| `FixedSizeBinary(n)` | `fixed[n]` |
| anything else (`Decimal256` or precision above 38, a negative scale, intervals, lists, maps, structs, nanosecond times and timestamps) | `string`, read as the source's text; refused at plan time with `unknown_types: fail` |

A widened column is written in the wider type, cast with a checked cast
(a value that would not fit fails the data task: only a timestamp of
seconds or milliseconds more than about 292,000 years from 1970, which has
no microsecond value), its statistics and bounds come from the cast values, and the table
schema names the source type it was widened from in the field's `doc`.

The BigQuery sink stages this same Parquet and loads it with a load job,
which picks the BigQuery type of each column; decimals load as `NUMERIC`
when they fit `NUMERIC(38, 9)` and as `BIGNUMERIC` otherwise.

A column read as text carries the source's type name in the Arrow field
metadata `dexaflow.source_type`, and the sink writes it in the field's
`doc` as one fixed line with the Arrow type of a widened column, either
key left out when it has none (`dexaflow: arrow_type=UInt32;
source_type=inet`), so a reader knows what the text stands for and a
change of either is still a schema change. The sink reads only that form:
any other doc on a table is kept as it is and says nothing, and the
sentences earlier heads carry ("widened from the source's Arrow type
UInt32", "the source's inet, read as text") read as the same keys. The
Postgres source casts such a column with `::text` in its `COPY`, so the
text is the server's own rendering (`$12.34` for `money`, `1 day 02:00:00`
for `interval`, `{1,2}` for an array). It does so for every type its table
has no mapping for, and for a mapped type the sink cannot hold.

A value its column cannot hold (a Postgres `'infinity'` date, a `NaN` in a
`numeric(p,s)`) fails the data task with exit 3, since a retry reads it
again. A stream with `on_bad_value: rescue` keeps the row instead: the
column is null and the batch's last column, `_rescued_data`, holds a JSON
object of column name to the value's text (`infinity`, `NaN`, the digits of
a number too wide for its column, or `\x` and hex for bytes with no text
form). The data task reports the count as `rescued` in its value,
`values_rescued` in its metrics file and one warning line. A stream keeps the
setting for the life of its table: turning it on for a table published
without `_rescued_data`, or off for one published with it, fails the plan
with exit 3, and a new sink path is the way out.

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
