# engine

The Rust workspace of Dexa Engine, the native runtime of Dexaflow for
`stream` and `remote` tasks. The design is in ADR 0126 to ADR 0129 under
`website/content/project/adrs/`.

It is experimental and nothing in Dexaflow calls it yet. The binary,
`dexaflow-engine`, reports its version and refuses every other invocation.

| Crate | What it is |
|---|---|
| `crates/dexaflow-engine` | The binary the agent starts. |
| `crates/source-contract` | What every source shares: the values a plan records (views, cursor windows, limits, cost), the pure decisions of ADR 0128 (snapshot budget, window bounds, schema policy), and the `Source` and `SplitRead` traits. |
| `crates/source-mysql` | The MySQL source: its own client of the MySQL protocol with verified TLS, rows of the binary protocol decoded straight into Arrow, consistent snapshots, the type mapping table. |
| `crates/source-object-store` | Parquet and CSV files on S3, GCS, Azure or a local folder: reads pinned to the versions the plan listed, strict CSV types, splits by row groups and files. |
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
signed the server's certificate for `localhost`, which the MySQL step of the
check job makes. The object storage kit always runs on a local folder, and
also on an S3 compatible server when `DEXAFLOW_ENGINE_TEST_S3` names a
bucket there:

```sh
docker run -d -p 3306:3306 -e MYSQL_ROOT_PASSWORD=root mysql:8.4
export DEXAFLOW_ENGINE_TEST_MYSQL="mysql://root:root@127.0.0.1:3306?ssl-mode=DISABLED"
docker run -d -p 9000:9000 -e RUSTFS_ACCESS_KEY=engine -e RUSTFS_SECRET_KEY=engine-secret rustfs/rustfs:1.1.0
curl --aws-sigv4 "aws:amz:us-east-1:s3" --user engine:engine-secret -X PUT http://127.0.0.1:9000/engine-test
export DEXAFLOW_ENGINE_TEST_S3="http://engine:engine-secret@127.0.0.1:9000/engine-test"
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
