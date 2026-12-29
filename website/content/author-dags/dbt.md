---
# --- AUTO redirect aliases (build_redirects.py) — do not edit by hand ---
aliases:
  - /dbt.html
# --- end AUTO redirect aliases ---
title: dbt in your DAGs
linkTitle: dbt
weight: 30
description: Drop dbt_group() into a dag.py and your dbt project's models become tasks in the same graph.
---

A Dexaflow DAG is a `dag.py` plus a `dexaflow.yaml`. **`dbt_group("name")` puts a dbt
project inside one**: Dexaflow reads dbt's own `manifest.json` at compile time and
turns each node (seed, model, snapshot, test) into a task in the same graph as your
Python and Bash tasks, executed **pod-per-task** against your warehouse — no Apache
Airflow in the control plane, and no [Cosmos](https://astronomer.github.io/astronomer-cosmos/)
at runtime.

If your DAG is *only* models, there is a shortcut that skips the `dag.py`
entirely — see [If your DAG is only models](#if-your-dag-is-only-models). Start
here either way: the shortcut's exit cost is real, and this section is what you
will need the day you add one Python task.

{{% pageinfo %}}
**Your `ref()` graph *is* the DAG.** Dexaflow reads dbt's manifest at compile time
and emits one task per node — you never write task dependencies, and there is no
library to import and no profile-mapping boilerplate.
{{% /pageinfo %}}

---

## 1. Put a dbt project in your DAG

Author a `dag.py` and call `dbt_group("<name>")` where the models belong. The
group is a task like any other: operators before it, operators after it, one
graph. Configure the project under `dbt_groups:` in `dexaflow.yaml`.

To start from a working project, `dexaflow init --dbt <path>` scaffolds this
shape: a `dag.py` with Python tasks around `dbt_group("transform")`, a
`dexaflow.yaml` that declares the group and installs `dbt-core` and
`dbt-duckdb`, and a small duckdb project under `transform/` with no
`profiles.yml`, so `dexaflow local <path>` runs it with no warehouse to set up.
[`examples/dbt_hybrid`](https://github.com/dexadata/dexaflow/tree/main/examples/dbt_hybrid)
is the same project. On a cluster, give the group a `connection:` (see
[The warehouse connection](#3-the-warehouse-connection)).

{{% alert title="Packing models into fewer pods" color="info" %}}
By default (`granularity: node`) each model is its own pod — like Cosmos. Set
`granularity: level` or `folder` (as below) to pack models into **grouped tasks**:
each group compiles to a single `dbt build --select …` task — one pod that dbt runs
internally — so a project of *N* models needn't become *N* pods. This is Dexaflow's
answer to pod sprawl for dbt; see
[Core concepts → When you pay for a pod](/concepts/core-concepts/#when-you-pay-for-a-pod-and-when-you-dont).
{{% /alert %}}

Embed the dbt project between your operators with `dbt_group("<name>")`:

```python
# sales/dag.py
from dexaflow import dbt_group
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG

def extract(): ...
def notify(): ...

with DAG("sales", schedule="@daily"):
    pull   = PythonOperator(task_id="extract", python_callable=extract)
    models = dbt_group("transform")          # the dbt project, expanded
    ping   = PythonOperator(task_id="notify", python_callable=notify)

    pull >> models >> ping
```

```yaml
# sales/dexaflow.yaml
# The schedule lives in dag.py's DAG(schedule=…) — there is no top-level
# schedule: key, and dexaflow.yaml rejects one.
dag_id: sales
dependencies:
  - dbt-postgres==1.9.*       # the adapter; the base image ships no dbt
dbt_groups:
  transform:                  # the name passed to dbt_group()
    project: ./transform
    granularity: level
    connection: warehouse_pg  # managed connection (see §3)
```

At compile, the operators and the dbt project become **one** `dag.json`. The dbt
tasks are namespaced under the group (`transform__stg`, `transform__orders`, …),
the group's **roots** depend on `extract`, and `notify` depends on the group's
**leaves**:

```
extract → transform__level_0 → transform__level_1 → transform__level_2 → notify
```

---

## 2. Granularity — split vs fused

`granularity` controls how dbt nodes are packed into pods. It is a knob, not a
fixed "one model = one pod".

| `granularity` | what it does | pods |
|---|---|---|
| **`node`** *(default)* | one task per dbt node — `dbt run/seed/test --select <node>` | many — full per-model isolation, retry, and grid granularity |
| **`level`** | one task per topological wave; safe by construction | few |
| **`folder`** | one task per **first** folder segment (`staging`, `marts`, …) | few |

The `folder` key is the first segment, not the containing folder: `marts/finance`
and `marts/sales` both become one `marts` task. A model with no folder at all
falls back to its resource-type plural (`models`, `seeds`), so a project with a
folder *named* `models` **and** a model at the root of `models/` gets both in a
single task — the compile warns on stderr when that happens, naming the members.
Use `granularity: node` if you need them apart.

`node` is **split** (Dexaflow's scheduler parallelizes across pods, one model per
pod). `level`/`folder` are **fused** — a group runs as a single
`dbt build --select <members>` invocation.

### Fused is parallel, not sequential

A fused group runs in **one pod**, but dbt's own engine parallelizes the group's
independent models up to its `threads` setting, respecting the internal DAG.
Measured on three independent models (3s each):

| | time |
|---|---|
| `dbt build --threads 1` | ~14s (sequential) |
| `dbt build --threads 4` | ~8s (the three run concurrently) |

So `fused` trades **per-model isolation and grid granularity** for **far fewer
pod startups**, while keeping in-pod parallelism. Rule of thumb:

- **Local (dev loop):** `node`, cheap local subprocess, per-model visibility.
- **Cluster (production):** `level`/`folder`: fewer pods at scale; `node` when you
  want strict per-model isolation and can afford the pods.

> The fused trade-off is the same one Cosmos faces; the difference is Dexaflow
> exposes it as a single declarative knob.

---

## 3. The warehouse connection

dbt needs a `profiles.yml`. Dexaflow resolves it for you — pick the one that fits:

### Zero-config local (Local → duckdb)

On **Local**, a dbt project with **no `connection:` and no `profiles.yml` of its own**
just runs against an embedded **duckdb** file (`dexaflow_local.duckdb`, in the project)
with no setup at all:

```console
$ dexaflow local            # write models, hit Trigger, that's it
```

A project whose earlier runs created `leoflow_local.duckdb` (the name before 0.6.5)
keeps using that file, so its tables stay where dbt reads them.

Dexaflow generates the duckdb profile transparently at both compile (`dbt parse`) and run
time, in the task's working dir — **never touching your global `~/.dbt`**. It's the
ideal way to develop and test transformations before wiring a real warehouse. Add a
`connection:` (below) or a project `profiles.yml` at any time and that wins instead — the
default only kicks in when there's nothing configured.

### Managed connection (recommended for Cluster)

{{% alert title="Top-level `connections:` and `variables:` reach dbt tasks too" color="info" %}}
`dbt.connection` is the one the Python runtime turns into `profiles.yml`. Anything else
your models need — a connection a pre-hook calls, a variable a macro reads — is
declared at the top level of `dexaflow.yaml`, exactly as for a `dag.py` project:

```yaml
connections: [warehouse_pg, reporting]
variables: [env]
```

Those declarations are the scope a dbt task is granted, and they are merged with
the `dbt.connection` above rather than replaced by it — every dbt task is granted
the managed connection **and** everything the DAG declares. (Under the default
`permissive` scoping a task that declares any Variable or Connection receives
only the declared names of that kind, as under `enforce`; the declared set is
also what an external backend is queried for.)

Previously a **dbt-only** project dropped both on the way to `dag.json`. Under
`auth.secret_scoping: enforce` that meant the pod got none of them and the DAG
failed inside the task rather than at compile. Under `permissive`, before 0.6.1,
the pod still received the whole tenant vault, so the declarations were simply
not honored, except for a secret that lives only in an
[external backend](/operate/external-secrets/), which is fetched by declared name
and so was never requested at all.
{{% /alert %}}

Set `connection:` to a Dexaflow connection id. Dexaflow delivers the connection to
the pod (encrypted at rest, decrypted in-pod; on Dexaflow Local read
[what that protects](/author-dags/variables-connections/#encryption-at-rest-on-dexaflow-local)) and the runtime **generates
`profiles.yml`** before dbt runs — **no credential is ever baked into the image**.

```yaml
dbt:
  project: .
  connection: warehouse_pg
```

```console
# create the connection once (UI, or the API)
$ curl -X POST .../api/v2/connections -d '{
    "connection_id":"warehouse_pg","conn_type":"postgres",
    "host":"db.internal","port":5432,"login":"etl","password":"…","schema":"transform"}'
```

{{% alert title="Create the connection before you deploy" color="info" %}}
The compiler **declares** the managed connection on the dbt tasks, so Dexaflow
validates it at registration: `dexaflow push`/`deploy` is rejected if
`connection:` names a connection that neither exists in the vault nor is covered
by an [external secrets backend](/operate/external-secrets/). Create the
connection first (or configure the backend), then deploy — the same
create-then-deploy order any declared connection follows. This also means the
connection is delivered under every [secret-scoping](/operate/agent-credential-transport/)
mode (enforce included) and resolvable from an external backend, not only under
permissive scoping.
{{% /alert %}}

The compiled command becomes:

```
python -m leoflow_runtime --dbt-profile warehouse_pg <profile> && dbt run --select …
```

{{% alert title="Serverless warehouse cold-start" color="info" %}}
A serverless SQL warehouse that has auto-stopped is woken transparently by the
adapter, but the first task of a run pays the wake delay (~10s on Databricks
serverless) before its query starts. Warehouse behavior, not Dexaflow's; pre-warming
is a warehouse-side mitigation if it matters for your SLA.
{{% /alert %}}

### Bring your own `profiles.yml`

Omit `connection:` and ship a `profiles.yml` in the project (it is baked into the
image). Simple for Dexaflow Local; you own the credential delivery.

> Use **one or the other** — a `connection:` makes Dexaflow generate the profile;
> without it, your baked `profiles.yml` is used.

**Adapters:** Postgres, Snowflake, BigQuery, Databricks (the official
`dbt-databricks` adapter, not the community one), and **duckdb** (embedded, for
zero-server local dev) are supported — Dexaflow maps the managed connection to each
adapter's profile. Declare the adapter package
(`dbt-snowflake`, `dbt-bigquery`, `dbt-databricks`, …) as a dependency so it lands
in the image.

Each cloud adapter supports modern, service-account auth — Dexaflow's recommended
mode for automation — alongside the legacy password/key-file mode. Everything is
driven by the connection's `extra`, so nothing secret is baked into the image, and
the connection form surfaces these fields with inline help:

| Warehouse | Recommended auth | Set in the connection | Legacy fallback |
|---|---|---|---|
| **Snowflake** | key-pair | `private_key_content` (inline PEM) or `private_key_file` (path), optional `private_key_passphrase` | `password` |
| **BigQuery** | keyless (Workload Identity / ADC) | `method: oauth` | `keyfile_dict` |
| **Databricks** | OAuth M2M (service principal) | `client_id` + `client_secret` (or `auth_type: oauth`) | access token (PAT) |

The recommended mode wins when its fields are present; otherwise the legacy mode
is used. Per-warehouse setup — required fields (`account`/`warehouse`, `http_path`,
…), example payloads, and precedence — lives in the connection reference:
[Snowflake](/connections/snowflake/), [BigQuery](/connections/gcpbigquery/),
[Databricks](/connections/databricks/).

---

## 4. Failure isolation & the build parse-gate

**A syntax error in one model does not blow up production.** dbt parses the whole
project on every invocation, so a compilation error in *any* model would, in
naive setups, break *every* task. Dexaflow stops that at the **build parse-gate**:

`dexaflow compile` runs `dbt parse` on your machine — **both editions**, before it
writes anything. A broken project never produces a `dag.json` and, on Cluster, never
produces an image: nothing deploys. So a syntax error fails **loudly and early**,
never at 5am.

### The baked manifest

Dexaflow compiles from the `manifest.json` that `dbt parse` writes.
**`dexaflow compile` runs `dbt parse` on your machine**, in both editions and not
inside the image build. It points `DBT_TARGET_PATH` and `DBT_LOG_PATH` at a
scratch directory that is removed after the manifest is read, so the compile
writes no `target/` or `logs/` into your project
([#1060](https://github.com/dexadata/dexaflow/issues/1060)); the DAG it renders
from that manifest is what ships. Pin a pre-built one with `dbt.manifest` to skip the parse (see
[No local dbt](#no-local-dbt)).

**Which `dbt` runs the parse is not the same in both editions**, and the
difference decides whether you need dbt installed on your host at all:

- Under **`dexaflow local`** the per-DAG venv is provisioned from `dependencies:`
  *before* the project is compiled, and the parse uses **that venv's `dbt`**. So
  a Local project that declares `dbt-core` and its adapter in `dependencies:`
  compiles with no dbt on your `PATH` — the version that parses your models is
  the same one that will run them.
- Running **`dexaflow compile` by hand** provisions nothing. It falls back to the
  `dbt` on your `PATH`, and fails with a message naming both ways out if there
  is none: install dbt-core plus your adapter, or pin `dbt.manifest`.

The practical consequence is the reverse of what people usually assume: you do
not need to `pip install dbt-core` to develop a dbt DAG in Dexaflow Local. Declaring it in
`dependencies:` is enough, and is better, because the host and the task then
cannot disagree about the dbt version.

**The deployed manifest.** `dexaflow push` and `dexaflow deploy` store the
`manifest.json` each dbt project was compiled from with the DAG version (from
0.6.1; [ADR 0112](/project/adrs/0112-dbt-artifacts-with-the-dag-version/)). The
compile keeps it next to `dag.json` as `dag.dbt-manifest.json.gz`
(`dag.dbt-manifest.<group>.json.gz` for each `dbt_group`), and push sends it after
the register. Export it, for the current version or any other, with:

```bash
dexaflow dags dbt-manifest shop -o prod-state/manifest.json
dexaflow dags dbt-manifest shop --version v42 --group marts -o prod-state/manifest.json
```

That is the state dbt's **Slim CI** compares against: with it in `prod-state/`, a
CI job that drives dbt itself runs
`dbt build --select state:modified+ --defer --state prod-state`. A version pushed
before 0.6.1 has no stored manifest; push it again to store one.

A version keeps the manifest it was pushed with: pushing the same version again
with the same manifest is accepted, and with a different one is refused (`409`).
The server stores each distinct manifest once per tenant, so a deploy that does
not change the dbt project adds nothing to the database. An upload is at most
64 MiB as sent (push sends it gzip-compressed) and 256 MiB uncompressed. A proxy
in front of the server may cap request bodies lower: ingress-nginx refuses bodies
over 1 MiB by default, which a large project's compressed manifest passes. Raise
it with the `nginx.ingress.kubernetes.io/proxy-body-size` annotation (for example
`64m`). Push warns, and still deploys, when the upload is refused.

### Slim CI

With the deployed manifest in a directory of the project, `dbt.state` turns a
compile into dbt's **Slim CI**: it runs `dbt ls --select state:modified+ --state
<dir>` and renders only the nodes that changed and their children, and every task
command gets `--defer --state <dir>`, so a `ref()` to a model that was not rendered
reads the deployed relation instead of building it.

```yaml
# dexaflow.yaml of the CI copy of the project
dag_id: shop_ci          # its own DAG, never the production one
dbt:
  project: .
  state: prod-state      # inside the project, so it is in the image too
  select: state:modified+  # the default; any dbt selector works
```

```bash
dexaflow dags dbt-manifest shop -o prod-state/manifest.json
dexaflow deploy
```

- Push a Slim CI DAG under its own `dag_id` (or to a CI server). Pushed over the
  production DAG it would replace the production task set with the changed nodes.
- `--defer` reads the deployed relations through the profile the task uses, so the
  CI target must be able to read the production schema.
- `dbt ls` needs dbt and the project's profile at compile time, like a fresh
  `dbt parse`. A selection that picks nothing fails the compile: nothing changed.

**Run-time errors** (a model that compiles but fails against the warehouse) are
isolated by granularity:

- **`node`:** the failing model fails its **own pod**; independent models succeed;
  only its downstream subtree is blocked.
- **fused:** dbt still materializes the group's good models, but the group task
  fails as a unit (coarser blast radius).

### Retrying a fused group resumes it

A fused group is one `dbt build --select <members>` task. When it fails midway,
dbt keeps the models it already built, and a retry of the task resumes from the
failure with `dbt retry`: only the nodes that failed or were skipped run again
([#569](https://github.com/dexadata/dexaflow/issues/569)). The compile wraps
each fused group's command for this, so nothing in the DAG changes.

A retry resumes when all of these hold, and rebuilds the whole group otherwise:

- **The results survive the attempt.** Each attempt keeps dbt's
  `run_results.json` on the run's [staging volume](/operate/staging-volume/)
  on Kubernetes, so the DAG needs `staging.enabled: true`. Dexaflow Local keeps it in a
  directory per run under the system's temporary directory. With neither, the
  task log says so and the retry rebuilds the group.
- **The attempt before is the one that failed.** It must be the previous try of
  the same run, and it must have finished: an attempt killed before dbt returned
  (out of memory, evicted) leaves no results to trust, so the next one rebuilds.
  A cleared task rebuilds too: a clear means "run this again".
- **The DAG version is the same.** The results describe one project and one
  selection; a retry under another version rebuilds.
- **dbt is 1.6 or later,** the first release with `dbt retry`.
- **The task runs the Dexaflow runtime:** a managed `connection`, or Dexaflow Local's
  default duckdb. A project that brings its own `profiles.yml` to an image of its
  own runs plain `dbt build`, which the image may not wrap.

`dbt retry` reads the selection and, in a Slim CI build, `--defer --state` from
the results it resumes. To rebuild the whole group on every retry, set
`resume_retries: false` under `dbt:` (or a `dbt_groups` entry).

`granularity: node` needs none of this: each model is its own task, so a retry
re-runs only that model, exactly like Airflow's per-task retry. The fused
trade-off is now mostly about pods and observability:

- **One pod, log and retry policy per model → `node`.**
- **Fewer pod startups at scale → `level`/`folder`.**

---

## 5. Where config lives (two YAML worlds)

| file | owner | describes |
|---|---|---|
| `dbt_project.yml`, `profiles.yml`, `models/**/*.yml` | **dbt** | the transformation (models, materializations, tests, connection) |
| `dexaflow.yaml` | **Dexaflow** | the DAG (id, schedule, granularity, packing, managed connection) |

They never overlap: `dbt_project.yml` never mentions schedules/pods; `dexaflow.yaml`
never mentions SQL. Author your **models** in your dbt tooling (VS Code + dbt
Power User, dbt Cloud IDE); Dexaflow only adds orchestration and packing.

---

## 6. Adapters and auth

Dexaflow generates each warehouse's `profiles.yml` from your managed
`connection:`, so the credential never enters the image or the repository.

| Adapter | Auth modes |
|---|---|
| **postgres** | user/password |
| **duckdb** | local file, the zero-config default on Dexaflow Local |
| **snowflake** | user/password, key-pair |
| **bigquery** | service-account JSON, ADC / Workload Identity |
| **databricks** | personal access token, service-principal OAuth M2M |

Each emitted profile is checked in CI against the real adapter's own credential
parser — field names, alias resolution, required fields, and every auth mode
above — so a profile Dexaflow generates is one the adapter accepts.

That is not the same as a query succeeding against your account. **Postgres and
duckdb are the only adapters exercised against a live warehouse in CI**;
Snowflake, BigQuery and Databricks are contract-tested and hand-verified, because
live-query coverage needs real accounts and CI secrets.

### dbt versions

The data image (`dexaflow-runtime:py3.11-data`) ships **dbt-core 1.12**
(1.12.8) with the adapters above, and a DAG that installs its own dbt can
take any 1.x from 1.9: the end-to-end dbt jobs in CI run 1.9, and the 1.12
line is supported upstream until July 2027.

dbt v2 is a different program: a Rust binary whose adapters are ADBC drivers,
not Python packages. If you bring it, use **`dbt-oss`**, its Apache 2.0
distribution. A weekly CI job runs what Dexaflow relies on against `dbt-oss`
2.x with DuckDB ([#2616](https://github.com/dexadata/dexaflow/issues/2616)):
the manifest the compile reads, each command it renders, the `profiles.yml`
the runtime writes, `dbt retry` for a [resumed fused
group](#retrying-a-fused-group-resumes-it), and [Slim CI](#slim-ci). Before
you switch, know that:

- v2 downloads its database driver from dbt Labs' CDN the first time it
  connects. A task pod whose egress is limited needs that host allowed, or an
  image with the driver already in it.
- v2 removes every feature 1.x deprecated, so a project may need porting.
- Only DuckDB is tested on v2; Postgres support in v2 is not confirmed
  upstream.
- The `diagnose_run` [MCP](/mcp/) tool finds the failing model or test by
  the 1.x log lines (`Runtime Error in model`, `Failure in test`). v2 does
  not print them, so on v2 it shows the failed task's log without naming the
  model.

The [compatibility page](/reference/compatibility/) lists the versions per
release line.

---

## If your DAG is only models

A DAG whose tasks are *only* dbt models has no `dag.py` — and **must not carry
one**, even an empty placeholder: `compile` refuses the pair. Declare the project
under a top-level `dbt:` block and the shape comes from dbt's `ref()`/`source()`
graph. It is one file fewer to start with.

{{% alert title="Know the exit cost before you start here" color="warning" %}}
This is a shortcut, not a smaller version of §1 — it has a lower ceiling, and
leaving it is a migration rather than an edit.

**It cannot express a task that is not a dbt model.** No sensors, no provider
operators, no Python or Bash. And because those live on the DAG object a
`dag.py` builds, it also has nowhere to declare `start_date`, `catchup`,
`max_active_runs`, `max_active_tasks` or DAG-level `params`. (`max_active_tasks`
is settable in a `dag.py` since 0.5.10, a cap per DAG run
([#2427](https://github.com/dexadata/dexaflow/issues/2427)); `end_date` is not
author-settable on either path yet.)
A top-level `connections:`/`variables:` is worse than rejected — the schema accepts
it and the compiled DAG silently drops it ([#997](https://github.com/dexadata/dexaflow/issues/997)).
`retries` and `resources` can be scoped per task; `alerts` and `staging` are
DAG-wide — all four come from `dexaflow.yaml` and apply to both shapes.

**Adding one Python task means rewriting the DAG.** Delete `dbt:`, add
`dbt_groups:`, write a `dag.py`, and move the schedule from `dbt.schedule` to
`DAG(schedule=…)`. **Delete `dbt:` in the same change.** A project carrying both
a top-level `dbt:` block and a `dag.py` is refused by `compile` and `validate`,
naming which block to remove — the two describe different DAGs and there is no
reading of both at once
([#1001](https://github.com/dexadata/dexaflow/issues/1001)).

**Every `task_id` changes**: the shortcut emits bare node ids
(`stg`), a group namespaces them (`transform__stg`). That breaks run-history
continuity and any per-task override in `tasks:` bound by id.
{{% /alert %}}

You write dbt the way you always do, and add one `dexaflow.yaml`:

```
sales/                         # the DAG = a dbt project + dexaflow.yaml
├── dexaflow.yaml               # the only Dexaflow file
├── dbt_project.yml            # dbt
├── profiles.yml               # dbt (or use a managed connection — see below)
├── seeds/raw_orders.csv
└── models/
    ├── staging/stg_orders.sql #  select … from {{ ref('raw_orders') }}
    └── marts/orders.sql       #  select … from {{ ref('stg_orders') }}
```

```yaml
# dexaflow.yaml
schema_version: "1.0"
dag_id: sales
owner: data-team
dependencies:
  - dbt-postgres==1.9.*        # the adapter; the base image ships no dbt
dbt:
  project: .                   # dir containing dbt_project.yml
  granularity: node            # node | level | folder  (see §2)
  schedule: "@daily"           # optional; empty = on-demand (Local dev loop)
```

Compile it like any DAG:

```console
$ dexaflow compile ./sales --image registry.example.com/sales:v1
Compiled sales -> sales/dag.json (image registry.example.com/sales:v1, version 9f3a2c1)
```

`dexaflow compile` reads the dbt manifest and emits one task per node:

| task_id | command |
|---|---|
| `raw_orders` | `dbt seed --select raw_orders` |
| `stg_orders` | `dbt run --select stg_orders` (after `raw_orders`) |
| `orders` | `dbt run --select orders` (after `stg_orders`) |
| `unique_orders_id` | `dbt test --select unique_orders_id` (after `orders`) |

You never write task dependencies — `{{ ref('stg_orders') }}` **is** the edge.

> The manifest comes from `dbt parse`, which `dexaflow compile` runs on your
> machine. Set `dbt.manifest: target/manifest.json` to point at a pre-built one
> instead.


---

## No local dbt

No dbt on this machine, or no wheel of your adapter for your Python? Pre-build
the manifest in a container and pin it with `dbt.manifest`.

`dexaflow compile`/`--build` shells out to `dbt parse` on your machine (the
runtime never needs dbt — only compile-time manifest generation does). If your
host has no dbt installed, or your adapter has no prebuilt wheel for your
Python (a common one: `dbt-databricks` publishes wheels for 3.10–3.12, not the
Python 3.9 that ships as the default `python3` on some LTS distros/older
macOS), `dbt parse` fails or the adapter refuses to install — before Dexaflow
ever gets involved.

**Escape hatch: generate the manifest in a throwaway container with a Python
`dbt-databricks` actually supports, then point `dbt.manifest:` at the result.**

`dbt parse` does not open a warehouse connection, so a **`profiles.yml` with
placeholder values** (matching the profile name in `dbt_project.yml`) is
enough — no real credentials need to enter the container:

```console
$ docker run --rm -v "$PWD":/proj -w /proj python:3.11-slim bash -c "
    pip install --no-cache-dir dbt-databricks &&
    dbt parse --profiles-dir . "
$ ls target/manifest.json     # now sitting in your project dir
```

```yaml
# dexaflow.yaml
dbt:
  project: .
  manifest: target/manifest.json   # pinned — dexaflow compile skips `dbt parse` entirely
  connection: warehouse_databricks
```

A pinned manifest is used **as-is** (see `loadDbtManifest` — no local dbt
required at all from that point on); regenerate it in the container whenever
you change models. This is the same trick CI runners use when their base image
doesn't carry a compatible Python for every adapter — see [Python on the
runner](/operate/cicd-deploy/credentials/#python-on-the-runner) for the CI-side version of
this problem.

---

## Reference

`dexaflow.yaml` `dbt:` (whole-DAG) and each `dbt_groups:` entry (embedded) accept:

| field | meaning |
|---|---|
| `project` | directory containing `dbt_project.yml` |
| `granularity` | `node` \| `level` \| `folder` (default `node`) |
| `manifest` | optional pre-built `manifest.json` path (project-relative); empty runs `dbt parse` |
| `connection` | managed Dexaflow connection id; empty = bring-your-own `profiles.yml` |
| `schema` | overrides the dbt target schema in the generated profile |
| `state` | Slim CI: a directory inside the project with the deployed `manifest.json`; the compile renders only what `select` picks against it and defers the rest ([Slim CI](#slim-ci)) |
| `select` | Slim CI: the dbt selector to render, `state:modified+` by default; needs `state` |
| `resume_retries` | `false` makes a retry of a fused group rebuild the whole group instead of resuming it with `dbt retry` ([Retrying a fused group](#retrying-a-fused-group-resumes-it)); default `true` |
| `schedule` | *(whole-DAG `dbt:` only)* cron/preset; empty = on-demand. Declared **under `dbt:`** — a `dag.py` DAG takes its schedule from `DAG(schedule=…)` instead. There is no top-level `schedule:` key, and `dexaflow.yaml` rejects one. |

## Cosmos at a glance

| | Cosmos | Dexaflow |
|---|---|---|
| Where the translation runs | Python lib at DAG-parse time | Go at compile time |
| Manifest | re-parsed per `DbtDag` init | parsed once at compile time |
| Config | in the `dag.py` (4 config objects) | in `dexaflow.yaml` (declarative) |
| Connection → profile | per-warehouse `profile_mapping` class | one `connection:` line, generated in-pod |
| Pod packing | execution mode + per-model | `granularity` knob (split/fused) |
| Mixing with operators | `DbtTaskGroup` in a DAG | `dbt_group()` in a `dag.py` |
