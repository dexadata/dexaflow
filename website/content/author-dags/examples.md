---
# --- AUTO redirect aliases (build_redirects.py) — do not edit by hand ---
aliases:
  - /examples.html
# --- end AUTO redirect aliases ---
title: Examples
weight: 70
description: Runnable example DAGs covering the common authoring patterns.
---

A gallery of ready-to-run DAGs under [`examples/`](https://github.com/dexadata/dexaflow/tree/main/examples),
covering every Dexaflow task type and the common patterns. Each is compile-valid
(`dexaflow compile`) and authored parser-safe (heavy imports live *inside* the
tasks). Run any of them with:

```bash
dexaflow local examples/<name>      # hot-reload at http://localhost:8088, then Trigger
```

## The gallery

| Example | Shows | Task type | Deps |
|---|---|---|---|
| `taskflow_sales` | TaskFlow ETL, data via XCom | python | — |
| `xcom_typed` | typed XCom payloads + validation | python | — |
| `ml_hparam_search` | **map-reduce** ML pattern: parallel trials → pick best | python | — |
| `fan_out_aggregate` | fan-out to N shards → fan-in aggregate (map-reduce) | python | — |
| `montecarlo_pi` | parallel π estimate (Monte Carlo map-reduce) | python | — |
| `http_jsonplaceholder` | call a public JSON API | python | requests |
| `weather_open_meteo` | public weather API (no key) | python | requests |
| `api_chain` | chain two API calls | python | requests |
| `duckdb_http_csv` | DuckDB reads a remote CSV, aggregates | python | duckdb |
| `postgres_load` | load to external Postgres via a Connection | python | psycopg2 |
| `csv_report` | **scheduled** (cron `0 6 * * *`) report | python | — |
| `bash_pipeline` | shell tasks | **bash** (BashOperator) | — |
| `http_operator` | HTTP request run **in a pod** | **airflow_operator** (HttpOperator, ADR 0047) | — |

The core Dexaflow task types are represented — **python** (TaskFlow `@task` /
PythonOperator) and **bash** (BashOperator), both run in a pod. An `HttpOperator`
compiles to an **`airflow_operator`** and runs in a pod too (ADR 0040); the old
native inline `http_api` type was removed (ADR 0047/0048, #512).
For a measured ~1 GB pipeline see the [ETL case study](/author-dags/etl-case-study/).

{{% alert title="Import heavy deps inside the task" color="success" %}}
`import duckdb` / `import requests` go **inside** the task function — the DAG
parser imports the module to extract structure and does not have the task
image's dependencies.
{{% /alert %}}

## Removing a DAG (clear vs. deregister)

Dexaflow is GitOps: the **source is the source of truth**, so deleting is two
distinct actions (ADR 0020).

| Action | Effect |
|---|---|
| **Clear history** (UI "Clear Dag history" · `dexaflow dags delete <id>` · `DELETE /api/v2/dags/<id>`) | deletes runs, task instances and XCom; the **DAG stays registered** and its schedule starts over, unless it keeps its place (below) |
| **Deregister** (`dexaflow dags delete <id> --deregister` · `DELETE /api/v2/dags/<id>?deregister=true`) | removes the DAG artifact (DAG + versions + history) |

Both answer **409** while a task of the DAG is running (as Airflow does): wait
for it to finish, or mark its run failed, then retry. The `Dexaflow-Dag-Delete`
response header says which of the two ran.

### What a history clear does to the schedule

The scheduler finds where to continue from the DAG's newest run, so with no
runs left it starts the schedule over, on its next tick:

- `catchup=False`: the **latest slot runs again**, even if it had succeeded.
- `catchup=True` with a `start_date`: the **whole history is backfilled again**
  from `start_date`, up to `max_active_runs` runs at a time.
- `@once`: the DAG **runs again**.
- A paused DAG does the same when it is unpaused.

Clear the history of a scheduled DAG only when that is what you want; pause it
first if you need time to decide.

To clear the history and keep the schedule's place, so the scheduler continues
after the newest cleared scheduled run and nothing above runs again, pass
`--keep-schedule` (`DELETE /api/v2/dags/<id>?reset_schedule=false`). An
operator can make that the default with `dag_clear_keeps_schedule: true`
([configuration](/reference/configuration/)); then `--reset-schedule`
(`?reset_schedule=true`) starts the schedule over on purpose. The place is
kept across later clears and moves on with every new run. Manual and backfill
runs do not set it, and it is never later than the clear, so a manual run
dated in the future does not hold the schedule. The answer's
`Dexaflow-Schedule` header (`kept` or `reset`) and the `dag.history.clear`
audit entry say which happened; the CLI warns when a server before 0.6.4,
which ignores the flag, sent neither. A deregister always starts over, as on
Airflow.

### How to remove a DAG

A deregister alone is **not permanent while the source exists**: the next
reload or deploy that still includes the DAG registers it again. Remove the
source first:

- **Local (`dexaflow local`):** delete the DAG's project folder. The watcher
  deregisters the DAG on its next tick (and at the next start, if Dexaflow Local was
  stopped), history included.
- **Cluster (CI deploy):** a deploy never removes a DAG, so a DAG dropped from
  the repo keeps running on its last version. After the merge that removes it:
  1. Pause it: `dexaflow sync <dir> --prune --dry-run`, then `--prune --yes`
     (pauses every DAG of the target that the workspace no longer has; nothing
     is deleted, `dexaflow admin dags unpause` undoes it), or
     `dexaflow admin dags pause <id>` for one DAG.
  2. Once none of its tasks runs, deregister it:
     `dexaflow dags delete <id> --deregister`.

  Deregistering before the source is gone only lasts until the next deploy
  that includes the DAG, which registers it again, paused.
- **Demo:** seeded once at boot with no watcher or CI re-registering, so a clear
  or deregister sticks until you re-seed.

The embedded Airflow UI's trash action maps to *clear history*, and is labeled
so. Retiring DAGs whose source was removed, scoped to what each deploy
manages, is planned.
