---
title: Streams (experimental)
linkTitle: Streams
weight: 35
description: Declare extract and load streams in dexaflow.yaml; a project with only streams compiles with no Python.
---

> **Experimental.** Streams run on Dexa Engine, a native runtime beside the
> Python runtime ([ADR 0126](/project/adrs/0126-native-engine-runtime/)).
> They are off by default, may change without notice or a deprecation
> period, and are outside the compatibility promises of a release. Set
> `DEXAFLOW_EXPERIMENTAL_ENGINE=1` where you run `dexaflow`; the server
> needs the same setting to accept them.

A stream moves data from a source connection to a sink connection, with an
optional SQL transform in between. You declare it under `streams:` in
`dexaflow.yaml`; the name of each entry is the stream's name.

```yaml
dag_id: lake_load
dag:
  schedule: "@hourly"
  start_date: "2026-01-01"
streams:
  orders:
    source:
      connection: warehouse_pg
      table: public.orders
    sink:
      connection: lake
      path: orders/
```

Each stream compiles to a task group named after it, holding three tasks
that run one after the other: `orders.plan`, `orders.data` and
`orders.commit` (a stream with [several data tasks](#parallel-data-tasks)
has `orders.data_0`, `orders.data_1` and so on) ([ADR 0127](/project/adrs/0127-stream-commit-and-retry/)).
Only the commit task changes what a reader of the sink sees. The graph and
the grid show the group as one node that expands to the three tasks, and
`tasks:` overrides address them by these ids (for example `orders.data`).

## Fields

| Field | Required | Meaning |
|---|---|---|
| `source.connection` | yes | Managed connection the stream reads. |
| `source.table` or `source.query` | exactly one | What it reads. |
| `transform.sql` or `transform.sql_file` | no | The SQL applied to the rows read. See [the SQL of a stream](#the-sql-of-a-stream). |
| `sink.connection` | yes | Managed connection the stream loads into. |
| `sink.path` | yes | Location inside the sink, such as a prefix of a bucket. |
| `sink.format` | no | `parquet`, the default and only format for now. |
| `mode` | no | `replace` (default), `append` or `merge` (no sink supports `merge` yet). |
| `key` | with `merge` | Columns a merge matches rows on. Refused by the other modes. |
| `cursor_column` | no | Makes the stream incremental: each run reads past the cursor the previous run committed. Only with `append` or `merge`. |
| `safety_lag_seconds` | no | Longest time a source transaction may stay open, so a row whose transaction is still open is read by the next run instead of skipped ([ADR 0128](/project/adrs/0128-stream-read-consistency-and-types/)). Only with `cursor_column`. |
| `on_schema_change` | no | What a new plan does when the source schema changed: `fail` (default), `add_columns` or `ignore_new`. |
| `data_tasks` | no | How many data tasks read the stream in parallel pods, `1` (default) to `64`. See [parallel data tasks](#parallel-data-tasks). |

Both connections are declared for the stream's tasks by the compiler, so
you do not need to list them under `connections:`. The sink decides what a
mode can promise: a sink that can only deliver at least once refuses
`merge` and `cursor_column` at compile. Parquet, the first sink, publishes
each load in one conditional write, so `replace` and `append` are exactly
once for a reader that follows its log. It has no merge by key yet, so a
`merge` stream to Parquet is refused at compile with
`there is no sink for format "parquet" in mode "merge"`.

Clearing a stream's plan task starts a new load. What that load does is the
mode's rule: `replace` swaps the previous load's data, `merge` is
idempotent by key, and **`append` adds the rows of its window again**, so
clearing an append stream repeats that window
([ADR 0127](/project/adrs/0127-stream-commit-and-retry/)). `dexaflow compile` and
`dexaflow validate` refuse a stream that breaks a rule above and name the
field, for example `streams.orders.key is required when mode is merge`.

## Parallel data tasks

`data_tasks: N` gives a stream N data tasks instead of one, fixed when the
DAG compiles, so the scheduler sees ordinary tasks and needs no change
([ADR 0126](/project/adrs/0126-native-engine-runtime/)):

```yaml
streams:
  orders:
    source:
      connection: warehouse_pg
      table: public.orders
    sink:
      connection: lake
      path: orders/
    mode: append
    cursor_column: updated_at
    data_tasks: 4
```

The stream's group then holds `orders.plan`, `orders.data_0` to
`orders.data_3` and `orders.commit`. Each data task waits for the plan, and
the commit waits for all of them. At run time the plan cuts the source into
splits and spreads them over the data tasks, the largest first to the least
loaded one. A data task the plan gave no split skips itself and shows as
skipped; the commit runs once none of its data tasks failed
(`none_failed_min_one_success`) and publishes every split in one step, so a
reader sees the load whole or not at all. A failed data task stops the
commit, and its retry reads the same view.

Every data task reads the one view the plan fixed
([ADR 0128](/project/adrs/0128-stream-read-consistency-and-types/)).
Spreading splits over pods is only safe when that view can be read from any
pod: a durable snapshot, a bounded window on `cursor_column`, or files listed
at plan time. A view that lives in one database transaction cannot leave its
pod, so the plan then gives every split to `orders.data_0`, which reads them
over parallel connections inside its transaction, and the other data tasks
skip. For Postgres this is the case of a full refresh (no `cursor_column`):
the load is correct, and `data_tasks` above 1 only adds pods that start and
skip. An incremental Postgres stream reads a bounded window, which the plan
spreads.

Each data task holds its own source connections, so N data tasks can open N
times the connections of one. In `dexaflow local`, which has no pools, the
data tasks that read split the connection's limit evenly between them. `pool` and `pool_slots` set on `stream(...)`
reach every data task, and a `tasks:` override of `orders.data` applies to
each of them before an override of one of them by its own id, such as
`orders.data_2`.

## The SQL of a stream

The transform is optional, and it can come from one of three places:

1. inline, as `transform.sql`;
2. a file relative to `dexaflow.yaml`, as `transform.sql_file`;
3. by convention, the file `streams/<name>.sql` next to `dexaflow.yaml`,
   when the stream has no `transform` block.

Giving the SQL in two places at once (a `transform` block and a
`streams/<name>.sql` file) is a compile error, so a reader of the project
always knows which SQL runs. The compiler reads the file and carries its
text in `dag.json`, in the stream's definition, which `dag.json` stores once
per stream:
changing it makes a new DAG version, and nothing reads the project again at
run time. A file must stay inside the project (a link
that leads out of it is refused), must not be empty, and is limited to
256 KiB. The same limit applies to inline `transform.sql` and to
`source.query`.

The SQL is one `SELECT` over the table `source`, which holds the rows the
source reads, for example:

```sql
SELECT id, amount * 100 AS amount_cents, lower(email) AS email
FROM source
WHERE status <> 'deleted'
```

It runs row by row: projections, filters, casts, scalar functions, aliases
and nested selects of those. A stream reads its table in splits, in any
order and in batches of any size, so a query that needs several rows at
once (an aggregate, `DISTINCT`, a window function, `ORDER BY`, `LIMIT`, a
join, a union or a subquery) is refused when the plan task runs; compute it
in a view the source reads, or in a task after the stream over the table
it published. A volatile function such as `random()` is refused too,
because the retry of a data task must load the same rows. The plan task
checks the SQL against the source's columns, so a query that cannot run
fails the run before any row is read.

## A project with only streams

A project with streams and no `dag.py` is complete: its streams are the DAG,
in name order and independent of each other. `dexaflow compile` builds its
`dag.json` in Go, with no Python parser, so it compiles and deploys on a
machine with no Python installed. The DAG fields a `dag.py` would declare go
in the `dag:` block of `dexaflow.yaml`:

| Field | Default | Meaning |
|---|---|---|
| `dag.schedule` | none (run on demand) | A cron expression or a preset such as `@daily`. |
| `dag.start_date` | none | `YYYY-MM-DD` (midnight UTC) or an RFC 3339 timestamp. |
| `dag.catchup` | `false` | Whether missed schedule slots run. |
| `dag.max_active_runs` | `1` | Two active runs of one stream cannot both commit, so a second one would only fail at its commit. More than 1 is refused when a stream is incremental. |

The `dag:` block is refused in a project that has a `dag.py` or a `dbt:`
block, which declare these fields their own way (`DAG(schedule=...)`,
`dbt.schedule`). A top-level `schedule:` is still an unknown key. The UI's Code view of a
streams-only DAG shows its `dexaflow.yaml`.

## Streams inside a dag.py

A `dag.py` places a stream with `stream(name)`, the way it places a dbt
project with `dbt_group(name)`:

```python
from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator
from dexaflow import stream

with DAG("mixed", schedule="@daily"):
    prepare = BashOperator(task_id="prepare", bash_command="echo ready")
    report = BashOperator(task_id="report", bash_command="echo done")
    prepare >> stream("orders") >> report
```

The compiler replaces `stream("orders")` with the stream's tasks: the
plan waits for `prepare`, and `report` waits for the commit. Of what you set
on `stream(...)`, the trigger rule goes to the plan, `pool` and `pool_slots`
go to every data task, each of which opens its own source connections, and the retries,
retry delays, execution timeout, `depends_on_past`, `wait_for_downstream`
and `ignore_first_depends_on_past` go to all three. Nothing else set on it
is carried; use `tasks.<name>.<role>` in `dexaflow.yaml` for the rest. A
task `on_failure_callback` (often inherited from `default_args`) cannot run
on a stream task, which runs no Python, so `dexaflow compile` prints a
warning for it; the DAG's own `on_failure_callback` and `alerts:` still
fire when a stream task fails.

Two active runs of one stream cannot both commit, so a DAG file that sets no
`max_active_runs` and places a stream gets 1, and one that sets more than 1
is refused when any stream it places is incremental (`cursor_column`). Every stream in `streams:` must be placed exactly once,
and every placed stream must be declared, so a stream never drops out of a
DAG unnoticed.
