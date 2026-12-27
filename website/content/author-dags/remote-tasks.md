---
title: Remote tasks (experimental)
linkTitle: Remote tasks
weight: 36
description: Submit a warehouse statement, an HTTP request or an external job from a dag.py, and wait for it without holding a pod.
---

> **Experimental.** Remote tasks run on Dexa Engine, the native runtime
> (ADR 0126), with the design of
> [ADR 0130](/project/adrs/0130-remote-task-kind/). They are off by default,
> may change without notice or a deprecation period, and are outside the
> compatibility promises of a release. Set `DEXAFLOW_EXPERIMENTAL_ENGINE=1`
> where you run `dexaflow`; the server needs `experimental.engine` on to
> accept them. Today the compiler and the server accept and check remote
> tasks; no remote connector ships yet, so the engine cannot run one. The
> scheduler side of ADR 0130 (the cancel of a stopped waiting task, the
> poke budget and the held pool slot) lands after 1.0, and until it does a
> remote task stays attached for its whole wait.

A remote task hands work to another system and waits for it: a statement
in a warehouse, a request to an HTTP API that runs the work later, or a
job on a platform such as Databricks. It submits the work and follows it
from the same pod for a short attach window, so a job that ends in a
minute or two costs one pod. A job still running when the window closes
is followed from short pokes: between two pokes the task waits in
`up_for_reschedule` with no pod, so a one hour query costs a few seconds
of pod time instead of a pod for the hour.

## Write one

```python
from datetime import timedelta

from airflow.sdk import DAG
from dexaflow import remote

with DAG("daily_sales", schedule="@daily"):
    load = remote(
        "load_sales",
        connection="warehouse",
        sql="insert into sales select * from staging_sales",
        poll_interval=timedelta(seconds=30),
        max_poll_interval=timedelta(minutes=10),
        timeout=timedelta(hours=2),
        retries=2,
    )
    export = remote(
        "export",
        connection="exports_api",
        http={"method": "POST", "endpoint": "/v1/exports", "body": {"table": "sales"}},
    )
    load >> export
```

`remote(task_id, connection=..., ...)` takes exactly one action:

| Action | What it is |
|---|---|
| `sql` | A statement the warehouse of `connection` runs, at most 256 KiB. |
| `http` | A dict with `endpoint`, a path under the connection's host, and optional `method` (GET, POST, PUT, PATCH or DELETE; default GET), `headers` and `body` (a string, or a dict or list sent as JSON; at most 64 KiB). |
| `job` | A dict of parameters the connector of `connection` defines, such as a job id, at most 64 KiB. |

And these settings:

| Setting | Default | Meaning |
|---|---|---|
| `attach` | 2 min | How long the first pod follows the job before it detaches, up to an hour. `0` detaches right after the submit, for jobs known to be long. |
| `poll_interval` | 60 s | The wait after the first detached poll, 30 s to one day. |
| `max_poll_interval` | ten times the interval, at most a day | The wait doubles after each poll up to this cap. Set it to the interval for a fixed wait. The cap is the most the status can be out of date. |
| `timeout` | one day | How long the job may run from its first submit, at most 30 days; the task then cancels it and fails. |
| `cancel_on_stop` | `True` | Whether a stop or a timeout cancels the job. |
| `hold_pool_slot` | `False` | Keep the task's pool slot while it waits with no pod, so a pool limits the jobs running in the external system and not only the pods. |

Durations are whole seconds or a `timedelta`. The scheduling arguments of
any task (`retries`, `retry_delay`, `pool`, `trigger_rule`, ...) work as
usual.

## What the compiler checks

- `connection` names a managed connection, and the task declares only that
  one: the engine never receives the credentials of another.
- An `endpoint` is a path that starts with a single `/`. A full URL is
  refused, so a DAG cannot send the request to another host; a redirect or
  a status URL to another host is not followed either.
- `Authorization`, `Proxy-Authorization` and `Cookie` headers are refused:
  credentials come from the connection, never from the DAG.
- An `on_failure_callback` cannot run on a remote task, since the engine
  runs no Python. One inherited from `default_args` is refused with that
  reason; pass `on_failure_callback=None` on the task, or use an `alerts:`
  block in `dexaflow.yaml`.

## How it behaves

- **A retry reattaches.** The task keeps the job's handle in its task state
  store, so a retry after a lost pod polls the same job instead of
  submitting it again. If the pod is lost in the instant between the submit
  and that write, an idempotent connector (the system dedupes on a client
  token) still runs the job once; an at least once connector can run it
  twice. Each connector's page says which it is.
- **A clear starts over.** Clearing the task wipes the handle. The next run
  first cancels the earlier job when the system can find it by its tag,
  then submits a new one. If that search fails, the try fails instead of
  submitting a second job.
- **A stop cancels the job, with or without a pod.** A stop during a poke
  or the attach window cancels the job at once. A stop while the task
  waits with no pod records the cancellation, and a short cancel pod
  carries it out under the task's own connection; if the cancel keeps
  failing for an hour, the task instance shows the system's message. A
  pod deleted by Kubernetes (a preemption, a drain) never cancels: the
  retry reattaches instead.
- **Pokes are spread out.** Each wait is shortened by up to 20% at random
  and rounded down to a whole second, so the tasks of one run do not
  poke all at once, and a poke never comes later than the wait.
- **Many waiting tasks.** Each poke is a short pod, so waiting tasks cost
  pod creates, not the scheduler: pod creates a second = waiting tasks /
  mean wait (about 0.9 of the cap). The default backoff keeps a long job
  at one poke every ten minutes, so 10,000 waiting tasks start about 19
  pods a second, while a fixed one minute wait for the same tasks would
  need about 190, more than the dispatch client's 50 requests a second
  under the cluster profile. Once the scheduler side lands, it holds pokes
  to a budget, 5 a
  second per tenant and 20 for the installation by default
  (`engine.remote.poke_rate_per_tenant`, `engine.remote.poke_rate`): past
  it the waits stretch instead of crowding out other tasks. Register warns
  when a DAG's remote tasks, across `max_active_runs` runs (16 when
  unset), could start more than 5 poke pods a second. A DAG with many
  remote tasks should keep the default cap and run them on a warm pool.
- **A wait has an end.** With no `timeout` a job may run one day; the
  longest is 30 days, how long the task state store keeps the handle.
- **Results stay small.** The task returns the job id, its status, a link
  and the system's statistics as its XCom value, never the rows a query
  returns.
