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
> tasks; no remote connector ships yet, so the engine cannot run one.

A remote task hands work to another system and waits for it: a statement
in a warehouse, a request to an HTTP API that runs the work later, or a
job on a platform such as Databricks. It submits the work, then follows it
from short pokes. Between two pokes the task waits in `up_for_reschedule`
with no pod, so a one hour query costs a few seconds of pod time instead
of a pod for the hour.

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
| `poll_interval` | 60 s | The wait after the first poll, 5 s to one day. |
| `max_poll_interval` | the interval | The wait doubles after each poll up to this cap. |
| `timeout` | none | How long the job may run from its first submit; the task then cancels it and fails. |
| `cancel_on_stop` | `True` | Whether a stop during a poke cancels the job. |

Durations are whole seconds or a `timedelta`. The scheduling arguments of
any task (`retries`, `retry_delay`, `pool`, `trigger_rule`, ...) work as
usual.

## What the compiler checks

- `connection` names a managed connection, and the task declares only that
  one: the engine never receives the credentials of another.
- An `endpoint` is a path that starts with a single `/`. A full URL is
  refused, so a DAG cannot send the request to another host.
- `Authorization`, `Proxy-Authorization` and `Cookie` headers are refused:
  credentials come from the connection, never from the DAG.
- An `on_failure_callback` cannot run on a remote task, since the engine
  runs no Python. One inherited from `default_args` is refused with that
  reason; pass `on_failure_callback=None` on the task, or use an `alerts:`
  block in `dexaflow.yaml`.

## How it behaves

- **A retry reattaches.** The task keeps the job's handle in its task state
  store, so a retry after a lost pod polls the same job instead of
  submitting it again.
- **A clear starts over.** Clearing the task wipes the handle. The next run
  first cancels the earlier job when the system can find it by its tag,
  then submits a new one.
- **A stop while the task waits does not cancel the job yet.** There is no
  pod to receive it. Clear the task, or cancel the job in the system.
