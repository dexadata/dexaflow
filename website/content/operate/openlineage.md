---
title: "Sending OpenLineage events"
linkTitle: "OpenLineage"
weight: 76
description: >
  Post an OpenLineage RunEvent for each DAG run and task instance to
  OpenMetadata, Marquez or any OpenLineage HTTP endpoint.
---

Dexaflow can post [OpenLineage](https://openlineage.io/) events from the
control plane, with no plugin in the task image. It is off by default
([ADR 0059](/project/adrs/0059-openlineage-emission/)).

## What is sent

| When | Job | Event |
| --- | --- | --- |
| The scheduler starts a DAG run | `dag_id` | `START` |
| The scheduler settles the run | `dag_id` | `COMPLETE`, or `FAIL` with an `errorMessage` facet naming the failed tasks |
| Same moment, for each task instance of the run that ran | `dag_id.task_id` | `COMPLETE` for a success, `FAIL` for a failure |

- Every event carries the `processing_engine` run facet (Dexaflow and its
  version) and the `jobType` job facet (integration `DEXAFLOW`, `DAG` or
  `TASK`). A DAG run with a logical date carries `nominalTime`, from the logical
  date to the end of its data interval.
- The DAG run's OpenLineage run id is the run's id in Dexaflow. A task
  instance's is a UUID derived from the run, the task and the try, and its
  `parent` facet names the DAG run.
- A task that never ran (skipped, upstream failed, removed) has no event.
- Task events are sent when the run settles, with the settle time as their
  `eventTime`, and without a `START`: the scheduler learns a task's end from
  the run it settles.
- A run that a clear queues again sends a new `START` and end under the same
  run id.
- A task's `COMPLETE` event carries the datasets of the dbt run it made
  (see [dbt datasets](#dbt-datasets)). Every other event has empty `inputs`
  and `outputs`.

Events are queued and sent one at a time from a goroutine of the scheduler
leader, so a catalog that is slow or down never delays a run. When the queue
(4,096 events) is full, events are dropped. `dexaflow_lineage_events_total`
counts them by `result`: `sent`, `failed` (the endpoint answered an error or
could not be reached) and `dropped`. Events still queued when the leader stops
get one `lineage.timeout` to go out. A failed event is not retried.

## dbt datasets

A dbt task that succeeds reports the tables and views its run read and wrote,
and its `COMPLETE` event lists them as `inputs` and `outputs`.

- They come from the run itself: after the task's process exits 0, the agent
  reads `run_results.json` and `manifest.json` from the run's
  `DBT_TARGET_PATH`. So the names carry the database and schema the task's
  profile wrote to in the pod, not the ones of the machine that compiled the
  DAG.
- Outputs are the seeds, snapshots and models (not ephemeral ones) whose
  result is `success`. Inputs are their parents, sources included, reached
  through ephemeral models. A relation the same task wrote is an output only.
  Tests add nothing.
- The namespace comes from the task's managed connection (`dbt.connection` in
  `dexaflow.yaml`): its host and port, its Snowflake account or its DuckDB
  file, never a credential. Names follow the
  [OpenLineage naming conventions](https://openlineage.io/docs/spec/naming)
  for Postgres, Redshift, Trino, MySQL, Snowflake, BigQuery (namespace
  `bigquery`, as the Airflow provider and `openlineage-dbt` write it),
  Databricks and DuckDB. A dataset that cannot be named that way, such as one
  of another adapter or of a project that brings its own `profiles.yml` (only
  the adapter is known then), is left out rather than sent under a name no
  catalog matches.
- The agent stores the list as the task's `_lineage` XCom, next to
  `_extra_links`, at most 1,000 inputs and 1,000 outputs, and the emitter
  reads it when the run settles. It shows in the task's XCom tab. Reading it
  is best effort: a dbt task never fails because of it.
- A failed task's event carries no datasets, and nor does a task whose XCom
  expired before the run settled. A retry that resumes a fused group with
  `dbt retry` reports only the nodes that retry ran.
- A task can write its own `_lineage` XCom through `xcom_push`. It then
  claims datasets for its own events only, never for another task.

## Configuration

```yaml
lineage:
  enabled: true
  url: http://openmetadata:8585/api/v1/openlineage/lineage
  api_key: ${OM_BOT_TOKEN}   # sent as a bearer token
  namespace: dexaflow
  timeout: 5s
```

The same settings as environment variables are `DEXAFLOW_LINEAGE_ENABLED`,
`DEXAFLOW_LINEAGE_URL`, `DEXAFLOW_LINEAGE_API_KEY`,
`DEXAFLOW_LINEAGE_NAMESPACE` and `DEXAFLOW_LINEAGE_TIMEOUT`. The chart has no
values for them yet: set them through `extraEnv`, the API key from a Secret.
See [the configuration reference](/reference/configuration/#openlineage-lineage).

### OpenMetadata

- The endpoint is `POST /api/v1/openlineage/lineage` on the OpenMetadata
  server (port 8585 by default).
- `api_key` is the token of a bot whose policy grants `EditLineage`.
- OpenMetadata's OpenLineage settings keep only `COMPLETE` events by default
  (`eventTypeFilter`). That is enough for the run and task ends above; widen
  it to see `START` and `FAIL`.
- OpenMetadata attaches lineage to tables it already catalogues, matching
  the dataset namespace through `namespaceToServiceMapping`. Map each
  warehouse namespace Dexaflow sends (for example
  `postgres://warehouse:5432`) to the database service that catalogues it, or
  the datasets of dbt tasks match nothing.

### Marquez

Point `url` at `http://marquez:5000/api/v1/lineage`. Marquez stores every
event type.

## Limits

- One install sends every tenant's events to one namespace. Two tenants with
  the same `dag_id` share the job name there.
- No retry and no persistence: an event that fails, or that is dropped, is not
  sent again.
- Only the scheduler emits. A run whose state is set by hand through the API or
  the UI sends no end event, and its tasks send none either.
