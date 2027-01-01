---
# --- AUTO redirect aliases (build_redirects.py): do not edit by hand ---
aliases:
  - /airflow-operators.html
# --- end AUTO redirect aliases ---
title: "Airflow operators & sensors"
linkTitle: "Operators & sensors"
weight: 20
description: Use Airflow operators and sensors from your DAGs on Dexaflow.
---

Dexaflow runs **any Apache Airflow operator or sensor** that does not need the
Airflow metadata database (`BigQueryInsertJobOperator`, `S3KeySensor`,
`SnowflakeOperator`, the ~1,500 operators across the provider ecosystem; see the
[exceptions](#operators-that-need-the-airflow-metadata-database)) without re-implementing a single one. It does this by keeping the
**pod-per-task** execution model and instantiating the real Airflow class inside
the task container, driven by a thin Go control plane and a small Python runtime.

This page documents how that integration works end to end, and every behaviour
the Python runtime gives an operator: connection resolution, the run context
(`{{ ds }}`, `{{ var.value.X }}`, params, data interval), XCom chaining between
tasks, multi-key XCom, and the **Open in …** UI extra-links. The design rationale
lives in [ADR 0040](/project/adrs/0040-airflow-operator-support/); this page is the
operator's-eye view.

## High-level architecture

The same Airflow SDK is touched at **two** points, for two different reasons:

- **At compile time**, a *structural shim* ([ADR 0024](/project/adrs/0024-dag-parsing-structural-shim/))
  imports the user's `dag.py` to capture the graph: without a scheduler, a
  database, or really running anything. It records each operator's **dotted class
  path** and its constructor arguments into `dag.json`.
- **At run time**, inside the task pod, the **real** Airflow SDK is imported and
  the operator is *actually executed*: `import_string(class)(**args).execute(context)`.

The Go control plane never imports Airflow. It speaks the Airflow-compatible
`/api/v2/` API and orchestrates pods; all Python lives at the two edges.

```mermaid
flowchart TB
  subgraph Dev["Author / CI"]
    DAG["dag.py<br/>(BigQueryInsertJobOperator, S3KeySensor, @task, bash…)"]
    SHIM["parser structural shim<br/>(_generic.py meta-path finder)<br/>captures __leoflow_operator_class__ + args"]
    DJ["dag.json<br/>type=airflow_operator<br/>operator_class + args"]
    DAG -->|dexaflow compile| SHIM --> DJ
  end

  DJ -->|dexaflow push| API

  subgraph CP["Control plane (Go): no Airflow import"]
    API["HTTP API /api/v2 + /ui"]
    SCH["Scheduler"]
    STORE["agent_store<br/>resolves DagRun → TaskSpec"]
    API --- SCH --- STORE
  end

  STORE -->|"gRPC GetTaskSpec<br/>(agentrpc TaskSpec)"| AGENT

  subgraph POD["Task pod (DAG image)"]
    AGENT["dexaflow-agent (Go, PID 1)<br/>buildEnv: stamps DEXAFLOW_* / AIRFLOW_* env<br/>BuildCommand: picks the command for the task kind"]
    RT["leoflow_runtime (Python)<br/>run / run_operator / run_bash"]
    SDK["Apache Airflow SDK<br/>import_string(class)(**args).execute(context)"]
    AGENT -->|"argv + env"| RT --> SDK
  end

  SDK -.->|"return_value, _extra_links,<br/>custom XCom keys (files)"| AGENT
  AGENT -->|"gRPC PushXCom / SetExtraLinks"| STORE
```

### The dispatch decision

`dag.json` carries a task `type`. The agent's `BuildCommand`
(`internal/agent/command.go`) maps that task kind to the command it starts, the Python runtime or plain bash:

| `type` | argv | What runs |
|---|---|---|
| `python` | `python -m leoflow_runtime <module:callable>` | a `@task` / `PythonOperator` callable |
| `airflow_operator` | `python -m leoflow_runtime --operator <dotted.class>` | a captured provider operator/sensor (ADR 0040) |
| `bash` (plain) | `bash -c <cmd>` | a shell command, no Python needed |
| `bash` (templated) | `python -m leoflow_runtime --bash <cmd>` | shell command after Jinja rendering (the command, an `env` value or `cwd`) |
| ~~`http_api`~~ | *(removed: ADR 0047/0048; HttpOperator now runs in a pod as `airflow_operator`)* | - |

Only classes the shim actually captured carry the `__leoflow_operator_class__`
marker, so the compiler routes them to `airflow_operator`; everything else stays
on its native fast path. This ordering matters: the class marker is checked
**before** the Bash/Http/Python name-substring heuristic, so an operator whose
name happens to contain "Http" is not mis-routed.

## The agent ⇄ Python runtime contract

The Go agent and the Python runtime communicate entirely through **environment
variables and small files**: there is no shared Airflow object. The agent's
`buildEnv` stamps the env; the runtime reads it. This is the integration's spine.

| Env var | Set by | Read by | Purpose |
|---|---|---|---|
| `DEXAFLOW_OPERATOR_ARGS` | agent | `run_operator` | JSON of the operator's constructor args |
| `DEXAFLOW_CALL_ARGS_JSON` | agent | `_resolve_kwargs` | literal args written at a `@task(...)` call (#115) |
| `DEXAFLOW_XCOM_<PARAM>` | agent | `_resolve_kwargs` / `_merge_operator_xcom` | one upstream task's `return_value`, keyed by param |
| `DEXAFLOW_XCOMFILE_<PARAM>` | agent | `leoflow_runtime.xcom.read_raw` | the path of a file with that value, when it is over 96 KiB (#2455) |
| `DEXAFLOW_UPSTREAM_XCOM` | agent | `_load_xcom_by_task` | map of `{task_id: value}` for `ti.xcom_pull` |
| `DEXAFLOW_UPSTREAM_XCOM_FILE` | agent | `_load_xcom_by_task` | the path of a file with the whole map, when it is over 96 KiB (#2455) |
| `DEXAFLOW_UPSTREAM_TASK_IDS` / `_XCOM_OMITTED` | agent | `_StandaloneTaskInstance` | the ancestors, and those left out of the map in the environment (#2452, #2566) |
| `DEXAFLOW_TASK_ID` / `_DAG_ID` / `_RUN_ID` / `_TRY_NUMBER` | agent | context + ti shim | run identity |
| `DEXAFLOW_TS` / `DEXAFLOW_DS` | agent | `_operator_context` | logical date as ISO timestamp / `YYYY-MM-DD` |
| `DEXAFLOW_DATA_INTERVAL_START` / `_END` | agent | `_operator_context` | the run's data interval |
| `DEXAFLOW_PARAMS` | agent | `_operator_context` | JSON of DAG/run params (#148) |
| `AIRFLOW_VAR_<KEY>` | agent | Airflow env-secrets backend | a Variable, resolved by `{{ var.value.X }}` / `Variable.get` |
| `AIRFLOW_CONN_<ID>` | agent | Airflow env-secrets backend | a Connection URI, resolved by hooks / `{{ conn.X }}` |
| `DEXAFLOW_RETURN_VALUE_PATH` | agent | `_write_return` | file the runtime writes the task's `return_value` to |
| `DEXAFLOW_EXTRA_LINKS_PATH` | agent | `_write_extra_links` | file for computed UI extra-links |
| `DEXAFLOW_PUSHES_PATH` | agent | `_write_xcom_pushes` | file for custom-keyed `ti.xcom_push` values |

{{% alert title="The `DEXAFLOW_XCOM_` prefix is reserved" color="warning" %}}
`_merge_operator_xcom` consumes **every** env var named `DEXAFLOW_XCOM_<…>` as
an operator constructor kwarg. Any new channel between the agent and the Python runtime must
**not** start with that prefix or it gets silently swallowed as an argument.
Two bugs were caused by exactly this (`DEXAFLOW_XCOM_BY_TASK` and
`DEXAFLOW_XCOM_PUSHES_PATH`), which is why those channels are now named
`DEXAFLOW_UPSTREAM_XCOM` and `DEXAFLOW_PUSHES_PATH`. Both were caught by live
end-to-end runs, not unit tests with fakes.
{{% /alert %}}

## Features

### Generic operators & sensors

The runtime's `run_operator(class, args)` does what Airflow's scheduler would do
for a synchronous task, minus the database:

```text
cls = import_string(operator_class)        # the real provider class
op  = cls(task_id=…, **merged_args)         # constructed with the captured args
op.render_template_fields(context)          # Jinja on template_fields ({{ ds }} etc.)
op.execute(context)                         # the actual work
```

A template field that fails to render fails the attempt before `execute()`, as on
Airflow: the task log names the field and carries the Jinja error, for example
`template field 'sql' of BigQueryInsertJobOperator failed to render:
UndefinedError: 'nope' is undefined`. The attempt then retries or fails like any
other failure, and the task's `on_failure_callback` runs on its last attempt.
Before 0.5.5 the error was logged and the operator ran with the raw `{{ ... }}`
text ([ADR 0084](/project/adrs/0084-template-render-errors-fail-the-task/)).

Poke-mode **sensors** run on the same path: `execute()` drives the poke loop
standalone; a timeout raises `AirflowSensorTimeout`, which fails the task at
once without spending its retries, as on Airflow (from 0.6.4; before, it was
retried like any other failure). The operator's connection comes from
`AIRFLOW_CONN_<ID>`, the same env-secrets mechanism the connectors work already
delivers, so no Airflow metadata DB is involved.

### Sensors that run your function

From 0.6.1, `PythonSensor` and `@task.sensor` compile. The function is the poke:
it returns a bool, or a `PokeReturnValue` whose `xcom_value` becomes the task's
return value. Both run as the standard provider's `PythonSensor` in the task pod,
so `poke_interval`, `timeout` and `mode="reschedule"` behave as on Airflow.

```python
from datetime import timedelta

from airflow.providers.standard.sensors.python import PythonSensor
from airflow.sdk import DAG, PokeReturnValue, task


def table_ready(table):
    return table_has_rows(table)


@task.sensor(poke_interval=60, timeout=3600, mode="reschedule")
def landed(path: str) -> PokeReturnValue:
    return PokeReturnValue(is_done=file_exists(path), xcom_value=path)


with DAG("orders"):
    wait = PythonSensor(task_id="wait", python_callable=table_ready,
                        op_kwargs={"table": "orders"},
                        poke_interval=timedelta(minutes=2), mode="reschedule")
    wait >> landed("gs://bucket/orders/_SUCCESS")
```

The function itself is not stored in `dag.json`: the runtime imports `dag.py` in
the task pod and reads it off the task, as it does for `on_failure_callback`.
The arguments of a `@task.sensor` call must be plain values; to use an upstream
task's output, pull it inside the function with `ti.xcom_pull(task_ids=...)`.

A `timedelta` argument of any operator or sensor (`poke_interval`, `timeout`,
a `timedelta` inside a list or dict) is carried as
a number of seconds and rebuilt before the operator is built. A `datetime` is
still refused at compile.

### Connections & variables

Connections and Variables are delivered as `AIRFLOW_CONN_<ID>` and
`AIRFLOW_VAR_<KEY>` env vars and resolved by Airflow's **native env-secrets
backend**: exactly as they resolve for a hook inside a `@task`. In templates,
`{{ var.value.X }}` and `{{ conn.X }}` resolve through accessors the runtime wires
up in `_secrets_accessors` (preferring `airflow.sdk.execution_time.context`, with
a fallback for older SDKs).

### The full run context

`_operator_context()` builds the dict passed to `execute()` and to templating, so
operators and native tasks see the same macros Airflow exposes:

`ds`, `ds_nodash`, `ts`, `ts_nodash`, `ts_nodash_with_tz`, `logical_date`,
`run_id`, `task_instance`/`ti`, `task_instance_key_str`, `try_number`, `task`,
`dag`, `dag_run`, `data_interval_start`, `data_interval_end`, `params`,
`macros`, `var`, `conn`, and `exception` in an `on_failure_callback`.

`logical_date` is the run's logical date as a timezone-aware `datetime`, or
`None` on a run without one. `data_interval_start` and `data_interval_end` are
both the logical date, Airflow 3's default for a cron schedule
(`CronTriggerTimetable`), on scheduled, catchup and manual runs alike. Before
0.5.11 no run stored them and a task saw `None` for both
([#2446](https://github.com/dexadata/dexaflow/issues/2446)). `ds_nodash`, `ts_nodash` and `ts_nodash_with_tz`
are derived from it in the Task SDK's formats (`20260614`, `20260614T053000`,
`20260614T053000+0000`) and, as on Airflow, are absent on a run without a
logical date. `macros` is the Task SDK's macros module
(`{{ macros.ds_add(ds, 1) }}`, `{{ macros.ds_format(...) }}`, `macros.datetime`,
`macros.timedelta`); in an image without the Task SDK the runtime supplies
`ds_add`, `ds_format` and the same standard modules itself.

`dag_run` carries `dag_id`, `run_id`, `logical_date`, `data_interval_start`,
`data_interval_end`, `run_type` (the Task SDK's values: `manual`, `scheduled`,
`backfill`, `asset_triggered`), `conf`, the run's conf alone, `start_date` (when
the run started), `run_after` (when the run became due: the end of its data
interval, so the logical date), `state` (`running` while its tasks run) and
`end_date` (`None`, as on any running run). `conf` is not
`params`: it holds what the run was triggered with, without the param
defaults that `params` layers under it. Before 0.5.11 `dag_run` had no
`start_date` or `run_after`, so `BigQueryInsertJobOperator`,
`GCSToBigQueryOperator` and `BigQueryToGCSOperator`, which name their job from
`start_date`, failed before submitting it
([#2473](https://github.com/dexadata/dexaflow/issues/2473),
[#2474](https://github.com/dexadata/dexaflow/issues/2474)). On an operator run `task` is the
operator itself; on a `@task` or bash task, and for `dag` everywhere, the
runtime holds no Airflow object, so `task` and `dag` carry their ids
(`{{ task.task_id }}`, `{{ dag.dag_id }}`) and nothing else.

`ti` carries, besides its ids, `try_number`, `max_tries` (Airflow's value:
the retries on top of the first try, so `try_number <= max_tries` means a
retry follows) and the XCom methods: `log_url` (the UI page of this try's log, built from the control
plane's [`server.public_url`](/reference/configuration/); an empty string when
it is not set), `hostname` (the pod), `operator` (the operator's class name on
an operator run), `start_date` (when the attempt started), and `state`,
`end_date` and `duration`, which an `on_failure_callback` reads as `failed`,
the end of the attempt and its length in seconds. Before 0.6.1 none of these
was there, so a callback that formatted `ti.log_url` into its alert raised
and the alert was not sent
([#2565](https://github.com/dexadata/dexaflow/issues/2565)).

The context objects carry only what the agent delivers. An attribute they
lack, such as `dag_run.clear_number` or `ti.queue`, raises an
`AttributeError` that names it and says Dexaflow does not provide it, instead
of a bare error deep inside a provider. These Task SDK keys are not provided,
because the task pod has no data for them: `prev_data_interval_start_success`,
`prev_data_interval_end_success`, `prev_start_date_success`,
`prev_end_date_success` (the previous successful run),
`task_reschedule_count`, the asset keys (`inlets`, `outlets`, `inlet_events`,
`outlet_events`, `triggering_asset_events`, `asset_state_store`),
`expanded_ti_count`, `reason` and `test_mode`. `partition_key`,
`partition_date` and `map_index_template` are provided and hold `None`, as on
an Airflow run without partitions and a task without a map index template.
A template that names one renders it as an empty string (an
empty quoted argument in a bash command). `dag_run` does not carry
`clear_number`, `note`, `triggering_user_name`, `consumed_asset_events`,
`partition_key`, `partition_date` or `team_name`. The
runtime's tests compare these lists, and the task instance's, with the pinned
Task SDK, so a Task SDK upgrade that adds a key or a field fails until it is
provided or listed
([#1843](https://github.com/dexadata/dexaflow/issues/1843),
[#2474](https://github.com/dexadata/dexaflow/issues/2474)).

### Context environment variables

Every task process, whatever its type, has the `AIRFLOW_CTX_*` variables the
Task SDK's task runner exports before `execute()`, so code and bash commands
that read the run's identity from the environment work as on Airflow:

| Variable | Value |
|---|---|
| `AIRFLOW_CTX_DAG_ID` | the DAG id |
| `AIRFLOW_CTX_TASK_ID` | the task id |
| `AIRFLOW_CTX_DAG_RUN_ID` | the run id the UI shows (`manual__...`, `scheduled__...`) |
| `AIRFLOW_CTX_LOGICAL_DATE` | the logical date in Python's `isoformat()` (`2026-12-24T00:00:00+00:00`), absent on a run without one |
| `AIRFLOW_CTX_TRY_NUMBER` | the attempt's try number |
| `AIRFLOW_CTX_DAG_OWNER` | the DAG's `owner`, or `airflow` when it names none |

`AIRFLOW_CTX_DAG_EMAIL` is never set: a DAG spec carries no e-mail. Before
0.6.5 none of these was set and a task found only the `LEOFLOW_*` variables
([#2905](https://github.com/dexadata/dexaflow/issues/2905)).

### The task state store

`context["task_state_store"]` is Airflow 3.3's task state store: JSON values a
task keeps across its retries, wiped when the task instance is cleared
([ADR 0124](/project/adrs/0124-task-state-store/),
[#2854](https://github.com/dexadata/dexaflow/issues/2854)). Operators built on
the Task SDK's `ResumableJobMixin`, such as `BigQueryInsertJobOperator`, keep
the id of the job they submitted there, and their next try reattaches to the
job instead of submitting it again. A task can use it directly:

```python
from datetime import timedelta

store = context["task_state_store"]
job_id = store.get("job_id")
if job_id is None:
    job_id = submit()
    store.set("job_id", job_id, retention=timedelta(days=1))
```

`get(key, default=None)`, `set(key, value, *, retention=None)`, `delete(key)`
and `clear()` behave as in the Task SDK. A key set without `retention` expires
after `retention.task_state_store_days` (30 days); `NEVER_EXPIRE` keeps it
until a clear. A value is at most 64 KiB of JSON, `None` is refused, and a
task instance holds at most 100 keys. Only the attempt that is running may
write; a try that a retry or a clear superseded gets an error. A DAG-level
callback has no state store. The API lists, reads and deletes the keys under
`.../taskInstances/{task_id}/state-store`.

`params` (#148) are layered as in Airflow: the DAG's declared param defaults,
then the task's own `params=`, then the run's `conf`, each winning per key. The
control plane resolves them when the agent fetches the task spec and serializes
them into `DEXAFLOW_PARAMS`, and the runtime merges the operator's `params=`
under them before rendering, so `{{ params.x }}` sees task params too (#1841,
#1844). A `BashOperator`'s and a `@task`'s own `params=` are captured by the
compiler as the task's `params` in `dag.json` and layered the same way (#1843).
The data interval, logical date, run conf, run type, start, due time and state
ride through the gRPC `TaskSpec` (proto fields `logical_date`,
`data_interval_start/end`, `params_json`, `run_conf_json`, `run_type`,
`run_start_date`, `run_after`, `run_state`).

### XCom chaining between tasks: like Airflow

Tasks pass data the Airflow way: `value = ti.xcom_pull(task_ids="upstream")`,
in a provider operator and in a `PythonOperator` or `@task` callable alike.
There is no live TaskInstance in a standalone pod, so the runtime supplies
`_StandaloneTaskInstance`, whose `xcom_pull` resolves from the
`{task_id: value}` map the agent delivered in `DEXAFLOW_UPSTREAM_XCOM`, and whose
`xcom_push(key, value)` captures custom keys for shipping back.

`ti.xcom_pull` serves the return value of any ancestor of the task in the same
run: its upstream tasks and, since 0.6.1, the tasks they depend on in turn
([#2566](https://github.com/dexadata/dexaflow/issues/2566)), so in
`run >> check >> report`, `report` can pull what `run` returned. An ancestor
that returned nothing pulls as `None` (or the `default=` you pass), as on
Airflow, and so does a pull from the task itself.

A `key=` other than `return_value` works as on Airflow from 1.0
([#3110](https://github.com/dexadata/dexaflow/issues/3110)): the agent
delivers every key the task's ancestors pushed (with `ti.xcom_push`, or one
per item with `multiple_outputs`), and a key an ancestor never pushed pulls as
`None` (or the `default=`). The agent stores a task's pushes when it
succeeds, so the keys of an ancestor that failed, or that was skipped after it
started, are not delivered and pulling one raises. XCom carries no map index,
so a key of a mapped upstream pulls as one value, where Airflow returns one per
instance, as a mapped upstream's return value already does.

Anything else raises `XComNotDeliveredError` naming the task and the fix,
where it used to return `None` and let the task run on with the wrong data
([#2452](https://github.com/dexadata/dexaflow/issues/2452)):

- a task that is not an ancestor of this one (a sibling branch, which may
  still be running): add the edge (`a >> b`);
- a key of an ancestor that did not succeed, or a key pulled with an agent or
  control plane older than 1.0: return the value from the upstream instead;
- `dag_id=` of another DAG: share the value through storage both DAGs read.

A task with `multiple_outputs=True` (or a `@task` whose return annotation is
a `dict`) stores each item of the dict it returns under its own key, besides
the whole dict as `return_value`, as Airflow does, so the XCom tab lists one
entry per item. The result must then be a dict with string keys, or the task
fails with Airflow's `TypeError` ([#3110](https://github.com/dexadata/dexaflow/issues/3110)).
A downstream task pulls them with `ti.xcom_pull(task_ids=..., key="left")`;
indexing the output (`result["left"]`) is still refused at compile.

An upstream value too large for the environment (over 96 KiB, where Linux
caps one variable at 128 KiB) reaches the task through a file in its
per-attempt scratch from 0.5.12, for a bound argument and for
`ti.xcom_pull` alike ([#2455](https://github.com/dexadata/dexaflow/issues/2455)).
A task image built with an older runtime does not read that file: rebuild it
with `dexaflow build`.

On the control-plane side, the agent only delivers an upstream's value when the
task actually declares the dependency: `FetchXCom` is guarded by the task's
`depends_on` list (a real cross-task fetch that the k3d e2e (not the unit tests)
first exercised).

For TaskFlow `@task` callables, `_resolve_kwargs` injects this same context into
named parameters and a `**context` catch-all, with precedence
**call-args / XCom > context**, so `def f(x, ds=None, **context)` gets the upstream
value for `x`, the macro for `ds`, and everything else via `context`.

The literal arguments of a `@task` call and a `PythonOperator`'s `op_args` and
`op_kwargs` are Jinja templates, as on Airflow:
`PythonOperator(op_kwargs={"day": "{{ ds }}"})` calls the function with the
date, and so does `load(day="{{ ds }}")`. Strings are rendered inside lists and
dicts too, and a rendered value is a string. A value that cannot render fails
the attempt before the call, with the argument and the Jinja error in the task
log ([ADR 0084](/project/adrs/0084-template-render-errors-fail-the-task/)).
Before 0.5.11 the function received the raw `{{ ds }}` text
([#2447](https://github.com/dexadata/dexaflow/issues/2447)).

### Multi-key XCom

Beyond the single `return_value`, an operator (or a `@task` via `**context`) can
`ti.xcom_push(key="row_count", value=7)`. The runtime collects these in the ti
shim's `pushed` dict and writes them to `DEXAFLOW_PUSHES_PATH`; the agent reads that
file and publishes each as an individual XCom. This gives native tasks the same
multi-key XCom that operators emit.

### Stopping a task calls `on_kill`

When a task is stopped while its operator runs (its pod is deleted or
preempted, its `execution_timeout` fires, or it is marked failed or cleared),
the operator's `on_kill` runs before the task ends, as on Airflow. An
operator that started a job elsewhere uses it to cancel that job: a BigQuery
or Dataproc job, a Databricks or EMR run, a dbt Cloud job, the pod of a
KubernetesPodOperator. The agent sends the task SIGTERM and gives it a grace
(10 s by default, the pod's `termination_grace_period_seconds` less 20 s when
the DAG declares one) before it kills what is left
([ADR 0123](/project/adrs/0123-a-stopped-task-gets-sigterm-and-a-grace/),
[#2854](https://github.com/dexadata/dexaflow/issues/2854)). A task killed
from outside without a SIGTERM (out of memory, a node lost) gets no
`on_kill`. On a Spot node the preemption gives the pod about 15 s on GKE,
so keep the default grace there rather than declaring a long termination
grace.

### Extra-links (the "Open in BigQuery" buttons)

Airflow operators expose `operator_extra_links`: the deep-link buttons in the UI
(open the BigQuery job, the EMR step, the Dataflow graph). The runtime reproduces
them generically by calling Airflow's own `link.get_link(operator, ti_key)`, which
reads values the operator stashed via `BaseXCom.get_value`. The runtime bridges
that lookup to the captured pushes (`_generic_link_url`), with a templated URL
fallback (`_format_link_url`) for older link styles. Computed links are written to
`DEXAFLOW_EXTRA_LINKS_PATH`; the agent ships them as the reserved `_extra_links`
XCom, and the API serves them from the resource's `/links` action so the Airflow
UI renders the buttons.

### Native parity matrix

The new capabilities were standardized so native task types get them too, without
changing existing behaviour:

| Capability | `@task` / python | `bash` | `airflow_operator` |
|---|:---:|:---:|:---:|
| Connections / Variables (`AIRFLOW_CONN/VAR_*`) | ✅ | ✅ (env) | ✅ |
| Run context (`ds`, `ts`, `data_interval`, `run_id`) | ✅ | ✅ via `{{ }}` + env | ✅ |
| `params` (#148) | ✅ | ✅ via `{{ }}` | ✅ |
| XCom chaining (`ti.xcom_pull`) | ✅ | ✅ the last line of output is the return value | ✅ |
| Multi-key `ti.xcom_push` | ✅ | n/a | ✅ |
| Operator extra-links | n/a | n/a | ✅ |

`bash` gets the context through Jinja rendering of the command (`{{ ds }}`,
`{{ var.value.X }}`, `{{ params.region }}`) when the command contains `{{`: a
plain command stays a direct `bash -c` so bash-only images need no Python. A
templated command that cannot render (a Jinja error, an expression the sandbox
refuses, or an image without Jinja2) fails the attempt without running anything,
with the error in the task log; the raw template text never reaches the shell
([ADR 0084](/project/adrs/0084-template-render-errors-fail-the-task/)). The base
image ships Jinja2 with the Task SDK. Every
interpolated **value** is shell-quoted (`shlex.quote`) before exec, so a `params`
value from an untrusted `conf` cannot inject shell: write interpolations unquoted
(`--name {{ params.x }}`, not `--name "{{ params.x }}"`). See
[DAG authoring](/author-dags/dag-authoring/) (issue #489).

> **Security: the auto-quoting is the native `bash` path only.** A captured
> provider operator (`airflow_operator`) renders its `template_fields` with
> Airflow's own Jinja, exactly as upstream Airflow does: Dexaflow does **not**
> (and cannot, without breaking non-shell operators and Airflow parity) inject
> `shlex.quote` into that render. So if you use a provider operator that executes
> a shell (e.g. a `BashOperator`) and template an **untrusted** value into a
> shell field, `params`/`conf` supplied by anyone with `execute:dag`, the same
> rules as upstream Airflow apply: quote it yourself, or, preferably, pass the
> value through the environment (`$AIRFLOW_VAR_*`, `$AIRFLOW_CONN_*`, an env kwarg)
> instead of rendering it into the command string. Trusted, author-written
> template structure is fine; untrusted interpolated values are the hazard.

### BashOperator and @task.bash

A `BashOperator`, and a `@task.bash` function, behave as Airflow's operator
does around its command
([#2996](https://github.com/dexadata/dexaflow/issues/2996)):

| Argument | On Dexaflow |
|---|---|
| return value | The command's stderr goes to its stdout, one stream, as on Airflow, so its log lines show at the info level in the order it wrote them. The last line, with its trailing whitespace removed, is the task's `return_value` XCom: `bash_task.output`, `ti.xcom_pull(task_ids="bash_task")` and `{{ ti.xcom_pull(...) }}` downstream get it. A command that prints nothing pushes the empty string. A failed or skipped task pushes nothing. For `@task.bash` it is the last line of the command, not of the function's own prints. |
| `do_xcom_push=False` | No return value is stored, on this and on every other task kind. |
| `skip_on_exit_code` | Default `99`: a command that exits 99 leaves the task skipped. An int, any container of ints, or `None` (every non-zero exit fails). A listed code skips even when it is 0, as on Airflow. |
| `env` | Replaces the task's environment, as on Airflow: only the `AIRFLOW_CTX_*` variables stay (once the task has them, [#2905](https://github.com/dexadata/dexaflow/issues/2905)), so `PATH`, the `AIRFLOW_CONN_*` and `AIRFLOW_VAR_*` variables and the `env:` of `dexaflow.yaml` are not inherited. `env={}` runs with none of them. Values may be templates; they are rendered but not shell quoted. An upstream task's output cannot be a value: use `{{ ti.xcom_pull(...) }}` in it. The values are stored in dag.json like the command, so a secret belongs in a connection or a variable read by a template; `env={**os.environ, ...}`, which would store the compiling machine's environment, is refused: pass your own variables with `append_env=True`. |
| `append_env=True` | Adds `env` to the task's environment instead. Without `env` it changes nothing, as on Airflow. |
| `cwd` | The directory the command runs in; it may be a template. A relative path starts from the task's own directory. One that does not exist, or is not a directory, fails the task with Airflow's message, and that failure, like a template that does not render, never skips: only the command's own exit code is matched against `skip_on_exit_code`. Without it the command runs where every task of the image runs (Airflow uses a fresh temporary directory). |
| `output_processor` | Transforms the last line before the push. The runtime imports the DAG file after the command succeeds and calls it, so it needs the Python runtime in the image; an error in it fails the task. |
| `output_encoding` | Only UTF-8 (and its aliases): Dexaflow reads task output as UTF-8, and bytes that are not are kept as `\xNN`, as Airflow's `errors="backslashreplace"` does. Another codec is refused at compile. |

Each of these may come from the DAG's `default_args`, as on Airflow. A value
Dexaflow cannot carry (an `env` value that is not a string, a `cwd` that is
not a string) is refused at compile with the argument's name. EmptyOperator and
ExternalTaskMarker run `true` and push nothing.

The agent keeps the last line from the stream it already reads, so a plain
command still needs no Python. A dag.json compiled before #2996 has no `bash`
entry: its bash tasks keep the earlier behavior (no return value, and exit 99
fails) until the DAG is compiled again. A templated command, or a `@task.bash`
function, in an image whose runtime predates the agent pushes no return value
and does not skip, and its log says so.

### LatestOnlyOperator, answered by the scheduler

`LatestOnlyOperator` from `airflow.providers.standard.operators.latest_only`
compiles to a `latest_only` task that the scheduler answers itself, from the
run and the DAG's schedule: no pod starts and no code of yours runs
([#2348](https://github.com/dexadata/dexaflow/issues/2348)). Once its upstream
tasks are done, it succeeds at once and decides as Airflow's operator does:

| Run | Direct downstream tasks |
| --- | --- |
| Manual (triggered from the UI, the CLI or the API) | run |
| Scheduled, and now is before the DAG's next scheduled slot | run |
| Scheduled catch-up of an older slot, whose next slot has already passed | skipped |
| DAG with no schedule, `@once`, or no next slot | run |

A skipped child skips its own downstream by trigger rule, as with any
[branch](/author-dags/dag-authoring/): a task with `trigger_rule="all_done"` or
`"none_failed"` still runs. Clearing a skipped child alone keeps it skipped,
because the decision the operator stored applies again; clear the
`LatestOnlyOperator` task too to decide again.

```python
from datetime import datetime

from airflow.providers.standard.operators.latest_only import LatestOnlyOperator
from airflow.sdk import DAG, task


@task
def notify_downstream():
    print("published")


with DAG("publish_daily", schedule="@daily", catchup=True,
         start_date=datetime(2026, 1, 1)):
    LatestOnlyOperator(task_id="latest_only") >> notify_downstream()
```

Only the class itself is supported: a subclass may override its decision,
which nothing would run, so the compiler refuses it.

### BranchDateTimeOperator and BranchDayOfWeekOperator, decided by the scheduler

`BranchDateTimeOperator` from `airflow.providers.standard.operators.datetime`
and `BranchDayOfWeekOperator` from `airflow.providers.standard.operators.weekday`
compile to a `time_branch` task that the scheduler decides itself: no pod
starts and no code of yours runs
([#2349](https://github.com/dexadata/dexaflow/issues/2349)). Once its upstream
tasks are done, it succeeds at once, follows `follow_task_ids_if_true` or
`follow_task_ids_if_false`, and skips its other direct downstream tasks, as
Airflow's operators do:

| Operator | True when |
| --- | --- |
| `BranchDateTimeOperator` | the reference time is between `target_lower` and `target_upper`, both included; a bound left `None` is open |
| `BranchDayOfWeekOperator` | the reference day is one of `week_day` (a day's name, a `WeekDay`, or a set of them) |

The reference is the time the scheduler decides, or the run's logical date
with `use_task_logical_date=True`. The rules follow Airflow's:

- A `datetime.time` bound is read on the reference's UTC date, in the DAG's
  timezone (its `start_date`'s). An upper bound earlier than the lower one
  is on the next day, so `time(22, 0)` to `time(2, 0)` spans midnight.
- A naive `datetime.datetime` bound is in the DAG's timezone. Both bounds must
  be times or both datetimes, since Airflow cannot compare one with the
  other; the compiler refuses a mix.
- `BranchDayOfWeekOperator` reads the current day in the DAG's timezone, and a
  logical date's day in UTC.
- A follow list may name a task group: it follows the group's root tasks.

The arguments must be literals: a templated bound or task id is refused at
compile. Clearing a skipped child alone keeps it skipped, because the
decision applies again; clear the branch task too to decide again.

```python
from datetime import datetime, time

from airflow.providers.standard.operators.datetime import BranchDateTimeOperator
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.weekday import BranchDayOfWeekOperator
from airflow.providers.standard.utils.weekday import WeekDay
from airflow.sdk import DAG

with DAG("office_hours", schedule="@hourly", start_date=datetime(2026, 1, 1)):
    hours = BranchDateTimeOperator(
        task_id="office_hours", target_lower=time(9, 0), target_upper=time(18, 0),
        follow_task_ids_if_true="notify", follow_task_ids_if_false="queue")
    weekend = BranchDayOfWeekOperator(
        task_id="weekend", week_day={WeekDay.SATURDAY, WeekDay.SUNDAY},
        use_task_logical_date=True,
        follow_task_ids_if_true="rest", follow_task_ids_if_false="office_hours")
    weekend >> [EmptyOperator(task_id="rest"), hours]
    hours >> [EmptyOperator(task_id="notify"), EmptyOperator(task_id="queue")]
```

Only the classes themselves are supported: a subclass may override its
decision, which nothing would run, so the compiler refuses it.

### Time sensors, waited by the scheduler

The standard time sensors compile to a `time_wait` task that the scheduler
waits on its own clock: no pod starts, nothing polls, and the wait consumes
no try ([#2345](https://github.com/dexadata/dexaflow/issues/2345),
[ADR 0103](/project/adrs/0103-cross-dag-dependencies-in-the-scheduler/)).
Once the task's upstream tasks are done, the scheduler computes the target
time once, holds the task in `deferred`, and marks it `success` on the first
tick past the target:

| Sensor (from `airflow.providers.standard.sensors`) | Target time |
| --- | --- |
| `time_delta.TimeDeltaSensor(delta=...)` | the run's data interval end (its logical date when it has none) plus `delta` |
| `time_delta.WaitSensor(time_to_wait=...)` | the start of the wait plus `time_to_wait` |
| `time.TimeSensor(target_time=...)` | `target_time` on the date the wait starts, in the DAG's timezone (its `start_date`'s) |
| `date_time.DateTimeSensor(target_time=...)` | that instant; a naive one is UTC |

- The `...Async` variants and `deferrable=True` take the same path, and
  `mode` and `poke_interval` do not matter.
- An `int` `delta` or `time_to_wait` is minutes, as in the provider. A
  fraction of a second rounds up.
- A target further than the sensor's `timeout` (seven days by default) from
  the start of the wait fails the task at once, naming both times, with no
  retry left; with `soft_fail=True` the task is skipped instead. As in
  Airflow, `WaitSensor` has no timeout, and neither do a deferrable
  `TimeSensor` or `DateTimeSensor` (the `...Async` classes or
  `deferrable=True`). `execution_timeout` does not apply to the wait.
- A `target_time` or `delta` written as a Jinja template keeps running in
  its pod, as before, since rendering it in the scheduler would run your
  code there; the compiler says so on stderr. For a time relative to the
  run, `TimeDeltaSensor` with a literal `delta` waits without a pod.
- A subclass of these sensors is refused like any provider subclass, since
  its own `poke` would never run.

```python
from datetime import time, timedelta

from airflow.providers.standard.sensors.time import TimeSensor
from airflow.providers.standard.sensors.time_delta import TimeDeltaSensor

# Wait until an hour after the end of the data interval.
settle = TimeDeltaSensor(task_id="settle", delta=timedelta(hours=1))
# Wait until 06:00 in the DAG's timezone on the day the wait starts.
morning = TimeSensor(task_id="morning", target_time=time(6, 0))
```

## Not yet supported (loud, not silent)

Capabilities that need scheduler/control-plane work are rejected loudly rather
than half-running:

- **Dynamic task mapping**: [#376](https://github.com/dexadata/dexaflow/issues/376).
- **Subclasses of the branch operators Airflow ships** (`BranchPythonOperator`,
  `ShortCircuitOperator`, `BranchSQLOperator`, `BranchDateTimeOperator`,
  `BranchDayOfWeekOperator`, `LatestOnlyOperator`) and
  `BranchPythonVirtualenvOperator` / `BranchExternalPythonOperator`. Your own
  `BaseBranchOperator` subclass and `BranchSQLOperator` are supported from
  0.6.3 ([DAG authoring](/author-dags/dag-authoring/),
  [ADR 0064](/project/adrs/0064-branching-and-skip/)).

### Waiting on another DAG: `ExternalTaskSensor`

`ExternalTaskSensor` (from `airflow.providers.standard.sensors.external_task`)
compiles to an `external_wait` task that **the scheduler evaluates itself, with
no pod** ([ADR 0103](/project/adrs/0103-cross-dag-dependencies-in-the-scheduler/),
[#2342](https://github.com/dexadata/dexaflow/issues/2342)). Once its own
upstreams are done, the task moves to `deferred`, holds no pool slot and no
`max_active_tasks` slot, and the scheduler answers its question from its own
tables, in the same tenant:

- The target run is the one of `external_dag_id` whose logical date is this
  run's logical date minus `execution_delta`, an exact match as in Airflow. When
  several runs share that date, the most recently queued one counts. A manual run therefore
  matches only a target run with the same logical date.
- With `external_task_id` or `external_task_ids`, the wait succeeds when every
  named task is in `allowed_states` (default `["success"]`). Without them, it
  succeeds when the target run's state is in `allowed_states`, and the states
  are run states.
- Any target in `failed_states` fails the task; any target in `skipped_states`
  skips it.
- Until then it looks again every `poke_interval` (default 60 seconds; a value
  under 30 seconds waits 30), and on the tick after the scheduler sees the
  target settle, so it rarely waits a full interval. No try is consumed while
  it waits.
- After `timeout` (default seven days, counted from the first deferral) it
  fails without retrying, as `AirflowSensorTimeout` does.
- `check_existence=True` fails it at once when, on its first look, the target
  DAG or one of the named tasks in its current version does not exist in the
  tenant. A DAG of another tenant is never seen.
- `mode` and `deferrable` are accepted and change nothing: the wait already
  runs in the scheduler.

Every value must be a literal. The compiler refuses, naming the field:
`execution_date_fn` (use `execution_delta`), a Jinja template in any captured
value, `external_task_group_id` (name the tasks in `external_task_ids`),
`soft_fail=True`, `exponential_backoff` and `max_wait`. A subclass of
`ExternalTaskSensor` is refused, because it may change what a poke checks.
Registration also refuses `timeout`, `poke_interval` or `execution_delta` over
ten years, more than 100 target tasks, and a wait on its own run (or on
itself) with no `execution_delta`, which could never end. The scheduler looks
at up to 200 waits of one tenant per tick; more wait for the next tick.

```python
from datetime import timedelta
from airflow.providers.standard.sensors.external_task import ExternalTaskSensor

wait = ExternalTaskSensor(
    task_id="wait_for_load",
    external_dag_id="ingest",
    external_task_id="load",              # None waits for the whole run
    execution_delta=timedelta(hours=1),   # ingest runs an hour earlier
    failed_states=["failed"],
    poke_interval=timedelta(minutes=5),
    timeout=timedelta(hours=6),
)
```

### Triggering another DAG: `TriggerDagRunOperator`

`TriggerDagRunOperator` (from
`airflow.providers.standard.operators.trigger_dagrun`) compiles to a
`trigger_dag_run` task that **the scheduler runs itself, with no pod**
([ADR 0103](/project/adrs/0103-cross-dag-dependencies-in-the-scheduler/),
[#2343](https://github.com/dexadata/dexaflow/issues/2343)). Once its own
upstreams are done, the task moves to `deferred`, holds no pool slot, and the
scheduler creates the run of `trigger_dag_id` in the same tenant:

- The run is created `queued` and `manual`, at the target DAG's current
  version, with `conf`. It waits under the target's `max_active_runs` and
  pause like a run triggered from the UI, and it counts toward the tenant's
  daily run limit. Its creation is written to the target DAG's audit log with
  the source DAG, run and task.
- Its id is `trigger_run_id`, or, when that is not set, one derived from the
  source run and task (`triggered__` and a hash), so a retry or a scheduler
  failover finds the run it created instead of starting a second one.
- Its logical date is `logical_date`, the time of the trigger when it is not
  set, or the source run's own logical date when it is
  `"{{ logical_date }}"` (also `"{{ ts }}"` and `"{{ dag_run.logical_date }}"`).
- When a run with that id exists and this task did not create it, the task
  fails, or is skipped with `skip_when_already_exists=True`.
  `reset_dag_run=True` clears that run instead, every task of it, and runs it
  again at the version it was created with.
- A new attempt of the task (a retry or a clear) waits on the run it created
  before; with `reset_dag_run=True` it clears that run first, so the run runs
  again as in Airflow.
- `fail_when_dag_is_paused=True` fails the task when the target DAG is paused;
  without it the run waits for the unpause. A target DAG that does not exist in
  the tenant fails the task. A DAG of another tenant is never seen.
- Without `wait_for_completion` the task succeeds once the run exists. With
  it, the task waits in `deferred` until the run reaches a state in
  `allowed_states` (default `["success"]`) or `failed_states` (default
  `["failed"]`), and fails in the second case. It looks again every
  `poke_interval` (default 60 seconds; a value under 30 seconds waits 30) and
  on the tick after the scheduler sees the run end. No try is consumed while it
  waits.
- `mode` and `deferrable` are accepted and change nothing.

Every value must be a literal. The compiler refuses, naming the field, a
callable, a Jinja template in any captured value (other than the source
logical date above), a `logical_date` with no timezone, and
`trigger_run_id_fn`. A subclass of `TriggerDagRunOperator` is refused, because
its own `execute` would never run. Registration refuses a `conf` that is not a
JSON object or is over 64 KiB. The scheduler runs up to 20 trigger tasks of
one tenant per tick; more wait for the next tick.

```python
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator

kick = TriggerDagRunOperator(
    task_id="kick_reporting",
    trigger_dag_id="reporting",
    conf={"source": "ingest"},
    logical_date="{{ logical_date }}",   # the same logical date as this run
    wait_for_completion=True,
)
```

### Clearing across DAGs (ExternalTaskMarker)

`ExternalTaskMarker` does nothing when it runs: it compiles to a task that runs
`true`, like `EmptyOperator`. What it changes is the clear. When a clear (the
task instance Clear action, the run's Clear action, or
`POST /api/v2/dags/{dag_id}/clearTaskInstances`) resets the marker, it also
resets `external_task_id` and every task downstream of it in each run of
`external_dag_id` at the same logical date, in the same tenant. A marker in that
DAG is followed the same way. The dry run lists every task instance the clear
reaches, the other DAGs' included.

```python
from airflow.providers.standard.sensors.external_task import ExternalTaskMarker

mark = ExternalTaskMarker(
    task_id="mark_reports",
    external_dag_id="reports",
    external_task_id="wait_for_ingest",   # usually the ExternalTaskSensor waiting on this DAG
)
```

- The other DAG's runs are found by the logical date of the run being cleared.
  `logical_date` (or `execution_date`) may only be left at its default, the
  run's own logical date; any other value is refused at compile.
- Only a marker the clear itself resets is followed, as in Airflow. With
  `only_failed` (the default of the task instance clear) a marker that
  succeeded is not reset, so nothing in the other DAG is either. In the other
  DAG `only_failed` applies too.
- `recursion_depth` (default 10, from 2 to 100) bounds how many DAGs deep the
  clear goes, counted from the first marker it follows. A clear that would go
  deeper is refused with nothing written, which is how a cycle of markers
  shows up. A run is reached at most once per clear; one clear reaches at
  most 500 runs, and at most 100 runs of one DAG at one logical date.
- The other DAGs' runs keep their own version: `run_on_latest_version` applies
  to the DAG the clear was sent for.
- A DAG or task the marker names that does not exist in the tenant is passed
  over.
- Each task instance reset in another DAG is recorded in the audit log under
  its own DAG. The clear writes the DAG it was sent for first, then each DAG
  a marker reaches: if a later write fails, the earlier ones stay.

### Operators that need the Airflow metadata database

A few standard operators do their work by reading or writing Airflow's metadata
database instead of an external system. A Dexaflow task pod has no such database,
so `dexaflow compile` **refuses** them, and any subclass of them, naming the task,
what the operator needs and what to do instead. Before 0.5.10 they compiled and
failed on their first attempt, with the error in the last column:

| Operator | What it needs | Error a task saw before 0.5.10 |
| --- | --- | --- |
| A subclass of `ExternalTaskMarker` | the same cross-DAG lookup, through its own `execute` | `the task instance has no attribute 'get_ti_count'` |
| A subclass of `TriggerDagRunOperator` | a new run of another DAG, through its own `execute` | `DagRunTriggerException` |
| A subclass of `LatestOnlyOperator` | the DAG's run history, through its own decision | `Operator <Task(LatestOnlyOperator): ...> has not been assigned to a Dag yet` |

`LatestOnlyOperator` itself is supported from 0.6.1; see
[LatestOnlyOperator, answered by the scheduler](#latestonlyoperator-answered-by-the-scheduler).
A subclass of another branch operator Airflow ships is a branch operator
whatever its name: the compiler refuses it with the branching message. Your
own direct subclass of `BaseBranchOperator` is supported from 0.6.3; see
[DAG authoring](/author-dags/dag-authoring/).

`TriggerDagRunOperator` itself is supported from 0.6.3; see
[Triggering another DAG](#triggering-another-dag-triggerdagrunoperator).
`ExternalTaskMarker` itself is supported from 0.6.3; see
[Clearing across DAGs](#clearing-across-dags-externaltaskmarker).

**Reschedule-mode sensors *are* supported.** Set `mode="reschedule"` and the
scheduler persists the next-poke time, frees the pod between pokes, and
re-dispatches the sensor preserving its `try_number`: the idiomatic way to wait
in Dexaflow (see [DAG authoring](/author-dags/dag-authoring/)).
Its `timeout` counts from the first poke across every re-dispatch, measured
on the clock of the node each poke runs on: a node clock that is off from the
control plane's does not add to it.

{{% alert title="`deferrable=True` is not supported: a conscious non-goal" color="warning" %}}
Airflow's deferrable operators offload a wait to a shared **async triggerer** that
runs user trigger code in a long-lived process. Dexaflow's control plane
deliberately runs no user code or network
([ADR 0048](/project/adrs/0048-no-user-code-in-control-plane/)), and pod-per-task
plus reschedule already deliver what deferrable exists for: freeing the slot
during a wait, so a triggerer would add multi-tenant risk for no gain. A task
that sets `deferrable=True` **fails rather than defers**; the parameter is not
honored. Use instead:

- `mode="reschedule"` on a sensor: the direct replacement;
- `deferrable=False`, a synchronous poke;
- `compat: {deferrable: synchronous}` in `dexaflow.yaml`, which compiles every
  `deferrable=True` of the DAG as `deferrable=False`, and a sensor also with
  `mode="reschedule"`, without editing the DAG file; or
- compute or poll the condition inside a `@task`.

Full rationale: [ADR 0016](/project/adrs/0016-deferrable-tasks/).
{{% /alert %}}

## See also

- [ADR 0040, Airflow operator + sensor execution](/project/adrs/0040-airflow-operator-support/), the design and the spikes behind it.
- [ADR 0024, parser structural shim](/project/adrs/0024-dag-parsing-structural-shim/), how compile-time capture works.
- [Variables & Connections](/author-dags/variables-connections/): how secrets reach a task.
- [Examples](/author-dags/examples/) and `examples/gcp/`: runnable operator DAGs.
