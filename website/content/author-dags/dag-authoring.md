---
# --- AUTO redirect aliases (build_redirects.py): do not edit by hand ---
aliases:
  - /dag-authoring.html
# --- end AUTO redirect aliases ---
title: DAG authoring
weight: 10
description: "Author a DAG: dexaflow.yaml plus dag.py compiled to one immutable artifact."
---

A Dexaflow DAG is two files in a project directory, compiled into an **immutable
artifact** (`dag.json` + a container image, versioned together: ADR 0003).

```
dags/my_pipeline/
  dag.py         # real Apache Airflow SDK 3.2.x code
  dexaflow.yaml   # Dexaflow deploy config (not an Airflow file)
```

Scaffold one with `dexaflow init dags/my_pipeline`.

## Workspace layout (multi-DAG)

> **Local-specific.** The hot-reload watcher exists only in `dexaflow local`, the
> developer-mode loop. At **runtime** Cluster has no "workspace": every DAG ships as
> its own image-and-`dag.json` pair, built by CI and registered via
> `dexaflow push dag.json`, and the control plane never sees a directory of
> siblings. See [The development → deploy lifecycle](#the-development--deploy-lifecycle).
>
> The same *discovery* does run at **build** time in Cluster, in one place:
> [`dexaflow build [workspace]`](/operate/cicd-deploy/) walks a directory of
> projects and builds each with its own `registry:`. That is a convenience for
> the person at the keyboard: it produces the same one-image-per-DAG artifacts
> and changes nothing about how Cluster runs them.

`dexaflow local` watches a **workspace** that can hold many DAGs as sibling
subdirectories. The default workspace is `~/dexaflow/` (set by `dexaflow setup`).

```
~/dexaflow/                      # workspace root
  recurring_print/               # one DAG project per subdir
    dexaflow.yaml
    dag.py
  recurring_parallel/
    dexaflow.yaml
    dag.py
  ml/
    train/                       # nested subdirs are scanned too
      dexaflow.yaml
      dag.py
```

**Recommended layout (best practice, not enforced)**: name the subdirectory the
same as the `dag_id`. The binding is by `dag_id` (yaml field, or the subdir
basename when no yaml is present: see below), but matching names make the
workspace navigable by humans and grep-friendly. `~/dexaflow/sales_etl/` for a
DAG named `sales_etl`.

### Discovery rules

`dexaflow local`, and `dexaflow build`, which shares the same discovery, walks
the workspace and treats every subdirectory containing a
`dag.py` (with or without a `dexaflow.yaml`) as a project. The scan:

- Goes **at most 5 levels deep** from the workspace root. A DAG at
  `<ws>/a/b/c/d/dag.py` is the deepest valid case. Deeper paths are skipped.
- Skips `.git`, `__pycache__`, `.venv`, `venv`, and any hidden directory
  (`.*`). That list *mirrors* the `exclude_paths` default so the scan and an
  image build agree on what counts as noise, but discovery has its own copy
  and never reads your `exclude_paths`, so changing that value does not change
  what the scan walks.
- Fails **loud** on a duplicate `dag_id`: if two subdirs resolve to the same
  id, lite refuses to compile any of them and prints both paths so you can
  rename one. There is no last-write-wins.

Every compile log line names the resolved config source: either the absolute
path of the `dexaflow.yaml` that was loaded, or `auto-defaults: <subdir>` when
none exists. This is the one line to grep when "which config did it pick up?"
is the debugging question.

### `dexaflow.yaml` is optional

A subdir with just a `dag.py` is a valid project. Dexaflow synthesizes a config
with `dag_id = <subdir-basename>` and every other field filled from the schema
defaults (see [Configuration → Defaults](/reference/configuration/#defaults)). Add a
`dexaflow.yaml` when you need to pin a Python version, declare dependencies, set
per-task overrides, or change the `dag_id` to something other than the subdir
name.

## dag.py: the Airflow dialect

`dag.py` is **real Airflow SDK 3.2.x** code, imported by the Python parser via the
Airflow `DagBag`. TaskFlow and classic operators both work:

```python
from airflow.sdk import DAG, task

@task
def extract() -> dict:
    return {"rows": 100}

@task
def transform(data: dict) -> dict:
    return {"rows": data["rows"], "doubled": data["rows"] * 2}

with DAG("my_pipeline", schedule="@daily", catchup=False, tags=["etl"]):
    transform(extract())
```

A DAG starts **paused** the first time it is deployed to Cluster, as in Airflow, so
its schedule waits for an unpause. Pass `is_paused_upon_creation=False` to
`DAG(...)` or `@dag(...)` to have it start active (`True` keeps it paused on a
server configured otherwise). It only matters on that first deploy; see
[New DAGs start paused](/concepts/core-concepts/#new-dags-start-paused).

`from airflow.sdk import …` is the canonical Airflow 3 spelling and what we
recommend. The deprecated-but-still-valid Airflow 3 aliases resolve to the same
objects, so a migrated DAG compiles unchanged:

- `from airflow.decorators import task, dag` → the `airflow.sdk` decorators.
- `from airflow import DAG` → `airflow.sdk.DAG`.

The names a DAG file usually imports only for its structure or its type hints
also compile from 0.5.11: the exceptions in `airflow.exceptions` and
`airflow.sdk.exceptions`, `TriggerRule`, `WeightRule`, `BaseSensorOperator`,
`PokeReturnValue`, `BaseHook`, `Connection`, `Context`, `ParamsDict`,
`Metadata`, `ObjectStoragePath`, `get_parsing_context`, `literal`, and the
pre-3 modules `airflow.models.dag`, `airflow.models.baseoperator`,
`airflow.hooks.base` and `airflow.utils.trigger_rule`. `import pendulum` works
for `pendulum.datetime(..., tz=...)`, `pendulum.duration(...)` and
`pendulum.timezone(...)`, so `start_date` can be written as in the Airflow
docs. `get_current_context()`, `BaseHook.get_connection()` and
`Connection.get()` work inside a task body; called at module level they are
refused, because no run exists while the file is compiled. `op.output` is the
task's return value, as in Airflow.

A module the compile cannot import is reported as missing from the Python that
compiles the DAG, not as a Dexaflow limitation: import it inside the task body,
which runs only in the task image, or install it where `dexaflow compile` runs.

A provider hook imported at the top of the file compiles from 0.6.1
([#2567](https://github.com/dexadata/dexaflow/issues/2567)), as long as it is
used only inside a task's callable (a `@task` body or a `PythonOperator`
`python_callable`), which runs in the task image with the provider installed:

```python
from airflow.providers.google.cloud.hooks.bigquery import BigQueryHook

def _load():
    BigQueryHook(gcp_conn_id="gcp").get_client()
```

Using the hook while the file is compiled (instantiating it at module level,
reading one of its attributes, or subclassing it) is refused with the hook's
name. Declare the provider in `dexaflow.yaml` (`connectors:` or
`dependencies:`) so the task image has it.

Files beside the DAG file are importable as modules (`from helpers import
...`), after the standard library, as in Airflow: a file named like a standard
library module (`email.py`, `queue.py`, `logging.py`) no longer replaces that
module for every import, which broke `requests` and the like
([#2564](https://github.com/dexadata/dexaflow/issues/2564)). The compile
prints a warning naming such a file, since `import email` reaches the standard
library and not the file. A DAG file with such a name still runs.

At run time a task has the files the DAG's image carries: `dag.py`, the
`include_paths` entries and the dbt group projects when the compiler generates
the Dockerfile, or whatever a project Dockerfile copies. A helper module, a SQL
directory or a template that a task reads must be in `include_paths`
(`include_paths: ["helpers", "sql"]`), or the task fails with
`ModuleNotFoundError` or `FileNotFoundError` in the cluster. Dexaflow Local gives each
task the same files, read from the project directory as they are on disk, so
a missing entry fails in Dexaflow Local first; with a project Dockerfile, which Dexaflow Local does
not read, a Local task sees the whole project. Task and DAG callbacks import
the DAG again and see the same files.

Two differences remain. Dexaflow Local does not apply `exclude_paths` to those files, so
a file the image leaves out (`helpers/local.env` under an `exclude_paths`
pattern) is still readable in Dexaflow Local. And Local links the files rather than
copying them, so a task that writes into `helpers/` or `sql/` changes the
project on disk, where in a pod those files are read only and the write fails.
Write a task's output to the staging directory, a temporary file or object
storage, never beside `dag.py`.

The directory that holds `dag.py` comes first on `PYTHONPATH`, in the image
and in Dexaflow Local, so a process the task starts (`python scripts/report.py` in a
`BashOperator`, a `subprocess` call) imports the project's modules as the task
does.

A Local task with the subprocess executor also runs with the environment of
the shell that started `dexaflow local`, which a task pod does not have: a
credential exported in that shell reaches the task in Dexaflow Local only. Give tasks
their credentials through connections, variables or `secrets:`, as in the
cluster.

The core `airflow.operators.*` operators, however, were **removed** from Airflow
in 3.0 and relocated to `apache-airflow-providers-standard`. Importing one (e.g.
`from airflow.operators.bash import BashOperator`) fails the compile with a
message pointing at the replacement: use
`from airflow.providers.standard.operators.bash import BashOperator` instead.

### Dependencies between tasks

Tasks are wired as on Airflow, and every form below compiles to the same
`depends_on` lists in `dag.json`:

- `a >> b`, `b << a`, and lists on either side: `a >> [b, c] >> d`,
  `[a, b] >> c`.
- `a.set_downstream(b)` and `b.set_upstream(a)`.
- `chain(a, [b, c], [d, e], f)` links each element to the next: a task next to
  a list links to every task in it, and two adjacent lists, which must have the
  same length, link pairwise (`b >> d`, `c >> e`).
- `cross_downstream([a, b], [c, d])` makes every task of the first list
  upstream of every task of the second.
- `Label("text")` on an edge (`a >> Label("ok") >> b`, also inside `chain`)
  wires the edge; the label text is not kept, so the graph view shows the edge
  without it.

`chain`, `cross_downstream`, `Label` and `Variable` import from `airflow.sdk`.
The older spellings (`airflow.models.baseoperator`, `airflow.utils.edgemodifier`,
`airflow.models`) resolve to the same objects.

For a start or end marker, `EmptyOperator` from
`airflow.providers.standard.operators.empty` compiles to a bash task that runs
`true`.

### Task groups

`TaskGroup` (from `airflow.sdk` or `airflow.utils.task_group`) and the
`@task_group` decorator compile as on Airflow
([#2338](https://github.com/dexadata/dexaflow/issues/2338)):

- A task declared in a group gets the group id as a prefix: `load` in the
  group `sales` is the task `sales.load`, and in a nested group `stage` it is
  `sales.stage.load`. `prefix_group_id=False` keeps the plain id. These are
  the ids the API, the UI and the `tasks:` overrides of `dexaflow.yaml` use.
- A group on either side of `>>`, `<<`, `chain()` or in a list stands for its
  tasks: `start >> group` links `start` to the group's first tasks, and
  `group >> end` links the group's last tasks to `end`. `group_a >> group_b`
  works the same way.
- A group's `default_args` apply to its tasks, over the DAG's; an argument set
  on the task itself still wins.
- Groups built by a helper function, nested groups, and tasks or
  `python_callable`s declared inside that function all compile and run. A
  function declared inside another function is found through its task when
  it runs, so it may share its name with a module-level function.
- `@task_group` called more than once gets `__1`, `__2` suffixes, as on
  Airflow, and `.override(group_id=...)` names it.

A group is only a name and a nesting for the UI. It changes nothing in how the
tasks run. The DAG keeps its groups (with `tooltip`, `ui_color` and
`ui_fgcolor`) in `dag.json` under `task_groups`. Mapping a group
(`.expand()`) is refused, like any dynamic task mapping.

```python
from airflow.sdk import DAG, TaskGroup, task
from airflow.providers.standard.operators.bash import BashOperator


def table_group(table: str) -> TaskGroup:
    with TaskGroup(group_id=table) as group:
        @task
        def load():
            ...

        load() >> BashOperator(task_id="check", bash_command=f"check {table}")
    return group


with DAG("tables", schedule="@daily"):
    table_group("orders") >> table_group("items")
```

### Generating tasks in a loop

A DAG file is plain Python, so tasks built in a `for` loop compile, edges
included:

<!-- docs-example: skip (a fragment: the imports are elided) -->
```python
TABLES = ["orders", "customers", "items"]

@task
def load(table: str) -> None: ...

with DAG("load_tables", schedule="@daily"):
    for table in TABLES:
        extract = BashOperator(task_id=f"extract_{table}", bash_command=f"extract {table}")
        extract >> load.override(task_id=f"load_{table}")(table)
```

The loop can read its list from a file next to `dag.py` (a JSON or YAML
config, for example), with three limits:

- **The task list is fixed at compile.** `dexaflow compile` runs the loop once
  and writes the resulting tasks to `dag.json`, which is immutable. A change to
  the list, in the code or in the config file, takes effect on the next
  deploy, not on the next run. A list read from a database, an API or a
  Variable while the file is parsed is not supported (see `Variable.get`
  below).
- **One DAG per file.** A loop that creates several DAGs in one file
  (`for country in COUNTRIES: with DAG(f"etl_{country}"): ...`) is refused
  unless `dexaflow.yaml` names the one to build with `dag_id`. Give each DAG
  its own directory, sharing the code through a helper module.
- **No fan-out at run time.** A number of task instances decided by an upstream
  result (`.expand()`, `.partial()`) is dynamic task mapping, which is refused
  (see below). Return the list from one task and process it inside the next
  one instead.

### Task concurrency per run (`max_active_tasks`)

`max_active_tasks` on `DAG(...)` or `@dag(...)` caps how many task instances of
**each run** of the DAG may be queued or running at once, as in Airflow 3. The
other ready tasks of the run wait in `scheduled` until one of its tasks
finishes. Two runs of the DAG each get the full cap, so the DAG as a whole can
have up to `max_active_runs` times `max_active_tasks` tasks active:

<!-- docs-example: skip (a fragment: the task bodies are elided) -->
```python
with DAG("fan_out", schedule="@daily", max_active_runs=2, max_active_tasks=4):
    ...  # at most 4 tasks of each run at once, 8 for the DAG
```

Unset means no cap. The value must be a positive integer; anything else is
refused at compile. `concurrency`, the Airflow 2 name that Airflow 3 removed,
is refused with a message naming `max_active_tasks`. To cap tasks across all
runs of a DAG, or across DAGs, use a [pool](/operate/pools/). Before 0.5.10
the compiler dropped `max_active_tasks`, so a DAG that set it ran without a
cap ([#2427](https://github.com/dexadata/dexaflow/issues/2427)).

### Waiting on the previous run (`depends_on_past`)

`depends_on_past=True` on a task, or in the DAG's `default_args`, makes the
task wait until its instance in the previous run of the DAG succeeded or was
skipped, as in Airflow. Until then it stays in `none`, and so do the tasks
after it. Once the previous instance succeeds, after a clear and a new try or
a mark as success, the task starts on the next scheduler tick.

<!-- docs-example: skip (a fragment: the task bodies are elided) -->
```python
with DAG("ledger", schedule="@daily", catchup=True,
         default_args={"depends_on_past": True}):
    ...  # each day's load starts after the previous day's load succeeded
```

The rules follow Airflow's:

- The previous run is the run of the DAG with the latest earlier logical date.
  With `catchup=True`, manual runs are passed over, and a previous run before
  the DAG's `start_date` does not hold the task; with `catchup=False`, any run
  counts.
- A first run, with no previous run, starts at once.
- When the previous run has no instance of the task (a task added in a later
  version of the DAG), the task waits, unless
  `ignore_first_depends_on_past=True` is set and the task has no instance in
  any earlier run.
- `wait_for_downstream=True` also waits for the task's direct downstream tasks
  in the previous run to succeed or be skipped. It implies `depends_on_past`.
- Only the start waits. A task whose upstream failed is still marked
  `upstream_failed`, and a task its branch did not follow is still skipped,
  whatever the previous run did.

Where Dexaflow differs from Airflow:

- A run triggered without a logical date gets the trigger time as its logical
  date, so it takes part like any other run: it waits on the run before it,
  and with `catchup=False` the next scheduled run waits on it. In Airflow 3
  such a run has no logical date and is left out of both.
- Dexaflow can hold two runs on one logical date (a manual run next to a
  scheduled one). The one created later waits on the other, where Airflow
  allows only one run per date. Two runs created in the same millisecond keep
  a fixed order, which may not be the order they were created in.
- A slot a DAG with `catchup=False` skipped is recorded as a failed run with
  no task instances. It is not a previous run, as Airflow has no run there.
- `wait_for_past_depends_before_skipping=True` is refused at compile: a skip
  never waits here.

A wait can last for good, so know how to release it:

- A task added to the DAG later, without `ignore_first_depends_on_past`,
  waits on an instance its previous run will never have. Mark the waiting
  instance as success, or set `ignore_first_depends_on_past=True` and
  deploy.
- A failed previous instance holds every later run. Clear it so it runs
  again, or mark it as success.
- A run with an earlier logical date created after later runs started (a
  manual run with a past date, or an old run cleared back to `queued`)
  becomes their previous run, and they wait on it. With `max_active_runs`
  reached by the waiting runs, the earlier run cannot start: lower the
  number of active runs, or mark the waiting instances.

Every scheduler replica must run 0.6.2 or later before a DAG that sets these
flags is deployed: an older scheduler reads `dag.json` without them and
starts the task without waiting. Before 0.6.2 the compiler refused
`depends_on_past=True` and `wait_for_downstream=True`
([#2350](https://github.com/dexadata/dexaflow/issues/2350)).

### Supported task types

Dexaflow runs the common types on a **native fast path** and everything else: any
of Airflow's ~1,500 provider operators and poke-mode sensors, through the **generic
operator** task kind (`airflow_operator`), native-first by type. Each row is a
task kind; where it runs is the executor's choice, and what runs it is the
[runtime](/concepts/core-concepts/#executor-runtime-and-task-kind). Nothing is silently dropped or mistranslated.

| Task type | Airflow operator | Where it runs | Notes |
|---|---|---|---|
| `python` | `@task` (TaskFlow) **or** `PythonOperator`, and `@task.bash` | agent in a pod (Cluster) / subprocess (Local) | The general-purpose escape hatch: any provider library you `pip install` is callable from inside a `@task`. A `@task.bash` function runs in the pod and returns the command, which then runs with bash, as on Airflow. |
| `bash` | `BashOperator`, and `EmptyOperator` | agent | Executes a shell command. A `bash_command` ending in `.sh` or `.bash` names a script in the DAG folder, as on Airflow: `dexaflow compile` reads it into the task, so it is versioned with the DAG and needs no execute permission, and it is rendered like any command (`{{ ds }}` in it becomes the date). A missing script fails the compile. Every `.sh` and `.bash` file of the project counts in the version label, so editing the script alone makes a new version (Local reloads the DAG when `dag.py` changes, so save `dag.py` too there). As for any bash command, each interpolated value is shell-quoted (see below), so write `NAME={{ params.name }}`, not `NAME="{{ params.name }}"`. The script runs as `bash -c` with its rendered contents, so `$0` and `BASH_SOURCE` do not name the file as they do on Airflow, which runs a temporary copy. Add a space after the name (`"scripts/run.sh "`) to run the path as a plain command instead; the file then has to reach the image through `include_paths`. An `EmptyOperator` compiles to a bash task that runs `true`: it costs one short pod and shows as a `BashOperator` in the UI. |
| ~~`http_api`~~ (removed) | - | - | **Removed (ADR 0047/0048, #512).** `HttpOperator` now compiles to `airflow_operator` and runs in a **pod**, like any other provider operator: declare `connectors: [http]`. The old inline path ran the request in the control-plane process (an SSRF surface) and is gone. |
| `airflow_operator` | **any provider operator/sensor** (Snowflake, S3, Postgres, BigQuery, …) | agent in a pod | The generic operator path (ADR 0040): the Python runtime imports the class, instantiates it with your args, and calls `execute()`. Declare the provider or compile fails. |

{{% alert title="Bash templating: values are shell-quoted, the template text is not" color="warning" %}}
A `bash_command` is Jinja-rendered with the run context (`{{ ds }}`,
`{{ params.x }}`, `{{ var.value.x }}`). The **command text you write** is the
shell structure and is used verbatim; every **interpolated value** is
automatically shell-quoted (`shlex.quote`) before it reaches `bash -c`. This is
a security boundary: `params` is the run's `conf`, which anyone who can
*trigger* the DAG supplies (`execute:dag`, a lower bar than authoring it), so an
un-quoted value would let a trigger inject arbitrary shell (issue #489).

A command whose template cannot render (an undefined name such as
`{{ nope.x }}`, a syntax error, or an expression the sandbox refuses) fails the
attempt without running, and the task log names `bash_command` and the Jinja
error. The raw `{{ ... }}` text is never run
([ADR 0084](/project/adrs/0084-template-render-errors-fail-the-task/)).

Braces meant for another tool, such as `docker ps --format '{{.Names}}'`, are
read as Jinja too and fail to parse. Wrap them in a raw block, as on Airflow:
`docker ps --format '{% raw %}{{.Names}}{% endraw %}'`.

Practical consequence: **write interpolations unquoted**, and do not wrap them
in your own quotes:

- ✅ `process --name {{ params.name }}`: the value is quoted for you.
- ❌ `process --name "{{ params.name }}"`: your quotes fight the auto-quoting.
- A value can no longer expand into multiple shell words/flags; if you need
  that, pass the pieces as separate `params` and interpolate each. For secrets,
  reference `$AIRFLOW_VAR_*` / `$AIRFLOW_CONN_*` env vars instead of rendering
  them into the command (see below).
{{% /alert %}}

{{% alert title="Never render a secret into a bash command" color="danger" %}}
Quoting stops a value from becoming shell syntax, but a rendered value is still
**part of the command line**. The command line is `argv` of the `bash` process:
anything that can list processes in the same container (`ps`,
`/proc/<pid>/cmdline`, a debug sidecar, node tooling with host PID access, or
any process of the same user on a Local host) reads it, and `set -x`, error
messages and argument-logging wrappers copy it into the task log.

A Variable or Connection the task receives is already in its environment as
`AIRFLOW_VAR_<KEY>` or `AIRFLOW_CONN_<ID>`, so reference it by name and let bash
expand it at run time. On an install that runs `auth.secret_scoping: enforce`,
the task receives only the names its DAG declares in `dexaflow.yaml`
([Declare what a task consumes](/author-dags/variables-connections/#declare-what-a-task-consumes)),
and an undeclared one expands to an empty string. The templated form has the
same requirement, so declare what the command uses either way:

```python
# Wrong: the token is rendered into the command line.
BashOperator(task_id="deploy", bash_command="deploy-tool --token {{ var.value.api_token }}")

# Right: the command line carries only the variable name.
BashOperator(task_id="deploy", bash_command='DEPLOY_TOKEN="$AIRFLOW_VAR_API_TOKEN" deploy-tool')
```

- `{{ var.value.x }}` and `{{ conn.x }}` stay supported for **non-secret**
  configuration (a bucket name, a schema, a host), for Airflow parity.
- A Variable is `$AIRFLOW_VAR_<KEY>` (key uppercased); a Connection is
  `$AIRFLOW_CONN_<ID>`, a URI. In a `@task`, use `Variable.get` and
  `BaseHook.get_connection` instead.
- Put the reference in double quotes (`"$AIRFLOW_VAR_API_KEY"`) so bash does not
  split a value with spaces.
- The second example hands the token to the tool through its own
  environment variable. A tool that only takes a secret as a flag
  (`--token "$AIRFLOW_VAR_API_TOKEN"`) still receives it in its own `argv`, so
  prefer the tool's environment variable or a file (in the task's scratch, never
  the project directory) when it offers one.

The rule and its reasoning are in
[ADR 0070](/project/adrs/0070-secrets-by-env-reference/).
{{% /alert %}}

Also supported:

- **Trigger rules**: `all_success`, `all_failed`, `all_done`, `one_success`, `one_failed`, `none_failed`, `none_failed_min_one_success`, `none_skipped`, `always`, with Airflow 3 semantics ([ADR 0064](/project/adrs/0064-branching-and-skip/)).
- **Branching and short-circuit** (from 0.6.1,
  [ADR 0064](/project/adrs/0064-branching-and-skip/)): `@task.branch` and
  `BranchPythonOperator` return the task id, or list of ids, of the direct
  children to follow, and the other direct children are `skipped`;
  `@task.short_circuit` and `ShortCircuitOperator` skip everything downstream
  when the callable returns a falsy value (with
  `ignore_downstream_trigger_rules=False`, only the direct children, and the
  trigger rules decide below them). A join after a branch takes
  `trigger_rule="none_failed_min_one_success"`, as in Airflow:

  ```python
  @task.branch
  def choose(rows: int):
      return "full_load" if rows == 0 else "incremental"

  @task(trigger_rule="none_failed_min_one_success")
  def publish(): ...

  choose(count_target_rows()) >> [full_load(), incremental()] >> publish()
  ```

  The decision is stored with the branch task's success, so clearing a
  skipped child alone skips it again; clear the branch task to decide anew.
  A branch task that returns an id that is not a task of the DAG fails, as in
  Airflow. The DAG's image needs the agent of 0.6.0 or later, which reports
  the decision; an older image fails the branch task with
  `branch_decision_missing` until it is rebuilt.
- **More branch operators** (from 0.6.3,
  [#2349](https://github.com/dexadata/dexaflow/issues/2349)):
  - A branch may return a task group id, as in Airflow: it follows the
    group's root tasks, the ones with no upstream inside the group.
  - Your own subclass of `BaseBranchOperator` runs its `choose_branch(context)`
    in the pod, after its template fields are rendered, and follows what it
    returns. The class may live in the DAG file or in a module it imports. A
    subclass that overrides `execute`, `do_branch` or `skip_all_except`, or
    has no `choose_branch`, is refused at compile, since Dexaflow applies the
    decision itself.
  - `BranchSQLOperator` (from `airflow.providers.common.sql.operators.sql`)
    runs its query in the pod as any provider operator and follows
    `follow_task_ids_if_true` or `follow_task_ids_if_false`.
  - `BranchDateTimeOperator` and `BranchDayOfWeekOperator` are decided by the
    scheduler with no pod; see
    [Operators and sensors](/author-dags/operators-sensors/#branchdatetimeoperator-and-branchdayofweekoperator-decided-by-the-scheduler).

  These need the agent and Python runtime of 0.6.3 in the DAG's image; with an older
  one a group id fails as an unknown task and the other two fail with
  `branch_decision_missing`. A subclass of `BranchPythonOperator`,
  `ShortCircuitOperator` or of a provider branch operator stays refused,
  since its own overrides would not run.
- **A task skipping itself** (from 0.6.1,
  [#2347](https://github.com/dexadata/dexaflow/issues/2347)): a task, or an
  operator's `execute`, that raises `AirflowSkipException` (or a subclass,
  such as the one a sensor with `soft_fail=True` raises when it times out)
  ends `skipped`, not `failed`, without running its `on_failure_callback` or
  delivering a return value. Its downstream tasks follow their trigger rules
  as after a branch skip: with the default `all_success` they are skipped too.
  The exception's message is in the task's log. The DAG's image needs the
  agent and Python runtime of 0.6.1 or later; with an older image the task fails, as
  before.
- **A failure without a retry** (from 0.6.4,
  [#2926](https://github.com/dexadata/dexaflow/issues/2926)): a task, or an operator's
  `execute`, that raises `AirflowFailException` fails at once, whatever its
  `retries`, and so does a sensor whose `timeout` runs out
  (`AirflowSensorTimeout`, in `poke` or `reschedule` mode), as in Airflow.
  The run fails on that attempt, so its alert goes out then, and the task's
  `on_failure_callback` runs on it. A clear gives the task its retries back.
  Any other error, `execution_timeout` included, still spends the retries.
  The DAG's image needs the agent and Python runtime of 0.6.4 or later; with an
  older image such a failure is retried, as before.
- **`max_active_tis_per_dag`** (from 0.6.1,
  [#2428](https://github.com/dexadata/dexaflow/issues/2428)), on a task or in
  `default_args`: how many instances of the task may be queued or running at
  once across every run of the DAG, the usual way to run a non reentrant load
  one at a time without a pool. An instance over the cap stays `scheduled`
  until one finishes, and does not hold its pool for anyone else.
  `max_active_tis_per_dagrun` is accepted too; each task has one instance per
  run until dynamic task mapping is supported, so it does not bind yet. Both
  take a positive integer, or `None` for no cap. Refused at compile from
  0.5.10 to 0.6.0.
- **XCom**: TaskFlow data-flow (`transform(extract())`) is resolved automatically into typed inputs (`xcom_input`), for `@task` **and** operator args.
- **Schedule**: cron strings and presets (`@daily`, `0 * * * *`), read in the
  time zone of the DAG's `start_date`, as in Airflow: `schedule="0 6 * * *"`
  with `start_date=pendulum.datetime(2026, 1, 1, tz="America/Sao_Paulo")` runs
  at 06:00 in Sao Paulo, daylight saving time included. A naive or UTC
  `start_date`, or none, reads it in UTC. See the
  [0.6.0 upgrade note](/operate/upgrades/version-notes/#upgrading-to-060-cron-schedules-run-in-the-dags-time-zone).
- **Dependencies**: linear ordering via TaskFlow calls or `a >> b`.
- **`.override(...)` on a `@task`**: `estimate.override(task_id="estimate_03")(3)`
  builds the task with different operator arguments, as in Airflow. It takes the
  same arguments as `@task(...)` (`task_id`, `retries`, `retry_delay`,
  `execution_timeout`, `trigger_rule`, `pool_slots`, ...), merged over the
  decorator's, and leaves the decorated function unchanged. A repeated `task_id`
  gets the usual `__1`, `__2` suffix. Two limits: `on_failure_callback` is
  refused in `.override(...)` (set it on `@task(...)`, where the runtime reads it),
  and `.override(...).expand(...)` is refused like any dynamic task mapping.

> Connector cookbooks (postgres, mysql, sqlite, redis, http) are `python`
> tasks that read a managed Connection (`AIRFLOW_CONN_*`): that is the
> hook-inside-`@task` style. The `airflow_operator` type below is the
> operator-class style; both resolve the same managed connections.

### Provider operators & sensors (`airflow_operator`)

Write the operator exactly as you would in Airflow: Dexaflow captures it and runs
it in its own task pod:

```python
from airflow.sdk import DAG, task
from airflow.providers.snowflake.operators.snowflake import SQLExecuteQueryOperator

@task
def build_sql() -> str:
    return "SELECT count(*) FROM events"

with DAG("rollup", schedule="@daily"):
    # an upstream task's output flows straight into an operator arg
    SQLExecuteQueryOperator(task_id="rollup", conn_id="snowflake_default",
                            sql=build_sql())
```

```yaml
# dexaflow.yaml: installs apache-airflow-providers-snowflake into the image
connectors: [snowflake]      # or: dependencies: [apache-airflow-providers-snowflake]
```

How it works, and the Phase-A limits:

- The operator runs in its **own task pod**; its hooks resolve connections from
  `AIRFLOW_CONN_*` exactly as inside a `@task`.
- Constructor args must be **JSON-serializable** or an **upstream task's output**
  (wired as XCom, like `sql=build_sql()` above). A non-serializable arg: a
  callable, a `datetime`, an arbitrary object: is a **loud compile error**; move
  that logic into a `@task`.
- Literal args are for **small constants**. A task's literal args (`@task`
  `call_args` and operator `operator_args`) ride as a **single environment
  variable** at dispatch, which POSIX caps at ~128 KiB; `dexaflow compile` rejects a
  payload over **100 KiB** with a clear error naming the task. For large data, pass
  a **Connection** or an **external-storage** reference (S3/GCS) and fetch it inside
  the task: never a big dict/list literal.
- The operator is built inside its DAG, as in Airflow, so `self.dag_id` is the
  DAG's id: provider operators that write it into job labels or job ids
  (BigQuery's `airflow-dag` label, for one) name the real DAG. The DAG's
  `default_args` reach the operator too, and Airflow keeps the ones its
  constructor accepts: `default_args={"gcp_conn_id": "warehouse", "location":
  "US", "owner": "data"}` configures every BigQuery task of the DAG, and an
  argument the task passes itself wins, and a task group's `default_args` sit
  between the two, as in Airflow. The ones Dexaflow captures itself
  (retries, pools, the start date, params, callbacks) work as described on this
  page; `deferrable` counts only when the task sets it; a value `dag.json`
  cannot hold (an object, a callable) is named in the compile output and left
  out. A template field whose value ends in the operator's template extension
  (BigQuery's `.sql`, for one) is read from the DAG folder and rendered, as
  on Airflow; a name the context does not have renders as empty text. The
  file has to reach the image: list it in `include_paths`, since the
  generated Dockerfile copies only `dag.py` and what is listed there.
- The provider must be declared in `dexaflow.yaml` (`connectors:` or
  `dependencies:`). If it isn't, `dexaflow compile` fails and prints the exact line
  to add: no surprise `ModuleNotFoundError` in the pod.
- **Sensors** run in **poke mode** by default (the pod holds until the
  condition is met), or `mode="reschedule"` (ADR 0040 Phase B, #380/#389): the
  pod is released between pokes and the scheduler re-dispatches the sensor,
  preserving its `try_number`, once its next-poke time passes.
- **Jinja templating** renders the operator's `template_fields` with the run
  context (`{{ ds }}`, `{{ logical_date }}`, `{{ macros.ds_add(ds, 1) }}`,
  `{{ params.x }}`, `{{ var.value.x }}`). A field that fails to render fails
  the task attempt before `execute()`, with the field and the Jinja error in the
  task log, as on Airflow
  ([ADR 0084](/project/adrs/0084-template-render-errors-fail-the-task/)). For a
  context key Dexaflow does not provide yet, compute the value in a `@task` and
  pass it in.
- The task instance's **Rendered Templates** tab lists the operator's template
  fields under Airflow's names, from the DAG version the run used:
  `bash_command`, `env` and `cwd` for a bash task, `templates_dict`, `op_args`
  and `op_kwargs` for a python task, and the captured arguments of a provider
  operator. The values are the ones `dexaflow compile` recorded, not the
  rendered ones: a `{{ ds }}` shows as written, and the task log has what ran
  (#2894).
- A native task type (`bash`/`python`) always wins when it matches, so
  `BashOperator`/`HttpOperator`/`PythonOperator` keep their fast path.

### Not supported: `dexaflow compile` rejects these

{{% alert title="If your DAG uses any of these, it does not run on Dexaflow yet" color="danger" %}}
The contract is **loud rejection, not silent mistranslation**: a construct
Dexaflow cannot honor is refused at compile with an error naming it, rather
than run with different semantics
([#225](https://github.com/dexadata/dexaflow/issues/225)). The few exceptions,
constructs that still compile and fail or are ignored later, are listed
separately below and are being turned into compile errors.
{{% /alert %}}

Each entry names the workaround and, where support is planned, the tracking
issue.

A refusal met while `dag.py` is imported names the line that caused it, and
its class says why it was refused, so a tool that reads only the class still
knows what to do:

```
leoflow_parser.errors.UnsupportedConstructError: failed to import dag.py, line 13: dynamic task mapping (.expand/.partial/.expand_kwargs/.map/.zip): not supported by Dexaflow (...)
```

| Class | `code` | Cause |
|---|---|---|
| `UnsupportedConstructError` | `unsupported_construct` | A construct of this list, or an Airflow name or module Dexaflow does not provide |
| `UnsupportedOperatorError` | `unsupported_operator` | A custom operator class, an unsupported form of branching, or a pre-Airflow-3 operator import |
| `MissingModuleError` | `missing_module` | A module imported at the top of `dag.py` that is not installed where the DAG is compiled |
| `ProviderNotAvailableError` | `provider_not_available` | An Airflow provider module that fails to import at the top of `dag.py` |

All of them derive from `CompileError`, a `ValueError`, in
`leoflow_parser.errors`; the `code` strings never change, so a caller can
forward them without forwarding the message. An error in your own code, such
as a `NameError`, is not a refusal and keeps its own class and traceback.

**Control flow and structure**

- **Other branch operators**: subclasses of `BranchPythonOperator`,
  `ShortCircuitOperator` or of a provider branch operator such as
  `BranchSQLOperator`, `BranchPythonVirtualenvOperator` and
  `BranchExternalPythonOperator`: refused, with a message naming the
  supported spellings. Your own `BaseBranchOperator` subclass,
  `BranchSQLOperator`, `BranchDateTimeOperator`, `BranchDayOfWeekOperator`
  and a task group id returned by a branch are supported from 0.6.3
  ([#2349](https://github.com/dexadata/dexaflow/issues/2349)).
- **Trigger rules** `one_done`, `all_skipped`, `all_done_min_one_success`
  and `all_done_setup_success`: refused.
- **Dynamic task mapping** (`.expand` / `.partial`): refused. Static fan-in
  (collecting a list of task calls into a downstream task) works; dynamic
  fan-out, expanding one task into N instances at run time, does not.
- **Setup and teardown tasks** (`as_setup()`, `as_teardown()`, `@setup`,
  `@teardown`): refused at compile; express the cleanup as a downstream task
  with `trigger_rule="all_done"`. Not planned beyond the refusal.
- **Task loops** (`.loop()` on a `@task_group`, new in Airflow 3.4): refused
  at compile. A loop decides its number of iterations at run time, and a
  compiled DAG has a fixed set of tasks. Unroll a loop with a known bound
  into a chain of groups, or keep the loop inside one task's code.
- **Names new in the Airflow 3.4 Task SDK** (`ChainRetryPolicy`,
  `AssetAndTimeSchedule`, `AssetTriggeredTimetable`, `LoopDecision`,
  `deadline_reference`, `BaseDeadlineReference`): refused when `dag.py`
  imports them.
- **`chain_linear()`**: not available; use `chain()`, `cross_downstream()` or
  `>>` with lists. `chain()`, `cross_downstream()` and edge `Label`s compile
  (see [Dependencies between tasks](#dependencies-between-tasks)).
- **`EmptyOperator` from `airflow.sdk`**: refused, because Airflow has no
  `EmptyOperator` there either. Import it from
  `airflow.providers.standard.operators.empty`.

**Dependencies between DAGs and scheduling**

- **`ExternalTaskSensor`** compiles to a wait the scheduler evaluates with no
  pod; see
  [Waiting on another DAG](/author-dags/operators-sensors/#waiting-on-another-dag-externaltasksensor).
- **`TriggerDagRunOperator`** compiles to a run the scheduler creates itself,
  with no pod, and waits for with `wait_for_completion`; a subclass is refused.
  See
  [Triggering another DAG](/author-dags/operators-sensors/#triggering-another-dag-triggerdagrunoperator).
- **`ExternalTaskMarker`** compiles to a task that runs `true`; clearing it
  also clears the named task and its downstream in the other DAG's runs at the
  same logical date. A subclass is refused. See
  [Clearing across DAGs](/author-dags/operators-sensors/#clearing-across-dags-externaltaskmarker).
- **`LatestOnlyOperator`**: supported from 0.6.1, answered by the scheduler
  with no pod; a subclass is refused. See
  [LatestOnlyOperator, answered by the scheduler](/author-dags/operators-sensors/#latestonlyoperator-answered-by-the-scheduler).
- **Assets** (`schedule=[Asset(...)]`, `@asset`, `inlets=`, `outlets=`): not
  implemented; the import, or the argument, is refused at compile with a
  pointer to [#2352](https://github.com/dexadata/dexaflow/issues/2352), where a
  design is tracked.
- **`schedule=timedelta(...)` and `schedule="@continuous"`**: refused at
  compile from 0.5.11. Before, the DAG compiled with no schedule and only ran
  when triggered. Use a cron string or a preset, for example `"*/30 * * * *"`
  for every 30 minutes.
- **`end_date`**, on the DAG, on a task or in `default_args`: refused at
  compile from 0.5.11; it was dropped and the DAG kept running. Pause the DAG
  when it should stop.
- **Timetables**: `CronTriggerTimetable` compiles from 0.6.1
  ([#2351](https://github.com/dexadata/dexaflow/issues/2351)), imported from
  `airflow.sdk` (`airflow.timetables` belongs to Airflow's scheduler and is not
  in the task image). It is a cron string read in its own zone:
  `schedule=CronTriggerTimetable("0 3 * * *", timezone="Europe/Lisbon")` runs
  at 03:00 Lisbon time, whatever zone the `start_date` carries. Its
  `interval` and `run_immediately` arguments are refused, since Dexaflow runs
  have no data interval and start at the next cron time. Every other timetable
  (`EventsTimetable`, `MultipleCronTriggerTimetable`, `DeltaTriggerTimetable`,
  the data interval timetables, custom ones) is refused; use a cron string, a
  preset such as `@daily`, or `CronTriggerTimetable`.
- **A `priority_weight` other than 1, and
  `wait_for_past_depends_before_skipping=True`**: refused at compile, on a
  task or in the DAG's `default_args`, because the scheduler does not honor
  them and the run would proceed as if they were not set. Their default
  values (`1`, `False`) still compile. `depends_on_past` and
  `wait_for_downstream` compile from 0.6.2; see
  [Waiting on the previous run](#waiting-on-the-previous-run-depends_on_past).
- **`dagrun_timeout` and `max_consecutive_failed_dag_runs`** on the DAG:
  refused at compile from 0.5.10. A run never timed out and the DAG never
  paused after failed runs, so the DAG behaved as if they were unset. Their
  defaults (`None`, `0`) still compile. Use `execution_timeout` on the tasks
  to bound a run. A run timeout and deadline alerts are tracked in
  [#3137](https://github.com/dexadata/dexaflow/issues/3137); the `alerts:`
  block fires on failure only, so it does not stand in for them.
- **More DAG arguments Dexaflow does not honor**, refused at compile from
  0.5.11 when set to anything but their default: `sla_miss_callback`, `fail_fast`, `deadline`, `access_control` (access
  follows Dexaflow's roles), `allowed_run_types`, and the template options
  `render_template_as_native_obj`, `user_defined_macros`,
  `user_defined_filters`, `template_searchpath`, `template_undefined` and
  `jinja_environment_kwargs`. Each was dropped without a word before. The
  DAG's `on_failure_callback` and `on_success_callback`, refused from 0.5.11,
  now run once per settled run
  ([DAG-level callbacks](/author-dags/alerting/#dag-level-on_failure_callback-and-on_success_callback)).
- **`concurrency=` on the DAG**: refused at compile; Airflow 3 removed it. Use
  [`max_active_tasks`](#task-concurrency-per-run-max_active_tasks), a cap per
  DAG run.

**Operators and sensors**

- **Deferrable operators and sensors** (`deferrable=True`): refused at compile;
  Dexaflow has no triggerer
  ([ADR 0016](/project/adrs/0016-deferrable-tasks/)). Pass `deferrable=False`
  for a synchronous poke, or use `mode="reschedule"` on a sensor for a long
  wait. To compile a DAG that sets `deferrable=True` without editing it, set
  `compat: {deferrable: synchronous}` in its `dexaflow.yaml`: each such task
  then runs synchronously in its pod, a sensor in reschedule mode
  ([configuration](/reference/configuration/#defaults)).
- **Time sensors** (`DateTimeSensor`, `TimeSensor`): an operator argument that
  is a `datetime` or a `time` is refused, because the value cannot be carried
  in `dag.json`; pass `target_time` as a string or a template instead. A
  `timedelta` argument compiles from 0.6.1, so `TimeDeltaSensor` and
  `WaitSensor` run as ordinary sensors, one pod per poke (see
  [Sensors that run your function](/author-dags/operators-sensors/#sensors-that-run-your-function)).
  Scheduler waits with no pod are planned in
  [#2345](https://github.com/dexadata/dexaflow/issues/2345).
- **`on_failure_callback` on `@task.bash`**: refused. The command replaces the
  Python process, so nothing is left to run the callback; use a `@task` that
  runs the command with `subprocess`, or a downstream task with
  `trigger_rule="one_failed"`.
- **Virtualenv operators** (`PythonVirtualenvOperator`,
  `ExternalPythonOperator`, `@task.virtualenv`, `@task.external_python`):
  refused, by design. Each DAG already ships as its own image with its own
  dependencies; declare them in `dexaflow.yaml` and use `@task`.
- **KubernetesPodOperator** (and `KubernetesJobOperator`,
  `GKEStartPodOperator`, `EksPodOperator`, `@task.kubernetes`, subclasses
  included): refused, by design. Every Dexaflow task already runs in its own
  pod, and an author-controlled pod spec is the escalation surface the
  pod-per-task model exists to contain. Before 0.5.11 it compiled once the
  provider was declared, and then failed in the pod or ran outside admission.
- **`DockerOperator`, `DockerSwarmOperator` and `@task.docker`**: refused from
  0.5.11; a task pod has no Docker daemon. Run the work as a task of the DAG
  image.
- **Human in the loop operators** (`HITLOperator`, `ApprovalOperator`,
  `HITLBranchOperator`, `HITLEntryOperator`): refused from 0.5.11. They need
  the Airflow API server and a triggerer.
- **A subclass of a provider operator** (`class AuditedSQL(SQLExecuteQueryOperator)`):
  refused from 0.5.11. The pod ran the parent class by its class path, so
  every override was lost. Call the provider operator from a `@task`, or put
  the extra logic in a task before or after it.
- **A custom operator class** written in the project (a `BaseOperator` or
  `BaseSensorOperator` subclass): refused. Move the logic of its `execute` into
  a `@task`.
- **`@task.pyspark`, `@task.run_if` and `@task.skip_if`**: refused, each with
  its own message. Create the Spark session inside a `@task`; check a condition
  at the start of the task and return early.

**Python authoring**

- **`Variable.get` (or `set`) called at module level**: refused. The compiler
  has no Variable store, and a value read while parsing would be frozen into
  `dag.json`. Importing `Variable` at the top of the file is fine; call
  `Variable.get` inside the task, or use `{{ var.value.<key> }}` in a templated
  field.
- **Indexing a task's output** (`result["key"]`, the `multiple_outputs=True`
  pattern): refused. Pass the whole result to the downstream task and read the
  key there.
- **Task arguments Dexaflow does not honor**, refused at compile from 0.5.11
  when set on a task or in `default_args` to anything but their default:
  `email` (use an `alerts:` block; `email_on_failure` and `email_on_retry` do
  nothing without it and still compile), `retry_policy`,
  `sla` (removed in Airflow 3), `executor_config`, `resources` and `queue`
  (set `size:` or `resources:` in `dexaflow.yaml`), `executor`,
  `run_as_user`, `weight_rule`, `pre_execute`, `post_execute`,
  `on_execute_callback` and `on_skipped_callback`. Each was dropped without a
  word before.
- **Retry backoff** (from 0.5.12): `retry_exponential_backoff` and
  `max_retry_delay` work as in Airflow 3. The delay before try N is
  `retry_delay` times the multiplier to the power N minus 2, plus a jitter of
  up to the same amount again, capped by `max_retry_delay` and by one day.
  `True` means a multiplier of 2, and `0` or `1` keeps the delay constant. As
  in Airflow, `max_retry_delay` only caps a delay that grows. They were refused
  at compile in 0.5.11.
- **`default_args` in `dag.py`**: `retries`, `retry_delay`,
  `retry_exponential_backoff`, `max_retry_delay` (from 0.5.12),
  `execution_timeout`, `pool`, `pool_slots`, `trigger_rule` (from 0.5.11) and
  `on_failure_callback` are applied to every task that does not set its own
  ([the callback](/author-dags/alerting/#the-airflow-on_failure_callback) was
  dropped before 0.5.10). `start_date` there is the DAG's start date when the
  DAG sets none. Every argument above that Dexaflow refuses is refused there
  too. `owner` there is the DAG's owner when `dexaflow.yaml` names none (from
  0.6.4), and the `doc*` arguments are accepted and ignored.
- **`doc_md` on the DAG** (from 0.6.4) is shown behind the DAG page's "Dag
  Docs" button. It is shown as written: unlike Airflow, a value ending in
  `.md` is not read as a file, so put the text itself, or `__doc__`, in
  `doc_md`. A DAG that sets it is refused by a server older than 0.6.4, so
  upgrade the server before you deploy one.

### Run parameters and their schemas

`params=` on the DAG declares the parameters a run accepts, as in Airflow. A
bare value is a default; a `Param` adds a JSON Schema built from its keyword
arguments, and a `Param` without a default is required:

<!-- docs-example: skip (a fragment: the tasks are elided) -->
```python
from airflow.sdk import DAG, Param

with DAG(
    "my_pipeline",
    params={
        "limit": Param(100, type="integer", minimum=1),
        "region": Param(type="string", enum=["us", "eu"]),
    },
):
    ...
```

The control plane checks the schemas when the DAG is registered and validates
a run's `conf` against them when the run is triggered. A task's `xcom_schema`
in `dag.json` works the same way for the value the task pushes. These schemas
may `$ref` only into themselves (`#/$defs/...`) and the standard JSON Schema
meta-schemas. Since 0.5.1 any other reference, such as a `file://` URL or a
relative path, is refused with a schema error at registration, at trigger or
at the push, so inline what a schema needs instead of pointing at a file.

A task sees `params` (`{{ params.x }}`, `context["params"]`) the way Airflow
builds them: the DAG's declared defaults, then the task's own `params=`, then the
run's `conf`, each one winning over the one before for the same key. Since 0.5.5
this holds for every run: a scheduled run, which carries no `conf`, still gets
the DAG defaults, and an operator's `params=` is part of its template context.
Since 0.5.5 the same holds for the `params=` of a `BashOperator` and of
`@task(params=...)`, which the compiler now carries in `dag.json`. A task
param must be JSON-serializable, or `dexaflow compile` fails naming it.
`context["dag_run"].conf` is the run's `conf` alone, without the defaults.
A manual trigger stores the declared defaults in the run's `conf`, as the Airflow
UI's trigger form does, so on such a run a DAG default wins over a task param of
the same name.

### Clearing a task

Clearing a task (the UI's Clear, or
`POST /api/v2/dags/{dag_id}/clearTaskInstances`) runs it again as a new try
with a full retry budget, as Apache Airflow does:

- the budget is the `retries` of the DAG version the re-run executes, so a task
  with `retries: 3` gets three retries after a clear, whatever it spent before;
- its infra re-placements are reset, so it can survive a lost agent again;
- the XCom values of the attempts it clears are deleted, so a downstream task
  cannot read a value the new attempt did not write;
- `on_failure_callback` fires only on the final attempt.

The clear is one transaction: if the XCom values cannot be deleted, nothing is
cleared and the request fails. Before 0.5.1 a clear kept the spent retries,
and the UI could show "try 4 of 3".

#### Clearing onto the current version

By default a clear re-runs the version the run was created with. To re-run on
the DAG's current version, tick "Run with latest bundle version" in the Clear
dialog, or send `run_on_latest_version: true`. As in Airflow, this moves the
run only when the run has finished (`success` or `failed`) and none of its
task instances is `queued` or `running`. The run then takes the current
version's tasks in the same transaction:

- a task the version adds gets a task instance and runs in the re-opened run;
- a task the version dropped keeps its task instance, history and logs, in the
  new state `removed`. It is not run, and it does not count toward the run's
  outcome;
- a `removed` task whose task a later version declares again runs again as a
  new try.

A clear that names a task the current version dropped resets nothing for it.
See [ADR 0086](/project/adrs/0086-clear-rebinds-a-finished-run-with-its-task-set/)
for the reasoning.

#### Clearing a run that is still running

A run that is `queued` or `running`, or a finished run that still has a task
instance `queued` or `running` (marked failed or success while that task ran),
**keeps its DAG version**. Asking for the current version does not move it:

- the cleared tasks re-run on the run's own version, with that version's
  retries, as a clear without the option would;
- tasks already running finish on the image they started with;
- the response says the option was not applied, and why. Both clear routes,
  dry run included, add `run_on_latest_version_not_applied`, one entry per run
  with its `dag_run_id` and a `reason` such as `the run is running: only a
  finished run moves to the current version`. The run's version in the UI
  stays the one it had. The Clear dialog of the Airflow UI that Dexaflow ships
  does not display this field, so read it from the API when you need the
  reason.

To run the cleared tasks on the current version, first get the run to a
finished state with no task queued or running, then clear again with the
option:

1. wait for the run to finish, or mark it failed or success (the run page's
   **Mark run as**, or `PATCH /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}` with
   a `state`);
2. if you marked it while a task was still running, wait for that task to end;
3. clear again with `run_on_latest_version: true`.

Or trigger a new run, which always uses the current version.

For example, with `etl` still running on version 3 while version 4 is
current:

```bash
curl -sS -X POST -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  "$DEXAFLOW_URL/api/v2/dags/etl/dagRuns/$RUN_ID/clear" \
  -d '{"dry_run": true, "run_on_latest_version": true}' | jq .run_on_latest_version_not_applied
```

```json
[
  {
    "dag_run_id": "manual__2026-10-16T09:00:00+00:00",
    "reason": "the run is running: only a finished run moves to the current version"
  }
]
```

Once the run has finished, the same dry run answers no
`run_on_latest_version_not_applied`, and the clear with `"dry_run": false`
moves the run to version 4.

## dexaflow.yaml: deploy config

These are Dexaflow concerns, **not** Airflow operator attributes (you cannot invent
kwargs on an operator: the parser imports real Airflow and would raise).

```yaml
schema_version: "1.0"
dag_id: my_pipeline
description: Daily ETL.
owner: data-eng
tags: [etl]
python_version: "3.11"
dependencies:           # pip packages baked into the image
  - pandas==2.1.0
defaults:               # DAG-level defaults (applied to every task)
  retries: 1
  retry_delay_seconds: 30
staging:                # opt-in shared per-run RWX volume (ADR 0022)
  enabled: false
tasks:                  # per-task overrides, keyed by task_id (ADR 0023)
  transform:
    retries: 3
    resources:
      requests: { cpu: "2", memory: 4Gi }
```

### Binding + override layers (ADR 0023)

Config binds to the DAG by `dag_id` and to tasks by `task_id`. Three layers,
**most specific wins**:

```
task override (tasks.<id>)  >  DAG default (defaults)  >  platform default (server)
```

- `tasks.<id>` is merged at **compile** time onto the task in `dag.json`.
- Platform defaults are applied at **dispatch** time, filling gaps the artifact
  left empty (keeps the artifact portable across clusters), one resource
  dimension at a time: a task that declares only `ephemeral_storage`, or only
  cpu, still gets the platform default for the dimensions it left out. A
  dimension the task sets at all (a request or a limit) is entirely the task's
  ([#802](https://github.com/dexadata/dexaflow/issues/802)).
- **`staging` is DAG-level only**: one RWX volume is shared atomically by the
  whole run, so it cannot be per-task.

### Task size (`size`, ADR 0066)

`size` is how many slots of its pool a task takes while it is queued or
running: Airflow's `pool_slots`. It defaults to 1, so a pool of 8 slots runs
eight tasks of size 1, or two of size 4. A task that does not fit waits until
enough slots free up; it never fails for it. Smaller tasks cannot keep a task of
more than one slot out forever: once it has waited past
`scheduler.pool_starvation_threshold` (60s by default), the pool holds new
admissions until it fits. Tasks of size 1 never reserve a pool.

The Pools screen and `/api/v2/pools` count slots the same way: two tasks of
size 4 running in a pool of 8 show 8 occupied slots and 0 open, and each
state's count (`running_slots`, `queued_slots`, `scheduled_slots`,
`deferred_slots`) is the sum of its tasks' sizes. A task's size and pool are
recorded when its run starts, and a clear takes both from the version the
re-run executes, so a task a newer version moved to another pool is charged
there once it is cleared onto that version. The API's task instances report
the same `pool` and `pool_slots`.

```yaml
defaults:
  size: 1          # every task that sets none
tasks:
  train:
    size: 4        # this task takes 4 slots
```

`@task(pool_slots=4)` or an operator's `pool_slots=4` in `dag.py` sets the same
thing. Most specific wins: `tasks.<id>.size` > `pool_slots` in `dag.py` >
`defaults.size` > 1. The size counts only where pools are on, which is the
cluster edition by default; see [Pools](/operate/pools/) for naming a pool and
reading how full it is.

When the operator sets a resource unit (`executor.unit`, for example 250m CPU
and 512Mi memory per slot), the size also sizes the pod: a task of size 4 gets
1 CPU and 2Gi wherever it does not set cpu or memory itself, and a task whose
own `resources` ask for more than size x unit is refused when the DAG is
registered, with the size it would need.

### Guardrails (fail loudly, never silently)

- A `tasks:` entry naming a `task_id` absent from the DAG → **compile error**.
- A duplicate `task_id` key in the YAML → **parse error**.
- Across a monorepo, a duplicate `dag_id` is a CI-gate concern (one image per DAG).
- A task's `execution.labels` or `execution.annotations` key under the
  `leoflow.io/` prefix → **validation error**. That prefix belongs to Dexaflow's
  own pod metadata, which other components identify task and warm-worker pods
  by; use a prefix of your own (for example `team.example.com/owner`). A DAG
  version registered before this rule still runs, with those keys dropped from
  its pods.

## The development → deploy lifecycle

```mermaid
flowchart LR
  I[dexaflow init] --> D[dexaflow local<br/>hot-reload loop]
  D -->|save & iterate| D
  D --> G[git push]
  G --> CI[CI: dexaflow compile --build --push]
  CI --> REG[dexaflow push dag.json]
  REG --> PROD[(control plane<br/>immutable artifact)]
```

### 1 · Develop (fast, isolated)

```bash
dexaflow init dags/my_pipeline          # scaffold dag.py + dexaflow.yaml
dexaflow local dags/my_pipeline           # cluster-mode: real pods on an isolated k3d
# or: dexaflow local --executor=subprocess dags/my_pipeline   (fastest, host venv)
```

Open <http://localhost:8088>, the UI is marked **Dexaflow Local** (silver
edition badge); log in with the admin password generated by `dexaflow setup`
(or run `dexaflow local reset-password` if you misplaced it). Edit
`dag.py`/`dexaflow.yaml` and **save**; Dexaflow recompiles, re-runs the guardrails,
and re-registers. A bad binding prints an error in the terminal **immediately**:

```text
✗ dexaflow.yaml tasks: unknown task_id "transfrom"; the DAG defines [extract load transform]
```

Dexaflow Local is fully isolated from Demo/Cluster (own database, cluster, and ports):
**no split brain**. See [Operating modes](/concepts/editions/).

### 2 · Deploy (authoritative, immutable)

On `git push`, CI compiles + builds + pushes the artifact. The **same** parser,
overlay, and guardrails run as a gate, so what you tested in Dexaflow Local is what ships:

```bash
dexaflow compile dags/my_pipeline --image ghcr.io/org/my_pipeline:$GIT_SHA --build --push -o dag.json
dexaflow push dag.json
```

Without `-o` the artifact lands **next to the project**
(`dags/my_pipeline/dag.json`), not in the directory you ran the command from.
The pipelines below pass `-o` so the two lines agree wherever the job happens to
run.

Full, copy-pasteable pipelines for **GitHub Actions, GitLab CI, Google Cloud
Build/Run, and generic runners** are in **[CI/CD & deploy examples](/operate/cicd-deploy/)**.

#### What ends up in the image

`--build` bakes the build context into the image, and with the default
`project: "."` that context is your whole DAG directory. The image is pushed to
a registry and pulled by every pod that runs the DAG, so anything in it is
shared with everyone who can pull it.

`exclude_paths` in `dexaflow.yaml` decides what stays out. During the build it is
materialized as a `.dockerignore` in the context: merged with your own if you
have one, and removed afterwards, so the workspace is unchanged when the build
ends. Your rules come first and Dexaflow's last, which means `exclude_paths` has
the final word: a `!` re-include in your `.dockerignore` cannot silently defeat
an exclusion you declared in `dexaflow.yaml`.

Each entry is written out in the forms Docker honours rather than verbatim.
`.dockerignore` is **not** `.gitignore`: a pattern with no slash matches only at
the context root, so `__pycache__` alone would leave every nested one in the
image. Dexaflow emits `p`, `**/p` and `p/**` for a bare name: the last of those
is also what lets `exclude_paths` beat an earlier `!` rule, which re-stating the
plain pattern does not do.

For a dbt project, two things a host-side `dbt parse` leaves behind are
excluded automatically, scoped to each project directory: `logs/` and
`.user.yml`. Both matter beyond image size: `.user.yml` is dbt's
anonymous-usage cookie identifying *your* machine, and it is read by the in-pod
dbt, so every pod from that image reports as you; `logs/dbt.log` carries
absolute paths from the build host.

Nothing else in a dbt project is excluded, deliberately. `target/` holds the
manifest `dbt.manifest` points at, `dbt_packages/` is where `dbt deps`
installs, and `profiles.yml` may be a BYO profile you point `DBT_PROFILES_DIR`
at: each is a real input in a configuration people use, so excluding them
would break working projects.

Credentials are **not** excluded for you either. A `.env` can be a legitimate
input, a DAG calling `load_dotenv()` reads it at run time, and so can a BYO
`profiles.yml`, so dropping either silently would break that project far from
the cause. Instead the build warns:

```console
warning: .env is in the build context and will be baked into the image, which is
pushed to a registry and pulled by every pod that runs this DAG. If it holds
credentials, add ".env" to exclude_paths in dexaflow.yaml; if the image needs
it, add ".env" to allow_baked_files.
```

Act on it either way, and the warning stops:

- **Keep it out of the image** with `exclude_paths: [".env"]` when the file
  holds credentials. Pass them as connections and variables instead: they
  arrive as `AIRFLOW_CONN_*` and `AIRFLOW_VAR_*` from the control plane and
  never enter the image.
- **Ship it on purpose** with `allow_baked_files: [".env"]` when the DAG reads
  it and it holds nothing secret. The file still ships; the entry only records
  that someone decided so, where a reviewer sees it. An entry is the exact
  path the warning prints (`dbt/profiles.yml` for a profile inside the project
  directory), with forward slashes; a glob or a path outside the project is
  refused. A remote builder's separate warning that a file is uploaded with
  the build context is not affected: uploading is not baking.

The Airflow habit that misleads here: in Airflow the DAG files are synced or
mounted, so "what is in the repo" and "what is in the image" are separate
questions. In Dexaflow the project becomes the image, so "it is in
`.gitignore`, so it does not ship" is wrong: when the image copies the
project directory, only `exclude_paths` and your `.dockerignore` keep a file
out.

---

See also: [Concepts & glossary](/concepts/core-concepts/) · [Operating modes](/concepts/editions/)
· [HTTP API](/api-reference.html) · [ADR 0023: binding & overrides](/project/adrs/0023-dag-authoring-config-binding/).
