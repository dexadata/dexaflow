# Authoring a Dexaflow DAG

This server reads and operates the control plane. It does not write DAG files,
compile them or deploy them: those steps run in the author's workspace with the
`dexaflow` CLI, and a deploy goes through `dexaflow deploy` or the team's CI
pipeline. Use this guide to write the files, then hand the commands below to
the user (or run them, if you have a shell in their workspace).

Full reference: https://dexaflow.dexadata.ai/author-dags/dag-authoring/

## 1. The project

A DAG is a directory with two files, compiled into one immutable artifact
(`dag.json` plus a container image, versioned together):

```
dags/my_pipeline/
  dag.py          # real Apache Airflow SDK 3.2 code
  dexaflow.yaml   # deploy config (optional; leoflow.yaml is read too)
```

`dexaflow init dags/my_pipeline` scaffolds both. Name the directory after the
`dag_id`.

## 2. dag.py

Write Airflow 3 code with `from airflow.sdk import DAG, task`. TaskFlow and
classic operators both work:

```python
from airflow.sdk import DAG, task

@task
def extract() -> dict:
    return {"rows": 100}

@task
def load(data: dict) -> None:
    print(data["rows"])

with DAG("my_pipeline", schedule="@daily", catchup=False, tags=["etl"]):
    load(extract())
```

- Task types: `@task` / `PythonOperator`, `@task.bash` / `BashOperator`,
  `EmptyOperator` (from `airflow.providers.standard.operators.empty`), and any
  provider operator or sensor, which runs in a pod. Declare the provider's
  package in `dexaflow.yaml` `dependencies`, or compile fails.
- Every task runs in its own pod (Cluster) or subprocess (Local). Pass data
  between tasks with return values (XCom), not files or globals.
- A new DAG starts paused on its first deploy to a cluster. Pass
  `is_paused_upon_creation=False` to start it active.
- Use a cron string, a preset such as `@daily`, or `CronTriggerTimetable` as
  the schedule.
- Keep secrets out of the file: read Connections and Variables inside a task
  body, never at module level.

Refused at compile, with an error naming the construct (rewrite instead):
dynamic task mapping (`.expand`, `.partial`), setup and teardown tasks,
Assets (`schedule=[Asset(...)]`, `inlets`, `outlets`), `schedule=timedelta(...)`
and `@continuous`, `end_date`, `dagrun_timeout`,
`max_consecutive_failed_dag_runs`, `concurrency=` on the DAG, a
`priority_weight` other than 1, the trigger rules `one_done`, `all_skipped`,
`all_done_min_one_success` and `all_done_setup_success`, timetables other
than `CronTriggerTimetable`, and DAG arguments Dexaflow does not honor
(`sla_miss_callback`, `fail_fast`, `access_control`, custom Jinja macros and
filters). The reference lists the workaround for each.

## 3. dexaflow.yaml

Dexaflow concerns only, never operator arguments:

```yaml
schema_version: "1.0"
dag_id: my_pipeline
owner: data-eng
python_version: "3.11"
dependencies:            # pip packages baked into the image
  - pandas==2.2.3
defaults:                # applied to every task
  retries: 1
  retry_delay_seconds: 30
tasks:                   # per-task overrides, keyed by task_id
  load:
    retries: 3
```

A `tasks:` entry naming a task the DAG does not have is a compile error.

## 4. Check it locally

```bash
dexaflow validate dags/my_pipeline            # schema and syntax, sub-second
dexaflow validate --parse dags/my_pipeline    # also imports dag.py, as compile does
dexaflow compile dags/my_pipeline             # writes dag.json, nothing is pushed
dexaflow local dags/my_pipeline                # run it locally with hot reload
```

`validate` and `compile` prove the DAG's structure, not that every task can
run: only a real image build and a run prove that.

## 5. Deploy (outside this server)

```bash
dexaflow deploy --yes      # compile, build, push, pin the digest, register
```

or let CI run the same command on merge (recipes for GitHub Actions, GitLab
CI, Cloud Build, Argo, Tekton and Jenkins:
https://dexaflow.dexadata.ai/operate/cicd-deploy/). `dexaflow rollback
<dag_id>` makes an earlier version current again.

## 6. After the deploy, with this server

- `list_dag_versions` shows whether the new version reached the control
  plane and is current.
- `get_dag` shows the schedule, the next run, the paused flag and import
  errors.
- With run control on, `unpause_dag` and `trigger_run` start it (ask the user
  first).
- `list_runs` and `diagnose_run` follow the runs and explain a failure.
