---
title: Compatibility matrix
weight: 16
description: "Every Airflow construct, operator, decorator and argument the Dexaflow compiler refuses, generated from the compiler's own tables."
---

What the compiler refuses when it compiles a `dag.py`, with the reason or the
plan for each. A refusal happens at compile time, with the line of the DAG
file, never when the task runs. Anything Airflow offers that is not listed
here and that the [Airflow compatibility](/author-dags/airflow-compatibility/)
and [operators and sensors](/author-dags/operators-sensors/) pages describe
compiles.

The tables below are generated from the parser's refusal tables, so they
change only with the parser: run `make gen-compat-matrix` after changing one.
The parser tests fail while this page is stale. The gaps the Airflow conformance suite finds in
what does compile are tracked from
[#3072](https://github.com/dexadata/dexaflow/issues/3072).

<!-- BEGIN GENERATED compatmatrix -->
### Constructs

| Construct | Status | Reason, or what to do instead |
| --- | --- | --- |
| Dynamic task mapping (`.expand`, `.partial`, `.expand_kwargs`, `.map`, `.zip`) | Refused | dynamic task mapping (.expand/.partial/.expand_kwargs/.map/.zip): not supported by Dexaflow. Write each task, or loop inside one @task. Planned after 1.0 ([#376](https://github.com/dexadata/dexaflow/issues/376)). |
| Setup and teardown tasks | Refused | setup and teardown tasks (as_setup(), as_teardown(), @setup, @teardown) are not supported by Dexaflow: express the cleanup as a downstream task with trigger_rule='all_done' |
| Indexing a task's output (`result['key']`) | Refused | indexing a task's output (result['key'], as with multiple_outputs=True) is not supported by Dexaflow yet: pass the whole result to the downstream task and read the key there, or return each value from its own task |
| Assets, datasets and asset schedules | Refused | Assets: assets and asset driven schedules are not supported by Dexaflow yet ([#2352](https://github.com/dexadata/dexaflow/issues/2352)). Schedule the DAG with a cron string, or wait on the upstream data with a reschedule-mode sensor. |
| Timetables other than `CronTriggerTimetable` | Refused | Other timetables: Dexaflow supports one timetable, CronTriggerTimetable(cron, timezone=...), imported from airflow.sdk ([#2351](https://github.com/dexadata/dexaflow/issues/2351)). Use it, a cron string or a preset such as @daily. airflow.timetables belongs to Airflow's scheduler and is not in the task image. |
| Astronomer Cosmos (`DbtDag`, `DbtTaskGroup`) | Refused | Cosmos: Astronomer Cosmos (DbtDag, DbtTaskGroup) is not supported by Dexaflow, which runs dbt projects itself: use dbt_group() from dexaflow (https://dexaflow.dexadata.ai/author-dags/dbt/). |
| `deferrable=True` | Refused unless `compat.deferrable: synchronous` | Dexaflow has no triggerer. Set `deferrable=False`, use a reschedule-mode sensor, or set `compat: {deferrable: synchronous}` in `dexaflow.yaml`. |

Asset names refused by name: `Asset`, `AssetAlias`, `AssetAll`, `AssetAny`, `AssetWatcher`, `Dataset`, `DatasetAlias`, `asset`.

Timetables refused by name: `AssetOrTimeSchedule`, `ContinuousTimetable`, `CronDataIntervalTimetable`, `CronPartitionTimetable`, `DeltaDataIntervalTimetable`, `DeltaTriggerTimetable`, `EventsTimetable`, `MultipleCronTriggerTimetable`, `NullTimetable`, `OnceTimetable`, `PartitionedAssetTimetable`, `Timetable`.

### Operators

| Operator | Status | Reason, or what to do instead |
| --- | --- | --- |
| `DockerOperator` | Refused | It needs a Docker daemon, which a task pod does not have. Run the work as a task of the DAG's own image: a @task, or a BashOperator calling the tool, with its dependencies declared in dexaflow.yaml. |
| `DockerSwarmOperator` | Refused | It needs a Docker daemon, which a task pod does not have. Run the work as a task of the DAG's own image: a @task, or a BashOperator calling the tool, with its dependencies declared in dexaflow.yaml. |
| `EksPodOperator` | Refused | It starts a pod of its own, outside the admission, pools, secret scoping and log capture Dexaflow applies to every task. Run the work as a task of the DAG's own image: a @task, or a BashOperator calling the tool, with its dependencies declared in dexaflow.yaml. |
| `GKEStartJobOperator` | Refused | It starts a pod of its own, outside the admission, pools, secret scoping and log capture Dexaflow applies to every task. Run the work as a task of the DAG's own image: a @task, or a BashOperator calling the tool, with its dependencies declared in dexaflow.yaml. |
| `GKEStartPodOperator` | Refused | It starts a pod of its own, outside the admission, pools, secret scoping and log capture Dexaflow applies to every task. Run the work as a task of the DAG's own image: a @task, or a BashOperator calling the tool, with its dependencies declared in dexaflow.yaml. |
| `KubernetesJobOperator` | Refused | It starts a pod of its own, outside the admission, pools, secret scoping and log capture Dexaflow applies to every task. Run the work as a task of the DAG's own image: a @task, or a BashOperator calling the tool, with its dependencies declared in dexaflow.yaml. |
| `KubernetesPodOperator` | Refused | It starts a pod of its own, outside the admission, pools, secret scoping and log capture Dexaflow applies to every task. Run the work as a task of the DAG's own image: a @task, or a BashOperator calling the tool, with its dependencies declared in dexaflow.yaml. |
| `ExternalTaskMarker` subclass | Refused | Needs the state of another DAG's runs and tasks, kept in Airflow's metadata database. Use ExternalTaskMarker itself, which the Dexaflow clear follows. Tracked in [#2344](https://github.com/dexadata/dexaflow/issues/2344). |
| `ExternalTaskSensor` subclass | Refused | Needs the state of another DAG's runs and tasks, kept in Airflow's metadata database. Run the dependent work in the same DAG, or wait on the upstream DAG's output (a file, a table, an API) with a reschedule-mode sensor. Tracked in [#2340](https://github.com/dexadata/dexaflow/issues/2340). |
| `LatestOnlyOperator` subclass | Refused | Needs the DAG's run history, kept in Airflow's metadata database. Use LatestOnlyOperator itself, which the Dexaflow scheduler evaluates; a subclass's own choose_branch would never run. Tracked in [#2349](https://github.com/dexadata/dexaflow/issues/2349). |
| `TriggerDagRunOperator` subclass | Refused | Needs a new run of another DAG, created by the scheduler, kept in Airflow's metadata database. Use TriggerDagRunOperator itself, which the Dexaflow scheduler runs; a subclass's own execute would never run. Tracked in [#2343](https://github.com/dexadata/dexaflow/issues/2343). |
| `ApprovalOperator` | Refused | Human in the loop operators are not supported. |
| `HITLBranchOperator` | Refused | Human in the loop operators are not supported. |
| `HITLEntryOperator` | Refused | Human in the loop operators are not supported. |
| `HITLOperator` | Refused | Human in the loop operators are not supported. |

### TaskFlow decorators

| Decorator | Status | Reason, or what to do instead |
| --- | --- | --- |
| `@task.docker` | Refused | It needs a Docker daemon, which a task pod does not have. Instead, run the work as a task of the DAG's own image (a @task, or a BashOperator calling the tool), with its dependencies declared in dexaflow.yaml. |
| `@task.external_python` | Refused | It runs another interpreter. Instead, declare the packages in dexaflow.yaml dependencies: and use @task, which runs in the DAG's image. |
| `@task.kubernetes` | Refused | It starts a pod of its own, outside the admission, pools, secret scoping and log capture Dexaflow applies to every task. Instead, run the work as a task of the DAG's own image (a @task, or a BashOperator calling the tool), with its dependencies declared in dexaflow.yaml. |
| `@task.pyspark` | Refused | It needs a Spark session from a Spark connection. Instead, create the session inside a @task. |
| `@task.run_if` | Refused | It skips the task on a condition, which needs skip support Dexaflow does not have yet ([#2347](https://github.com/dexadata/dexaflow/issues/2347)). Instead, check the condition at the start of the @task and return early. |
| `@task.skip_if` | Refused | It skips the task on a condition, which needs skip support Dexaflow does not have yet ([#2347](https://github.com/dexadata/dexaflow/issues/2347)). Instead, check the condition at the start of the @task and return early. |
| `@task.virtualenv` | Refused | It builds a virtualenv per task. Instead, declare the packages in dexaflow.yaml dependencies: and use @task, which runs in the DAG's image. |

### Trigger rules

Supported: `all_done`, `all_failed`, `all_success`, `always`, `none_failed`, `none_failed_min_one_success`, `none_skipped`, `one_failed`, `one_success`. Any other trigger rule is refused.

### Task arguments accepted only at their default

| Argument | Accepted values | Note |
| --- | --- | --- |
| `email` | `None`, `''`, `[]` | Use an alerts: block in dexaflow.yaml. |
| `end_date` | `None` | Pause the DAG, or check the date in the task. |
| `executor` | `None` | Every task runs in its own pod. |
| `executor_config` | `None`, `{}` | Set size: or resources: for the task in dexaflow.yaml. |
| `inlets` | `None`, `[]` | Assets are not supported yet ([#2352](https://github.com/dexadata/dexaflow/issues/2352)). |
| `map_index_template` | `None` | Tracked in [#376](https://github.com/dexadata/dexaflow/issues/376). |
| `outlets` | `None`, `[]` | Assets are not supported yet ([#2352](https://github.com/dexadata/dexaflow/issues/2352)). |
| `post_execute` | `None` | Call the code at the end of a @task. |
| `pre_execute` | `None` | Call the code at the start of a @task. |
| `priority_weight` | `1` |  |
| `queue` | `None`, `'default'` | Set size: or resources: for the task in dexaflow.yaml. |
| `render_template_as_native_obj` | `False`, `None` |  |
| `resources` | `None` | Set size: or resources: for the task in dexaflow.yaml. |
| `retry_policy` | `None` | Retries follow retries and retry_delay. |
| `run_as_user` | `None` | The pod runs as the image's user. |
| `sla` | `None` | Airflow 3 removed it; use execution_timeout or an alerts: block in dexaflow.yaml. |
| `wait_for_past_depends_before_skipping` | `False` | A skip does not wait for the previous run; depends_on_past holds only a task that would start. |
| `weight_rule` | `None`, `'downstream'` |  |

### DAG arguments accepted only at their default

| Argument | Accepted values | Note |
| --- | --- | --- |
| `access_control` | `None` | Access follows Dexaflow's roles. |
| `allowed_run_types` | `None` |  |
| `dagrun_timeout` | `None` |  |
| `deadline` | `None` | Use an alerts: block in dexaflow.yaml. |
| `end_date` | `None` | Pause the DAG when it should stop. |
| `fail_fast` | `False` | Every task runs to its own end state. |
| `fail_stop` | `False` | Every task runs to its own end state. |
| `jinja_environment_kwargs` | `None` | Templates render with Airflow's default Jinja environment. |
| `max_consecutive_failed_dag_runs` | `0` |  |
| `render_template_as_native_obj` | `False` | Templates render with Airflow's default Jinja environment. |
| `sla_miss_callback` | `None` | Airflow 3 removed SLAs; use an alerts: block in dexaflow.yaml. |
| `template_searchpath` | `None` | Templates render with Airflow's default Jinja environment. |
| `template_undefined` | `None` | Templates render with Airflow's default Jinja environment. |
| `user_defined_filters` | `None` | Templates render with Airflow's default Jinja environment. |
| `user_defined_macros` | `None` | Templates render with Airflow's default Jinja environment. |

### Task callbacks

`on_failure_callback` runs. Refused on a task, own or from `default_args`: `on_success_callback`, `on_retry_callback`, `on_execute_callback`, `on_skipped_callback`.

### `ExternalTaskSensor` and `TriggerDagRunOperator` arguments

| Argument | Why it is refused |
| --- | --- |
| `ExternalTaskSensor(execution_date_fn=...)` | a callable, which the scheduler would have to run; use execution_delta |
| `ExternalTaskSensor(exponential_backoff=...)` | not supported; the wait looks again every poke_interval |
| `ExternalTaskSensor(external_task_group_id=...)` | not supported yet; name the group's tasks in external_task_ids |
| `ExternalTaskSensor(logical_date_fn=...)` | a callable, which the scheduler would have to run; use execution_delta |
| `ExternalTaskSensor(max_wait=...)` | not supported; the wait looks again every poke_interval |
| `ExternalTaskSensor(never_fail=...)` | not supported yet |
| `ExternalTaskSensor(soft_fail=...)` | not supported yet; the wait fails instead of skipping |
| `TriggerDagRunOperator(openlineage_inject_parent_info=...)` | not supported |
| `TriggerDagRunOperator(trigger_run_id_fn=...)` | a callable, which the scheduler would have to run |
<!-- END GENERATED compatmatrix -->
