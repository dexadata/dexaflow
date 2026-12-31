"""The task context the runtime builds, checked against the pinned Task SDK (#1843).

The runtime hands operators, ``@task`` functions and bash commands a context it
builds itself (``runner._operator_context``), not the Task SDK's. These tests list
the keys of the SDK's ``Context`` TypedDict, the public attributes of its
``RuntimeTaskInstance`` and the fields of its ``DagRun`` (#2474), and fail when the
runtime neither provides one nor lists it below with the reason it cannot. A Task
SDK bump that adds a key, an attribute or a field therefore fails here, in the same
pull request, instead of in a provider at run time.

They need the Task SDK, so they skip in the Airflow-free runtime job and run in the
``runtime-authoring-contract`` job, which installs the version ``runtime/Dockerfile``
pins.
"""

import json
import sys

import pytest

pytest.importorskip("airflow.sdk")

from airflow.sdk.api.datamodels._generated import DagRun  # noqa: E402
from airflow.sdk.definitions.context import Context  # noqa: E402
from airflow.sdk.execution_time.task_runner import RuntimeTaskInstance  # noqa: E402
from pydantic import BaseModel  # noqa: E402

from leoflow_runtime import runner  # noqa: E402

# Context keys the runtime does not provide, each with the reason. A key leaves
# this list in the change that provides it.
CONTEXT_KEYS_NOT_PROVIDED = {
    "asset_state_store": "assets are not delivered to the task pod",
    "inlet_events": "assets are not delivered to the task pod",
    "inlets": "assets are not delivered to the task pod",
    "loop": "task loops (Airflow 3.4) are refused at compile time",
    "outlet_events": "assets are not delivered to the task pod",
    "outlets": "assets are not delivered to the task pod",
    "triggering_asset_events": "assets are not delivered to the task pod",
    "expanded_ti_count": "the pod runs one task instance; no mapping data is delivered",
    "map_index_template": "the pod runs one task instance; no mapping data is delivered",
    "partition_date": "Dexaflow runs have no partition",
    "partition_key": "Dexaflow runs have no partition",
    "prev_data_interval_start_success": "the previous successful run is not delivered",
    "prev_data_interval_end_success": "the previous successful run is not delivered",
    "prev_start_date_success": "the previous successful run is not delivered",
    "prev_end_date_success": "the previous successful run is not delivered",
    "reason": "only a DAG-level callback's context carries it (ADR 0113)",
    "task_reschedule_count": "the agent delivers the first reschedule time, not the count",
    "test_mode": "the Task SDK itself does not set it",
}

# Public RuntimeTaskInstance attributes the runtime's task instance does not have.
TI_ATTRIBUTES_NOT_PROVIDED = {
    "axcom_pull": "async XCom is not supported",
    "axcom_push": "async XCom is not supported",
    "bundle_instance": "the image carries the DAG; there is no DAG bundle",
    "context_carrier": "no trace context is delivered to the task",
    "dag_version_id": "the DAG version id is not delivered to the task",
    "expanded_ti_count": "the pod runs one task instance; no mapping data is delivered",
    "id": "the task instance row is not delivered to the task",
    "is_mapped": "no mapping data is delivered",
    "loop": "task loops (Airflow 3.4) are refused at compile time",
    "loop_decision": "task loops (Airflow 3.4) are refused at compile time",
    "mark_success_url": "the task instance row is not delivered to the task",
    "queue": "the task instance row is not delivered to the task",
    "region_id": "task loops (Airflow 3.4) are refused at compile time",
    "region_index": "task loops (Airflow 3.4) are refused at compile time",
    "rendered_map_index": "no mapping data is delivered",
    "get_dag": "the runtime does not load the DAG object",
    "get_dagrun_state": "needs the metastore, which the task cannot reach",
    "get_dr_count": "needs the metastore, which the task cannot reach",
    "get_previous_dagrun": "needs the metastore, which the task cannot reach",
    "get_previous_ti": "needs the metastore, which the task cannot reach",
    "get_relevant_upstream_map_indexes": "no mapping data is delivered",
    "get_task_breadcrumbs": "needs the metastore, which the task cannot reach",
    "get_task_states": "needs the metastore, which the task cannot reach",
    "get_ti_count": "needs the metastore, which the task cannot reach",
    "get_template_context": "the runtime hands the context to execute() and callbacks",
    "render_templates": "the runtime renders the template fields itself",
    "sentry_integration": "Sentry is not integrated",
    "update_dagrun_note": "needs the metastore, which the task cannot reach",
}

# Task SDK DagRun fields the runtime's dag_run does not have (#2474).
DAGRUN_ATTRIBUTES_NOT_PROVIDED = {
    "clear_number": "the run's clear count is not delivered to the task",
    "consumed_asset_events": "assets are not delivered to the task pod",
    "note": "the run note is free text the task does not need; it is not delivered",
    "partition_date": "Dexaflow runs have no partition",
    "partition_key": "Dexaflow runs have no partition",
    "team_name": "Dexaflow has no multi-team runs",
    "triggering_user_name": "the triggering user is not delivered to the task",
}

# Every value the agent delivers, so the context is the fullest the runtime builds.
_AGENT_ENV = {
    # The agent offers the task state store on a socket (ADR 0124).
    "DEXAFLOW_TASK_STATE_SOCKET": "/nonexistent/state.sock",
    "LEOFLOW_DAG_ID": "report",
    "LEOFLOW_TASK_ID": "build",
    "LEOFLOW_RUN_ID": "scheduled__2026-06-14T05:30:00+00:00",
    "LEOFLOW_TRY_NUMBER": "1",
    "LEOFLOW_MAX_TRIES": "1",
    "LEOFLOW_TS": "2026-06-14T05:30:00Z",
    "LEOFLOW_DS": "2026-06-14",
    "LEOFLOW_DATA_INTERVAL_START": "2026-06-13T05:30:00Z",
    "LEOFLOW_DATA_INTERVAL_END": "2026-06-14T05:30:00Z",
    "LEOFLOW_PARAMS": json.dumps({"table": "orders"}),
    "LEOFLOW_RUN_CONF": json.dumps({"table": "orders"}),
    "LEOFLOW_RUN_TYPE": "scheduled",
    "LEOFLOW_RUN_START_DATE": "2026-06-14T05:30:07Z",
    "LEOFLOW_RUN_AFTER": "2026-06-14T05:30:00Z",
    "LEOFLOW_RUN_STATE": "running",
}

_FAILING_TASK = """
SEEN = []


def _capture(context):
    SEEN.append(sorted(context))


def task():
    raise RuntimeError("fail on purpose to reach on_failure_callback")


task.on_failure_callback = _capture
"""


def _sdk_context_keys() -> set:
    return set(Context.__annotations__)


def _sdk_ti_attributes() -> set:
    names = set(RuntimeTaskInstance.model_fields)
    names |= {n for n in dir(RuntimeTaskInstance) if not n.startswith("_")}
    return names - {n for n in dir(BaseModel) if not n.startswith("_")}


def _provided_context_keys(tmp_path, monkeypatch) -> set:
    """Run a failing @task through the real entry point with every value the agent
    delivers, and return the keys its on_failure_callback received: the fullest
    context the runtime builds."""
    for name, value in {
        **_AGENT_ENV,
        "LEOFLOW_ON_FAILURE_CALLBACK": "1",
        "LEOFLOW_RETURN_VALUE_PATH": str(tmp_path / "rv.json"),
    }.items():
        monkeypatch.setenv(name, value)
    (tmp_path / "contract_dag.py").write_text(_FAILING_TASK)
    monkeypatch.syspath_prepend(str(tmp_path))
    monkeypatch.delitem(sys.modules, "contract_dag", raising=False)
    with pytest.raises(RuntimeError):
        runner.run("contract_dag:task")
    (seen,) = sys.modules["contract_dag"].SEEN
    return set(seen)


def test_context_covers_the_task_sdk_context(tmp_path, monkeypatch):
    provided = _provided_context_keys(tmp_path, monkeypatch)
    missing = _sdk_context_keys() - provided - set(CONTEXT_KEYS_NOT_PROVIDED)
    assert not missing, (
        f"the pinned Task SDK's Context has keys the runtime neither provides nor "
        f"lists in CONTEXT_KEYS_NOT_PROVIDED: {sorted(missing)}")


def test_context_exemptions_are_current(tmp_path, monkeypatch):
    provided = _provided_context_keys(tmp_path, monkeypatch)
    exempt = set(CONTEXT_KEYS_NOT_PROVIDED)
    assert not exempt & provided, f"provided now, drop the exemption: {sorted(exempt & provided)}"
    gone = exempt - _sdk_context_keys()
    assert not gone, f"no longer in the Task SDK's Context, drop the exemption: {sorted(gone)}"


def test_context_has_no_keys_outside_the_task_sdk(tmp_path, monkeypatch):
    extra = _provided_context_keys(tmp_path, monkeypatch) - _sdk_context_keys()
    assert not extra, f"keys the Task SDK's Context does not define: {sorted(extra)}"


def test_task_instance_covers_the_runtime_task_instance(monkeypatch):
    monkeypatch.setenv("LEOFLOW_TASK_ID", "build")
    ti = runner._operator_context()["ti"]
    missing = {
        name for name in _sdk_ti_attributes() - set(TI_ATTRIBUTES_NOT_PROVIDED)
        if not hasattr(ti, name)
    }
    assert not missing, (
        f"the pinned Task SDK's RuntimeTaskInstance has attributes the runtime's task "
        f"instance neither has nor lists in TI_ATTRIBUTES_NOT_PROVIDED: {sorted(missing)}")


def test_task_instance_exemptions_are_current():
    ti = runner._operator_context()["ti"]
    exempt = set(TI_ATTRIBUTES_NOT_PROVIDED)
    provided = {name for name in exempt if hasattr(ti, name)}
    assert not provided, f"provided now, drop the exemption: {sorted(provided)}"
    gone = exempt - _sdk_ti_attributes()
    assert not gone, f"no longer on RuntimeTaskInstance, drop the exemption: {sorted(gone)}"


def _full_dag_run(monkeypatch):
    for name, value in _AGENT_ENV.items():
        monkeypatch.setenv(name, value)
    return runner._operator_context()["dag_run"]


def test_dag_run_covers_the_task_sdk_dag_run(monkeypatch):
    dag_run = _full_dag_run(monkeypatch)
    missing = {
        name for name in set(DagRun.model_fields) - set(DAGRUN_ATTRIBUTES_NOT_PROVIDED)
        if not hasattr(dag_run, name)
    }
    assert not missing, (
        f"the pinned Task SDK's DagRun has fields the runtime's dag_run neither has "
        f"nor lists in DAGRUN_ATTRIBUTES_NOT_PROVIDED: {sorted(missing)}")


def test_dag_run_exemptions_are_current(monkeypatch):
    dag_run = _full_dag_run(monkeypatch)
    exempt = set(DAGRUN_ATTRIBUTES_NOT_PROVIDED)
    provided = {name for name in exempt if hasattr(dag_run, name)}
    assert not provided, f"provided now, drop the exemption: {sorted(provided)}"
    gone = exempt - set(DagRun.model_fields)
    assert not gone, f"no longer on DagRun, drop the exemption: {sorted(gone)}"


def test_dag_run_values_have_the_task_sdk_types(monkeypatch):
    # The provided fields validate as a Task SDK DagRun, so a provider gets the
    # types it expects (datetimes, a DagRunState value).
    dag_run = _full_dag_run(monkeypatch)
    fields = {
        name: getattr(dag_run, name) for name in DagRun.model_fields
        if name not in DAGRUN_ATTRIBUTES_NOT_PROVIDED
    }
    # The exempt fields the model requires get neutral values; they are not ours.
    exempt_required = {"clear_number": 0, "consumed_asset_events": [], "partition_key": None}
    DagRun.model_validate({**exempt_required, **fields})


# A DAG-level callback (ADR 0113): Airflow 3.2 builds its context from the
# relevant task instance's whole template context plus ``reason``
# (DagRun.execute_dag_callbacks), or from dag, run_id and reason alone.
_CALLBACK_DAG = """
from airflow.sdk import DAG, BaseOperator

SEEN = []


def _capture(context):
    SEEN.append(context)


with DAG("report", schedule=None, on_failure_callback=_capture):
    BaseOperator(task_id="build")
"""

_RELEVANT_TI = {
    "task_id": "build", "map_index": -1, "try_number": 1, "max_tries": 1, "state": "failed",
    "start_date": "2026-06-14T05:31:00Z", "end_date": "2026-06-14T05:32:00Z",
}


def _callback_context(tmp_path, monkeypatch, relevant_ti):
    from leoflow_runtime import dag_callback

    for name, value in {**_AGENT_ENV, "LEOFLOW_TASK_ID": "__dag_callback__",
                        "LEOFLOW_RUN_STATE": "failed",
                        "LEOFLOW_RUN_END_DATE": "2026-06-14T05:33:00Z"}.items():
        monkeypatch.setenv(name, value)
    if relevant_ti is None:
        monkeypatch.delenv("LEOFLOW_DAG_CALLBACK_TI", raising=False)
    else:
        monkeypatch.setenv("LEOFLOW_DAG_CALLBACK_TI", json.dumps(relevant_ti))
    (tmp_path / "callback_dag.py").write_text(_CALLBACK_DAG)
    monkeypatch.syspath_prepend(str(tmp_path))
    monkeypatch.delitem(sys.modules, "callback_dag", raising=False)
    assert dag_callback.run_dag_callback("on_failure", "callback_dag") == 0
    (context,) = sys.modules["callback_dag"].SEEN
    return context


def test_dag_callback_context_is_the_task_context_and_reason(tmp_path, monkeypatch):
    context = _callback_context(tmp_path, monkeypatch, _RELEVANT_TI)
    # A DAG-level callback answers a settled run, not a raised error, so like
    # Airflow it gets no "exception" (ADR 0113); a Task SDK that annotates the
    # key must not make it expected here.
    # Nor a task state store: it belongs to a task instance (ADR 0124).
    expected = (_sdk_context_keys() - (set(CONTEXT_KEYS_NOT_PROVIDED) - {"reason"})
                - {"exception", "task_state_store"})
    assert set(context) == expected
    assert context["reason"] == "task_failure"
    assert context["ti"].task_id == "build" and context["ti"].state == "failed"
    assert context["task"] is context["dag"].task_dict["build"]


def test_dag_callback_context_without_a_relevant_task(tmp_path, monkeypatch):
    from airflow.sdk import DAG

    context = _callback_context(tmp_path, monkeypatch, None)
    assert set(context) == {"dag", "run_id", "reason"}
    assert isinstance(context["dag"], DAG)
