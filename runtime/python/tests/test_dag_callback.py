"""The runtime's --dag-callback mode (ADR 0113, section 4).

The DAG module here declares a stand-in DAG object (what the runtime reads off
an Airflow DAG: dag_id, task_dict and the callbacks), so these run without
Airflow. The context is checked against Airflow 3.2's in
test_task_sdk_context_contract.py.
"""

import itertools
import json
import sys

import pytest

from leoflow_runtime import __main__, dag_callback

_counter = itertools.count()

_DAG = '''
SEEN = []


class Task:
    def __init__(self, task_id):
        self.task_id = task_id


class Dag:
    def __init__(self, dag_id, on_failure_callback=None, on_success_callback=None):
        self.dag_id = dag_id
        self.task_dict = {"extract": Task("extract"), "load": Task("load")}
        self.on_failure_callback = on_failure_callback
        self.on_success_callback = on_success_callback


def record(context):
    SEEN.append(context)


def boom(context):
    raise RuntimeError("the pager is down")


report = Dag("report", on_failure_callback=[boom, record], on_success_callback=record)
other = Dag("other", on_failure_callback=None)
'''

_TI = {"task_id": "load", "map_index": -1, "try_number": 2, "max_tries": 3, "state": "failed",
       "start_date": "2026-06-14T05:31:00Z", "end_date": "2026-06-14T05:32:00Z"}


@pytest.fixture
def dag_module(tmp_path, monkeypatch):
    name = f"cb_dag_{next(_counter)}"
    (tmp_path / f"{name}.py").write_text(_DAG)
    monkeypatch.syspath_prepend(str(tmp_path))
    for key, value in {
        "LEOFLOW_DAG_ID": "report",
        "LEOFLOW_TASK_ID": "__dag_callback__",
        "LEOFLOW_RUN_ID": "manual__1",
        "LEOFLOW_TRY_NUMBER": "1",
        "LEOFLOW_MAX_TRIES": "1",
        "LEOFLOW_TS": "2026-06-14T05:30:00Z",
        "LEOFLOW_DS": "2026-06-14",
        "LEOFLOW_RUN_STATE": "failed",
        "LEOFLOW_RUN_END_DATE": "2026-06-14T05:33:00Z",
        "LEOFLOW_UPSTREAM_TASK_IDS": json.dumps(["extract", "load"]),
        "LEOFLOW_UPSTREAM_XCOM": json.dumps({"extract": 7, "load": "rows"}),
    }.items():
        monkeypatch.setenv(key, value)
    yield name
    sys.modules.pop(name, None)


def _seen(name):
    return sys.modules[name].SEEN


def test_failure_callback_gets_the_relevant_task_instance(dag_module, monkeypatch, capsys):
    monkeypatch.setenv("LEOFLOW_DAG_CALLBACK_TI", json.dumps(_TI))
    # One callable raises: the others still run and the attempt fails.
    assert dag_callback.run_dag_callback("on_failure", dag_module) == 1
    (context,) = _seen(dag_module)
    ti = context["ti"]
    assert context["reason"] == "task_failure"
    assert context["dag"] is sys.modules[dag_module].report
    assert context["task"] is sys.modules[dag_module].report.task_dict["load"]
    # The relevant task's budget is 3 tries: Airflow's max_tries is its 2 retries.
    assert ti.task_id == "load" and ti.try_number == 2 and ti.max_tries == 2
    assert ti.state == "failed" and ti.map_index == -1
    assert ti.end_date.isoformat() == "2026-06-14T05:32:00+00:00"
    assert ti.duration == 60.0
    assert context["dag_run"].state == "failed"
    assert context["dag_run"].end_date.isoformat() == "2026-06-14T05:33:00+00:00"
    assert context["run_id"] == "manual__1"
    # The callback reads the XCom of every task of its run, the relevant one included.
    assert ti.xcom_pull("extract") == 7 and ti.xcom_pull("load") == "rows"
    assert "the pager is down" in capsys.readouterr().err


def test_success_callback_reason(dag_module, monkeypatch):
    monkeypatch.setenv("LEOFLOW_RUN_STATE", "success")
    monkeypatch.setenv("LEOFLOW_DAG_CALLBACK_TI", json.dumps({**_TI, "state": "success"}))
    assert dag_callback.run_dag_callback("on_success", dag_module) == 0
    (context,) = _seen(dag_module)
    assert context["reason"] == "success" and context["ti"].state == "success"


def test_without_a_relevant_task_the_context_is_dag_run_id_and_reason(dag_module, monkeypatch):
    monkeypatch.delenv("LEOFLOW_DAG_CALLBACK_TI", raising=False)
    assert dag_callback.run_dag_callback("on_success", dag_module) == 0
    (context,) = _seen(dag_module)
    assert set(context) == {"dag", "run_id", "reason"}
    assert context["run_id"] == "manual__1" and context["reason"] == "success"


def test_a_dag_without_the_callback_fails_the_attempt(dag_module, monkeypatch, capsys):
    monkeypatch.setenv("LEOFLOW_DAG_ID", "other")
    assert dag_callback.run_dag_callback("on_failure", dag_module) == 1
    assert "declares no on_failure_callback" in capsys.readouterr().err


def test_an_unknown_dag_fails_the_attempt(dag_module, monkeypatch, capsys):
    monkeypatch.setenv("LEOFLOW_DAG_ID", "missing")
    assert dag_callback.run_dag_callback("on_failure", dag_module) == 1
    assert "no DAG 'missing'" in capsys.readouterr().err


def test_main_dispatches_the_dag_callback_mode(dag_module, monkeypatch):
    monkeypatch.delenv("LEOFLOW_DAG_CALLBACK_TI", raising=False)
    assert __main__.main(["--dag-callback", "on_success", dag_module]) == 0
    assert len(_seen(dag_module)) == 1
    assert __main__.main(["--dag-callback", "on_retry", dag_module]) == 2
