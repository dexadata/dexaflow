"""A @task or python_callable declared inside a function, the usual shape of a
task group built by a helper (#2338), is not a module attribute: the runtime
finds it on the task in the DAG the module declares.

Needs the Task SDK, so it skips in the Airflow-free runtime job and runs in the
``runtime-authoring-contract`` job.
"""

import itertools
import json

import pytest

pytest.importorskip("airflow.sdk")

from leoflow_runtime import runner  # noqa: E402

_counter = itertools.count()

_DAG = '''
from airflow.sdk import DAG, TaskGroup, task
from airflow.providers.standard.operators.python import PythonOperator


def load():
    return "module level"


def table_group(name):
    with TaskGroup(group_id=name) as group:
        @task
        def load():
            return "loaded " + name

        def check():
            return "checked " + name

        @task.bash
        def shell():
            return "echo " + name

        load()
        PythonOperator(task_id="check", python_callable=check)
        shell()
    return group


with DAG("tables", schedule=None):
    table_group("sales") >> table_group("stock")
'''


def _dag(tmp_path, monkeypatch) -> str:
    name = f"sdk_nested_dag_{next(_counter)}"
    (tmp_path / f"{name}.py").write_text(_DAG)
    monkeypatch.syspath_prepend(str(tmp_path))
    monkeypatch.setenv("LEOFLOW_RETURN_VALUE_PATH", str(tmp_path / "rv.json"))
    monkeypatch.setenv("LEOFLOW_DAG_ID", "tables")
    return name


@pytest.mark.parametrize(("task_id", "fn_name", "want"), [
    ("stock.load", "load", "loaded stock"),
    ("sales.check", "check", "checked sales"),
])
def test_nested_callable_runs_by_task_id(tmp_path, monkeypatch, task_id, fn_name, want):
    dag = _dag(tmp_path, monkeypatch)
    monkeypatch.setenv("LEOFLOW_TASK_ID", task_id)
    runner.run(f"{dag}:{fn_name}#nested")
    assert json.loads((tmp_path / "rv.json").read_text()) == want


def test_nested_task_bash_execs_its_command(tmp_path, monkeypatch):
    dag = _dag(tmp_path, monkeypatch)
    monkeypatch.setenv("LEOFLOW_TASK_ID", "sales.shell")
    ran = []
    monkeypatch.setattr(runner, "_exec_task_bash", lambda name, cmd: ran.append(cmd))
    runner.run(f"{dag}:shell#nested")
    assert ran == ["echo sales"]


def test_nested_callable_missing_task_fails_clearly(tmp_path, monkeypatch):
    dag = _dag(tmp_path, monkeypatch)
    monkeypatch.setenv("LEOFLOW_TASK_ID", "nope.load")
    with pytest.raises(LookupError, match="nope.load"):
        runner.run(f"{dag}:load#nested")
