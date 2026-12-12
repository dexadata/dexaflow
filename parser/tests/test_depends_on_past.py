"""depends_on_past, wait_for_downstream and ignore_first_depends_on_past reach
dag.json (#2350): the scheduler holds a task until its instance in the previous
run succeeded or was skipped, as Airflow does."""
from __future__ import annotations

import json
import textwrap
from pathlib import Path

import pytest

from leoflow_parser.compiler import compile_dag


def _compile(monkeypatch, tmp_path: Path, body: str) -> dict:
    monkeypatch.setenv("LEOFLOW_PROJECT_CONFIG_JSON", json.dumps({"schema_version": "1.0"}))
    src = tmp_path / "dag.py"
    src.write_text(textwrap.dedent(body))
    return compile_dag(str(src), str(tmp_path / "ignored.json"), "img:v1", dag_version="v1")


def _tasks(spec: dict) -> dict:
    return {t["task_id"]: t for t in spec["tasks"]}


def test_depends_on_past_is_carried_from_the_task(monkeypatch, tmp_path):
    tasks = _tasks(_compile(monkeypatch, tmp_path, """
        from airflow.sdk import DAG, task
        from airflow.providers.standard.operators.bash import BashOperator
        @task(depends_on_past=True)
        def a(): ...
        with DAG("g"):
            a()
            BashOperator(task_id="b", bash_command="true", depends_on_past=True)
            BashOperator(task_id="c", bash_command="true")
    """))
    assert tasks["a"]["depends_on_past"] is True
    assert tasks["b"]["depends_on_past"] is True
    assert "depends_on_past" not in tasks["c"]
    assert "wait_for_downstream" not in tasks["a"]
    assert "ignore_first_depends_on_past" not in tasks["a"]


def test_depends_on_past_is_carried_on_a_provider_operator(monkeypatch, tmp_path):
    tasks = _tasks(_compile(monkeypatch, tmp_path, """
        from airflow.sdk import DAG
        from airflow.providers.postgres.operators.postgres import PostgresOperator
        with DAG("g"):
            PostgresOperator(task_id="q", sql="select 1", depends_on_past=True)
    """))
    assert tasks["q"]["depends_on_past"] is True
    # A scheduling argument, not one of the operator's own: the pod does not
    # get it back as a constructor argument.
    assert "depends_on_past" not in json.dumps(tasks["q"].get("operator_args", {}))


def test_depends_on_past_comes_from_default_args_unless_the_task_sets_it(monkeypatch, tmp_path):
    tasks = _tasks(_compile(monkeypatch, tmp_path, """
        from airflow.sdk import DAG
        from airflow.providers.standard.operators.bash import BashOperator
        with DAG("g", default_args={"depends_on_past": True}):
            BashOperator(task_id="b", bash_command="true")
            BashOperator(task_id="c", bash_command="true", depends_on_past=False)
    """))
    assert tasks["b"]["depends_on_past"] is True
    assert "depends_on_past" not in tasks["c"]


def test_wait_for_downstream_implies_depends_on_past(monkeypatch, tmp_path):
    # Airflow's BaseOperator sets depends_on_past when wait_for_downstream is
    # set, even over an explicit depends_on_past=False.
    tasks = _tasks(_compile(monkeypatch, tmp_path, """
        from airflow.sdk import DAG
        from airflow.providers.standard.operators.bash import BashOperator
        with DAG("g", default_args={"wait_for_downstream": True}):
            BashOperator(task_id="b", bash_command="true", depends_on_past=False)
            BashOperator(task_id="c", bash_command="true", wait_for_downstream=False)
    """))
    assert tasks["b"]["wait_for_downstream"] is True
    assert tasks["b"]["depends_on_past"] is True
    assert "wait_for_downstream" not in tasks["c"]
    assert "depends_on_past" not in tasks["c"]


def test_ignore_first_depends_on_past_is_carried_only_with_depends_on_past(monkeypatch, tmp_path):
    tasks = _tasks(_compile(monkeypatch, tmp_path, """
        from airflow.sdk import DAG
        from airflow.providers.standard.operators.bash import BashOperator
        with DAG("g", default_args={"ignore_first_depends_on_past": True}):
            BashOperator(task_id="b", bash_command="true", depends_on_past=True)
            BashOperator(task_id="c", bash_command="true")
    """))
    assert tasks["b"]["ignore_first_depends_on_past"] is True
    assert "ignore_first_depends_on_past" not in tasks["c"]


def test_ignore_first_false_is_not_emitted(monkeypatch, tmp_path):
    tasks = _tasks(_compile(monkeypatch, tmp_path, """
        from airflow.sdk import DAG
        from airflow.providers.standard.operators.bash import BashOperator
        with DAG("g"):
            BashOperator(task_id="b", bash_command="true", depends_on_past=True,
                         ignore_first_depends_on_past=False)
    """))
    assert "ignore_first_depends_on_past" not in tasks["b"]


def test_task_group_default_args_set_depends_on_past(monkeypatch, tmp_path):
    tasks = _tasks(_compile(monkeypatch, tmp_path, """
        from airflow.sdk import DAG, TaskGroup
        from airflow.providers.standard.operators.bash import BashOperator
        with DAG("g"):
            with TaskGroup("tg", default_args={"depends_on_past": True}):
                BashOperator(task_id="b", bash_command="true")
    """))
    assert tasks["tg.b"]["depends_on_past"] is True


@pytest.mark.parametrize("value", ["1", "'yes'"])
def test_a_non_bool_depends_on_past_is_refused(monkeypatch, tmp_path, value):
    with pytest.raises(ValueError) as excinfo:
        _compile(monkeypatch, tmp_path, f"""
            from airflow.sdk import DAG
            from airflow.providers.standard.operators.bash import BashOperator
            with DAG("g"):
                BashOperator(task_id="b", bash_command="true", depends_on_past={value})
        """)
    assert "depends_on_past" in str(excinfo.value)
    assert "'b'" in str(excinfo.value)


def test_wait_for_past_depends_before_skipping_is_still_refused(monkeypatch, tmp_path):
    with pytest.raises(ValueError) as excinfo:
        _compile(monkeypatch, tmp_path, """
            from airflow.sdk import DAG
            from airflow.providers.standard.operators.bash import BashOperator
            with DAG("g"):
                BashOperator(task_id="b", bash_command="true", depends_on_past=True,
                             wait_for_past_depends_before_skipping=True)
        """)
    assert "wait_for_past_depends_before_skipping" in str(excinfo.value)
