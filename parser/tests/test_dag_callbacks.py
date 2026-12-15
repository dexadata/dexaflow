"""DAG-level on_failure_callback and on_success_callback (ADR 0113, #2568).

The compiler records which of the two a DAG declares, never the callable: the
control plane runs one callback attempt when a run settles, and the runtime
imports the DAG module to call it. The task id ``__dag_callback__`` is reserved
for that attempt, so no user task may take it.
"""
from __future__ import annotations

import json
import textwrap
from pathlib import Path

import pytest

from leoflow_parser.compiler import compile_dag


def _compile(monkeypatch, tmp_path: Path, body: str) -> dict:
    monkeypatch.setenv("LEOFLOW_PROJECT_CONFIG_JSON", json.dumps({"schema_version": "1.0"}))
    src = tmp_path / "my_dag.py"
    src.write_text(textwrap.dedent(body))
    return compile_dag(str(src), str(tmp_path / "ignored.json"), "img:v1", dag_version="v1")


def _refusal(monkeypatch, tmp_path: Path, body: str) -> str:
    with pytest.raises(ValueError) as excinfo:
        _compile(monkeypatch, tmp_path, body)
    return str(excinfo.value)


def test_dag_on_failure_callback_is_recorded(monkeypatch, tmp_path):
    spec = _compile(monkeypatch, tmp_path, """
        from airflow.sdk import DAG, task
        def notify(context): ...
        @task
        def a(): ...
        with DAG("g", on_failure_callback=notify):
            a()
    """)
    assert spec["dag_callbacks"] == ["on_failure"]
    assert spec["dag_module"] == "my_dag"
    assert "on_failure_callback" not in spec["tasks"][0]


def test_dag_on_success_callback_is_recorded(monkeypatch, tmp_path):
    spec = _compile(monkeypatch, tmp_path, """
        from airflow.sdk import DAG, task
        def notify(context): ...
        @task
        def a(): ...
        with DAG("g", on_success_callback=notify):
            a()
    """)
    assert spec["dag_callbacks"] == ["on_success"]


def test_both_dag_callbacks_as_lists_are_recorded(monkeypatch, tmp_path):
    spec = _compile(monkeypatch, tmp_path, """
        from airflow.sdk import DAG, task
        def one(context): ...
        def two(context): ...
        @task
        def a(): ...
        with DAG("g", on_success_callback=[one, two], on_failure_callback=[one]):
            a()
    """)
    assert spec["dag_callbacks"] == ["on_failure", "on_success"]


def test_dag_callbacks_set_by_the_dag_decorator_are_recorded(monkeypatch, tmp_path):
    spec = _compile(monkeypatch, tmp_path, """
        from airflow.sdk import dag, task
        def notify(context): ...
        @dag(dag_id="g", on_failure_callback=notify)
        def pipeline():
            @task
            def a(): ...
            a()
        pipeline()
    """)
    assert spec["dag_callbacks"] == ["on_failure"]


def test_a_dag_without_callbacks_keeps_its_shape(monkeypatch, tmp_path):
    spec = _compile(monkeypatch, tmp_path, """
        from airflow.sdk import DAG, task
        @task
        def a(): ...
        with DAG("g", on_failure_callback=None, on_success_callback=[]):
            a()
    """)
    assert "dag_callbacks" not in spec
    assert "dag_module" not in spec


def test_notifier_as_dag_callback_is_recorded(monkeypatch, tmp_path):
    spec = _compile(monkeypatch, tmp_path, """
        from airflow.sdk import DAG, task
        from airflow.providers.slack.notifications.slack import SlackNotifier
        @task
        def a(): ...
        with DAG("g", on_failure_callback=SlackNotifier(text="failed")):
            a()
    """)
    assert spec["dag_callbacks"] == ["on_failure"]


def test_task_on_success_callback_stays_refused(monkeypatch, tmp_path):
    message = _refusal(monkeypatch, tmp_path, """
        from airflow.sdk import DAG, task
        def notify(context): ...
        @task(on_success_callback=notify)
        def a(): ...
        with DAG("g"):
            a()
    """)
    assert "on_success_callback" in message


def test_sla_miss_callback_stays_refused(monkeypatch, tmp_path):
    message = _refusal(monkeypatch, tmp_path, """
        from airflow.sdk import DAG, task
        def notify(*args): ...
        @task
        def a(): ...
        with DAG("g", sla_miss_callback=notify):
            a()
    """)
    assert "sla_miss_callback" in message


@pytest.mark.parametrize("decl", [
    "@task(task_id='__dag_callback__')\n        def a(): ...",
    "@task\n        def __dag_callback__(): ...",
])
def test_reserved_callback_task_id_is_refused(monkeypatch, tmp_path, decl):
    name = "a" if "task_id" in decl else "__dag_callback__"
    message = _refusal(monkeypatch, tmp_path, f"""
        from airflow.sdk import DAG, task
        {decl}
        with DAG("g"):
            {name}()
    """)
    assert "'__dag_callback__'" in message
    assert "reserved" in message


def test_reserved_callback_task_id_is_refused_for_an_operator(monkeypatch, tmp_path):
    message = _refusal(monkeypatch, tmp_path, """
        from airflow.sdk import DAG
        from airflow.providers.standard.operators.empty import EmptyOperator
        with DAG("g"):
            EmptyOperator(task_id="__dag_callback__")
    """)
    assert "reserved" in message
