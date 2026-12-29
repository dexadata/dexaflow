"""A task keeps the operator name Airflow shows for it (#2912).

A TaskFlow decorator names itself with ``custom_operator_name`` (``@task``,
``@task.branch``, ...), and an EmptyOperator compiles to a bash no-op, so
without ``operator_name`` the UI showed PythonOperator or BashOperator.
"""
from __future__ import annotations

import json
import textwrap
from pathlib import Path

from jsonschema import Draft202012Validator

from leoflow_parser.compiler import compile_dag

SCHEMA_PATH = Path(__file__).parents[2] / "docs" / "api" / "dag-schema.json"


def _compile(monkeypatch, tmp_path: Path, body: str) -> dict:
    monkeypatch.setenv("LEOFLOW_PROJECT_CONFIG_JSON", json.dumps({"schema_version": "1.0"}))
    src = tmp_path / "dag.py"
    src.write_text(textwrap.dedent(body))
    return compile_dag(str(src), str(tmp_path / "ignored.json"), "img:v1", dag_version="v1")


def _names(spec: dict) -> dict:
    return {t["task_id"]: t.get("operator_name") for t in spec["tasks"]}


def test_decorators_and_empty_operator_keep_their_airflow_name(monkeypatch, tmp_path):
    spec = _compile(monkeypatch, tmp_path, """
        import pendulum
        from airflow.sdk import DAG, task
        from airflow.providers.standard.operators.bash import BashOperator
        from airflow.providers.standard.operators.empty import EmptyOperator
        from airflow.providers.standard.operators.python import PythonOperator

        def hello():
            return 1

        with DAG("g", schedule=None, start_date=pendulum.datetime(2026, 1, 1)):
            @task
            def plain():
                return 1

            @task.branch
            def pick():
                return "start"

            @task.short_circuit
            def gate():
                return True

            @task.bash
            def shell():
                return "echo hi"

            @task.sensor(poke_interval=5, timeout=60)
            def ready():
                return True

            start = EmptyOperator(task_id="start")
            classic = PythonOperator(task_id="classic", python_callable=hello)
            bash = BashOperator(task_id="bash", bash_command="echo hi")
            renamed = plain.override(task_id="renamed")()
            plain() >> pick() >> start >> gate() >> shell() >> ready() >> classic >> bash >> renamed
    """)
    Draft202012Validator(json.loads(SCHEMA_PATH.read_text())).validate(spec)
    assert _names(spec) == {
        "plain": "@task",
        "pick": "@task.branch",
        "gate": "@task.short_circuit",
        "shell": "@task.bash",
        "ready": "@task.sensor",
        "start": "EmptyOperator",
        "classic": None,
        "bash": None,
        "renamed": "@task",
    }


def test_a_subclass_of_empty_operator_is_not_named_empty_operator(monkeypatch, tmp_path):
    # Airflow shows a subclass under its own name, which Dexaflow cannot serve
    # with a class_ref, so the task keeps the class it runs as.
    spec = _compile(monkeypatch, tmp_path, """
        from airflow.sdk import DAG
        from airflow.providers.standard.operators.empty import EmptyOperator

        class Marker(EmptyOperator):
            pass

        with DAG("g", schedule=None):
            Marker(task_id="m")
    """)
    assert _names(spec) == {"m": None}
