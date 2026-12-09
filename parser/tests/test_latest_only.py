"""LatestOnlyOperator compiles to a latest_only task the scheduler answers with
no pod (#2348).

Only the standard provider's own class counts: a subclass may override
choose_branch, which nothing would run, so it keeps a compile-time refusal.
"""
from __future__ import annotations

import json
import textwrap
from pathlib import Path

import pytest
from jsonschema import Draft202012Validator

from leoflow_parser.compiler import compile_dag

SCHEMA_PATH = Path(__file__).parents[2] / "docs" / "api" / "dag-schema.json"


def _compile(monkeypatch, tmp_path: Path, body: str) -> dict:
    monkeypatch.setenv("LEOFLOW_PROJECT_CONFIG_JSON", json.dumps({"schema_version": "1.0"}))
    src = tmp_path / "dag.py"
    src.write_text(textwrap.dedent(body))
    return compile_dag(str(src), str(tmp_path / "ignored.json"), "img:v1", dag_version="v1")


def _refusal(monkeypatch, tmp_path: Path, body: str) -> str:
    with pytest.raises(ValueError) as excinfo:
        _compile(monkeypatch, tmp_path, body)
    return str(excinfo.value)


def _task(spec: dict, task_id: str) -> dict:
    return next(t for t in spec["tasks"] if t["task_id"] == task_id)


def test_latest_only_compiles_to_a_task_with_no_pod(monkeypatch, tmp_path):
    spec = _compile(monkeypatch, tmp_path, """
        import pendulum
        from airflow.sdk import DAG, task
        from airflow.providers.standard.operators.latest_only import LatestOnlyOperator
        with DAG("g", schedule="@daily", start_date=pendulum.datetime(2026, 1, 1)):
            @task
            def extract(): ...
            @task
            def publish(): ...
            extract() >> LatestOnlyOperator(task_id="latest_only") >> publish()
    """)
    Draft202012Validator(json.loads(SCHEMA_PATH.read_text())).validate(spec)
    gate = _task(spec, "latest_only")
    assert gate == {"task_id": "latest_only", "type": "latest_only", "depends_on": ["extract"]}
    assert _task(spec, "publish")["depends_on"] == ["latest_only"]


def test_latest_only_keeps_its_trigger_rule(monkeypatch, tmp_path):
    spec = _compile(monkeypatch, tmp_path, """
        from airflow.sdk import DAG
        from airflow.providers.standard.operators.latest_only import LatestOnlyOperator
        with DAG("g"):
            LatestOnlyOperator(task_id="gate", trigger_rule="all_done")
    """)
    assert _task(spec, "gate")["trigger_rule"] == "all_done"


def test_inherited_failure_callback_is_left_off_a_latest_only(monkeypatch, tmp_path):
    # The scheduler answers it and it cannot fail, so a callback it inherits
    # from default_args would never run; the common shape must still compile.
    spec = _compile(monkeypatch, tmp_path, """
        from airflow.sdk import DAG, task
        from airflow.providers.standard.operators.latest_only import LatestOnlyOperator
        def notify(context): ...
        with DAG("g", default_args={"on_failure_callback": notify}):
            @task
            def work(): ...
            LatestOnlyOperator(task_id="gate") >> work()
    """)
    assert "on_failure_callback" not in _task(spec, "gate")
    assert _task(spec, "work")["on_failure_callback"] is True


def test_own_failure_callback_on_a_latest_only_is_refused(monkeypatch, tmp_path):
    message = _refusal(monkeypatch, tmp_path, """
        from airflow.sdk import DAG
        from airflow.providers.standard.operators.latest_only import LatestOnlyOperator
        def notify(context): ...
        with DAG("g"):
            LatestOnlyOperator(task_id="gate", on_failure_callback=notify)
    """)
    assert "on_failure_callback" in message
    assert "'gate'" in message
    assert "never run" in message


def test_subclass_of_latest_only_is_refused(monkeypatch, tmp_path):
    message = _refusal(monkeypatch, tmp_path, """
        from airflow.sdk import DAG
        from airflow.providers.standard.operators.latest_only import LatestOnlyOperator

        class Newest(LatestOnlyOperator):
            pass

        with DAG("g"):
            Newest(task_id="gate")
    """)
    assert "Newest" in message
    assert "LatestOnlyOperator itself" in message
