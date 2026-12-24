"""Preserve Airflow operator display names on compiled tasks (#2912)."""

from __future__ import annotations

import json
import textwrap
from pathlib import Path

from jsonschema import Draft202012Validator

from leoflow_parser.compiler import compile_dag

SCHEMA = json.loads((Path(__file__).parents[2] / "docs" / "api" / "dag-schema.json").read_text())


def _compile(monkeypatch, tmp_path: Path, source: str) -> dict:
    monkeypatch.setenv("LEOFLOW_PROJECT_CONFIG_JSON", json.dumps({"schema_version": "1.0"}))
    src = tmp_path / "dag.py"
    src.write_text(textwrap.dedent(source))
    spec = compile_dag(str(src), str(tmp_path / "ignored.json"), "img:v1")
    Draft202012Validator(SCHEMA).validate(spec)
    return {t["task_id"]: t for t in spec["tasks"]}


def test_operator_display_names(monkeypatch, tmp_path):
    tasks = _compile(monkeypatch, tmp_path, """
        from airflow.sdk import DAG, task
        from airflow.providers.standard.operators.bash import BashOperator
        from airflow.providers.standard.operators.empty import EmptyOperator

        @task
        def decorated():
            return 1

        @task.branch
        def decide():
            return "end"

        with DAG("ops", schedule=None):
            BashOperator(task_id="sh", bash_command="true")
            start = EmptyOperator(task_id="start")
            d = decorated()
            b = decide()
            end = EmptyOperator(task_id="end")
            start >> d >> b >> end
    """)
    assert tasks["start"]["operator_name"] == "EmptyOperator"
    assert tasks["end"]["operator_name"] == "EmptyOperator"
    assert tasks["decorated"]["operator_name"] == "@task"
    assert tasks["decide"]["operator_name"] == "@task.branch"
    assert "operator_name" not in tasks["sh"]
