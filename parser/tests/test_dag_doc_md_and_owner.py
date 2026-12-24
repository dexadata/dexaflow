"""A DAG's doc_md and its default_args owner reach dag.json (#2910, #2914).

Airflow shows doc_md behind the DAG page's "Dag Docs" button and takes the
owner of every task from default_args, so the DAG list shows it. Dexaflow
accepted both and dropped them: no Dag Docs button, and every DAG owned by
"airflow" unless dexaflow.yaml named an owner."""

from __future__ import annotations

import json
import textwrap
from pathlib import Path

from jsonschema import Draft202012Validator

from leoflow_parser.compiler import compile_dag

SCHEMA = json.loads((Path(__file__).parents[2] / "docs" / "api" / "dag-schema.json").read_text())


def _compile(monkeypatch, tmp_path: Path, source: str, config: dict | None = None) -> dict:
    monkeypatch.setenv("LEOFLOW_PROJECT_CONFIG_JSON",
                       json.dumps({"schema_version": "1.0", **(config or {})}))
    src = tmp_path / "dag.py"
    src.write_text(textwrap.dedent(source))
    spec = compile_dag(str(src), str(tmp_path / "ignored.json"), "img:v1")
    Draft202012Validator(SCHEMA).validate(spec)
    return spec


DOCUMENTED = '''
    from datetime import datetime
    from airflow.sdk import DAG
    from airflow.providers.standard.operators.bash import BashOperator

    with DAG("d", start_date=datetime(2026, 1, 1), schedule=None,
             doc_md="# Sales\\nLoads the daily sales.", default_args={"owner": "data"}):
        BashOperator(task_id="t", bash_command="true")
'''

PLAIN = '''
    from datetime import datetime
    from airflow.sdk import DAG
    from airflow.providers.standard.operators.bash import BashOperator

    with DAG("d", start_date=datetime(2026, 1, 1), schedule=None):
        BashOperator(task_id="t", bash_command="true")
'''


def test_doc_md_reaches_dag_json(monkeypatch, tmp_path):
    spec = _compile(monkeypatch, tmp_path, DOCUMENTED)
    assert spec["doc_md"] == "# Sales\nLoads the daily sales."


def test_default_args_owner_is_the_dag_owner(monkeypatch, tmp_path):
    assert _compile(monkeypatch, tmp_path, DOCUMENTED)["owner"] == "data"


def test_project_owner_wins_over_default_args(monkeypatch, tmp_path):
    spec = _compile(monkeypatch, tmp_path, DOCUMENTED, {"owner": "platform"})
    assert spec["owner"] == "platform"


def test_a_dag_without_either_keeps_its_shape(monkeypatch, tmp_path):
    spec = _compile(monkeypatch, tmp_path, PLAIN)
    assert "doc_md" not in spec
    assert "owner" not in spec

