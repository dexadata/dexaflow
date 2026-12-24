"""The DAG's doc_md is preserved on the compiled spec when set (#2910)."""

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
    return spec


def test_dag_doc_md_is_emitted(monkeypatch, tmp_path):
    spec = _compile(monkeypatch, tmp_path, '''
        from airflow.sdk import DAG
        from airflow.providers.standard.operators.bash import BashOperator

        with DAG("documented", schedule=None, doc_md="# Heading\\nDetails"):
            BashOperator(task_id="t", bash_command="true")
    ''')
    assert spec["doc_md"] == "# Heading\nDetails"


def test_missing_doc_md_omits_field(monkeypatch, tmp_path):
    spec = _compile(monkeypatch, tmp_path, '''
        from airflow.sdk import DAG
        from airflow.providers.standard.operators.bash import BashOperator

        with DAG("plain", schedule=None):
            BashOperator(task_id="t", bash_command="true")
    ''')
    assert "doc_md" not in spec
