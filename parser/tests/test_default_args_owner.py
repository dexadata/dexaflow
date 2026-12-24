"""The DAG's owner falls back to default_args["owner"] when dexaflow.yaml sets none (#2914)."""

from __future__ import annotations

import json
import textwrap
from pathlib import Path

from jsonschema import Draft202012Validator

from leoflow_parser.compiler import compile_dag

SCHEMA = json.loads((Path(__file__).parents[2] / "docs" / "api" / "dag-schema.json").read_text())


def _compile(monkeypatch, tmp_path: Path, source: str, config: dict | None = None) -> dict:
    cfg = {"schema_version": "1.0"}
    if config:
        cfg.update(config)
    monkeypatch.setenv("LEOFLOW_PROJECT_CONFIG_JSON", json.dumps(cfg))
    src = tmp_path / "dag.py"
    src.write_text(textwrap.dedent(source))
    spec = compile_dag(str(src), str(tmp_path / "ignored.json"), "img:v1")
    Draft202012Validator(SCHEMA).validate(spec)
    return spec


def test_owner_from_default_args(monkeypatch, tmp_path):
    spec = _compile(monkeypatch, tmp_path, """
        from airflow.sdk import DAG
        from airflow.providers.standard.operators.bash import BashOperator

        with DAG("sched", schedule="0 3 * * *", default_args={"owner": "data-team"}):
            BashOperator(task_id="t", bash_command="true")
    """)
    assert spec["owner"] == "data-team"


def test_config_owner_wins_over_default_args(monkeypatch, tmp_path):
    spec = _compile(monkeypatch, tmp_path, """
        from airflow.sdk import DAG
        from airflow.providers.standard.operators.bash import BashOperator

        with DAG("sched", schedule="0 3 * * *", default_args={"owner": "data-team"}):
            BashOperator(task_id="t", bash_command="true")
    """, config={"owner": "platform"})
    assert spec["owner"] == "platform"


def test_missing_owner_omits_field(monkeypatch, tmp_path):
    spec = _compile(monkeypatch, tmp_path, """
        from airflow.sdk import DAG
        from airflow.providers.standard.operators.bash import BashOperator

        with DAG("sched", schedule="0 3 * * *"):
            BashOperator(task_id="t", bash_command="true")
    """)
    assert "owner" not in spec
