"""ExternalTaskMarker compiles to a bash task running `true` that carries the
DAG and task a clear of it reaches (ADR 0103 item 6, #2344)."""
from __future__ import annotations

import json
import textwrap
from pathlib import Path

import pytest
from jsonschema import Draft202012Validator

from leoflow_parser.compiler import compile_dag

SCHEMA = json.loads((Path(__file__).parents[2] / "docs" / "api" / "dag-schema.json").read_text())
IMPORT = "from airflow.providers.standard.sensors.external_task import ExternalTaskMarker"


def _compile(monkeypatch, tmp_path: Path, body: str) -> dict:
    monkeypatch.setenv("LEOFLOW_PROJECT_CONFIG_JSON", json.dumps({"schema_version": "1.0"}))
    src = tmp_path / "dag.py"
    src.write_text(textwrap.dedent(body))
    spec = compile_dag(str(src), str(tmp_path / "ignored.json"), "img:v1")
    Draft202012Validator(SCHEMA).validate(spec)
    return spec


def _marker(monkeypatch, tmp_path, args: str, default_args: str = "None") -> dict:
    spec = _compile(monkeypatch, tmp_path, "\n".join([
        "from airflow.sdk import DAG",
        IMPORT,
        f"with DAG('up', default_args={default_args}):",
        f"    ExternalTaskMarker(task_id='mark', {args})",
    ]))
    return spec["tasks"][0]


def test_marker_compiles_to_a_no_op_bash_task(monkeypatch, tmp_path):
    task = _marker(
        monkeypatch, tmp_path, 'external_dag_id="down", external_task_id="load", retries=1'
    )
    assert task["type"] == "bash"
    assert task["entrypoint"] == "true"
    assert "operator_class" not in task
    assert task["retries"] == 1
    assert task["external_task_marker"] == {"external_dag_id": "down", "external_task_id": "load"}


def test_recursion_depth_is_kept_when_not_the_default(monkeypatch, tmp_path):
    task = _marker(monkeypatch, tmp_path,
                   'external_dag_id="down", external_task_id="load", recursion_depth=3')
    assert task["external_task_marker"]["recursion_depth"] == 3
    task = _marker(monkeypatch, tmp_path,
                   'external_dag_id="down", external_task_id="load", recursion_depth=10')
    assert "recursion_depth" not in task["external_task_marker"]


@pytest.mark.parametrize("value", ["{{ logical_date.isoformat() }}", "{{ logical_date }}",
                                   "{{ ts }}", "{{ execution_date.isoformat() }}"])
def test_the_runs_own_logical_date_is_accepted(monkeypatch, tmp_path, value):
    task = _marker(monkeypatch, tmp_path,
                   f'external_dag_id="down", external_task_id="load", logical_date="{value}"')
    assert task["external_task_marker"] == {"external_dag_id": "down", "external_task_id": "load"}


def test_default_args_reach_the_marker(monkeypatch, tmp_path):
    task = _marker(monkeypatch, tmp_path, 'external_task_id="load"',
                   default_args='{"external_dag_id": "down"}')
    assert task["external_task_marker"]["external_dag_id"] == "down"


@pytest.mark.parametrize("args,field", [
    ('external_task_id="load"', "external_dag_id"),
    ('external_dag_id="down"', "external_task_id"),
    ('external_dag_id="{{ params.dag }}", external_task_id="load"', "external_dag_id"),
    ('external_dag_id="down", external_task_id="{{ params.t }}"', "external_task_id"),
    ('external_dag_id="down", external_task_id="load", logical_date="{{ ds }}"', "logical_date"),
    ('external_dag_id="down", external_task_id="load", logical_date="2026-12-01T00:00:00+00:00"',
     "logical_date"),
    ('external_dag_id="down", external_task_id="load", recursion_depth=1', "recursion_depth"),
    ('external_dag_id="down", external_task_id="load", recursion_depth=101', "recursion_depth"),
    ('external_dag_id="down", external_task_id="load", recursion_depth=True', "recursion_depth"),
])
def test_refusals_name_the_field(monkeypatch, tmp_path, args, field):
    with pytest.raises(ValueError) as excinfo:
        _marker(monkeypatch, tmp_path, args)
    message = str(excinfo.value)
    assert "ExternalTaskMarker on task 'mark'" in message
    assert field in message
