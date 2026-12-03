"""ExternalTaskSensor compiles to an external_wait the scheduler evaluates
with no pod (ADR 0103, #2342). Every captured value is a JSON literal; a
callable or a template is refused naming the field."""
from __future__ import annotations

import json
import textwrap
from pathlib import Path

import pytest
from jsonschema import Draft202012Validator

from leoflow_parser.compiler import compile_dag

SCHEMA = json.loads((Path(__file__).parents[2] / "docs" / "api" / "dag-schema.json").read_text())
IMPORT = "from airflow.providers.standard.sensors.external_task import ExternalTaskSensor"


def _compile(monkeypatch, tmp_path: Path, body: str) -> dict:
    monkeypatch.setenv("LEOFLOW_PROJECT_CONFIG_JSON", json.dumps({"schema_version": "1.0"}))
    src = tmp_path / "dag.py"
    src.write_text(textwrap.dedent(body))
    spec = compile_dag(str(src), str(tmp_path / "ignored.json"), "img:v1")
    Draft202012Validator(SCHEMA).validate(spec)
    return spec


def _wait(monkeypatch, tmp_path, args: str, default_args: str = "None") -> dict:
    args = " ".join(line.strip() for line in args.strip().splitlines())
    spec = _compile(monkeypatch, tmp_path, "\n".join([
        "from datetime import timedelta",
        "from airflow.sdk import DAG",
        IMPORT,
        f"with DAG('down', default_args={default_args}):",
        f"    ExternalTaskSensor(task_id='wait', {args})",
    ]))
    return spec["tasks"][0]


def test_every_captured_field(monkeypatch, tmp_path):
    task = _wait(monkeypatch, tmp_path, """
        external_dag_id="up", external_task_id="load",
        allowed_states=["success"], failed_states=["failed", "upstream_failed"],
        skipped_states=["skipped"], execution_delta=timedelta(hours=1),
        check_existence=True, poke_interval=timedelta(minutes=5), timeout=3600,
        mode="reschedule", deferrable=True, retries=2,
    """)
    assert task["type"] == "external_wait"
    assert "entrypoint" not in task and "operator_class" not in task
    assert task["retries"] == 2
    assert task["external_wait"] == {
        "external_dag_id": "up", "external_task_ids": ["load"],
        "allowed_states": ["success"], "failed_states": ["failed", "upstream_failed"],
        "skipped_states": ["skipped"], "execution_delta_seconds": 3600,
        "check_existence": True, "poke_interval_seconds": 300, "timeout_seconds": 3600,
    }


def test_whole_run_and_defaults(monkeypatch, tmp_path):
    # external_task_id=None waits for the whole run, as in Airflow.
    task = _wait(monkeypatch, tmp_path, 'external_dag_id="up", external_task_id=None')
    assert task["external_wait"] == {"external_dag_id": "up"}


def test_external_task_ids_and_default_args(monkeypatch, tmp_path):
    task = _wait(monkeypatch, tmp_path, 'external_dag_id="up", external_task_ids=["a", "b"]',
                 default_args='{"poke_interval": 30, "timeout": timedelta(hours=2)}')
    assert task["external_wait"] == {
        "external_dag_id": "up", "external_task_ids": ["a", "b"],
        "poke_interval_seconds": 30, "timeout_seconds": 7200,
    }


@pytest.mark.parametrize(("args", "field"), [
    ('external_dag_id="up", execution_date_fn=lambda d: d', "execution_date_fn"),
    ('external_dag_id="up", external_task_group_id="grp"', "external_task_group_id"),
    ('external_dag_id="up", soft_fail=True', "soft_fail"),
    ('external_dag_id="up_{{ ds }}"', "external_dag_id"),
    ('external_dag_id="up", external_task_id="{{ params.t }}"', "external_task_ids"),
    ('external_dag_id="up", external_task_id="a", external_task_ids=["b"]', "external_task_id"),
    ('external_dag_id="up", execution_delta=timedelta(milliseconds=5)', "execution_delta"),
    ('external_dag_id="up", allowed_states="success"', "allowed_states"),
    ('external_dag_id="up", timeout=-1', "timeout"),
    ("external_task_id='a'", "external_dag_id"),
])
def test_refusals_name_the_field(monkeypatch, tmp_path, args, field):
    with pytest.raises(ValueError) as ei:
        _wait(monkeypatch, tmp_path, args)
    assert f"{field} is" in str(ei.value)
    assert "'wait'" in str(ei.value)


def test_a_subclass_stays_refused(monkeypatch, tmp_path):
    # A subclass may override poke(): it would not mean what the scheduler checks.
    with pytest.raises(ValueError) as ei:
        _compile(monkeypatch, tmp_path, f"""
            from airflow.sdk import DAG
            {IMPORT}
            class Mine(ExternalTaskSensor):
                pass
            with DAG("down"):
                Mine(task_id="wait", external_dag_id="up")
        """)
    assert "metadata database" in str(ei.value)


def test_downstream_depends_on_the_wait(monkeypatch, tmp_path):
    spec = _compile(monkeypatch, tmp_path, f"""
        from airflow.sdk import DAG
        from airflow.providers.standard.operators.bash import BashOperator
        {IMPORT}
        with DAG("down"):
            wait = ExternalTaskSensor(task_id="wait", external_dag_id="up")
            wait >> BashOperator(task_id="b", bash_command="true")
    """)
    assert {t["task_id"]: t.get("depends_on") for t in spec["tasks"]}["b"] == ["wait"]
