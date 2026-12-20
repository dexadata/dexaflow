"""TriggerDagRunOperator compiles to a trigger_dag_run the scheduler runs
with no pod (ADR 0103, #2343). Every captured value is a JSON literal; a
callable or a template is refused naming the field, except the source run's
own logical date."""
from __future__ import annotations

import json
import textwrap
from pathlib import Path

import pytest
from jsonschema import Draft202012Validator

from leoflow_parser.compiler import compile_dag

SCHEMA = json.loads((Path(__file__).parents[2] / "docs" / "api" / "dag-schema.json").read_text())
IMPORT = "from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator"


def _compile(monkeypatch, tmp_path: Path, body: str) -> dict:
    monkeypatch.setenv("LEOFLOW_PROJECT_CONFIG_JSON", json.dumps({"schema_version": "1.0"}))
    src = tmp_path / "dag.py"
    src.write_text(textwrap.dedent(body))
    spec = compile_dag(str(src), str(tmp_path / "ignored.json"), "img:v1")
    Draft202012Validator(SCHEMA).validate(spec)
    return spec


def _trigger(monkeypatch, tmp_path, args: str, default_args: str = "None") -> dict:
    args = " ".join(line.strip() for line in args.strip().splitlines())
    spec = _compile(monkeypatch, tmp_path, "\n".join([
        "from datetime import datetime, timedelta, timezone",
        "from airflow.sdk import DAG",
        IMPORT,
        f"with DAG('up', default_args={default_args}):",
        f"    TriggerDagRunOperator(task_id='kick', {args})",
    ]))
    return spec["tasks"][0]


def test_every_captured_field(monkeypatch, tmp_path):
    task = _trigger(monkeypatch, tmp_path, """
        trigger_dag_id="down", trigger_run_id="from_up",
        conf={"region": "eu", "days": [1, 2], "nested": {"ok": True}},
        logical_date=datetime(2026, 12, 1, tzinfo=timezone.utc),
        reset_dag_run=True, wait_for_completion=True,
        skip_when_already_exists=True, fail_when_dag_is_paused=True,
        allowed_states=["success"], failed_states=["failed"],
        poke_interval=timedelta(minutes=2), deferrable=True, retries=1,
    """)
    assert task["type"] == "trigger_dag_run"
    assert "entrypoint" not in task and "operator_class" not in task
    assert task["retries"] == 1
    assert task["trigger_dag_run"] == {
        "trigger_dag_id": "down", "trigger_run_id": "from_up",
        "conf": {"region": "eu", "days": [1, 2], "nested": {"ok": True}},
        "logical_date": "2026-12-01T00:00:00+00:00",
        "reset_dag_run": True, "wait_for_completion": True,
        "skip_when_already_exists": True, "fail_when_dag_is_paused": True,
        "allowed_states": ["success"], "failed_states": ["failed"],
        "poke_interval_seconds": 120,
    }


def test_defaults_capture_only_the_target(monkeypatch, tmp_path):
    task = _trigger(monkeypatch, tmp_path, 'trigger_dag_id="down"')
    assert task["trigger_dag_run"] == {"trigger_dag_id": "down"}


@pytest.mark.parametrize("value", ["{{ logical_date }}", "{{ts}}", "{{ dag_run.logical_date }}"])
def test_source_logical_date_template(monkeypatch, tmp_path, value):
    task = _trigger(monkeypatch, tmp_path, f'trigger_dag_id="down", logical_date="{value}"')
    assert task["trigger_dag_run"] == {"trigger_dag_id": "down", "logical_date_from_run": True}


def test_iso_logical_date(monkeypatch, tmp_path):
    task = _trigger(
        monkeypatch, tmp_path, 'trigger_dag_id="down", logical_date="2026-12-01T03:00:00-03:00"'
    )
    assert task["trigger_dag_run"]["logical_date"] == "2026-12-01T03:00:00-03:00"


@pytest.mark.parametrize("args, field", [
    ('trigger_dag_id="{{ params.target }}"', "trigger_dag_id"),
    ('trigger_dag_id="down", trigger_run_id="{{ run_id }}"', "trigger_run_id"),
    ('trigger_dag_id="down", conf={"day": "{{ ds }}"}', "conf['day']"),
    ('trigger_dag_id="down", logical_date="{{ data_interval_end }}"', "logical_date"),
    ('trigger_dag_id="down", logical_date="2026-12-01T00:00:00"', "logical_date"),
    ('trigger_dag_id="down", logical_date=datetime(2026, 12, 1)', "logical_date"),
    ('trigger_dag_id="down", conf="a=1"', "conf"),
    ('trigger_dag_id="down", allowed_states="success"', "allowed_states"),
    ('trigger_dag_id="down", poke_interval=-5', "poke_interval"),
])
def test_refusals_name_the_field(monkeypatch, tmp_path, args, field):
    pattern = field.replace("[", ".").replace("]", ".")
    with pytest.raises(ValueError, match=f"TriggerDagRunOperator on task 'kick': {pattern}"):
        _trigger(monkeypatch, tmp_path, args)


def test_subclass_stays_refused(monkeypatch, tmp_path):
    with pytest.raises(ValueError, match="TriggerDagRunOperator"):
        _compile(monkeypatch, tmp_path, f"""
            from airflow.sdk import DAG
            {IMPORT}
            class Mine(TriggerDagRunOperator):
                pass
            with DAG('up'):
                Mine(task_id="kick", trigger_dag_id="down")
        """)


def test_trigger_dag_id_from_default_args(monkeypatch, tmp_path):
    task = _trigger(monkeypatch, tmp_path, "", default_args="{'trigger_dag_id': 'down'}")
    assert task["trigger_dag_run"] == {"trigger_dag_id": "down"}
