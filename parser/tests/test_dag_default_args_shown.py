"""A DAG's default_args reach dag.json as Airflow's DAG details show them (#3112).

GET /api/v2/dags/{dag_id}/details serves default_args. Airflow serializes them
from the DAG: a timedelta as an ISO 8601 duration ("PT5M", as pydantic writes
it), a datetime as an ISO string, and a callback only as a has_<name> flag.
Dexaflow kept retries and retry_delay for the scheduler and served {}."""

from __future__ import annotations

import datetime as dt
import json
import textwrap
from pathlib import Path

import pytest
from jsonschema import Draft202012Validator

from leoflow_parser.compiler import _iso_duration, compile_dag

SCHEMA = json.loads((Path(__file__).parents[2] / "docs" / "api" / "dag-schema.json").read_text())


def _compile(monkeypatch, tmp_path: Path, source: str) -> dict:
    monkeypatch.setenv("LEOFLOW_PROJECT_CONFIG_JSON", json.dumps({"schema_version": "1.0"}))
    src = tmp_path / "dag.py"
    src.write_text(textwrap.dedent(source))
    spec = compile_dag(str(src), str(tmp_path / "ignored.json"), "img:v1")
    Draft202012Validator(SCHEMA).validate(spec)
    return spec


def test_default_args_are_kept_as_airflow_shows_them(monkeypatch, tmp_path):
    spec = _compile(monkeypatch, tmp_path, '''
        from datetime import datetime, timedelta, timezone
        from airflow.sdk import DAG, task

        def alert(context):
            pass

        with DAG("d", start_date=datetime(2026, 1, 1), schedule=None, default_args={
            "owner": "data",
            "retries": 2,
            "retry_delay": timedelta(minutes=5),
            "execution_timeout": timedelta(hours=1, seconds=30),
            "start_date": datetime(2026, 1, 1, tzinfo=timezone.utc),
            "on_failure_callback": alert,
            "on_retry_callback": None,
            "pool": "etl",
            "labels": ["a", "b"],
        }):
            @task
            def t():
                pass

            t()
    ''')
    assert spec["airflow_default_args"] == {
        "owner": "data",
        "retries": 2,
        "retry_delay": "PT5M",
        "execution_timeout": "PT1H30S",
        "start_date": "2026-01-01T00:00:00Z",
        "has_on_failure_callback": True,
        "pool": "etl",
        "labels": ["a", "b"],
    }


def test_a_dag_without_default_args_keeps_its_shape(monkeypatch, tmp_path):
    spec = _compile(monkeypatch, tmp_path, '''
        from datetime import datetime
        from airflow.sdk import DAG
        from airflow.providers.standard.operators.bash import BashOperator

        with DAG("d", start_date=datetime(2026, 1, 1), schedule=None):
            BashOperator(task_id="t", bash_command="true")
    ''')
    assert "airflow_default_args" not in spec


@pytest.mark.parametrize("value", [
    dt.timedelta(0), dt.timedelta(seconds=1), dt.timedelta(minutes=5),
    dt.timedelta(days=1, hours=2), dt.timedelta(seconds=1.5), dt.timedelta(microseconds=1),
    dt.timedelta(days=400), dt.timedelta(hours=1, microseconds=10), dt.timedelta(seconds=-30),
    dt.timedelta(days=-1, hours=1), dt.timedelta(days=1, seconds=3665),
])
def test_iso_duration_matches_pydantic(value):
    pydantic = pytest.importorskip("pydantic")
    want = json.loads(pydantic.TypeAdapter(dt.timedelta).dump_json(value))
    assert _iso_duration(value) == want
