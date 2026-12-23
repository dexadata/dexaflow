"""The DAG's default_args reach a captured provider operator (#2850). Airflow
applies them to every operator of the DAG that accepts them, so
default_args={"gcp_conn_id": ..., "location": ...} configures every BigQuery
task and default_args={"owner": ...} sets the owner. Dexaflow dropped them:
the operator ran with its own defaults. The compile now carries them as the
operator's default_args, and the runtime hands them to the operator, which
keeps the ones it accepts, as on Airflow."""

from __future__ import annotations

import json
import textwrap
from pathlib import Path

from jsonschema import Draft202012Validator

from leoflow_parser.compiler import compile_dag

SCHEMA = json.loads((Path(__file__).parents[2] / "docs" / "api" / "dag-schema.json").read_text())

DAG = """
    from datetime import datetime, timedelta
    from airflow.sdk import DAG
    from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator

    def notify(context):
        pass

    with DAG("g", start_date=datetime(2026, 1, 1), schedule=None, default_args={
        "owner": "data",
        "gcp_conn_id": "warehouse",
        "location": "US",
        "labels": {"team": "data"},
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
        "start_date": datetime(2026, 1, 1),
        "on_failure_callback": notify,
        "deferrable": True,
        "impersonation_chain": object(),
    }):
        BigQueryInsertJobOperator(task_id="job", configuration={"query": {"query": "SELECT 1"}},
                                  location="EU")
"""


def _compile(monkeypatch, tmp_path: Path, source: str) -> dict:
    monkeypatch.setenv("LEOFLOW_PROJECT_CONFIG_JSON", json.dumps({"schema_version": "1.0"}))
    src = tmp_path / "dag.py"
    src.write_text(textwrap.dedent(source))
    spec = compile_dag(str(src), str(tmp_path / "ignored.json"), "img:v1")
    Draft202012Validator(SCHEMA).validate(spec)
    return {t["task_id"]: t for t in spec["tasks"]}


def test_dag_default_args_reach_the_operator(monkeypatch, tmp_path, capsys):
    job = _compile(monkeypatch, tmp_path, DAG)["job"]
    args = job["operator_args"]
    # The task's own kwargs stay; Airflow lets them win over default_args.
    assert args["location"] == "EU"
    assert args["configuration"] == {"query": {"query": "SELECT 1"}}
    assert args["default_args"] == {
        "owner": "data", "gcp_conn_id": "warehouse", "location": "US",
        "labels": {"team": "data"}}
    # Captured elsewhere (retries, start date, the failure callback), kept as
    # today (deferrable, see _reject_deferrable), or not carried: a value
    # dag.json cannot hold is named on stderr instead of dropped silently.
    assert job["retries"] == 2
    err = capsys.readouterr().err
    assert "impersonation_chain" in err and "'job'" in err


def test_no_default_args_adds_nothing(monkeypatch, tmp_path):
    source = """
        from airflow.sdk import DAG
        from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator
        with DAG("g"):
            BigQueryInsertJobOperator(task_id="job", configuration={})
    """
    assert "default_args" not in _compile(monkeypatch, tmp_path, source)["job"].get(
        "operator_args", {})


def test_task_default_args_win_over_the_dags(monkeypatch, tmp_path):
    source = """
        from airflow.sdk import DAG
        from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator
        with DAG("g", default_args={"owner": "data", "location": "US"}):
            BigQueryInsertJobOperator(task_id="job", configuration={},
                                      default_args={"location": "EU"})
    """
    args = _compile(monkeypatch, tmp_path, source)["job"]["operator_args"]
    assert args["default_args"] == {"owner": "data", "location": "EU"}


def test_task_group_default_args_sit_between_the_dags_and_the_tasks(monkeypatch, tmp_path):
    # Airflow layers dag, then group (outer to inner), then the task's own.
    source = """
        from airflow.sdk import DAG, TaskGroup
        from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator
        with DAG("g", default_args={"gcp_conn_id": "dagconn", "owner": "data"}):
            with TaskGroup("outer", default_args={"gcp_conn_id": "groupconn", "location": "US"}):
                with TaskGroup("inner", default_args={"location": "EU"}):
                    BigQueryInsertJobOperator(task_id="job", configuration={})
    """
    args = _compile(monkeypatch, tmp_path, source)["outer.inner.job"]["operator_args"]
    assert args["default_args"] == {"gcp_conn_id": "groupconn", "owner": "data", "location": "EU"}
