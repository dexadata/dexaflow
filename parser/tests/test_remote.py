"""remote(...) places a Dexa Engine remote task in a dag.py (ADR 0130).

It compiles to a task of type ``remote`` that carries the connection, exactly
one action and the poll settings, and declares exactly its connection, so the
engine receives no other (ADR 0129 item 5).
"""
from __future__ import annotations

import json
import textwrap
from pathlib import Path

import pytest

from leoflow_parser.compiler import compile_dag


def _compile(monkeypatch, tmp_path: Path, body: str) -> dict:
    monkeypatch.setenv("LEOFLOW_PROJECT_CONFIG_JSON", json.dumps({"schema_version": "1.0"}))
    src = tmp_path / "dag.py"
    src.write_text(textwrap.dedent(body))
    return compile_dag(str(src), str(tmp_path / "ignored.json"), "img:v1", dag_version="v1")


def _task(spec: dict, task_id: str) -> dict:
    return next(t for t in spec["tasks"] if t["task_id"] == task_id)


def test_remote_sql_mixed_with_operators(monkeypatch, tmp_path):
    spec = _compile(monkeypatch, tmp_path, """
        from datetime import timedelta
        from dexaflow import remote
        from airflow.providers.standard.operators.python import PythonOperator
        from airflow.sdk import DAG
        def work(): ...
        with DAG("g"):
            extract = PythonOperator(task_id="extract", python_callable=work)
            load = remote("load_sales", connection="warehouse",
                          sql="insert into sales select * from staging",
                          poll_interval=timedelta(seconds=30), max_poll_interval=600,
                          timeout=timedelta(hours=2), retries=2)
            notify = PythonOperator(task_id="notify", python_callable=work)
            extract >> load >> notify
    """)
    task = _task(spec, "load_sales")
    assert task["type"] == "remote"
    assert task["remote"] == {
        "conn_id": "warehouse",
        "sql": "insert into sales select * from staging",
        "poll_interval_seconds": 30,
        "max_poll_interval_seconds": 600,
        "timeout_seconds": 7200,
    }
    assert task["connections"] == ["warehouse"]
    assert task["depends_on"] == ["extract"]
    assert task["retries"] == 2
    assert "entrypoint" not in task
    assert _task(spec, "notify")["depends_on"] == ["load_sales"]


def test_remote_http_with_a_json_body(monkeypatch, tmp_path):
    # A dict or list body is sent as JSON; the method defaults to the engine's.
    spec = _compile(monkeypatch, tmp_path, """
        from dexaflow import remote
        from airflow.sdk import DAG
        with DAG("g"):
            remote("export", connection="api",
                   http={"method": "POST", "endpoint": "/v1/exports",
                         "headers": {"X-Team": "data"}, "body": {"table": "sales", "day": 1}},
                   cancel_on_stop=False)
    """)
    assert _task(spec, "export")["remote"] == {
        "conn_id": "api",
        "http": {"method": "POST", "endpoint": "/v1/exports",
                 "headers": {"X-Team": "data"}, "body": '{"table":"sales","day":1}'},
        "cancel_on_stop": False,
    }


def test_remote_job(monkeypatch, tmp_path):
    spec = _compile(monkeypatch, tmp_path, """
        from dexaflow import remote
        from airflow.sdk import DAG
        with DAG("g"):
            remote("nightly", connection="databricks",
                   job={"job_id": 42, "params": {"day": "{{ ds }}"}})
    """)
    assert _task(spec, "nightly")["remote"] == {
        "conn_id": "databricks", "job": {"job_id": 42, "params": {"day": "{{ ds }}"}},
    }


def test_remote_attach_and_pool_slot(monkeypatch, tmp_path):
    # attach takes seconds or a timedelta; 0 detaches at once and is kept.
    spec = _compile(monkeypatch, tmp_path, """
        from datetime import timedelta
        from dexaflow import remote
        from airflow.sdk import DAG
        with DAG("g"):
            remote("long", connection="warehouse", sql="select 1",
                   attach=timedelta(minutes=5), hold_pool_slot=True, pool="warehouse")
            remote("short", connection="warehouse", sql="select 2", attach=0)
    """)
    assert _task(spec, "long")["remote"] == {
        "conn_id": "warehouse", "sql": "select 1", "attach_seconds": 300, "hold_pool_slot": True,
    }
    assert _task(spec, "long")["pool"] == "warehouse"
    assert _task(spec, "short")["remote"] == {
        "conn_id": "warehouse", "sql": "select 2", "attach_seconds": 0,
    }


def test_remote_inside_a_task_group(monkeypatch, tmp_path):
    spec = _compile(monkeypatch, tmp_path, """
        from dexaflow import remote
        from airflow.sdk import DAG, TaskGroup
        with DAG("g"):
            with TaskGroup("load"):
                remote("sales", connection="warehouse", sql="select 1")
    """)
    task = _task(spec, "load.sales")
    assert task["type"] == "remote"
    assert task["task_group"] == "load"


def test_remote_through_the_old_package_name(monkeypatch, tmp_path):
    # DAGs written before the rename import the authoring package as leoflow.
    spec = _compile(monkeypatch, tmp_path, """
        from leoflow import remote
        from airflow.sdk import DAG
        with DAG("g"):
            remote("q", connection="warehouse", sql="select 1")
    """)
    assert _task(spec, "q")["type"] == "remote"


@pytest.mark.parametrize("call,message", [
    ('remote("q", connection="", sql="select 1")', "connection"),
    ('remote("q", sql="select 1")', "connection"),
    ('remote("q", connection="w")', "exactly one of sql, http or job"),
    ('remote("q", connection="w", sql="select 1", job={"id": 1})',
     "exactly one of sql, http or job"),
    ('remote("q", connection="w", sql=42)', "sql must be a string"),
    ('remote("q", connection="w", job=[1])', "job must be a dict"),
    ('remote("q", connection="w", http="/x")', "http must be a dict"),
    ('remote("q", connection="w", sql="s", poll_interval=1.5)', "whole number of seconds"),
    ('remote("q", connection="w", sql="s", timeout=True)', "whole number of seconds"),
    ('remote("q", connection="w", sql="s", cancel_on_stop="no")', "cancel_on_stop must be a bool"),
    ('remote("q", connection="w", sql="s", attach="1m")', "whole number of seconds"),
    ('remote("q", connection="w", sql="s", hold_pool_slot=1)', "hold_pool_slot must be a bool"),
])
def test_remote_refuses_a_malformed_call(monkeypatch, tmp_path, call, message):
    with pytest.raises((TypeError, ValueError), match=message):
        _compile(monkeypatch, tmp_path, f"""
            from dexaflow import remote
            from airflow.sdk import DAG
            with DAG("g"):
                {call}
        """)


def test_remote_refuses_an_inherited_failure_callback_with_the_reason(monkeypatch, tmp_path):
    # The engine has no interpreter, so a callback from default_args cannot run
    # on a remote task; the refusal says why and how to opt the task out.
    want = r"engine runtime runs no Python.*on_failure_callback=None"
    with pytest.raises(ValueError, match=want):
        _compile(monkeypatch, tmp_path, """
            from dexaflow import remote
            from airflow.sdk import DAG
            def alert(context): ...
            with DAG("g", default_args={"on_failure_callback": alert}):
                remote("q", connection="w", sql="select 1")
        """)


def test_remote_runs_with_an_opted_out_callback(monkeypatch, tmp_path):
    spec = _compile(monkeypatch, tmp_path, """
        from dexaflow import remote
        from airflow.sdk import DAG
        def alert(context): ...
        with DAG("g", default_args={"on_failure_callback": alert}):
            remote("q", connection="w", sql="select 1", on_failure_callback=None)
    """)
    assert "on_failure_callback" not in _task(spec, "q")
