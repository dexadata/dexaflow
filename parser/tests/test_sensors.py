"""PythonSensor, @task.sensor and timedelta operator arguments (#2339).

A function argument is carried as a reference to the task's attribute in dag.py
and a timedelta, at any depth, as tagged seconds; the runtime rebuilds both
before it builds the operator.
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


_CALLABLE = {"__dexaflow_type__": "task_attr", "module": "dag", "attr": "python_callable"}


def _seconds(value: float) -> dict:
    return {"__dexaflow_type__": "timedelta", "seconds": value}


def test_python_sensor_carries_its_callable_and_timedeltas(monkeypatch, tmp_path):
    spec = _compile(monkeypatch, tmp_path, """
        from datetime import timedelta
        from airflow.sdk import DAG
        from airflow.providers.standard.sensors.python import PythonSensor

        def ready(table):
            return True

        with DAG("g"):
            PythonSensor(task_id="wait", python_callable=ready, op_kwargs={"table": "t"},
                         poke_interval=timedelta(minutes=2), timeout=timedelta(hours=1),
                         mode="reschedule")
    """)
    task = _task(spec, "wait")
    assert task["type"] == "airflow_operator"
    assert task["operator_class"] == "airflow.providers.standard.sensors.python.PythonSensor"
    assert task["operator_args"] == {
        "python_callable": _CALLABLE,
        "op_kwargs": {"table": "t"},
        "poke_interval": _seconds(120.0),
        "timeout": _seconds(3600.0),
        "mode": "reschedule",
    }


def test_a_lambda_is_carried_the_same_way(monkeypatch, tmp_path):
    spec = _compile(monkeypatch, tmp_path, """
        from airflow.sdk import DAG
        from airflow.providers.standard.sensors.python import PythonSensor
        with DAG("g"):
            PythonSensor(task_id="wait", python_callable=lambda: True)
    """)
    assert _task(spec, "wait")["operator_args"] == {"python_callable": _CALLABLE}


def test_a_sensor_carries_its_timedelta(monkeypatch, tmp_path):
    # The standard time sensors compile to time_wait (#2345); any other
    # sensor keeps its timedelta tagged in operator_args.
    spec = _compile(monkeypatch, tmp_path, """
        from datetime import timedelta
        from airflow.sdk import DAG
        from airflow.providers.acme.sensors.acme import AcmeSensor
        with DAG("g"):
            AcmeSensor(task_id="settle", window=timedelta(minutes=5, milliseconds=500))
    """)
    assert _task(spec, "settle")["operator_args"] == {"window": _seconds(300.5)}


def test_timedeltas_nested_in_lists_and_dicts_are_tagged(monkeypatch, tmp_path):
    spec = _compile(monkeypatch, tmp_path, """
        from datetime import timedelta
        from airflow.sdk import DAG
        from airflow.providers.acme.operators.acme import AcmeOperator
        with DAG("g"):
            AcmeOperator(task_id="a", windows=[timedelta(seconds=1), (timedelta(seconds=2),)],
                         limits={"wait": timedelta(seconds=3)})
    """)
    assert _task(spec, "a")["operator_args"] == {
        "windows": [_seconds(1.0), [_seconds(2.0)]],
        "limits": {"wait": _seconds(3.0)},
    }


def test_a_dict_with_the_reserved_key_is_refused(monkeypatch, tmp_path):
    with pytest.raises(ValueError, match="__dexaflow_type__"):
        _compile(monkeypatch, tmp_path, """
            from airflow.sdk import DAG
            from airflow.providers.acme.operators.acme import AcmeOperator
            with DAG("g"):
                AcmeOperator(task_id="a", body={"__dexaflow_type__": "x"})
        """)


def test_a_callable_object_that_is_not_a_function_is_still_refused(monkeypatch, tmp_path):
    with pytest.raises(ValueError, match="cannot carry in dag.json"):
        _compile(monkeypatch, tmp_path, """
            from airflow.sdk import DAG
            from airflow.providers.acme.operators.acme import AcmeOperator

            class Check:
                def __call__(self):
                    return True

            with DAG("g"):
                AcmeOperator(task_id="a", check=Check())
        """)


def test_task_sensor_compiles_to_a_python_sensor(monkeypatch, tmp_path):
    spec = _compile(monkeypatch, tmp_path, """
        from airflow.sdk import DAG, PokeReturnValue, task

        @task
        def start(): ...

        @task.sensor(poke_interval=60, timeout=3600, mode="reschedule")
        def landed(path: str, suffix: str = "_SUCCESS") -> PokeReturnValue:
            return PokeReturnValue(is_done=True, xcom_value=path)

        with DAG("g"):
            start() >> landed("gs://bucket/day", suffix="_DONE")
    """)
    task = _task(spec, "landed")
    assert task["type"] == "airflow_operator"
    assert task["depends_on"] == ["start"]
    assert task["operator_class"] == "airflow.providers.standard.sensors.python.PythonSensor"
    assert task["operator_args"] == {
        "poke_interval": 60,
        "timeout": 3600,
        "mode": "reschedule",
        "python_callable": _CALLABLE,
        "op_args": ["gs://bucket/day"],
        "op_kwargs": {"suffix": "_DONE"},
    }


def test_task_sensor_with_an_upstream_output_is_refused(monkeypatch, tmp_path):
    with pytest.raises(ValueError, match="xcom_pull"):
        _compile(monkeypatch, tmp_path, """
            from airflow.sdk import DAG, task

            @task
            def path() -> str:
                return "gs://bucket/day"

            @task.sensor(mode="reschedule")
            def landed(p: str) -> bool:
                return True

            with DAG("g"):
                landed(path())
        """)


def test_task_sensor_task_id_and_override(monkeypatch, tmp_path):
    spec = _compile(monkeypatch, tmp_path, """
        from airflow.sdk import DAG, task

        @task.sensor(task_id="wait_for_file", mode="reschedule")
        def landed() -> bool:
            return True

        with DAG("g"):
            landed()
            landed.override(task_id="again", timeout=60)()
    """)
    assert _task(spec, "wait_for_file")["operator_args"]["mode"] == "reschedule"
    assert _task(spec, "again")["operator_args"]["timeout"] == 60
