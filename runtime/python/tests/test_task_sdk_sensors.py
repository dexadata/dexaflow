"""PythonSensor, @task.sensor and timedelta arguments, run against the pinned Task
SDK (#2339).

The compiler carries a sensor's python_callable as a reference to the task in
dag.py and a timedelta as tagged seconds; run_operator rebuilds both and runs the
real sensor. These tests give run_operator the args the compiler writes for each
shape and check the sensor's result.

They need the Task SDK, so they skip in the Airflow-free runtime job and run in the
``runtime-authoring-contract`` job.
"""

import itertools
import json

import pytest

pytest.importorskip("airflow.sdk")

from leoflow_runtime import runner  # noqa: E402

_counter = itertools.count()

_DAG = '''
from airflow.providers.standard.sensors.python import PythonSensor
from airflow.sdk import DAG, PokeReturnValue, task


def ready(table):
    return table == "orders"


def never():
    return False


def ready_from_context(**context):
    return context["task"].task_id == "wait_ctx"


with DAG("sensors", schedule=None):
    PythonSensor(task_id="wait", python_callable=ready, op_kwargs={"table": "orders"})
    PythonSensor(task_id="wait_ctx", python_callable=ready_from_context, mode="reschedule")
    PythonSensor(task_id="never", python_callable=never)

    @task.sensor(poke_interval=60, timeout=3600, mode="reschedule")
    def landed(path: str) -> PokeReturnValue:
        return PokeReturnValue(is_done=True, xcom_value=path + "/_SUCCESS")

    landed("gs://bucket/day")
'''

_PYTHON_SENSOR = "airflow.providers.standard.sensors.python.PythonSensor"


def _dag_module(tmp_path, monkeypatch, task_id: str) -> str:
    name = f"sensor_dag_{next(_counter)}"
    (tmp_path / f"{name}.py").write_text(_DAG)
    monkeypatch.syspath_prepend(str(tmp_path))
    monkeypatch.setenv("LEOFLOW_RETURN_VALUE_PATH", str(tmp_path / "rv.json"))
    monkeypatch.setenv("LEOFLOW_DAG_ID", "sensors")
    monkeypatch.setenv("LEOFLOW_TASK_ID", task_id)
    return name


def _callable(module: str) -> dict:
    return {"__dexaflow_type__": "task_attr", "module": module, "attr": "python_callable"}


def test_python_sensor_runs_its_callable(tmp_path, monkeypatch):
    module = _dag_module(tmp_path, monkeypatch, "wait")
    runner.run_operator(_PYTHON_SENSOR, {
        "python_callable": _callable(module),
        "op_kwargs": {"table": "orders"},
        "poke_interval": {"__dexaflow_type__": "timedelta", "seconds": 30.0},
    })
    # A sensor that is done returns None, so no return value is written.
    assert not (tmp_path / "rv.json").exists()


def test_python_sensor_whose_callable_takes_the_context(tmp_path, monkeypatch):
    # PythonSensor.poke assigns op_kwargs, a template field, the whole context.
    # Airflow runs a copy locked for execution, so that assignment does not walk
    # the value for XComArgs; unlocked, the walk recursed through the context's
    # own task until RecursionError, failing every such sensor on its first poke.
    module = _dag_module(tmp_path, monkeypatch, "wait_ctx")
    runner.run_operator(_PYTHON_SENSOR, {
        "python_callable": _callable(module),
        "mode": "reschedule",
    })
    assert not (tmp_path / "rv.json").exists()


def test_task_sensor_returns_its_poke_value(tmp_path, monkeypatch):
    module = _dag_module(tmp_path, monkeypatch, "landed")
    runner.run_operator(_PYTHON_SENSOR, {
        "poke_interval": 60, "timeout": 3600, "mode": "reschedule",
        "python_callable": _callable(module),
        "op_args": ["gs://bucket/day"],
    })
    assert json.loads((tmp_path / "rv.json").read_text()) == "gs://bucket/day/_SUCCESS"


def test_time_delta_sensor_gets_a_timedelta(tmp_path, monkeypatch):
    monkeypatch.setenv("LEOFLOW_RETURN_VALUE_PATH", str(tmp_path / "rv.json"))
    monkeypatch.setenv("LEOFLOW_TASK_ID", "settle")
    monkeypatch.setenv("LEOFLOW_DATA_INTERVAL_START", "2026-06-13T05:30:00Z")
    monkeypatch.setenv("LEOFLOW_DATA_INTERVAL_END", "2026-06-14T05:30:00Z")
    monkeypatch.setenv("LEOFLOW_RUN_AFTER", "2026-06-14T05:30:00Z")
    runner.run_operator("airflow.providers.standard.sensors.time_delta.TimeDeltaSensor", {
        "delta": {"__dexaflow_type__": "timedelta", "seconds": 300.0},
        "mode": "reschedule",
    })
    assert not (tmp_path / "rv.json").exists()


def test_a_sensor_timeout_fails_without_a_retry(tmp_path, monkeypatch):
    # The real BaseSensorOperator raises AirflowSensorTimeout once its timeout
    # passes; Airflow fails the task without a retry, so the runtime marks the
    # failure final for the agent.
    module = _dag_module(tmp_path, monkeypatch, "never")
    final = tmp_path / "final_failure.txt"
    monkeypatch.setenv("LEOFLOW_FINAL_FAILURE_PATH", str(final))
    monkeypatch.setattr(runner, "_final_failure", False)
    from airflow.sdk.exceptions import AirflowSensorTimeout

    with pytest.raises(AirflowSensorTimeout):
        runner.run_operator(_PYTHON_SENSOR, {
            "python_callable": _callable(module),
            "timeout": {"__dexaflow_type__": "timedelta", "seconds": 0.0},
            "poke_interval": {"__dexaflow_type__": "timedelta", "seconds": 0.0},
        })
    assert final.read_text() == "AirflowSensorTimeout"
