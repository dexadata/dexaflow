"""The standard time sensors compile to a time_wait the scheduler waits on its
own clock, with no pod (ADR 0103 item 8, #2345). Every captured value is a JSON
literal; a template is refused naming the field."""

from __future__ import annotations

import json
import textwrap
from pathlib import Path

import pytest
from jsonschema import Draft202012Validator

from leoflow_parser.compiler import compile_dag

SCHEMA = json.loads((Path(__file__).parents[2] / "docs" / "api" / "dag-schema.json").read_text())


def _compile(monkeypatch, tmp_path: Path, body: str) -> dict:
    monkeypatch.setenv("LEOFLOW_PROJECT_CONFIG_JSON", json.dumps({"schema_version": "1.0"}))
    src = tmp_path / "dag.py"
    src.write_text(textwrap.dedent(body))
    spec = compile_dag(str(src), str(tmp_path / "ignored.json"), "img:v1")
    Draft202012Validator(SCHEMA).validate(spec)
    return spec


def _sensor(
    monkeypatch, tmp_path, module: str, klass: str, args: str, default_args: str = "None"
) -> dict:
    spec = _compile(
        monkeypatch,
        tmp_path,
        "\n".join(
            [
                "import datetime",
                "from datetime import timedelta",
                "from airflow.sdk import DAG",
                f"from airflow.providers.standard.sensors.{module} import {klass}",
                f"with DAG('d', default_args={default_args}):",
                f"    {klass}(task_id='wait', {args})",
            ]
        ),
    )
    return spec["tasks"][0]


@pytest.mark.parametrize(
    "module,klass,args,want",
    [
        (
            "time_delta",
            "TimeDeltaSensor",
            "delta=timedelta(hours=1)",
            {"kind": "delta", "seconds": 3600},
        ),
        (
            "time_delta",
            "TimeDeltaSensorAsync",
            "delta=timedelta(seconds=90)",
            {"kind": "delta", "seconds": 90},
        ),
        (
            "time_delta",
            "TimeDeltaSensor",
            "delta=timedelta(minutes=-5)",
            {"kind": "delta", "seconds": -300},
        ),
        # An int is minutes, as the provider reads it.
        ("time_delta", "TimeDeltaSensor", "delta=5", {"kind": "delta", "seconds": 300}),
        (
            "time_delta",
            "WaitSensor",
            "time_to_wait=timedelta(minutes=2)",
            {"kind": "wait", "seconds": 120},
        ),
        ("time_delta", "WaitSensor", "time_to_wait=3", {"kind": "wait", "seconds": 180}),
        (
            "time",
            "TimeSensor",
            "target_time=datetime.time(9, 30)",
            {"kind": "time_of_day", "time_of_day": "09:30:00"},
        ),
        (
            "time",
            "TimeSensorAsync",
            "target_time=datetime.time(23, 0, 5)",
            {"kind": "time_of_day", "time_of_day": "23:00:05", "no_timeout": True},
        ),
        (
            "date_time",
            "DateTimeSensor",
            "target_time='2026-12-01T05:00:00+02:00'",
            {"kind": "datetime", "at": "2026-12-01T03:00:00Z"},
        ),
        # A naive instant is UTC, Airflow's default timezone.
        (
            "date_time",
            "DateTimeSensorAsync",
            "target_time=datetime.datetime(2026, 12, 1, 5)",
            {"kind": "datetime", "at": "2026-12-01T05:00:00Z", "no_timeout": True},
        ),
    ],
)
def test_each_time_sensor(monkeypatch, tmp_path, module, klass, args, want):
    task = _sensor(monkeypatch, tmp_path, module, klass, args)
    assert task["type"] == "time_wait"
    assert "entrypoint" not in task and "operator_class" not in task and "operator_args" not in task
    assert task["time_wait"] == want


def test_a_fraction_of_a_second_rounds_up(monkeypatch, tmp_path):
    task = _sensor(
        monkeypatch,
        tmp_path,
        "time_delta",
        "TimeDeltaSensor",
        "delta=timedelta(minutes=5, milliseconds=500)",
    )
    assert task["time_wait"] == {"kind": "delta", "seconds": 301}


def test_timeout_soft_fail_and_ignored_sensor_args(monkeypatch, tmp_path):
    task = _sensor(
        monkeypatch,
        tmp_path,
        "time_delta",
        "TimeDeltaSensor",
        "delta=timedelta(hours=1), timeout=timedelta(hours=2), soft_fail=True, "
        "mode='reschedule', poke_interval=60, deferrable=True, retries=2",
    )
    assert task["time_wait"] == {
        "kind": "delta",
        "seconds": 3600,
        "timeout_seconds": 7200,
        "soft_fail": True,
    }
    assert task["retries"] == 2


def test_timeout_from_default_args(monkeypatch, tmp_path):
    task = _sensor(
        monkeypatch,
        tmp_path,
        "time",
        "TimeSensor",
        "target_time=datetime.time(6)",
        default_args="{'timeout': 600}",
    )
    assert task["time_wait"]["timeout_seconds"] == 600


@pytest.mark.parametrize(
    "module,klass,args,match",
    [
        ("date_time", "DateTimeSensor", "target_time='tomorrow'", "target_time"),
        ("time_delta", "WaitSensor", "time_to_wait=timedelta(seconds=-1)", "negative"),
        ("time_delta", "TimeDeltaSensor", "delta=timedelta(hours=1), timeout=-1", "timeout"),
        ("time", "TimeSensor", "target_time='09:00'", "datetime.time"),
    ],
)
def test_refusals_name_the_field(monkeypatch, tmp_path, module, klass, args, match):
    with pytest.raises(ValueError, match=match):
        _sensor(monkeypatch, tmp_path, module, klass, args)


@pytest.mark.parametrize(
    "module,klass,args",
    [
        ("date_time", "DateTimeSensor", "target_time='{{ data_interval_end.tomorrow() }}'"),
        ("time_delta", "TimeDeltaSensor", "delta='{{ params.minutes }}'"),
    ],
)
def test_a_templated_target_keeps_running_in_its_pod(
    monkeypatch, tmp_path, capsys, module, klass, args
):
    # Rendering it in the scheduler would run the author's code there.
    task = _sensor(monkeypatch, tmp_path, module, klass, args)
    assert task["type"] == "airflow_operator"
    assert task["operator_class"] == f"airflow.providers.standard.sensors.{module}.{klass}"
    assert "runs in its pod" in capsys.readouterr().err


@pytest.mark.parametrize(
    "module,klass,args",
    [
        ("date_time", "DateTimeSensorAsync", "target_time='2026-12-31T00:00:00Z', timeout=60"),
        (
            "date_time",
            "DateTimeSensor",
            "target_time='2026-12-31T00:00:00Z', deferrable=True, timeout=60",
        ),
        ("time", "TimeSensorAsync", "target_time=datetime.time(6), timeout=60"),
        ("time", "TimeSensor", "target_time=datetime.time(6), deferrable=True"),
    ],
)
def test_a_deferrable_time_or_datetime_sensor_has_no_timeout(
    monkeypatch, tmp_path, module, klass, args
):
    # Airflow defers these without a timeout.
    spec = _sensor(monkeypatch, tmp_path, module, klass, args)["time_wait"]
    assert spec["no_timeout"] is True
    assert "timeout_seconds" not in spec


def test_a_deferrable_time_delta_sensor_keeps_its_timeout(monkeypatch, tmp_path):
    spec = _sensor(
        monkeypatch, tmp_path, "time_delta", "TimeDeltaSensorAsync", "delta=5, timeout=600"
    )["time_wait"]
    assert spec == {"kind": "delta", "seconds": 300, "timeout_seconds": 600}


def test_a_zero_timeout_is_kept(monkeypatch, tmp_path):
    spec = _sensor(monkeypatch, tmp_path, "time_delta", "TimeDeltaSensor", "delta=5, timeout=0")[
        "time_wait"
    ]
    assert spec["timeout_seconds"] == 0


def test_time_sensor_reads_the_start_date_zone(monkeypatch, tmp_path):
    spec = _compile(
        monkeypatch,
        tmp_path,
        """
        import datetime
        from zoneinfo import ZoneInfo
        from airflow.sdk import DAG
        from airflow.providers.standard.sensors.time import TimeSensor
        zone = ZoneInfo("America/Sao_Paulo")
        with DAG("d", start_date=datetime.datetime(2026, 1, 1, tzinfo=zone)):
            TimeSensor(task_id="wait", target_time=datetime.time(9, 0, 0, 500))
        """,
    )
    assert spec["tasks"][0]["time_wait"] == {
        "kind": "time_of_day",
        "time_of_day": "09:00:01",
        "timezone": "America/Sao_Paulo",
    }


def test_a_fraction_of_a_second_rounds_up_for_an_instant(monkeypatch, tmp_path):
    spec = _sensor(
        monkeypatch,
        tmp_path,
        "date_time",
        "DateTimeSensor",
        "target_time='2026-12-01T05:00:00.250000+00:00'",
    )["time_wait"]
    assert spec["at"] == "2026-12-01T05:00:01Z"


def test_a_subclass_is_not_a_time_wait(monkeypatch, tmp_path):
    # A subclass may override poke(), which nothing would run: it stays
    # refused as any provider subclass is.
    with pytest.raises(ValueError, match="subclasses the provider operator TimeDeltaSensor"):
        _compile(
            monkeypatch,
            tmp_path,
            """
        from datetime import timedelta
        from airflow.sdk import DAG
        from airflow.providers.standard.sensors.time_delta import TimeDeltaSensor

        class Mine(TimeDeltaSensor):
            pass

        with DAG("d"):
            Mine(task_id="wait", delta=timedelta(minutes=1))
    """,
        )


def test_a_naive_datetime_is_utc_whatever_the_parser_zone(monkeypatch, tmp_path):
    import time as clock

    monkeypatch.setenv("TZ", "Asia/Tokyo")
    clock.tzset()
    try:
        task = _sensor(
            monkeypatch,
            tmp_path,
            "date_time",
            "DateTimeSensor",
            "target_time=datetime.datetime(2026, 12, 1, 5)",
        )
    finally:
        monkeypatch.delenv("TZ")
        clock.tzset()
    assert task["time_wait"]["at"] == "2026-12-01T05:00:00Z"


def test_wait_sensor_has_no_timeout(monkeypatch, tmp_path):
    task = _sensor(monkeypatch, tmp_path, "time_delta", "WaitSensor", "time_to_wait=1, timeout=30")
    assert task["time_wait"] == {"kind": "wait", "seconds": 60}
