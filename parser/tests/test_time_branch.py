"""BranchDateTimeOperator and BranchDayOfWeekOperator compile to a time_branch
task the scheduler decides with no pod (#2349).

Only the standard provider's own classes count: a subclass may override
choose_branch, which nothing would run, so it keeps the branch refusal.
"""
from __future__ import annotations

import json
import textwrap
from pathlib import Path

import pytest
from jsonschema import Draft202012Validator

from leoflow_parser.compiler import compile_dag

SCHEMA_PATH = Path(__file__).parents[2] / "docs" / "api" / "dag-schema.json"


def _compile(monkeypatch, tmp_path: Path, body: str) -> dict:
    monkeypatch.setenv("LEOFLOW_PROJECT_CONFIG_JSON", json.dumps({"schema_version": "1.0"}))
    src = tmp_path / "dag.py"
    src.write_text(textwrap.dedent(body))
    spec = compile_dag(str(src), str(tmp_path / "ignored.json"), "img:v1", dag_version="v1")
    Draft202012Validator(json.loads(SCHEMA_PATH.read_text())).validate(spec)
    return spec


def _refusal(monkeypatch, tmp_path: Path, body: str) -> str:
    with pytest.raises(ValueError) as excinfo:
        _compile(monkeypatch, tmp_path, body)
    return str(excinfo.value)


def _task(spec: dict, task_id: str) -> dict:
    return next(t for t in spec["tasks"] if t["task_id"] == task_id)


def _datetime_dag(args: str, start: str = "pendulum.datetime(2026, 1, 1)") -> str:
    return f"""
        import datetime, pendulum
        from airflow.sdk import DAG
        from airflow.providers.standard.operators.datetime import BranchDateTimeOperator
        from airflow.providers.standard.operators.empty import EmptyOperator
        with DAG("g", schedule="@daily", start_date={start}):
            gate = BranchDateTimeOperator(task_id="gate", follow_task_ids_if_true="day",
                                          follow_task_ids_if_false=["night"], {args})
            gate >> [EmptyOperator(task_id="day"), EmptyOperator(task_id="night")]
    """


def test_branch_datetime_with_times_compiles_to_a_time_branch(monkeypatch, tmp_path):
    spec = _compile(monkeypatch, tmp_path, _datetime_dag(
        "target_lower=datetime.time(9, 0), target_upper=datetime.time(17, 30, 0, 250000)"))
    assert _task(spec, "gate") == {
        "task_id": "gate", "type": "time_branch",
        "time_branch": {"kind": "datetime", "follow_if_true": ["day"], "follow_if_false": ["night"],
                        "lower_time": "09:00:00", "upper_time": "17:30:00.250000"},
    }


def test_branch_datetime_reads_the_dag_timezone_and_the_logical_date(monkeypatch, tmp_path):
    spec = _compile(monkeypatch, tmp_path, _datetime_dag(
        "target_upper=datetime.time(6, 0), use_task_logical_date=True",
        start='pendulum.datetime(2026, 1, 1, tz="America/Sao_Paulo")'))
    branch = _task(spec, "gate")["time_branch"]
    assert branch["timezone"] == "America/Sao_Paulo"
    assert branch["use_logical_date"] is True
    assert "lower_time" not in branch


def test_branch_datetime_bounds_become_utc_instants(monkeypatch, tmp_path):
    # A naive bound is in the DAG's timezone; 01:30 happens twice in New York
    # on 2026-11-01 and Airflow's make_aware takes the second (EST, 06:30Z).
    # 02:30 on 2026-03-08 does not exist and takes the offset before (07:30Z).
    spec = _compile(monkeypatch, tmp_path, _datetime_dag(
        "target_lower=datetime.datetime(2026, 3, 8, 2, 30), "
        "target_upper=datetime.datetime(2026, 11, 1, 1, 30)",
        start='pendulum.datetime(2026, 1, 1, tz="America/New_York")'))
    branch = _task(spec, "gate")["time_branch"]
    assert branch["lower_at"] == "2026-03-08T07:30:00Z"
    assert branch["upper_at"] == "2026-11-01T06:30:00Z"


def test_branch_datetime_aware_bound_keeps_its_zone(monkeypatch, tmp_path):
    spec = _compile(monkeypatch, tmp_path, _datetime_dag(
        "target_lower=None, target_upper=datetime.datetime("
        "2026, 5, 1, 12, tzinfo=datetime.timezone(datetime.timedelta(hours=2)))",
        start='pendulum.datetime(2026, 1, 1, tz="Asia/Tokyo")'))
    assert _task(spec, "gate")["time_branch"]["upper_at"] == "2026-05-01T10:00:00Z"


@pytest.mark.parametrize(("args", "expected"), [
    ("target_lower=None, target_upper=None", "both None"),
    ("target_lower=datetime.time(9), target_upper=datetime.datetime(2026, 1, 2)",
     "mix a datetime and a time"),
    ("target_lower='{{ ds }}', target_upper=None",
     "give a datetime.datetime or a datetime.time"),
    ("target_lower=datetime.time(9, tzinfo=datetime.timezone.utc), target_upper=None",
     "without a tzinfo"),
])
def test_branch_datetime_refusals(monkeypatch, tmp_path, args, expected):
    message = _refusal(monkeypatch, tmp_path, _datetime_dag(args))
    assert expected in message
    assert "'gate'" in message


def test_branch_day_of_week_takes_names_and_the_enum(monkeypatch, tmp_path):
    spec = _compile(monkeypatch, tmp_path, """
        import pendulum
        from airflow.sdk import DAG
        from airflow.providers.standard.operators.weekday import BranchDayOfWeekOperator
        from airflow.providers.standard.operators.empty import EmptyOperator
        from airflow.providers.standard.utils.weekday import WeekDay
        with DAG("g", start_date=pendulum.datetime(2026, 1, 1, tz="Europe/Lisbon")):
            weekend = BranchDayOfWeekOperator(
                task_id="weekend", week_day={WeekDay.SATURDAY, "sunday"},
                follow_task_ids_if_true="rest", follow_task_ids_if_false="work")
            monday = BranchDayOfWeekOperator(
                task_id="monday", week_day="Monday", use_task_logical_date=True,
                follow_task_ids_if_true=[], follow_task_ids_if_false=["work"])
            weekend >> [EmptyOperator(task_id="rest"), EmptyOperator(task_id="work")]
    """)
    assert _task(spec, "weekend")["time_branch"] == {
        "kind": "day_of_week", "follow_if_true": ["rest"], "follow_if_false": ["work"],
        "week_days": [6, 7], "timezone": "Europe/Lisbon"}
    assert _task(spec, "monday")["time_branch"] == {
        "kind": "day_of_week", "follow_if_true": [], "follow_if_false": ["work"],
        "week_days": [1], "use_logical_date": True, "timezone": "Europe/Lisbon"}


@pytest.mark.parametrize(("week_day", "expected"), [
    ("'Funday'", "give a day's full name"),
    ("3", "give a day's full name"),
    ("[]", "week_day is empty"),
])
def test_branch_day_of_week_refusals(monkeypatch, tmp_path, week_day, expected):
    message = _refusal(monkeypatch, tmp_path, f"""
        from airflow.sdk import DAG
        from airflow.providers.standard.operators.weekday import BranchDayOfWeekOperator
        with DAG("g"):
            BranchDayOfWeekOperator(task_id="gate", week_day={week_day},
                                    follow_task_ids_if_true="gate", follow_task_ids_if_false="gate")
    """)
    assert expected in message


def test_follow_task_group_expands_to_its_roots(monkeypatch, tmp_path):
    spec = _compile(monkeypatch, tmp_path, """
        from airflow.sdk import DAG, TaskGroup
        from airflow.providers.standard.operators.weekday import BranchDayOfWeekOperator
        from airflow.providers.standard.operators.empty import EmptyOperator
        with DAG("g"):
            gate = BranchDayOfWeekOperator(
                task_id="gate", week_day="Monday",
                follow_task_ids_if_true="load", follow_task_ids_if_false="skip")
            with TaskGroup("load") as load:
                a = EmptyOperator(task_id="a")
                b = EmptyOperator(task_id="b")
                with TaskGroup("inner"):
                    c = EmptyOperator(task_id="c")
                a >> b
            gate >> [load, EmptyOperator(task_id="skip")]
    """)
    assert _task(spec, "gate")["time_branch"]["follow_if_true"] == ["load.a", "load.inner.c"]


def test_follow_group_finds_nested_groups_by_parent_not_prefix(monkeypatch, tmp_path):
    # Under prefix_group_id=False the nested group's id lacks "load.", so the
    # members must come from the parent links.
    spec = _compile(monkeypatch, tmp_path, """
        from airflow.sdk import DAG, TaskGroup
        from airflow.providers.standard.operators.weekday import BranchDayOfWeekOperator
        from airflow.providers.standard.operators.empty import EmptyOperator
        with DAG("g"):
            gate = BranchDayOfWeekOperator(
                task_id="gate", week_day="Monday",
                follow_task_ids_if_true="load", follow_task_ids_if_false="skip")
            with TaskGroup("load", prefix_group_id=False) as load:
                a = EmptyOperator(task_id="a")
                with TaskGroup("inner"):
                    c = EmptyOperator(task_id="c")
                    d = EmptyOperator(task_id="d")
                    c >> d
                d >> a
            gate >> [load, EmptyOperator(task_id="skip")]
    """)
    assert _task(spec, "gate")["time_branch"]["follow_if_true"] == ["inner.c"]


def test_follow_unknown_id_is_refused(monkeypatch, tmp_path):
    message = _refusal(monkeypatch, tmp_path, """
        from airflow.sdk import DAG
        from airflow.providers.standard.operators.weekday import BranchDayOfWeekOperator
        with DAG("g"):
            BranchDayOfWeekOperator(task_id="gate", week_day="Monday",
                                    follow_task_ids_if_true="ghost", follow_task_ids_if_false=[])
    """)
    assert "'ghost'" in message
    assert "neither a task nor a task group" in message


def test_subclass_of_a_time_branch_is_refused(monkeypatch, tmp_path):
    message = _refusal(monkeypatch, tmp_path, """
        from airflow.sdk import DAG
        from airflow.providers.standard.operators.weekday import BranchDayOfWeekOperator
        class Payday(BranchDayOfWeekOperator):
            pass
        with DAG("g"):
            Payday(task_id="gate", week_day="Friday",
                   follow_task_ids_if_true=[], follow_task_ids_if_false=[])
    """)
    assert "Payday" in message
    assert "BranchDayOfWeekOperator" in message


def test_own_failure_callback_on_a_time_branch_is_refused(monkeypatch, tmp_path):
    message = _refusal(monkeypatch, tmp_path, """
        from airflow.sdk import DAG
        from airflow.providers.standard.operators.weekday import BranchDayOfWeekOperator
        def notify(context): ...
        with DAG("g"):
            BranchDayOfWeekOperator(task_id="gate", week_day="Friday", on_failure_callback=notify,
                                    follow_task_ids_if_true=[], follow_task_ids_if_false=[])
    """)
    assert "BranchDayOfWeekOperator task 'gate'" in message
    assert "never run" in message
