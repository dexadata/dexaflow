"""CronTriggerTimetable compiles to the DAG's cron schedule in its zone (#2351);
its arguments without a Dexaflow equivalent, and every other timetable, are
refused with a message naming the supported forms."""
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


def test_cron_trigger_is_a_cron_schedule_in_its_zone(monkeypatch, tmp_path):
    spec = _compile(monkeypatch, tmp_path, """
        from airflow.sdk import DAG, CronTriggerTimetable
        from airflow.providers.standard.operators.bash import BashOperator
        with DAG("nightly", schedule=CronTriggerTimetable("0 3 * * *", timezone="Europe/Lisbon")):
            BashOperator(task_id="t", bash_command="true")
    """)
    assert spec["schedule"] == "0 3 * * *"
    assert spec["schedule_timezone"] == "Europe/Lisbon"


def test_cron_trigger_zone_wins_over_the_start_date(monkeypatch, tmp_path):
    # Airflow reads the cron in the timetable's zone, whatever the start_date's.
    spec = _compile(monkeypatch, tmp_path, """
        import datetime
        from zoneinfo import ZoneInfo
        from airflow.sdk import DAG, CronTriggerTimetable
        from airflow.providers.standard.operators.bash import BashOperator
        with DAG("d", schedule=CronTriggerTimetable("0 3 * * *", timezone="UTC"),
                 start_date=datetime.datetime(2026, 1, 1, tzinfo=ZoneInfo("Asia/Tokyo"))):
            BashOperator(task_id="t", bash_command="true")
    """)
    assert spec["schedule"] == "0 3 * * *"
    assert "schedule_timezone" not in spec


def test_cron_trigger_accepts_a_zone_object(monkeypatch, tmp_path):
    spec = _compile(monkeypatch, tmp_path, """
        from zoneinfo import ZoneInfo
        from airflow.sdk import DAG, CronTriggerTimetable
        from airflow.providers.standard.operators.bash import BashOperator
        with DAG("d", schedule=CronTriggerTimetable("*/15 * * * *",
                                                    timezone=ZoneInfo("America/Sao_Paulo"))):
            BashOperator(task_id="t", bash_command="true")
    """)
    assert spec["schedule_timezone"] == "America/Sao_Paulo"


@pytest.mark.parametrize("args,needle", [
    ('timezone="UTC", interval=datetime.timedelta(hours=1)', "interval"),
    ('timezone="UTC", run_immediately=True', "run_immediately"),
    ('timezone="UTC", run_immediately=None', "run_immediately"),
    ('timezone="Mars/Olympus"', "IANA"),
])
def test_cron_trigger_arguments_without_an_equivalent_are_refused(monkeypatch, tmp_path,
                                                                  args, needle):
    with pytest.raises(ValueError, match=needle):
        _compile(monkeypatch, tmp_path, f"""
            import datetime
            from airflow.sdk import DAG, CronTriggerTimetable
            from airflow.providers.standard.operators.bash import BashOperator
            with DAG("d", schedule=CronTriggerTimetable("0 3 * * *", {args})):
                BashOperator(task_id="t", bash_command="true")
        """)


def test_a_zero_interval_is_accepted(monkeypatch, tmp_path):
    spec = _compile(monkeypatch, tmp_path, """
        import datetime
        from airflow.sdk import DAG, CronTriggerTimetable
        from airflow.providers.standard.operators.bash import BashOperator
        with DAG("d", schedule=CronTriggerTimetable("0 3 * * *", timezone="UTC",
                                                    interval=datetime.timedelta(0))):
            BashOperator(task_id="t", bash_command="true")
    """)
    assert spec["schedule"] == "0 3 * * *"


def test_the_scheduler_module_is_refused_with_the_sdk_import(monkeypatch, tmp_path):
    # airflow.timetables is not in the task image; the message names airflow.sdk.
    with pytest.raises(ValueError, match="imported from airflow.sdk"):
        _compile(monkeypatch, tmp_path, """
            from airflow.timetables.trigger import CronTriggerTimetable
            from airflow.sdk import DAG
            with DAG("d", schedule=CronTriggerTimetable("0 3 * * *", timezone="UTC")):
                pass
        """)
