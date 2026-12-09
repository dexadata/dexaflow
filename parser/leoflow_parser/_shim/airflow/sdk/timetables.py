"""Shim of the Task SDK's CronTriggerTimetable, exported by `airflow.sdk`
(#2351). Airflow's `airflow.timetables` package belongs to its scheduler and is
not in the task image, so a DAG imports the timetable from `airflow.sdk`.

CronTriggerTimetable is a cron expression read in a zone, with no data
interval, which is what Dexaflow schedules: the compiler maps it to the DAG's
cron schedule and schedule_timezone. Its ``interval`` and ``run_immediately``
arguments have no Dexaflow equivalent, so the compiler refuses a non-default
value instead of dropping it."""
from __future__ import annotations

import datetime


class CronTriggerTimetable:
    """A cron trigger, as Airflow's: ``CronTriggerTimetable("0 6 * * *",
    timezone="Europe/Lisbon")``. ``timezone`` is an IANA name or an object with
    one (zoneinfo, pendulum)."""

    __leoflow_cron_trigger__ = True

    def __init__(self, cron, *, timezone, interval=datetime.timedelta(), run_immediately=False):
        self.expression = cron
        self.timezone = timezone
        self.interval = interval
        self.run_immediately = run_immediately

    @property
    def summary(self) -> str:
        return self.expression

    def __repr__(self) -> str:
        return f"CronTriggerTimetable({self.expression!r}, timezone={self.timezone!r})"
