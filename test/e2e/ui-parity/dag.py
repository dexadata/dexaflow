"""The DAG the UI parity steps of ui-smoke.js drive (#2753 to #2758).

A branch picks two tasks of the "work" group, one of which fails, and passes
over the "idle" group, so the grid has a failed group and a skipped group to
aggregate. The DAG has no schedule, so the trigger dialog must not offer a data
interval for it. work.ok logs a warning and work.boom raises, for the log
viewer's levels, sources and folded traceback. flaky fails its first try and
passes its retry, for the Gantt's view of a retried task.
"""

import logging
from datetime import timedelta

from airflow.sdk import DAG, TaskGroup, task


@task.branch
def route():
    return ["work.ok", "work.boom"]


@task
def ok():
    # A logging record the task log must keep as a warning from this logger (#2754).
    logging.getLogger("ui_parity").warning("parity warning from ok")
    return "ok"


@task(retries=0)
def boom():
    raise RuntimeError("expected failure for the UI parity check")


@task(retries=1, retry_delay=timedelta(seconds=1))
def flaky(ti=None):
    if ti.try_number == 1:
        raise RuntimeError("first try fails, the retry passes")
    return "ok"


@task
def never():
    return "never"


@task(trigger_rule="all_done")
def wrap_up():
    return "done"


with DAG("ui_parity", schedule=None, catchup=False, tags=["e2e"]):
    picked = route()
    with TaskGroup("work", tooltip="the branch picks both") as work:
        ok()
        boom()
    with TaskGroup("idle") as idle:
        never()
    picked >> [work, idle] >> wrap_up()
    flaky()
