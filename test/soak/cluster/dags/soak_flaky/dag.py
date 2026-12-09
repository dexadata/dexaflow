"""soak_flaky (cluster): the failure and retry shape of the soak battery.

Same shape as the Lite version: `flaky` fails its first two attempts and
succeeds on the third, `always_fails` exhausts its budget so every run ends
`failed`, and `never_runs` must end `upstream_failed`. The Lite version counts
attempts in a file; every attempt here is a new pod, so the count is the
attempt number the control plane hands the task (`try_number`). A retry that
reused a try number, or a fourth attempt on a budget of three retries, shows in
the task log and in the monitor's retry checks.

Task types exercised: `python` (native).
"""
from __future__ import annotations

from airflow.sdk import DAG, task

SUCCEED_ON_TRY = 3


@task
def flaky(**context) -> int:
    n = int(context["try_number"])
    print(f"flaky: attempt {n} of run {context['run_id']}")
    if n < SUCCEED_ON_TRY:
        raise RuntimeError(f"soak_flaky: deliberate failure on attempt {n} (succeeds on {SUCCEED_ON_TRY})")
    return n


@task
def downstream_of_flaky(n: int) -> None:
    print(f"downstream_of_flaky: upstream succeeded on attempt {n}")


@task
def always_fails(**context) -> None:
    n = int(context["try_number"])
    raise RuntimeError(f"soak_flaky: always_fails attempt {n} of run {context['run_id']} (by design)")


@task
def never_runs() -> None:
    """Must end `upstream_failed`, never `success`."""
    raise AssertionError("soak_flaky: never_runs executed, but its upstream always fails")


with DAG("soak_flaky", schedule="*/7 * * * *", catchup=False, max_active_runs=1, tags=["soak"]):
    downstream_of_flaky(flaky())
    never_runs_task = never_runs()
    always_fails() >> never_runs_task
