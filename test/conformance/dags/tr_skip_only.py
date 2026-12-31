"""Trigger rules: every rule downstream of two upstreams that end skip and skip."""

from airflow.exceptions import AirflowSkipException
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import dag, task

RULES = [
    "all_success",
    "all_failed",
    "all_done",
    "one_success",
    "one_failed",
    "none_failed",
    "none_failed_min_one_success",
    "none_skipped",
    "always",
]
UPSTREAMS = [("u1", "skip"), ("u2", "skip")]


@task(retries=0)
def upstream(kind):
    if kind == "skip":
        raise AirflowSkipException("skipped on purpose")
    if kind == "fail":
        raise ValueError("failed on purpose")
    return kind


@dag(dag_id="tr_skip_only", schedule=None, catchup=False)
def build():
    roots = [upstream.override(task_id=name)(kind) for name, kind in UPSTREAMS]
    for rule in RULES:
        roots >> EmptyOperator(task_id=f"r_{rule}", trigger_rule=rule)


build()
