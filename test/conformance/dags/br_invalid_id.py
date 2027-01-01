"""Branching: @task.branch returns a task id that does not exist, so the branch task fails."""

from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import dag, task


@dag(dag_id="br_invalid_id", schedule=None, catchup=False)
def build():
    @task.branch(retries=0)
    def br():
        return "nope"

    a = EmptyOperator(task_id="a")
    b = EmptyOperator(task_id="b")
    tail = EmptyOperator(task_id="tail", trigger_rule="all_done")
    br() >> [a, b] >> tail


build()
