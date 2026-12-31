"""Branching: @task.branch returns "join"."""

from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import dag, task


@dag(dag_id="br_join_choice", schedule=None, catchup=False)
def build():
    @task
    def start():
        return 1

    @task.branch
    def br():
        return "join"

    @task
    def a():
        return "a"

    @task
    def a2():
        return "a2"

    @task
    def b():
        return "b"

    join = EmptyOperator(task_id="join", trigger_rule="none_failed_min_one_success")
    tail = EmptyOperator(task_id="tail", trigger_rule="all_done")
    first = a()
    start() >> br() >> [first, b()] >> join >> tail
    first >> a2()


build()
