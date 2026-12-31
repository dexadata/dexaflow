"""Branching: a branch task chooses another branch task, which chooses one child."""

from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import dag, task


@dag(dag_id="br_nested", schedule=None, catchup=False)
def build():
    @task.branch
    def br1():
        return "br2"

    @task.branch
    def br2():
        return ["y"]

    @task
    def c():
        return 1

    @task
    def x():
        return 1

    @task
    def y():
        return 1

    join = EmptyOperator(task_id="join", trigger_rule="none_failed_min_one_success")
    second = br2()
    br1() >> [second, c()]
    second >> [x(), y()] >> join


build()
