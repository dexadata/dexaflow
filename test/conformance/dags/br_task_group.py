"""Branching: a branch task chooses a task inside a TaskGroup."""

from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import TaskGroup, dag, task


@dag(dag_id="br_task_group", schedule=None, catchup=False)
def build():
    @task.branch
    def br():
        return "grp.inner_a"

    with TaskGroup("grp") as grp:
        inner_a = EmptyOperator(task_id="inner_a")
        inner_b = EmptyOperator(task_id="inner_b")
    outside = EmptyOperator(task_id="outside")
    end = EmptyOperator(task_id="end", trigger_rule="none_failed_min_one_success")
    choice = br()
    choice >> [inner_a, inner_b, outside]
    grp >> end


build()
