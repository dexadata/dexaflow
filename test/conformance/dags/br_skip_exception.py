"""Branching: the branch callable raises AirflowSkipException."""

from airflow.exceptions import AirflowSkipException
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import dag, task


@dag(dag_id="br_skip_exception", schedule=None, catchup=False)
def build():
    @task.branch
    def br():
        raise AirflowSkipException("nothing to do")

    a = EmptyOperator(task_id="a")
    b = EmptyOperator(task_id="b")
    join = EmptyOperator(task_id="join", trigger_rule="none_failed_min_one_success")
    tail = EmptyOperator(task_id="tail", trigger_rule="all_done")
    br() >> [a, b] >> join >> tail


build()
