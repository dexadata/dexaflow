"""Run state: a middle task fails and the only leaf (all_done) succeeds."""

from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import dag, task


@dag(dag_id="rs_leaf_decides", schedule=None, catchup=False)
def build():
    @task(retries=0)
    def middle():
        raise ValueError("middle fails")

    cleanup = EmptyOperator(task_id="cleanup", trigger_rule="all_done")
    EmptyOperator(task_id="start") >> middle() >> cleanup


build()
