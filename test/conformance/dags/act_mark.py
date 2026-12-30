"""Actions: marking a failed task success, then the run success."""

from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import dag, task


@dag(dag_id="act_mark", schedule=None, catchup=False)
def build():
    @task(retries=0)
    def broken():
        raise ValueError("broken")

    EmptyOperator(task_id="start") >> broken() >> EmptyOperator(task_id="after")


build()
