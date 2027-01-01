"""Actions: a note on a run and on a task instance."""

from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import dag


@dag(dag_id="act_notes", schedule=None, catchup=False)
def build():
    EmptyOperator(task_id="only")


build()
