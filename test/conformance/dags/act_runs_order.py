"""Actions: two runs with different logical dates, listed by logical_date."""

from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import dag


@dag(dag_id="act_runs_order", schedule=None, catchup=False)
def build():
    EmptyOperator(task_id="only")


build()
