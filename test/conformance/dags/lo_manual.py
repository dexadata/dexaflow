"""LatestOnlyOperator on a manual run lets its downstream run."""

from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.latest_only import LatestOnlyOperator
from airflow.sdk import dag


@dag(dag_id="lo_manual", schedule=None, catchup=False)
def build():
    LatestOnlyOperator(task_id="latest_only") >> EmptyOperator(task_id="after")


build()
