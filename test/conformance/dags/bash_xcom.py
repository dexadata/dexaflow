"""BashOperator pushes the last line of its output as the return value."""

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import dag


@dag(dag_id="bash_xcom", schedule=None, catchup=False)
def build():
    BashOperator(task_id="lines", bash_command="echo first; echo second; echo 'last line'")
    BashOperator(task_id="no_push", bash_command="echo hidden", do_xcom_push=False)
    BashOperator(task_id="silent", bash_command="true")


build()
