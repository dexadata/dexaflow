"""BashOperator exit codes: 99 skips, another code fails, skip_on_exit_code picks the skip code."""

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import dag


@dag(dag_id="bash_exit_codes", schedule=None, catchup=False, default_args={"retries": 0})
def build():
    BashOperator(task_id="skip99", bash_command="exit 99")
    BashOperator(task_id="fail3", bash_command="exit 3")
    BashOperator(task_id="skip_custom", bash_command="exit 7", skip_on_exit_code=[7])
    BashOperator(task_id="custom_not_99", bash_command="exit 99", skip_on_exit_code=[7])


build()
