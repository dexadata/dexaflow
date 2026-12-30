"""AirflowFailException fails the task on its first try, whatever its retries."""

import pendulum
from airflow.exceptions import AirflowFailException
from airflow.sdk import dag, task


@dag(dag_id="rt_fail_exception", schedule=None, catchup=False)
def build():
    @task(retries=3, retry_delay=pendulum.duration(seconds=1))
    def fatal():
        raise AirflowFailException("do not retry")

    fatal()


build()
