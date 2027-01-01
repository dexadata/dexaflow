"""execution_timeout fails the try and spends a retry, unlike a sensor timeout."""

import time

import pendulum
from airflow.sdk import dag, task


@dag(dag_id="rt_execution_timeout", schedule=None, catchup=False)
def build():
    @task(
        retries=1,
        retry_delay=pendulum.duration(seconds=1),
        execution_timeout=pendulum.duration(seconds=2),
    )
    def slow():
        time.sleep(30)

    slow()


build()
