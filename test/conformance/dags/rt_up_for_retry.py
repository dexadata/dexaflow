"""Retries: the task instance as it reads while it waits for its retry."""

import pendulum
from airflow.sdk import dag, task


@dag(dag_id="rt_up_for_retry", schedule=None, catchup=False)
def build():
    @task(retries=1, retry_delay=pendulum.duration(seconds=20))
    def flaky(ti=None):
        if ti.try_number == 1:
            raise RuntimeError("first try fails")
        return ti.try_number

    flaky()


build()
