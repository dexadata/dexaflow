"""Retries: the first try fails, the second succeeds."""

import pendulum
from airflow.sdk import dag, task


@dag(dag_id="rt_retry_then_ok", schedule=None, catchup=False)
def build():
    @task(retries=2, retry_delay=pendulum.duration(seconds=1))
    def flaky(ti=None):
        if ti.try_number == 1:
            raise RuntimeError("first try fails")
        return {"try_number": ti.try_number, "max_tries": ti.max_tries}

    flaky()


build()
