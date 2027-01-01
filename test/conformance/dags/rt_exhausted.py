"""Retries: every try fails, so the task ends failed after its last retry."""

import pendulum
from airflow.sdk import dag, task


@dag(dag_id="rt_exhausted", schedule=None, catchup=False)
def build():
    @task(retries=1, retry_delay=pendulum.duration(seconds=1))
    def always_fails():
        raise RuntimeError("always fails")

    @task(trigger_rule="all_done")
    def report(ti=None):
        return {"try_number": ti.try_number, "max_tries": ti.max_tries}

    always_fails() >> report()


build()
