"""Actions: clearing a finished run reruns every task."""

from airflow.sdk import dag, task


@dag(dag_id="act_clear_run", schedule=None, catchup=False)
def build():
    @task
    def first(ti=None):
        return ti.try_number

    @task
    def second(ti=None):
        return ti.try_number

    first() >> second()


build()
