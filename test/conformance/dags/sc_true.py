"""Short circuit: a truthy result runs the downstream, and the value is pulled by a child."""

from airflow.sdk import dag, task


@dag(dag_id="sc_true", schedule=None, catchup=False)
def build():
    @task.short_circuit
    def gate():
        return {"go": True}

    @task
    def reader(ti=None):
        return ti.xcom_pull(task_ids="gate")

    gate() >> reader()


build()
