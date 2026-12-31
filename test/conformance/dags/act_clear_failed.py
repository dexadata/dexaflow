"""Actions: a task fails while a Variable says so, and a clear with downstream reruns it."""

from airflow.sdk import Variable, dag, task


@dag(dag_id="act_clear_failed", schedule=None, catchup=False)
def build():
    @task(retries=1, retry_delay=0)
    def gate(ti=None):
        if Variable.get("conformance_fail", default="0") == "1":
            raise RuntimeError("asked to fail")
        return {"try_number": ti.try_number, "max_tries": ti.max_tries}

    @task
    def after():
        return "after"

    @task
    def independent():
        return "independent"

    gate() >> after()
    independent()


build()
