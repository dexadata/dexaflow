"""XCom: pulling from a skipped task and from the branch that skipped it."""

from airflow.sdk import dag, task


@dag(dag_id="xc_from_skipped", schedule=None, catchup=False)
def build():
    @task.branch
    def br():
        return "b"

    @task
    def a():
        return "a"

    @task
    def b():
        return "b"

    @task(trigger_rule="none_failed_min_one_success")
    def reader(ti=None):
        return {"a": ti.xcom_pull(task_ids="a"), "br": ti.xcom_pull(task_ids="br")}

    br() >> [a(), b()] >> reader()


build()
