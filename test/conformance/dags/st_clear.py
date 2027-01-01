"""Task state store: a task counts its runs in the store, and a clear runs it again."""

from airflow.sdk import dag, get_current_context, task


@dag(dag_id="st_clear", schedule=None, catchup=False)
def build():
    @task
    def count():
        ctx = get_current_context()
        store = ctx["task_state_store"]
        runs = (store.get("runs") or 0) + 1
        store.set("runs", runs)
        return {"runs": runs, "try_number": ctx["ti"].try_number}

    count()


build()
