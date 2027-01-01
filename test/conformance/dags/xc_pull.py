"""XCom: multiple_outputs, a custom key, and xcom_pull by one id, a list of ids and a key.

Each pull is read on its own, so a pull the task cannot make shows up as the
name of the error instead of failing the whole reader.
"""

from airflow.sdk import dag, task

PULLS = {
    "one": {"task_ids": "plain"},
    "many": {"task_ids": ["plain", "custom"]},
    "key": {"task_ids": "custom", "key": "extra"},
    "left": {"task_ids": "split", "key": "left"},
    "whole": {"task_ids": "split"},
    "missing": {"task_ids": "plain", "key": "nope"},
}


@dag(dag_id="xc_pull", schedule=None, catchup=False)
def build():
    @task(multiple_outputs=True)
    def split():
        return {"left": 1, "right": 2}

    @task
    def custom(ti=None):
        ti.xcom_push(key="extra", value={"pushed": True})
        return "custom"

    @task
    def plain():
        return "plain"

    @task
    def reader(ti=None):
        out = {}
        for name, kwargs in PULLS.items():
            try:
                out[name] = ti.xcom_pull(**kwargs)
            except Exception as err:  # noqa: BLE001 - the error name is the observation
                out[name] = f"<error: {type(err).__name__}>"
        return out

    [split(), custom(), plain()] >> reader()


build()
