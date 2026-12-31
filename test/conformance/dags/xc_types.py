"""XCom: return values of several JSON types, and a None return that stores nothing."""

from airflow.sdk import dag, task


@dag(dag_id="xc_types", schedule=None, catchup=False)
def build():
    @task
    def as_int():
        return 42

    @task
    def as_float():
        return 1.5

    @task
    def as_bool():
        return False

    @task
    def as_text():
        return "ação ✓"

    @task
    def as_list():
        return [1, "two", None, [3]]

    @task
    def as_dict():
        return {"a": {"b": [1, 2]}, "empty": {}}

    @task
    def as_none():
        return None

    as_int()
    as_float()
    as_bool()
    as_text()
    as_list()
    as_dict()
    as_none()


build()
