"""Task groups: @task_group with an input, prefixed task ids, and a downstream of the group."""

from airflow.sdk import dag, task, task_group


@dag(dag_id="tg_decorator", schedule=None, catchup=False)
def build():
    @task
    def source():
        return 5

    @task_group
    def double(value):
        @task
        def times_two(v):
            return v * 2

        @task
        def plus_one(v):
            return v + 1

        return plus_one(times_two(value))

    @task
    def sink(v):
        return {"result": v}

    sink(double(source()))


build()
