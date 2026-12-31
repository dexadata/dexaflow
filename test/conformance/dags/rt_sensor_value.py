"""A @task.sensor that returns a PokeReturnValue sets the task's return value."""

from airflow.sdk import PokeReturnValue, dag, task


@dag(dag_id="rt_sensor_value", schedule=None, catchup=False)
def build():
    @task.sensor(poke_interval=1, timeout=30)
    def ready():
        return PokeReturnValue(is_done=True, xcom_value={"rows": 3})

    @task
    def use(value):
        return value["rows"] * 2

    use(ready())


build()
