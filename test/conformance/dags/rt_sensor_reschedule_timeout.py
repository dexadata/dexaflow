"""A reschedule-mode sensor that times out fails at once, whatever its retries."""

import pendulum
from airflow.providers.standard.sensors.python import PythonSensor
from airflow.sdk import dag


def _never():
    return False


@dag(dag_id="rt_sensor_reschedule_timeout", schedule=None, catchup=False)
def build():
    PythonSensor(
        task_id="wait",
        python_callable=_never,
        mode="reschedule",
        poke_interval=1,
        timeout=4,
        retries=2,
        retry_delay=pendulum.duration(seconds=1),
    )


build()
