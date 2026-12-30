"""Short circuit: a falsy result skips everything downstream, all_done children included."""

from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import dag, task


@dag(dag_id="sc_false", schedule=None, catchup=False)
def build():
    @task.short_circuit
    def gate():
        return 0

    after = EmptyOperator(task_id="after")
    finally_ = EmptyOperator(task_id="finally_", trigger_rule="all_done")
    gate() >> after >> finally_


build()
