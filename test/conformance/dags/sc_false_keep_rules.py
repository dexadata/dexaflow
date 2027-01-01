"""Short circuit with ignore_downstream_trigger_rules=False: only direct children are skipped."""

from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import dag, task


@dag(dag_id="sc_false_keep_rules", schedule=None, catchup=False)
def build():
    @task.short_circuit(ignore_downstream_trigger_rules=False)
    def gate():
        return False

    child = EmptyOperator(task_id="child")
    grandchild = EmptyOperator(task_id="grandchild", trigger_rule="all_done")
    other = EmptyOperator(task_id="other")
    both = EmptyOperator(task_id="both", trigger_rule="all_done")
    gate() >> child >> grandchild
    [grandchild, other] >> both


build()
