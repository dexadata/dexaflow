"""Branching: BranchPythonOperator with op_kwargs, and a child shared with another upstream."""

from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.python import BranchPythonOperator
from airflow.sdk import dag


def _choose(pick):
    return [pick]


@dag(dag_id="br_operator", schedule=None, catchup=False)
def build():
    choose = BranchPythonOperator(task_id="choose", python_callable=_choose, op_kwargs={"pick": "b"})
    a = BashOperator(task_id="a", bash_command="echo a")
    b = BashOperator(task_id="b", bash_command="echo b")
    other = EmptyOperator(task_id="other")
    shared = EmptyOperator(task_id="shared")
    choose >> [a, b]
    [a, other] >> shared


build()
