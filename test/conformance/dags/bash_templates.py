"""BashOperator renders Jinja in bash_command and env, and appends env when asked."""

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import dag


@dag(dag_id="bash_templates", schedule=None, catchup=False, params={"who": "world"})
def build():
    BashOperator(
        task_id="render",
        bash_command='echo "{{ ds }}|{{ ds_nodash }}|{{ run_id }}|{{ params.who }}|{{ task.task_id }}"',
    )
    BashOperator(
        task_id="env_only",
        bash_command='echo "${GREETING:-unset}|${HOME:+home-set}"',
        env={"GREETING": "hi {{ params.who }}"},
    )
    BashOperator(
        task_id="env_append",
        bash_command='echo "${GREETING:-unset}|${PATH:+path-set}"',
        env={"GREETING": "hello"},
        append_env=True,
    )


build()
