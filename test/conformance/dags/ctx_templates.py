"""Template context: Jinja in op_kwargs, templates_dict and params, with conf overriding a param."""

from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import dag


def _echo(day, nodash, label, templates_dict=None, **_):
    return {"day": day, "nodash": nodash, "label": label, "templates_dict": templates_dict}


@dag(dag_id="ctx_templates", schedule=None, catchup=False, params={"label": "default", "n": 1})
def build():
    PythonOperator(
        task_id="render",
        python_callable=_echo,
        op_kwargs={"day": "{{ ds }}", "nodash": "{{ ds_nodash }}", "label": "{{ params.label }}"},
        templates_dict={"run": "{{ run_id }}", "n_plus": "{{ params.n + 1 }}", "conf": "{{ dag_run.conf.get('extra', 'none') }}"},
    )


build()
