"""Task groups compile to plain tasks with prefixed ids, a task_group on each
task and the DAG's task_groups (#2338). A group is an authoring and UI
construct: no task changes how it runs.
"""
from __future__ import annotations

import json
import textwrap
from pathlib import Path

import pytest
from jsonschema import Draft202012Validator

from leoflow_parser.compiler import compile_dag

SCHEMA_PATH = Path(__file__).parents[2] / "docs" / "api" / "dag-schema.json"


@pytest.fixture(scope="module")
def dag_schema() -> dict:
    return json.loads(SCHEMA_PATH.read_text())


def _compile(monkeypatch, tmp_path: Path, body: str, schema=None) -> dict:
    monkeypatch.setenv("LEOFLOW_PROJECT_CONFIG_JSON", json.dumps({"schema_version": "1.0"}))
    src = tmp_path / "dag.py"
    src.write_text(textwrap.dedent(body))
    spec = compile_dag(str(src), str(tmp_path / "ignored.json"), "img:v1")
    if schema is not None:
        Draft202012Validator(schema).validate(spec)
    return spec


def _tasks(spec: dict) -> dict:
    return {t["task_id"]: t for t in spec["tasks"]}


def _deps(spec: dict) -> dict:
    return {t["task_id"]: t.get("depends_on", []) for t in spec["tasks"]}


def test_task_group_prefixes_ids_and_wires_roots_and_leaves(monkeypatch, tmp_path, dag_schema):
    spec = _compile(monkeypatch, tmp_path, """
        from airflow.sdk import DAG, TaskGroup, task
        from airflow.providers.standard.operators.bash import BashOperator
        @task
        def start(): ...
        @task
        def end(): ...
        with DAG("g"):
            with TaskGroup("extract", tooltip="pull the sources") as extract:
                a = BashOperator(task_id="a", bash_command="true")
                b = BashOperator(task_id="b", bash_command="true")
                c = BashOperator(task_id="c", bash_command="true")
                a >> c
                b >> c
            start() >> extract >> end()
    """, dag_schema)
    deps = _deps(spec)
    assert set(deps) == {"start", "extract.a", "extract.b", "extract.c", "end"}
    assert deps["extract.a"] == ["start"]
    assert deps["extract.b"] == ["start"]
    assert deps["extract.c"] == ["extract.a", "extract.b"]
    assert deps["end"] == ["extract.c"]
    tasks = _tasks(spec)
    assert tasks["extract.a"]["task_group"] == "extract"
    assert "task_group" not in tasks["start"]
    # The group records the tasks wired straight to it, as Airflow's
    # TaskGroup does, for the graph's join nodes (#2848).
    assert spec["task_groups"] == [{
        "group_id": "extract", "tooltip": "pull the sources",
        "upstream_task_ids": ["start"], "downstream_task_ids": ["end"],
    }]


def test_group_to_group_edges_and_lists(monkeypatch, tmp_path, dag_schema):
    spec = _compile(monkeypatch, tmp_path, """
        from airflow.sdk import DAG, TaskGroup, chain
        from airflow.providers.standard.operators.empty import EmptyOperator
        with DAG("g"):
            with TaskGroup("one") as one:
                EmptyOperator(task_id="x") >> EmptyOperator(task_id="y")
            with TaskGroup("two") as two:
                EmptyOperator(task_id="x")
                EmptyOperator(task_id="z")
            with TaskGroup("three") as three:
                EmptyOperator(task_id="w")
            one >> two
            chain(two, three)
            [one, two] >> EmptyOperator(task_id="done")
    """, dag_schema)
    deps = _deps(spec)
    assert deps["two.x"] == ["one.y"]
    assert deps["two.z"] == ["one.y"]
    assert deps["three.w"] == ["two.x", "two.z"]
    assert deps["done"] == ["one.y", "two.x", "two.z"]


def test_nested_groups_built_in_helper_functions(monkeypatch, tmp_path, dag_schema):
    # The usual shape of a production DAG: groups made by a helper, nested.
    spec = _compile(monkeypatch, tmp_path, """
        from airflow.sdk import DAG, task
        from airflow.utils.task_group import TaskGroup
        from airflow.providers.standard.operators.bash import BashOperator

        def table_group(name):
            with TaskGroup(group_id=name) as group:
                with TaskGroup(group_id="load"):
                    BashOperator(task_id="copy", bash_command="true")
                BashOperator(task_id="check", bash_command="true")
            return group

        with DAG("g"):
            sales, stock = table_group("sales"), table_group("stock")
            sales >> stock
    """, dag_schema)
    tasks = _tasks(spec)
    assert set(tasks) == {"sales.load.copy", "sales.check", "stock.load.copy", "stock.check"}
    assert tasks["sales.load.copy"]["task_group"] == "sales.load"
    assert tasks["sales.check"]["task_group"] == "sales"
    assert tasks["stock.load.copy"]["depends_on"] == ["sales.check", "sales.load.copy"]
    # sales >> stock records the group edge on both groups, and, as in
    # Airflow, each sales leaf wired to stock as a task upstream of it (#2848).
    assert spec["task_groups"] == [
        {"group_id": "sales", "downstream_group_ids": ["stock"]},
        {"group_id": "sales.load", "parent": "sales"},
        {"group_id": "stock", "upstream_group_ids": ["sales"],
         "upstream_task_ids": ["sales.check", "sales.load.copy"]},
        {"group_id": "stock.load", "parent": "stock"},
    ]


def test_task_group_decorator(monkeypatch, tmp_path, dag_schema):
    spec = _compile(monkeypatch, tmp_path, """
        from airflow.sdk import DAG, task, task_group

        @task
        def extract():
            return 1

        @task
        def load(x): ...

        @task_group
        def etl(source):
            \"\"\"Extract then load.\"\"\"
            return load(extract())

        @task
        def report(): ...

        with DAG("g"):
            etl("a") >> report()
            etl.override(group_id="other")("b")
            etl("c")
    """, dag_schema)
    deps = _deps(spec)
    assert {"etl.extract", "etl.load", "other.extract", "etl__1.load"} <= set(deps)
    # The decorated function returned the load output, so >> binds to it.
    assert deps["report"] == ["etl.load"]
    assert deps["etl.load"] == ["etl.extract"]
    assert _tasks(spec)["etl.load"]["xcom_input"] == {"x": ["etl.extract"]}
    assert {"group_id": "etl", "tooltip": "Extract then load."} in spec["task_groups"]


def test_group_default_args_apply_to_its_tasks(monkeypatch, tmp_path, dag_schema):
    spec = _compile(monkeypatch, tmp_path, """
        from datetime import timedelta
        from airflow.sdk import DAG, TaskGroup
        from airflow.providers.standard.operators.bash import BashOperator
        with DAG("g", default_args={"retries": 1}):
            with TaskGroup("grp", default_args={"retries": 3, "trigger_rule": "all_done"}):
                with TaskGroup("inner", default_args={"retry_delay": timedelta(seconds=30)}):
                    BashOperator(task_id="deep", bash_command="true")
                BashOperator(task_id="own", bash_command="true", retries=5)
            BashOperator(task_id="out", bash_command="true")
    """, dag_schema)
    tasks = _tasks(spec)
    assert tasks["grp.inner.deep"]["retries"] == 3
    assert tasks["grp.inner.deep"]["retry_delay_seconds"] == 30
    assert tasks["grp.inner.deep"]["trigger_rule"] == "all_done"
    assert tasks["grp.own"]["retries"] == 5
    assert tasks["out"]["retries"] == 1
    assert "trigger_rule" not in tasks["out"]


def test_prefix_group_id_false_keeps_plain_ids(monkeypatch, tmp_path, dag_schema):
    spec = _compile(monkeypatch, tmp_path, """
        from airflow.sdk import DAG, TaskGroup
        from airflow.providers.standard.operators.empty import EmptyOperator
        with DAG("g"):
            with TaskGroup("grp", prefix_group_id=False, ui_color="#fff"):
                EmptyOperator(task_id="a")
    """, dag_schema)
    assert _tasks(spec)["a"]["task_group"] == "grp"
    assert spec["task_groups"] == [{"group_id": "grp", "ui_color": "#fff"}]


def test_task_group_kwarg_on_an_operator(monkeypatch, tmp_path, dag_schema):
    spec = _compile(monkeypatch, tmp_path, """
        from airflow.sdk import DAG, TaskGroup
        from airflow.providers.standard.operators.empty import EmptyOperator
        with DAG("g"):
            grp = TaskGroup("grp")
            EmptyOperator(task_id="a", task_group=grp)
    """, dag_schema)
    assert _tasks(spec)["grp.a"]["task_group"] == "grp"


def test_dag_without_groups_has_no_task_groups(monkeypatch, tmp_path):
    spec = _compile(monkeypatch, tmp_path, """
        from airflow.sdk import DAG
        from airflow.providers.standard.operators.empty import EmptyOperator
        with DAG("g"):
            EmptyOperator(task_id="a")
    """)
    assert "task_groups" not in spec
    assert "task_group" not in spec["tasks"][0]


def test_repeated_group_id_is_refused(monkeypatch, tmp_path):
    with pytest.raises(ValueError) as ei:
        _compile(monkeypatch, tmp_path, """
            from airflow.sdk import DAG, TaskGroup
            from airflow.providers.standard.operators.empty import EmptyOperator
            with DAG("g"):
                with TaskGroup("grp"):
                    EmptyOperator(task_id="a")
                with TaskGroup("grp"):
                    EmptyOperator(task_id="b")
        """)
    assert "'grp'" in str(ei.value)


def test_mapping_a_task_group_is_refused(monkeypatch, tmp_path):
    with pytest.raises(ValueError) as ei:
        _compile(monkeypatch, tmp_path, """
            from airflow.sdk import DAG, task, task_group
            @task
            def a(x): ...
            @task_group
            def grp(x):
                a(x)
            with DAG("g"):
                grp.expand(x=[1, 2])
        """)
    assert "dynamic task mapping" in str(ei.value)


def test_callable_declared_in_a_helper_is_marked_nested(monkeypatch, tmp_path):
    # A @task made inside a helper is no module attribute: the runtime finds it
    # through its task, so the entrypoint says so (#2338).
    spec = _compile(monkeypatch, tmp_path, """
        from airflow.sdk import DAG, TaskGroup, task
        from airflow.providers.standard.operators.python import PythonOperator

        @task
        def top(): ...

        def group(name):
            with TaskGroup(name) as g:
                @task
                def load(): ...
                def check(): ...
                load()
                PythonOperator(task_id="check", python_callable=check)
            return g

        with DAG("g"):
            top() >> group("sales")
    """)
    tasks = _tasks(spec)
    assert tasks["top"]["entrypoint"] == "dag:top"
    assert tasks["sales.load"]["entrypoint"] == "dag:load#nested"
    assert tasks["sales.check"]["entrypoint"] == "dag:check#nested"
