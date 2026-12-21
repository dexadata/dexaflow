"""Branching and short-circuit compile to a python task with a branch property
(ADR 0064, steps 3 and 4, #2347).

The allow-list is keyed on the exact supported classes. Every other branch
shape keeps a compile-time refusal that names the supported spellings, so the
#225 guard against running every branch stays in place for what is still
unsupported.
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


def _compile(monkeypatch, tmp_path: Path, body: str) -> dict:
    monkeypatch.setenv("LEOFLOW_PROJECT_CONFIG_JSON", json.dumps({"schema_version": "1.0"}))
    src = tmp_path / "dag.py"
    src.write_text(textwrap.dedent(body))
    return compile_dag(str(src), str(tmp_path / "ignored.json"), "img:v1", dag_version="v1")


def _refusal(monkeypatch, tmp_path: Path, body: str) -> str:
    with pytest.raises(ValueError) as excinfo:
        _compile(monkeypatch, tmp_path, body)
    return str(excinfo.value)


def _task(spec: dict, task_id: str) -> dict:
    return next(t for t in spec["tasks"] if t["task_id"] == task_id)


def test_task_branch_compiles_to_a_branch_python_task(monkeypatch, tmp_path, dag_schema):
    spec = _compile(monkeypatch, tmp_path, """
        from airflow.sdk import DAG, task
        @task.branch
        def pick() -> str:
            return "left"
        @task
        def left(): ...
        @task
        def right(): ...
        @task(trigger_rule="none_failed_min_one_success")
        def join(): ...
        with DAG("g"):
            p = pick()
            j = join()
            p >> [left(), right()] >> j
    """)
    Draft202012Validator(dag_schema).validate(spec)
    pick = _task(spec, "pick")
    assert pick["type"] == "python"
    assert pick["entrypoint"] == "dag:pick"
    assert pick["branch"] == {"kind": "branch"}
    assert "branch" not in _task(spec, "left")
    assert _task(spec, "join")["trigger_rule"] == "none_failed_min_one_success"


def test_task_branch_with_arguments_and_override(monkeypatch, tmp_path, dag_schema):
    spec = _compile(monkeypatch, tmp_path, """
        from airflow.sdk import DAG, task
        @task.branch(retries=2)
        def pick() -> str:
            return "a"
        @task
        def a(): ...
        with DAG("g"):
            pick.override(task_id="choose")() >> a()
    """)
    Draft202012Validator(dag_schema).validate(spec)
    choose = _task(spec, "choose")
    assert choose["branch"] == {"kind": "branch"}
    assert choose["retries"] == 2


def test_branch_python_operator_compiles(monkeypatch, tmp_path, dag_schema):
    spec = _compile(monkeypatch, tmp_path, """
        from airflow.sdk import DAG
        from airflow.providers.standard.operators.python import BranchPythonOperator
        from airflow.providers.standard.operators.empty import EmptyOperator
        def _pick():
            return ["a"]
        with DAG("g"):
            BranchPythonOperator(task_id="pick", python_callable=_pick) >> [
                EmptyOperator(task_id="a"), EmptyOperator(task_id="b")]
    """)
    Draft202012Validator(dag_schema).validate(spec)
    pick = _task(spec, "pick")
    assert pick["type"] == "python"
    assert pick["entrypoint"] == "dag:_pick"
    assert pick["branch"] == {"kind": "branch"}


def test_task_short_circuit_compiles(monkeypatch, tmp_path, dag_schema):
    spec = _compile(monkeypatch, tmp_path, """
        from airflow.sdk import DAG, task
        @task.short_circuit
        def gate() -> bool:
            return False
        @task.short_circuit(ignore_downstream_trigger_rules=False)
        def soft_gate() -> bool:
            return False
        @task
        def a(): ...
        @task
        def b(): ...
        with DAG("g"):
            gate() >> a()
            soft_gate() >> b()
    """)
    Draft202012Validator(dag_schema).validate(spec)
    assert _task(spec, "gate")["branch"] == {"kind": "short_circuit"}
    assert _task(spec, "soft_gate")["branch"] == {
        "kind": "short_circuit", "ignore_downstream_trigger_rules": False}
    assert "call_args" not in _task(spec, "soft_gate")


@pytest.mark.parametrize("arg,want", [
    ("", {"kind": "short_circuit"}),
    (", ignore_downstream_trigger_rules=True", {"kind": "short_circuit"}),
    (", ignore_downstream_trigger_rules=False",
     {"kind": "short_circuit", "ignore_downstream_trigger_rules": False}),
])
def test_short_circuit_operator_compiles(monkeypatch, tmp_path, dag_schema, arg, want):
    spec = _compile(monkeypatch, tmp_path, f"""
        from airflow.sdk import DAG
        from airflow.providers.standard.operators.python import ShortCircuitOperator
        from airflow.providers.standard.operators.bash import BashOperator
        def _gate():
            return True
        with DAG("g"):
            ShortCircuitOperator(task_id="gate", python_callable=_gate{arg}) >> BashOperator(
                task_id="b", bash_command="true")
    """)
    Draft202012Validator(dag_schema).validate(spec)
    gate = _task(spec, "gate")
    assert gate["type"] == "python"
    assert gate["branch"] == want


def test_plain_python_task_carries_no_branch(monkeypatch, tmp_path):
    spec = _compile(monkeypatch, tmp_path, """
        from airflow.sdk import DAG, task
        @task
        def a(): ...
        with DAG("g"):
            a()
    """)
    assert "branch" not in _task(spec, "a")


# ───────────── still refused (ADR 0064 D4) ─────────────

@pytest.mark.parametrize("cls", ["BranchPythonVirtualenvOperator", "BranchExternalPythonOperator"])
def test_branch_operators_on_another_interpreter_are_refused(monkeypatch, tmp_path, cls):
    message = _refusal(monkeypatch, tmp_path, f"""
        from airflow.sdk import DAG
        from airflow.providers.standard.operators.python import {cls}
        def f(): ...
        with DAG("g"):
            {cls}(task_id="t", python_callable=f)
    """)
    assert cls in message
    assert "@task.branch" in message


def test_subclass_of_a_supported_branch_operator_is_refused(monkeypatch, tmp_path):
    # A subclass may override execute or choose_branch, which the runtime never
    # calls: only the exact supported classes are translated.
    message = _refusal(monkeypatch, tmp_path, """
        from airflow.sdk import DAG
        from airflow.providers.standard.operators.python import BranchPythonOperator
        class MyBranch(BranchPythonOperator):
            pass
        def f(): ...
        with DAG("g"):
            MyBranch(task_id="t", python_callable=f)
    """)
    assert "MyBranch" in message
    assert "@task.branch" in message
    assert "BranchPythonOperator" in message


def test_locally_defined_lookalike_is_refused(monkeypatch, tmp_path):
    message = _refusal(monkeypatch, tmp_path, """
        from airflow.sdk import DAG, PythonOperator
        class BranchPythonOperator(PythonOperator):
            pass
        def f(): ...
        with DAG("g"):
            BranchPythonOperator(task_id="t", python_callable=f)
    """)
    assert "branching" in message


def test_short_circuit_option_on_a_branch_is_refused(monkeypatch, tmp_path):
    message = _refusal(monkeypatch, tmp_path, """
        from airflow.sdk import DAG
        from airflow.providers.standard.operators.python import BranchPythonOperator
        def f(): ...
        with DAG("g"):
            BranchPythonOperator(task_id="t", python_callable=f,
                                 ignore_downstream_trigger_rules=False)
    """)
    assert "ignore_downstream_trigger_rules" in message


# ───────────── BaseBranchOperator subclasses (#2349) ─────────────

def test_base_branch_operator_subclass_compiles_to_a_branch_python_task(
        monkeypatch, tmp_path, dag_schema):
    spec = _compile(monkeypatch, tmp_path, """
        from airflow.sdk import DAG, task
        from airflow.providers.standard.operators.branch import BaseBranchOperator

        class Chooser(BaseBranchOperator):
            template_fields = ("side",)

            def __init__(self, side, **kwargs):
                super().__init__(**kwargs)
                self.side = side

            def choose_branch(self, context):
                return self.side

        class Picky(Chooser):
            pass

        @task
        def left(): ...
        @task
        def right(): ...
        with DAG("g"):
            Picky(task_id="pick", side="{{ params.side }}") >> [left(), right()]
    """)
    Draft202012Validator(dag_schema).validate(spec)
    pick = _task(spec, "pick")
    assert pick["type"] == "python"
    assert pick["entrypoint"] == "dag:pick#choose_branch"
    assert pick["branch"] == {"kind": "branch"}
    assert "call_args" not in pick and "operator_class" not in pick


@pytest.mark.parametrize("method", ["execute", "do_branch", "skip_all_except"])
def test_base_branch_operator_subclass_overriding_the_flow_is_refused(
        monkeypatch, tmp_path, method):
    message = _refusal(monkeypatch, tmp_path, f"""
        from airflow.sdk import DAG
        from airflow.providers.standard.operators.branch import BaseBranchOperator

        class Chooser(BaseBranchOperator):
            def choose_branch(self, context):
                return "a"
            def {method}(self, *args, **kwargs):
                return None

        with DAG("g"):
            Chooser(task_id="choose")
    """)
    assert f"overrides {method}" in message


def test_subclass_of_a_provider_branch_operator_stays_refused(monkeypatch, tmp_path):
    message = _refusal(monkeypatch, tmp_path, """
        from airflow.sdk import DAG
        from airflow.providers.common.sql.operators.sql import BranchSQLOperator

        class MyBranch(BranchSQLOperator):
            pass

        with DAG("g"):
            MyBranch(task_id="b", sql="select 1", conn_id="c",
                     follow_task_ids_if_true=["a"], follow_task_ids_if_false=["b"])
    """)
    assert "MyBranch" in message


def test_branch_sql_operator_compiles_to_a_branch_operator_task(monkeypatch, tmp_path, dag_schema):
    spec = _compile(monkeypatch, tmp_path, """
        from airflow.sdk import DAG, task
        from airflow.providers.common.sql.operators.sql import BranchSQLOperator

        @task
        def a(): ...
        @task
        def b(): ...
        with DAG("g"):
            BranchSQLOperator(task_id="check", conn_id="wh", sql="select count(*) > 0 from t",
                              follow_task_ids_if_true=["a"],
                              follow_task_ids_if_false="b") >> [a(), b()]
    """)
    Draft202012Validator(dag_schema).validate(spec)
    check = _task(spec, "check")
    assert check["type"] == "airflow_operator"
    assert check["operator_class"] == "airflow.providers.common.sql.operators.sql.BranchSQLOperator"
    assert check["branch"] == {"kind": "branch"}
    assert check["operator_args"]["follow_task_ids_if_true"] == ["a"]
