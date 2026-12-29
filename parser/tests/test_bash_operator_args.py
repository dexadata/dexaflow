"""BashOperator's own arguments reach dag.json or are refused, never dropped
(#2996). Airflow's BashOperator pushes the last line of its output as the
task's return value, skips the task on exit code 99 (skip_on_exit_code), and
takes env, append_env, cwd, output_encoding and output_processor. The parser's
BashOperator was an empty class, so all of them compiled and did nothing, and
do_xcom_push=False was accepted and dropped on every task."""
from __future__ import annotations

import json
import textwrap
from pathlib import Path

import pytest

from leoflow_parser import compiler
from leoflow_parser.compiler import compile_dag


def _compile(monkeypatch, tmp_path: Path, body: str, default_args: str = "None") -> dict:
    monkeypatch.setenv("LEOFLOW_PROJECT_CONFIG_JSON", json.dumps({"schema_version": "1.0"}))
    src = tmp_path / "etl_dag.py"
    src.write_text(textwrap.dedent("""
        from airflow.sdk import DAG, task
        from airflow.providers.standard.operators.bash import BashOperator
        from airflow.providers.standard.operators.empty import EmptyOperator
        from airflow.providers.standard.sensors.external_task import ExternalTaskMarker
        with DAG("g", default_args={default_args}):
        {body}
    """).format(default_args=default_args, body=textwrap.indent(textwrap.dedent(body), "    ")))
    spec = compile_dag(str(src), str(tmp_path / "ignored.json"), "img:v1", dag_version="v1")
    return {t["task_id"]: t for t in spec["tasks"]}


def test_a_plain_bash_operator_carries_airflows_defaults(monkeypatch, tmp_path):
    task = _compile(monkeypatch, tmp_path, 'BashOperator(task_id="t", bash_command="echo hi")')["t"]
    assert task["bash"] == {"skip_on_exit_code": [99]}
    assert "do_xcom_push" not in task


def test_every_honored_argument_is_carried(monkeypatch, tmp_path):
    task = _compile(monkeypatch, tmp_path, """
        BashOperator(task_id="t", bash_command="echo $A", env={"A": "{{ ds }}", "B": "x"},
                     append_env=True, cwd="/data", skip_on_exit_code=[3, 4],
                     output_encoding="UTF8", output_processor=lambda s: s.upper())
    """)["t"]
    assert task["bash"] == {
        "skip_on_exit_code": [3, 4],
        "env": {"A": "{{ ds }}", "B": "x"},
        "append_env": True,
        "cwd": "/data",
        "output_processor": "etl_dag",
    }


@pytest.mark.parametrize(("value", "codes"), [
    ("None", []),
    ("0", [0]),
    ("(1, 2)", [1, 2]),
    ("{7}", [7]),
    ("range(90, 93)", [90, 91, 92]),
    ("[300, 5]", [5]),
    ("300", []),
])
def test_skip_on_exit_code_takes_what_airflow_takes(monkeypatch, tmp_path, value, codes):
    # Airflow tests `exit_code in skip_on_exit_code`; only 0 to 255 can match
    # an exit code, so those are the ones dag.json lists.
    task = _compile(monkeypatch, tmp_path,
                    f'BashOperator(task_id="t", bash_command="x", skip_on_exit_code={value})')["t"]
    assert task["bash"]["skip_on_exit_code"] == codes


def test_an_empty_env_is_not_no_env(monkeypatch, tmp_path):
    # env={} runs the command with no inherited variable on Airflow.
    task = _compile(monkeypatch, tmp_path,
                    'BashOperator(task_id="t", bash_command="x", env={})')["t"]
    assert task["bash"]["env"] == {}


def test_bash_arguments_come_from_default_args_too(monkeypatch, tmp_path):
    # Airflow fills an operator's own arguments from the DAG's default_args.
    tasks = _compile(monkeypatch, tmp_path, """
        BashOperator(task_id="inherits", bash_command="x")
        BashOperator(task_id="own", bash_command="x", cwd="/own", skip_on_exit_code=None)
    """, default_args='{"cwd": "/shared", "skip_on_exit_code": 3, "env": {"A": "1"}, '
                    '"do_xcom_push": False}')
    assert tasks["inherits"]["bash"] == {"skip_on_exit_code": [3], "env": {"A": "1"},
                                         "cwd": "/shared"}
    assert tasks["inherits"]["do_xcom_push"] is False
    assert tasks["own"]["bash"] == {"skip_on_exit_code": [], "env": {"A": "1"}, "cwd": "/own"}


def test_do_xcom_push_false_is_carried_on_every_task_kind(monkeypatch, tmp_path):
    tasks = _compile(monkeypatch, tmp_path, """
        BashOperator(task_id="b", bash_command="x", do_xcom_push=False)
        @task(do_xcom_push=False)
        def p():
            return 1
        p()
        BashOperator(task_id="kept", bash_command="x", do_xcom_push=True)
    """)
    assert tasks["b"]["do_xcom_push"] is False
    assert tasks["p"]["do_xcom_push"] is False
    assert "do_xcom_push" not in tasks["kept"]


def test_task_bash_carries_the_same_spec(monkeypatch, tmp_path):
    task = _compile(monkeypatch, tmp_path, """
        @task.bash(env={"A": "1"}, skip_on_exit_code=None, cwd="/w")
        def b():
            return "echo $A"
        b()
    """)["b"]
    assert task["type"] == "python"
    assert task["bash"] == {"skip_on_exit_code": [], "env": {"A": "1"}, "cwd": "/w"}


def test_operators_that_compile_to_bash_get_no_spec(monkeypatch, tmp_path):
    # EmptyOperator and ExternalTaskMarker do nothing on Airflow and push nothing.
    tasks = _compile(monkeypatch, tmp_path, """
        EmptyOperator(task_id="e")
        ExternalTaskMarker(task_id="m", external_dag_id="other", external_task_id="x")
    """)
    assert "bash" not in tasks["e"]
    assert "bash" not in tasks["m"]


@pytest.mark.parametrize(("args", "message"), [
    ('output_encoding="latin-1"', r"output_encoding='latin-1' on task 't'.*UTF-8"),
    ('output_encoding="no-such-codec"', r"output_encoding='no-such-codec' on task 't'"),
    ('env={"A": 1}', r"env on task 't'.*'A'.*string"),
    ('env={1: "a"}', r"env on task 't'.*string"),
    ('env={"": "a"}', r"env on task 't'.*empty name"),
    ('env={"A=B": "a"}', r"env on task 't'.*'A=B'"),
    ('env=["A"]', r"env on task 't'.*dict"),
    ('cwd=""', r"cwd on task 't'.*non-empty string"),
    ('cwd=3', r"cwd on task 't'.*non-empty string"),
    ('skip_on_exit_code="99"', r"skip_on_exit_code='99' on task 't'"),
    ('output_processor="upper"', r"output_processor on task 't'.*callable"),
])
def test_a_value_dexaflow_cannot_honor_is_refused(monkeypatch, tmp_path, args, message):
    with pytest.raises(ValueError, match=message):
        _compile(monkeypatch, tmp_path, f'BashOperator(task_id="t", bash_command="x", {args})')


def test_append_env_without_env_changes_nothing(monkeypatch, tmp_path):
    # Airflow's get_env runs with the inherited environment when env is None,
    # whatever append_env says, so default_args may set it for every task.
    tasks = _compile(monkeypatch, tmp_path, """
        BashOperator(task_id="plain", bash_command="x")
        BashOperator(task_id="own", bash_command="x", env={"A": "1"})
    """, default_args='{"append_env": True}')
    assert tasks["plain"]["bash"] == {"skip_on_exit_code": [99]}
    assert tasks["own"]["bash"] == {
        "skip_on_exit_code": [99], "env": {"A": "1"}, "append_env": True}


def test_a_copy_of_the_compile_environment_in_env_is_refused(monkeypatch, tmp_path):
    monkeypatch.setenv("COMPILE_HOST_TOKEN", "s3cret")
    message = r"env on task 't' copies the environment.*append_env=True"
    with pytest.raises(ValueError, match=message):
        _compile(monkeypatch, tmp_path, """
            import os
            BashOperator(task_id="t", bash_command="x", env={**os.environ, "DAY": "{{ ds }}"})
        """)


def test_one_variable_read_from_the_compile_environment_is_kept(monkeypatch, tmp_path):
    monkeypatch.setenv("REGION", "eu")
    task = _compile(monkeypatch, tmp_path, """
        import os
        BashOperator(task_id="t", bash_command="x", env={"REGION": os.environ["REGION"]})
    """)["t"]
    assert task["bash"]["env"] == {"REGION": "eu"}


def test_an_upstream_output_in_env_is_refused(monkeypatch, tmp_path):
    with pytest.raises(ValueError, match=r"env on task 't'.*upstream task's output.*xcom_pull"):
        _compile(monkeypatch, tmp_path, """
            @task
            def up():
                return "v"
            BashOperator(task_id="t", bash_command="x", env={"A": up()})
        """)


def test_the_default_output_processor_of_real_airflow_is_not_carried():
    # Under the real Airflow backend the operator always holds a processor, its
    # own identity lambda; only one the DAG passed is carried.
    def identity(result):
        return result

    class BashOperator:
        def __init__(self, output_processor=identity):
            self.output_processor = output_processor

    class Custom(BashOperator):
        pass

    assert compiler._is_default_output_processor(Custom(), identity)
    assert not compiler._is_default_output_processor(Custom(), str.upper)
    assert not compiler._is_default_output_processor(object(), identity)


def test_every_bash_operator_argument_is_classified():
    # The guard test walks the installed BashOperator too; this table is what
    # it reads.
    assert set(compiler._BASH_OPERATOR_ARGS) == {
        "bash_command", "env", "append_env", "output_encoding", "skip_on_exit_code",
        "cwd", "output_processor"}
