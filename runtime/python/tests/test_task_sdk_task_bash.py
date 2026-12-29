"""@task.bash against the pinned Task SDK (#2337).

The parser compiles a @task.bash task to a python task. In the pod the runtime
calls the decorated function and runs the command it returned with bash, as
Airflow's _BashDecoratedOperator does. These tests need the Task SDK, so they
skip in the Airflow-free runtime job and run in the ``runtime-authoring-contract``
job.
"""

import itertools

import pytest

pytest.importorskip("airflow.sdk")

from leoflow_runtime import runner  # noqa: E402

_counter = itertools.count()


def _write_module(tmp_path, monkeypatch, body: str) -> str:
    name = f"taskbash_{next(_counter)}"
    (tmp_path / f"{name}.py").write_text(body)
    monkeypatch.syspath_prepend(str(tmp_path))
    return name


def test_task_bash_runs_the_returned_command(tmp_path, monkeypatch):
    execs = []
    monkeypatch.setattr(runner.os, "execvp", lambda *a: execs.append(a))
    monkeypatch.setenv("LEOFLOW_DS", "2026-06-14")
    mod = _write_module(tmp_path, monkeypatch, (
        "from airflow.sdk import task\n"
        "@task.bash\n"
        "def greet(name='x'):\n"
        "    return 'echo hello ' + name + ' {{ ds }}'\n"
    ))

    runner.run(f"{mod}:greet")

    assert execs == [("bash", ["bash", "-c", "echo hello x 2026-06-14"])]


def test_plain_task_is_not_taken_for_task_bash(tmp_path, monkeypatch):
    execs = []
    monkeypatch.setattr(runner.os, "execvp", lambda *a: execs.append(a))
    monkeypatch.setenv("LEOFLOW_RETURN_VALUE_PATH", str(tmp_path / "rv.json"))
    mod = _write_module(tmp_path, monkeypatch, (
        "from airflow.sdk import task\n"
        "@task\n"
        "def cmd():\n"
        "    return 'echo not run'\n"
    ))

    runner.run(f"{mod}:cmd")

    assert execs == []
    assert (tmp_path / "rv.json").read_text() == '"echo not run"'


def test_task_bash_applies_the_operator_env(tmp_path, monkeypatch):
    # #2996: the agent hands @task.bash's env as LEOFLOW_BASH_SPEC; the runtime
    # renders it after the function returned, as Airflow renders the template
    # fields of _BashDecoratedOperator, and runs bash with it.
    execs = []
    monkeypatch.setattr(runner.os, "execvpe", lambda *a: execs.append(a))
    monkeypatch.setenv("LEOFLOW_DS", "2026-06-14")
    monkeypatch.setenv(runner.BASH_SPEC_ENV, '{"env": {"DAY": "{{ ds }}"}}')
    mod = _write_module(tmp_path, monkeypatch, (
        "from airflow.sdk import task\n"
        "@task.bash(env={'DAY': '{{ ds }}'})\n"
        "def show():\n"
        "    return 'echo $DAY'\n"
    ))

    runner.run(f"{mod}:show")

    (prog, argv, env), = execs
    assert (prog, argv) == ("bash", ["bash", "-c", "echo $DAY"])
    assert env["DAY"] == "2026-06-14"


def test_bash_output_runs_the_tasks_output_processor(tmp_path, monkeypatch):
    # #2996: --bash-output finds the task in the DAG module, as Airflow built
    # it, and returns output_processor(last line).
    mod = _write_module(tmp_path, monkeypatch, (
        "from airflow.sdk import DAG\n"
        "from airflow.providers.standard.operators.bash import BashOperator\n"
        "with DAG('g'):\n"
        "    BashOperator(task_id='t', bash_command='echo 3',\n"
        "                 output_processor=lambda s: int(s) * 2)\n"
    ))
    (tmp_path / "line").write_text("3")
    monkeypatch.setenv("LEOFLOW_DAG_ID", "g")
    monkeypatch.setenv("LEOFLOW_TASK_ID", "t")
    monkeypatch.setenv(runner.BASH_OUTPUT_PATH_ENV, str(tmp_path / "line"))
    monkeypatch.setenv("LEOFLOW_RETURN_VALUE_PATH", str(tmp_path / "rv.json"))

    runner.run_bash_output(mod)

    assert (tmp_path / "rv.json").read_text() == "6"
