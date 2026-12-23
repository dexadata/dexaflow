"""A BashOperator whose bash_command names a .sh or .bash file runs the file's
contents, rendered as a template, as on Airflow (#2840). Airflow reads such a
command (the operator's template_ext) from the DAG folder and renders it
before running it, so the file needs no execute permission and {{ ds }} in it
becomes the date. Dexaflow ran the path as a command. The compile now reads
the file into the task's command, so it is versioned with the DAG, and the
runtime renders it like any bash command."""
from __future__ import annotations

import json
import textwrap
from pathlib import Path

import pytest

from leoflow_parser.compiler import compile_dag


def _compile(monkeypatch, tmp_path: Path, command: str) -> dict:
    monkeypatch.setenv("LEOFLOW_PROJECT_CONFIG_JSON", json.dumps({"schema_version": "1.0"}))
    src = tmp_path / "dag.py"
    src.write_text(textwrap.dedent(f"""
        from airflow.sdk import DAG
        from airflow.providers.standard.operators.bash import BashOperator
        with DAG("g"):
            BashOperator(task_id="t", bash_command={command!r})
    """))
    spec = compile_dag(str(src), str(tmp_path / "ignored.json"), "img:v1", dag_version="v1")
    return spec["tasks"][0]


SCRIPT = 'echo "{{ ds }}"\necho done\n'


@pytest.mark.parametrize("name", ["scripts/run.sh", "scripts/run.bash"])
def test_script_file_command_is_read_from_the_dag_folder(monkeypatch, tmp_path, name):
    (tmp_path / "scripts").mkdir()
    (tmp_path / name).write_text(SCRIPT)
    task = _compile(monkeypatch, tmp_path, name)
    assert task["type"] == "bash"
    assert task["entrypoint"] == SCRIPT


def test_a_trailing_space_runs_the_path_as_a_command(monkeypatch, tmp_path):
    # Airflow's documented way to run a script without templating it.
    task = _compile(monkeypatch, tmp_path, "scripts/run.sh ")
    assert task["entrypoint"] == "scripts/run.sh "


def test_an_inline_command_is_unchanged(monkeypatch, tmp_path):
    assert _compile(monkeypatch, tmp_path, "echo {{ ds }}")["entrypoint"] == "echo {{ ds }}"


def test_a_missing_script_file_is_refused(monkeypatch, tmp_path):
    with pytest.raises(ValueError, match=r"scripts/missing\.sh.*not found"):
        _compile(monkeypatch, tmp_path, "scripts/missing.sh")


def test_a_script_outside_the_dag_folder_is_refused(monkeypatch, tmp_path):
    (tmp_path / "dags").mkdir()
    outside = tmp_path / "outside.sh"
    outside.write_text("echo hi\n")
    monkeypatch.setenv("LEOFLOW_PROJECT_CONFIG_JSON", json.dumps({"schema_version": "1.0"}))
    src = tmp_path / "dags" / "dag.py"
    src.write_text(textwrap.dedent("""
        from airflow.sdk import DAG
        from airflow.providers.standard.operators.bash import BashOperator
        with DAG("g"):
            BashOperator(task_id="t", bash_command="../outside.sh")
    """))
    with pytest.raises(ValueError, match="outside the DAG folder"):
        compile_dag(str(src), str(tmp_path / "ignored.json"), "img:v1", dag_version="v1")


def test_a_script_too_large_for_one_argument_is_refused(monkeypatch, tmp_path):
    (tmp_path / "big.sh").write_text("echo x\n" * 20000)
    with pytest.raises(ValueError, match="bytes"):
        _compile(monkeypatch, tmp_path, "big.sh")


def test_a_script_with_statements_only_is_routed_to_the_render(monkeypatch, tmp_path):
    # An agent older than 0.6.3 renders only a command with {{ in it.
    (tmp_path / "run.sh").write_text("{% if params.full %}\necho full\n{% endif %}\n")
    entrypoint = _compile(monkeypatch, tmp_path, "run.sh")["entrypoint"]
    assert entrypoint.startswith("{% if params.full %}")
    assert entrypoint.endswith("\n# {{ '' }}\n")
