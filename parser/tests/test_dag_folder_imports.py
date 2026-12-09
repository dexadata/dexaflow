"""Imports common in an Airflow dags folder that the parser must not trip on:
a sibling file named like a standard library module (#2564), and a provider
hook imported at the top of the DAG file and used only in a task (#2567).
"""
from __future__ import annotations

import json
import sys
import textwrap
from pathlib import Path

import pytest

from leoflow_parser.compiler import compile_dag


def _compile(monkeypatch, tmp_path: Path, body: str, **siblings: str) -> dict:
    monkeypatch.setenv("LEOFLOW_PROJECT_CONFIG_JSON", json.dumps({"schema_version": "1.0"}))
    for name, text in siblings.items():
        (tmp_path / f"{name}.py").write_text(textwrap.dedent(text))
    src = tmp_path / "dag.py"
    src.write_text(textwrap.dedent(body))
    return compile_dag(str(src), str(tmp_path / "ignored.json"), "img:v1")


# ───────────── #2564: the standard library wins over a sibling file ─────────────

def test_sibling_named_like_a_stdlib_module_does_not_replace_it(monkeypatch, tmp_path, capsys):
    # wave stands for email, queue, logging: a stdlib module nothing in this
    # process imported yet, so the import really goes through sys.path.
    monkeypatch.delitem(sys.modules, "wave", raising=False)
    spec = _compile(monkeypatch, tmp_path, """
        import wave
        assert hasattr(wave, "open"), "the sibling wave.py replaced the stdlib module"
        from airflow.sdk import DAG, task
        from helpers import name
        @task
        def a(): ...
        with DAG(name()):
            a()
    """,
        wave="raise RuntimeError('the sibling wave.py was imported')\n",
        helpers="def name():\n    return 'g'\n",
    )
    assert spec["dag_id"] == "g"
    err = capsys.readouterr().err
    assert "wave.py" in err
    assert "standard library" in err


def test_no_warning_without_a_shadowing_sibling(monkeypatch, tmp_path, capsys):
    _compile(monkeypatch, tmp_path, """
        from airflow.sdk import DAG, task
        @task
        def a(): ...
        with DAG("g"):
            a()
    """, helpers="X = 1\n")
    assert "standard library" not in capsys.readouterr().err


# ───────────── #2567: a provider hook imported at the top of the file ─────────────

def test_top_level_hook_import_used_only_in_a_task_compiles(monkeypatch, tmp_path):
    spec = _compile(monkeypatch, tmp_path, """
        from airflow.sdk import DAG, task
        from airflow.providers.standard.operators.python import PythonOperator
        from airflow.providers.google.cloud.hooks.bigquery import BigQueryHook
        def _load():
            BigQueryHook(gcp_conn_id="gcp").get_client()
        @task
        def b():
            return BigQueryHook
        with DAG("g"):
            PythonOperator(task_id="a", python_callable=_load) >> b()
    """)
    assert [t["task_id"] for t in spec["tasks"]] == ["a", "b"]


@pytest.mark.parametrize("use", [
    "BigQueryHook(gcp_conn_id='gcp')",
    "BigQueryHook.default_conn_name",
    "class Mine(BigQueryHook):\n    pass",
])
def test_hook_used_while_parsing_is_refused_with_its_name(monkeypatch, tmp_path, use):
    with pytest.raises(ValueError) as ei:
        _compile(monkeypatch, tmp_path, f"""
from airflow.sdk import DAG, task
from airflow.providers.google.cloud.hooks.bigquery import BigQueryHook
{use}
@task
def a(): ...
with DAG("g"):
    a()
""")
    msg = str(ei.value)
    assert "airflow.providers.google.cloud.hooks.bigquery.BigQueryHook" in msg
    assert "inside" in msg


def test_hook_stand_in_keeps_hasattr_meaning(monkeypatch, tmp_path):
    """A probe with hasattr() or getattr(..., default) on a stand-in reads as a
    missing attribute, as on any class; using the attribute still refuses."""
    spec = _compile(monkeypatch, tmp_path, """
from airflow.sdk import DAG, task
from airflow.providers.google.cloud.hooks.bigquery import BigQueryHook
assert not hasattr(BigQueryHook, "default_conn_name")
assert getattr(BigQueryHook, "default_conn_name", "fallback") == "fallback"
@task
def a(): ...
with DAG("g"):
    a()
""")
    assert [t["task_id"] for t in spec["tasks"]] == ["a"]
