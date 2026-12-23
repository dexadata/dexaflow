"""The class and the location of a compile refusal.

A refusal raised while dag.py is imported names the dag.py line that caused it,
and its class says why it was refused, so a caller that reads only the class
(or the fixed ``code`` string on it) still knows what happened without
forwarding the message, which can quote user text.
"""
from __future__ import annotations

import json
import textwrap
from pathlib import Path

import pytest

from leoflow_parser import errors
from leoflow_parser.compiler import compile_dag


def _refusal(monkeypatch, tmp_path: Path, body: str) -> errors.CompileError:
    monkeypatch.setenv("LEOFLOW_PROJECT_CONFIG_JSON", json.dumps({"schema_version": "1.0"}))
    src = tmp_path / "dag.py"
    src.write_text(textwrap.dedent(body).lstrip("\n"))
    with pytest.raises(errors.CompileError) as excinfo:
        compile_dag(str(src), str(tmp_path / "ignored.json"), "img:v1", dag_version="v1")
    return excinfo.value


_MAPPING = """
from datetime import datetime
from airflow.sdk import DAG, task

with DAG(dag_id="fanout", start_date=datetime(2026, 1, 1), schedule=None, catchup=False):
    @task
    def make_items():
        return [1, 2, 3]

    @task
    def square(x: int):
        return x * x

    square.expand(x=make_items())
"""


def test_dynamic_mapping_is_an_unsupported_construct_with_its_line(monkeypatch, tmp_path):
    err = _refusal(monkeypatch, tmp_path, _MAPPING)
    assert type(err) is errors.UnsupportedConstructError
    assert err.code == "unsupported_construct"
    assert err.line == 13
    assert err.source.endswith("dag.py")
    assert ", line 13: dynamic task mapping" in str(err)


def test_compile_errors_stay_value_errors(monkeypatch, tmp_path):
    # Callers that catch ValueError keep working.
    err = _refusal(monkeypatch, tmp_path, _MAPPING)
    assert isinstance(err, ValueError)


def test_the_original_exception_is_chained(monkeypatch, tmp_path):
    # The printed traceback keeps the dag.py frame of the original exception.
    err = _refusal(monkeypatch, tmp_path, _MAPPING)
    assert isinstance(err.__cause__, NotImplementedError)


def test_line_is_the_deepest_dag_py_frame(monkeypatch, tmp_path):
    err = _refusal(monkeypatch, tmp_path, """
        from airflow.sdk import DAG, task

        @task
        def a(x=None): ...

        def build():
            a.expand(x=[1])

        with DAG("g"):
            build()
    """)
    assert err.line == 7


def test_a_missing_module_is_its_own_class(monkeypatch, tmp_path):
    err = _refusal(monkeypatch, tmp_path, """
        from airflow.sdk import DAG
        import dexaflow_test_module_that_does_not_exist
        with DAG("g"):
            pass
    """)
    assert type(err) is errors.MissingModuleError
    assert err.code == "missing_module"
    assert err.line == 2


def test_a_provider_module_that_cannot_import_is_provider_not_available(monkeypatch, tmp_path):
    # The shim captures provider imports (ADR 0040), so this branch is reached
    # only when a provider module itself fails to import; raise that directly.
    err = _refusal(monkeypatch, tmp_path, """
        from airflow.sdk import DAG
        raise ModuleNotFoundError("no module", name="airflow.providers.acme.hooks")
        with DAG("g"):
            pass
    """)
    assert type(err) is errors.ProviderNotAvailableError
    assert err.code == "provider_not_available"
    assert err.line == 2


def test_a_removed_core_operator_module_is_an_unsupported_operator(monkeypatch, tmp_path):
    err = _refusal(monkeypatch, tmp_path, """
        from airflow.sdk import DAG
        from airflow.operators.bash import BashOperator
        with DAG("g"):
            pass
    """)
    assert type(err) is errors.UnsupportedOperatorError
    assert err.code == "unsupported_operator"
    assert err.line == 2


def test_an_unknown_airflow_module_is_an_unsupported_construct(monkeypatch, tmp_path):
    err = _refusal(monkeypatch, tmp_path, """
        from airflow.sdk import DAG
        import airflow.dexaflow_test_module_that_does_not_exist
        with DAG("g"):
            pass
    """)
    assert type(err) is errors.UnsupportedConstructError
    assert err.line == 2


def test_an_operator_name_the_shim_lacks_is_an_unsupported_operator(monkeypatch, tmp_path):
    err = _refusal(monkeypatch, tmp_path, """
        from airflow.sdk import DAG
        from airflow.providers.standard.operators.python import NoSuchThingOperator
        with DAG("g"):
            pass
    """)
    assert type(err) is errors.UnsupportedOperatorError
    assert err.line == 2


def test_another_name_the_shim_lacks_is_an_unsupported_construct(monkeypatch, tmp_path):
    err = _refusal(monkeypatch, tmp_path, """
        from airflow.sdk import DAG, no_such_helper
        with DAG("g"):
            pass
    """)
    assert type(err) is errors.UnsupportedConstructError
    assert err.line == 1


def test_a_custom_operator_class_is_an_unsupported_operator(monkeypatch, tmp_path):
    err = _refusal(monkeypatch, tmp_path, """
        from airflow.sdk import DAG, BaseOperator
        class Mine(BaseOperator):
            def execute(self, context): ...
        with DAG("g"):
            Mine(task_id="t")
    """)
    assert type(err) is errors.UnsupportedOperatorError
    assert "unsupported operator 'Mine'" in str(err)


def test_a_bug_in_the_dag_file_keeps_its_own_class(monkeypatch, tmp_path):
    # A real error in user code is not a refusal: it surfaces unchanged, with
    # its own class and its own traceback into dag.py.
    monkeypatch.setenv("LEOFLOW_PROJECT_CONFIG_JSON", json.dumps({"schema_version": "1.0"}))
    src = tmp_path / "dag.py"
    src.write_text("from airflow.sdk import DAG\nundefined_name\n")
    with pytest.raises(NameError):
        compile_dag(str(src), str(tmp_path / "ignored.json"), "img:v1", dag_version="v1")


def test_codes_are_fixed_and_distinct():
    classes = [
        errors.CompileError,
        errors.UnsupportedConstructError,
        errors.UnsupportedOperatorError,
        errors.MissingModuleError,
        errors.ProviderNotAvailableError,
    ]
    codes = [cls.code for cls in classes]
    assert codes == [
        "compile_error",
        "unsupported_construct",
        "unsupported_operator",
        "missing_module",
        "provider_not_available",
    ]
    for cls in classes[1:]:
        assert issubclass(cls, errors.CompileError)
