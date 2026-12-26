"""Dynamic task mapping (ADR 0131, #2966): the compiled form of ``expand`` and
``partial().expand`` on a TaskFlow task, behind the compile switch.

Without ``DEXAFLOW_EXPERIMENTAL_TASK_MAPPING=1`` every form keeps the refusal
with its dag.py line (test_compile_errors.py, test_compile_refusals.py).
"""
from __future__ import annotations

import json
import textwrap
from pathlib import Path

import pytest

from leoflow_parser import errors
from leoflow_parser.compiler import compile_dag

_SWITCH = "DEXAFLOW_EXPERIMENTAL_TASK_MAPPING"

_HEADER = """
from datetime import datetime
from airflow.sdk import DAG, task

with DAG(dag_id="fanout", start_date=datetime(2026, 1, 1), schedule=None, catchup=False):
    @task
    def make_items():
        return [1, 2, 3]

    @task
    def square(x, y=1, factor=1):
        return x * y * factor

    @task
    def total(values):
        return sum(values)
"""


def _compile(monkeypatch, tmp_path: Path, body: str, *, switch: bool = True) -> dict:
    monkeypatch.setenv("LEOFLOW_PROJECT_CONFIG_JSON", json.dumps({"schema_version": "1.0"}))
    if switch:
        monkeypatch.setenv(_SWITCH, "1")
    else:
        monkeypatch.delenv(_SWITCH, raising=False)
    src = tmp_path / "dag.py"
    src.write_text(textwrap.dedent(_HEADER).lstrip("\n") + textwrap.indent(
        textwrap.dedent(body).strip("\n"), "    ") + "\n")
    return compile_dag(str(src), str(tmp_path / "ignored.json"), "img:v1", dag_version="v1")


def _task(spec: dict, task_id: str) -> dict:
    return next(t for t in spec["tasks"] if t["task_id"] == task_id)


def test_expand_over_an_upstream_output(monkeypatch, tmp_path):
    spec = _compile(monkeypatch, tmp_path, "total(square.expand(x=make_items()))")
    sq = _task(spec, "square")
    assert sq["mapping"] == {"expand": [{"param": "x", "from_task": "make_items"}]}
    assert sq["depends_on"] == ["make_items"]
    assert "xcom_input" not in sq
    assert "call_args" not in sq
    # The reduce downstream takes the mapped task's output as a whole.
    assert _task(spec, "total")["xcom_input"] == {"values": ["square"]}
    assert "mapping" not in _task(spec, "total")
    assert "mapping" not in _task(spec, "make_items")


def test_expand_over_a_literal_list_and_tuple(monkeypatch, tmp_path):
    spec = _compile(monkeypatch, tmp_path, "square.expand(x=[1, 'a', {'k': 2}], y=(3, 4))")
    assert _task(spec, "square")["mapping"] == {"expand": [
        {"param": "x", "values": [1, "a", {"k": 2}]},
        {"param": "y", "values": [3, 4]},
    ]}


def test_the_expand_order_is_the_call_order(monkeypatch, tmp_path):
    # The cartesian product varies the last argument fastest, so the order of
    # the entries is the order of the call, not a sorted one.
    spec = _compile(monkeypatch, tmp_path, "square.expand(y=[1, 2], x=make_items())")
    assert [e["param"] for e in _task(spec, "square")["mapping"]["expand"]] == ["y", "x"]


def test_partial_arguments_reach_every_instance(monkeypatch, tmp_path):
    spec = _compile(monkeypatch, tmp_path,
                    "square.partial(factor=2, y=make_items()).expand(x=[1, 2])")
    sq = _task(spec, "square")
    assert sq["mapping"] == {"expand": [{"param": "x", "values": [1, 2]}]}
    assert sq["call_args"] == {"factor": 2}
    assert sq["xcom_input"] == {"y": ["make_items"]}
    assert sq["depends_on"] == ["make_items"]


def test_override_then_expand(monkeypatch, tmp_path):
    spec = _compile(monkeypatch, tmp_path, "square.override(task_id='sq2').expand(x=[1])")
    assert _task(spec, "sq2")["mapping"] == {"expand": [{"param": "x", "values": [1]}]}


def test_partial_is_reusable(monkeypatch, tmp_path):
    # Like Airflow, partial() returns a new object; expanding it twice makes
    # two mapped tasks and leaves the first unchanged.
    spec = _compile(monkeypatch, tmp_path, """
        p = square.partial(factor=3)
        p.expand(x=[1])
        p.expand(x=[2, 3])
    """)
    assert _task(spec, "square")["mapping"]["expand"][0]["values"] == [1]
    assert _task(spec, "square__1")["mapping"]["expand"][0]["values"] == [2, 3]
    assert _task(spec, "square")["call_args"] == {"factor": 3}
    assert _task(spec, "square__1")["call_args"] == {"factor": 3}


def test_a_task_with_var_kwargs_maps_any_name(monkeypatch, tmp_path):
    spec = _compile(monkeypatch, tmp_path, """
        @task
        def loose(**kwargs):
            return kwargs

        loose.expand(anything=[1, 2])
    """)
    assert _task(spec, "loose")["mapping"] == {"expand": [{"param": "anything", "values": [1, 2]}]}


@pytest.mark.parametrize("call, message", [
    ("square.expand()", "expand() on task 'square' needs at least one keyword argument"),
    ("square.expand([1, 2])", "expand() on task 'square' takes keyword arguments only"),
    ("square.partial(1).expand(x=[1])", "partial() on task 'square' takes keyword arguments only"),
    ("square.expand(z=[1])", "'z'"),
    ("square.partial(x=1).expand(x=[1])", "'x'"),
    ("square.expand(x=[])", "expands 'x' over an empty list"),
    ("square.expand(x='abc')", "expands 'x' over a str"),
    ("square.expand(x={'a': 1})", "expands 'x' over a dict"),
    ("square.expand(x={1, 2})", "expands 'x' over a set"),
    ("square.expand(x=[object()])", "expands 'x' over a list with a object"),
    ("square.expand(x=[{1: 'a'}])", "expands 'x' over a list with a dict"),
    ("square.expand(x=[[1, object()]])", "expands 'x' over a list with a list"),
    ("square.expand(x=[make_items()])", "expands 'x' over a list with a XComArg"),
])
def test_bad_expansions_are_refused(monkeypatch, tmp_path, call, message):
    with pytest.raises(errors.CompileError) as excinfo:
        _compile(monkeypatch, tmp_path, call)
    assert message in str(excinfo.value)


def test_mapping_over_a_mapped_output_is_refused(monkeypatch, tmp_path):
    with pytest.raises(errors.CompileError) as excinfo:
        _compile(monkeypatch, tmp_path,
                 "square.override(task_id='b').expand(x=square.expand(x=[1]))")
    assert "mapping over the output of mapped task 'square' is not supported" in str(excinfo.value)
    assert excinfo.value.line is not None


def test_a_literal_product_above_the_cap_is_refused(monkeypatch, tmp_path):
    with pytest.raises(errors.CompileError) as excinfo:
        _compile(monkeypatch, tmp_path, "square.expand(x=list(range(33)), y=list(range(32)))")
    assert "1056 instances" in str(excinfo.value)
    assert "1024" in str(excinfo.value)


def test_a_literal_product_at_the_cap_compiles(monkeypatch, tmp_path):
    spec = _compile(monkeypatch, tmp_path, "square.expand(x=list(range(32)), y=list(range(32)))")
    assert len(_task(spec, "square")["mapping"]["expand"][0]["values"]) == 32


@pytest.mark.parametrize("call", [
    "square.expand_kwargs([{'x': 1}])",
    "make_items().map(lambda v: v)",
    "make_items().zip(make_items())",
])
def test_later_steps_stay_refused_with_the_switch_on(monkeypatch, tmp_path, call):
    with pytest.raises(errors.CompileError) as excinfo:
        _compile(monkeypatch, tmp_path, call)
    assert "dynamic task mapping" in str(excinfo.value)


@pytest.mark.parametrize("value", ["", "0", "true", "yes"])
def test_only_the_value_1_turns_the_switch_on(monkeypatch, tmp_path, value):
    monkeypatch.setenv(_SWITCH, value)
    monkeypatch.setenv("LEOFLOW_PROJECT_CONFIG_JSON", json.dumps({"schema_version": "1.0"}))
    src = tmp_path / "dag.py"
    src.write_text(textwrap.dedent(_HEADER).lstrip("\n") + "    square.expand(x=[1])\n")
    with pytest.raises(errors.CompileError) as excinfo:
        compile_dag(str(src), str(tmp_path / "ignored.json"), "img:v1", dag_version="v1")
    assert type(excinfo.value) is errors.UnsupportedConstructError
    assert "dynamic task mapping" in str(excinfo.value)


def test_switch_off_keeps_the_refusal_with_its_line(monkeypatch, tmp_path):
    with pytest.raises(errors.CompileError) as excinfo:
        _compile(monkeypatch, tmp_path, "square.expand(x=[1])", switch=False)
    assert type(excinfo.value) is errors.UnsupportedConstructError
    assert excinfo.value.line == 16


def test_the_switch_does_not_leak_into_the_next_compile(monkeypatch, tmp_path):
    _compile(monkeypatch, tmp_path, "square.expand(x=[1])")
    with pytest.raises(errors.CompileError):
        _compile(monkeypatch, tmp_path, "square.expand(x=[1])", switch=False)


def test_a_literal_mapping_too_large_for_dag_json_is_refused(monkeypatch, tmp_path):
    with pytest.raises(ValueError) as excinfo:
        _compile(monkeypatch, tmp_path, "square.expand(x=['v' * 4096] * 64)")
    assert "mapping on task 'square'" in str(excinfo.value)


def test_enabled_for_restores_the_previous_state(monkeypatch, tmp_path):
    _compile(monkeypatch, tmp_path, "square.expand(x=[1])")  # puts the shim on sys.path
    import airflow._mapping as shim_mapping

    assert shim_mapping._STATE["enabled"] is False
    with shim_mapping.enabled_for(True):
        with shim_mapping.enabled_for(False):
            assert shim_mapping._STATE["enabled"] is False
        assert shim_mapping._STATE["enabled"] is True
    assert shim_mapping._STATE["enabled"] is False
