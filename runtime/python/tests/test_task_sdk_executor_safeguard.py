"""An operator runs inside the Task SDK's ExecutorSafeguard, as on Airflow (#2853).

The Task SDK wraps every operator's execute in ExecutorSafeguard, which checks
that the task runner started it. Called bare, it warns "execute cannot be
called outside of the Task Runner!" for every operator task, and an operator
with allow_nested_operators=False raises instead of running. The runtime must
set the safeguard's tracker the way the Task SDK's own runner does.

They need the Task SDK, so they skip in the Airflow-free runtime job and run in the
``runtime-authoring-contract`` job.
"""

import itertools
import json
import logging

import pytest

pytest.importorskip("airflow.sdk")

from leoflow_runtime import runner  # noqa: E402

_counter = itertools.count()

_OPERATORS = '''
from airflow.sdk import BaseOperator


class Plain(BaseOperator):
    def execute(self, context):
        return "plain"


class Strict(BaseOperator):
    def __init__(self, **kwargs):
        super().__init__(allow_nested_operators=False, **kwargs)

    def execute(self, context):
        return "strict"


class Child(Plain):
    def execute(self, context):
        return "child+" + super().execute(context)
'''


def _ops(tmp_path, monkeypatch) -> str:
    name = f"safeguard_ops_{next(_counter)}"
    (tmp_path / f"{name}.py").write_text(_OPERATORS)
    monkeypatch.syspath_prepend(str(tmp_path))
    monkeypatch.setenv("LEOFLOW_RETURN_VALUE_PATH", str(tmp_path / "rv.json"))
    monkeypatch.setenv("LEOFLOW_TASK_ID", "t")
    return name


def _returned(tmp_path):
    return json.loads((tmp_path / "rv.json").read_text())


@pytest.mark.parametrize(("cls", "want"), [("Plain", "plain"), ("Child", "child+plain")])
def test_operator_runs_without_the_task_runner_warning(
        tmp_path, monkeypatch, caplog, capfd, cls, want):
    ops = _ops(tmp_path, monkeypatch)
    with caplog.at_level(logging.WARNING):
        runner.run_operator(f"{ops}.{cls}", {})
    assert _returned(tmp_path) == want
    # The Task SDK logs through structlog to the stream or through logging,
    # depending on its configuration: neither may carry the warning.
    out, err = capfd.readouterr()
    logged = " ".join(r.getMessage() for r in caplog.records)
    assert "outside of the Task Runner" not in out + err + logged


def test_operator_refusing_nested_calls_runs(tmp_path, monkeypatch):
    ops = _ops(tmp_path, monkeypatch)
    runner.run_operator(f"{ops}.Strict", {})
    assert _returned(tmp_path) == "strict"


def test_tracker_does_not_leak_past_execute(tmp_path, monkeypatch):
    from airflow.sdk.bases.operator import ExecutorSafeguard

    ops = _ops(tmp_path, monkeypatch)
    runner.run_operator(f"{ops}.Plain", {})
    assert ExecutorSafeguard.tracker.get(None) is None
