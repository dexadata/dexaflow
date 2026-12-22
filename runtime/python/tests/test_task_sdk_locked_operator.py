"""Any captured operator runs locked for execution, as on Airflow (#2865).

An operator that assigns one of its template fields inside execute, with a
value holding the context, made the unlocked BaseOperator walk that value for
XComArgs until RecursionError. PythonSensor is the common case; this covers
the general one with a plain operator.

It needs the Task SDK, so it skips in the Airflow-free runtime job and runs in
the ``runtime-authoring-contract`` job.
"""

import itertools

import pytest

pytest.importorskip("airflow.sdk")

from leoflow_runtime import runner  # noqa: E402

_counter = itertools.count()

_MODULE = '''
from airflow.sdk import BaseOperator


class KeepsContext(BaseOperator):
    template_fields = ("payload",)

    def __init__(self, payload=None, **kwargs):
        super().__init__(**kwargs)
        self.payload = payload

    def execute(self, context):
        self.payload = {"context": context}
        assert self._lock_for_execution
        return "ran"
'''


def test_an_operator_assigning_the_context_to_a_template_field_runs(tmp_path, monkeypatch):
    name = f"keeps_context_{next(_counter)}"
    (tmp_path / f"{name}.py").write_text(_MODULE)
    monkeypatch.syspath_prepend(str(tmp_path))
    monkeypatch.setenv("LEOFLOW_RETURN_VALUE_PATH", str(tmp_path / "rv.json"))
    monkeypatch.setenv("LEOFLOW_TASK_ID", "keep")
    runner.run_operator(f"{name}.KeepsContext", {"payload": "x"})
    assert (tmp_path / "rv.json").read_text().strip() == '"ran"'
