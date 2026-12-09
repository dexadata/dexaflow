"""A task that skips itself with AirflowSkipException (#2347)."""

import pytest

from leoflow_runtime import runner


def _write_module(tmp_path, monkeypatch, body: str, name: str) -> str:
    (tmp_path / f"{name}.py").write_text(body)
    monkeypatch.syspath_prepend(str(tmp_path))
    return name


_SKIPPING = '''
class AirflowSkipException(Exception):
    pass


class SoftFailTimeout(AirflowSkipException):
    pass


CALLBACKS = []


def task():
    raise AirflowSkipException("no new file today")


def soft_fail():
    raise SoftFailTimeout("sensor timed out (soft_fail)")


class SkippingOperator:
    def __init__(self, task_id, **kwargs):
        self.task_id = task_id

    def render_template_fields(self, context):
        pass

    def execute(self, context):
        raise AirflowSkipException("nothing to load")
'''


def test_run_signals_a_skip_when_wired(tmp_path, monkeypatch):
    sp = tmp_path / "skip.txt"
    monkeypatch.setenv("LEOFLOW_SKIP_PATH", str(sp))
    mod = _write_module(tmp_path, monkeypatch, _SKIPPING, "skip_mod_a")
    with pytest.raises(SystemExit) as exc:
        runner.run(f"{mod}:task")
    assert exc.value.code == runner.SKIP_EXIT_CODE
    assert sp.read_text() == "no new file today"


def test_run_signals_a_subclass_skip(tmp_path, monkeypatch):
    sp = tmp_path / "skip.txt"
    monkeypatch.setenv("LEOFLOW_SKIP_PATH", str(sp))
    mod = _write_module(tmp_path, monkeypatch, _SKIPPING, "skip_mod_b")
    with pytest.raises(SystemExit) as exc:
        runner.run(f"{mod}:soft_fail")
    assert exc.value.code == runner.SKIP_EXIT_CODE
    assert "soft_fail" in sp.read_text()


def test_run_fails_as_before_when_not_wired(tmp_path, monkeypatch):
    # An older agent sets no skip path: the exception fails the task.
    monkeypatch.delenv("LEOFLOW_SKIP_PATH", raising=False)
    mod = _write_module(tmp_path, monkeypatch, _SKIPPING, "skip_mod_c")
    with pytest.raises(Exception, match="no new file today"):
        runner.run(f"{mod}:task")


def test_run_operator_signals_a_skip(tmp_path, monkeypatch):
    sp = tmp_path / "skip.txt"
    monkeypatch.setenv("LEOFLOW_SKIP_PATH", str(sp))
    mod = _write_module(tmp_path, monkeypatch, _SKIPPING, "skip_mod_d")
    with pytest.raises(SystemExit) as exc:
        runner.run_operator(f"{mod}.SkippingOperator", {})
    assert exc.value.code == runner.SKIP_EXIT_CODE
    assert sp.read_text() == "nothing to load"


def test_skip_reason_is_bounded(tmp_path, monkeypatch):
    sp = tmp_path / "skip.txt"
    monkeypatch.setenv("LEOFLOW_SKIP_PATH", str(sp))
    with pytest.raises(SystemExit):
        runner._signal_skip(type("AirflowSkipException", (Exception,), {})("x" * 5000), "t")
    assert len(sp.read_text()) == runner._SKIP_REASON_LIMIT


def test_is_skip_exc_matches_by_name():
    skip = type("AirflowSkipException", (Exception,), {})
    assert runner._is_skip_exc(skip())
    assert runner._is_skip_exc(type("Sub", (skip,), {})())
    assert not runner._is_skip_exc(ValueError("x"))
