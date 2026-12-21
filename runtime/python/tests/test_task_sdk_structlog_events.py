"""Records the Task SDK logs through structlog are task log events (#2852).

Airflow 3 and its providers log through structlog, which the Task SDK sets up
on import with a console renderer writing text straight to the stream. Those
records bypassed the logging handler of #2754, so the task log kept them as
plain INFO lines carrying a second timestamp, a warning only named its level
in the text, and a message of several lines became one line each. With the
agent's DEXAFLOW_LOG_EVENTS=1 each such record must be one event with its own
level, logger and source, as Airflow's log viewer shows it.

They need the Task SDK, so they skip in the Airflow-free runtime job and run in the
``runtime-authoring-contract`` job.
"""

import itertools
import json
import logging

import pytest

pytest.importorskip("airflow.sdk")

from leoflow_runtime import log_events, runner  # noqa: E402

_counter = itertools.count()

_OPERATORS = '''
import structlog
from airflow.sdk import BaseOperator

# A provider's module logger, used once at import, before the runtime takes
# the log over: structlog caches it with the pipeline it had then.
early = structlog.get_logger("provider.early")
early.info("imported")


class Noisy(BaseOperator):
    def execute(self, context):
        self.log.info("Executing: %s", {"q": 1})
        self.log.warning("SQL query:\\nselect 1\\nfrom t")
        # What Airflow's warnings hook logs for a Python warning (pytest
        # takes warnings.warn for itself, so the record is logged directly).
        structlog.get_logger("py.warnings").warning("old python", category="FutureWarning")
        early.warning("after take over:\\nline two")
        try:
            raise ValueError("inner")
        except ValueError:
            self.log.exception("could not cancel")
        return "ok"
'''


def _events(text: str) -> list[dict]:
    return [json.loads(line[1:]) for line in text.split("\n") if line.startswith(log_events.MARKER)]


@pytest.fixture
def run_noisy(tmp_path, monkeypatch, capfd):
    root = logging.getLogger()
    handlers, level = list(root.handlers), root.level
    name = f"structlog_ops_{next(_counter)}"
    (tmp_path / f"{name}.py").write_text(_OPERATORS)
    monkeypatch.syspath_prepend(str(tmp_path))
    monkeypatch.setenv("LEOFLOW_RETURN_VALUE_PATH", str(tmp_path / "rv.json"))
    monkeypatch.setenv("LEOFLOW_TASK_ID", "t")
    monkeypatch.setenv(log_events.ENV, "1")

    def run():
        log_events.install()
        runner.run_operator(f"{name}.Noisy", {})
        return capfd.readouterr().out

    yield run
    root.handlers[:] = handlers
    root.setLevel(level)


def test_structlog_records_are_events(run_noisy):
    out = run_noisy()
    events = {e["event"].split("\n")[0]: e for e in _events(out)}

    info = events["Executing: {'q': 1}"]
    assert info["level"] == "info"
    assert info["logger"].endswith(".Noisy")
    assert info["filename"].endswith(".py")
    assert isinstance(info["lineno"], int) and info["lineno"] > 0

    sql = events["SQL query:"]
    assert sql["level"] == "warning"
    assert sql["event"] == "SQL query:\nselect 1\nfrom t"

    warned = next(e for e in _events(out) if e["logger"] == "py.warnings")
    assert warned["level"] == "warning"
    assert warned["event"].startswith("old python")
    assert "category=FutureWarning" in warned["event"]

    cached = events["after take over:"]
    assert (cached["level"], cached["logger"]) == ("warning", "provider.early")
    assert cached["event"] == "after take over:\nline two"

    failed = events["could not cancel"]
    assert failed["level"] == "error"
    assert failed["error_detail"][0]["exc_type"] == "ValueError"


def test_no_structlog_record_is_left_as_plain_text(run_noisy):
    out = run_noisy()
    plain = [line for line in out.split("\n") if line and not line.startswith(log_events.MARKER)]
    # Only the runtime's own lifecycle lines stay plain.
    assert all(line.startswith("[dexaflow]") for line in plain), plain


def test_a_rendered_traceback_is_kept():
    """A pipeline that renders the exception before the last step (Airflow's
    JSON pipeline) leaves it in ``exception``: it must not be dropped."""
    import structlog

    def capture(event_dict):
        try:
            log_events._structlog_event(None, "error", event_dict)
        except structlog.DropEvent:
            pass

    import io
    import sys

    out = io.StringIO()
    old, sys.stdout = sys.stdout, out
    try:
        capture({"event": "boom", "level": "error", "exception": "Traceback ...\nValueError: x"})
        capture({"event": "boom2", "level": "error", "exception": [
            {"exc_type": "ValueError", "exc_value": "x", "frames": []},
        ]})
    finally:
        sys.stdout = old
    text, listed = _events(out.getvalue())
    assert text["event"] == "boom\nTraceback ...\nValueError: x"
    assert listed["error_detail"][0]["exc_type"] == "ValueError"
