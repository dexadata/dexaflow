"""The structlog takeover of #2852 without Airflow or structlog installed.

The Task SDK end to end cases live in test_task_sdk_structlog_events.py and
skip in the Airflow-free job. These drive the same code against a stand-in
structlog module, so each branch of the swap and of the event it writes is
covered where the coverage gate runs.
"""

import json
import logging
import sys
import types

import pytest

from leoflow_runtime import log_events


class _DropEvent(Exception):
    pass


class ConsoleRenderer:
    def __call__(self, logger, name, event_dict):
        return str(event_dict)


class _Custom:
    def __call__(self, logger, name, event_dict):
        return str(event_dict)


@pytest.fixture
def fake_structlog(monkeypatch):
    config = {"processors": []}
    mod = types.ModuleType("structlog")
    mod.DropEvent = _DropEvent
    mod.get_config = lambda: dict(config)
    mod.configure = lambda **kw: config.update(kw)
    mod.config = config
    monkeypatch.setitem(sys.modules, "structlog", mod)
    return mod


def _events(capsys):
    out = capsys.readouterr().out
    return [json.loads(line[1:]) for line in out.split("\n") if line.startswith(log_events.MARKER)]


def _stamp(logger, name, event_dict):
    return event_dict


def test_a_known_renderer_is_replaced(fake_structlog):
    fake_structlog.config["processors"] = [_stamp, ConsoleRenderer()]
    log_events._take_over_structlog()
    assert fake_structlog.config["processors"] == [_stamp, log_events._structlog_event]


def test_a_second_take_over_leaves_the_pipeline_as_it_is(fake_structlog):
    fake_structlog.config["processors"] = [_stamp, log_events._structlog_event]
    calls = []
    fake_structlog.configure = lambda **kw: calls.append(kw)
    log_events._take_over_structlog()
    assert calls == []


def test_an_unknown_last_processor_is_left_alone(fake_structlog):
    custom = _Custom()
    fake_structlog.config["processors"] = [_stamp, custom]
    log_events._take_over_structlog()
    assert fake_structlog.config["processors"] == [_stamp, custom]


def test_an_empty_pipeline_is_left_alone(fake_structlog):
    calls = []
    fake_structlog.configure = lambda **kw: calls.append(kw)
    log_events._take_over_structlog()
    assert calls == []


def test_without_structlog_nothing_happens(monkeypatch):
    monkeypatch.setitem(sys.modules, "structlog", None)
    log_events._take_over_structlog()


def test_take_over_swaps_the_renderer_too(fake_structlog, monkeypatch):
    monkeypatch.setenv(log_events.ENV, "1")
    fake_structlog.config["processors"] = [ConsoleRenderer()]
    root = logging.getLogger()
    handlers, level = list(root.handlers), root.level
    try:
        log_events.take_over()
    finally:
        root.handlers[:] = handlers
        root.setLevel(level)
    assert fake_structlog.config["processors"] == [log_events._structlog_event]


@pytest.mark.parametrize(
    ("event_dict", "want"),
    [
        ({"loc": "hook.py:42"}, ("hook.py", 42)),
        ({"loc": "nocolon", "filename": "/a/b/op.py", "lineno": "7"}, ("op.py", 7)),
        ({"loc": "x.py:notanumber", "filename": "y.py", "lineno": 3}, ("y.py", 3)),
        ({"filename": "z.py", "lineno": "bad"}, ("z.py", 0)),
        ({}, ("", 0)),
    ],
)
def test_the_source_comes_from_loc_or_the_call_site(event_dict, want):
    assert log_events._structlog_source(event_dict) == want


def test_the_error_is_found_in_each_exc_info_shape():
    err = ValueError("boom")
    assert log_events._structlog_error({"exc_info": err}) is err
    assert log_events._structlog_error({"exc_info": (ValueError, err, None)}) is err
    try:
        raise err
    except ValueError:
        assert log_events._structlog_error({"exc_info": True}) is err
    assert log_events._structlog_error({"exc_info": "nope"}) is None
    assert log_events._structlog_error({}) is None


def test_a_record_is_one_event_with_its_fields(fake_structlog, capsys):
    with pytest.raises(_DropEvent):
        log_events._structlog_event(None, "warning", {
            "event": "deprecated", "level": "WARNING", "logger": "py.warnings",
            "loc": "dag.py:5", "category": "DeprecationWarning", "timestamp": "t",
        })
    [event] = _events(capsys)
    assert event == {
        "level": "warning", "logger": "py.warnings",
        "event": "deprecated category=DeprecationWarning",
        "filename": "dag.py", "lineno": 5,
    }


def test_the_method_name_and_logger_name_are_fallbacks(fake_structlog, capsys):
    with pytest.raises(_DropEvent):
        log_events._structlog_event(None, "info", {"event": "hi", "logger_name": "op"})
    [event] = _events(capsys)
    assert (event["level"], event["logger"], event["event"]) == ("info", "op", "hi")


def test_a_live_exception_becomes_error_detail(fake_structlog, capsys):
    try:
        raise RuntimeError("failed")
    except RuntimeError as exc:
        err = exc
    with pytest.raises(_DropEvent):
        log_events._structlog_event(None, "error", {"event": "x", "exc_info": err})
    [event] = _events(capsys)
    assert event["error_detail"][0]["exc_type"] == "RuntimeError"


def test_an_already_rendered_exception_is_kept(fake_structlog, capsys):
    detail = [{"exc_type": "KeyError", "exc_value": "k", "frames": []}]
    with pytest.raises(_DropEvent):
        log_events._structlog_event(None, "error", {"event": "x", "exception": detail})
    [event] = _events(capsys)
    assert event["error_detail"] == detail


def test_a_text_traceback_follows_the_message(fake_structlog, capsys):
    with pytest.raises(_DropEvent):
        log_events._structlog_event(None, "error", {"event": "x", "exception": "Traceback ..."})
    [event] = _events(capsys)
    assert event["event"] == "x\nTraceback ..."
    assert "error_detail" not in event


def test_a_failing_write_never_fails_the_task(fake_structlog, monkeypatch):
    def broken(event):
        raise OSError("closed")

    monkeypatch.setattr(log_events, "_write", broken)
    with pytest.raises(_DropEvent):
        log_events._structlog_event(None, "info", {"event": "x"})
