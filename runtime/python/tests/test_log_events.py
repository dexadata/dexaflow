"""Structured log events (#2754).

With DEXAFLOW_LOG_EVENTS=1, which the agent sets, the runtime writes each
Python logging record and the task's error as one line: the ASCII record
separator, then a JSON object with Airflow's structured log keys. The control
plane stores it with its own level, logger, source and traceback, which the
UI's log viewer renders as Airflow's does.
"""

import json
import logging

import pytest

from leoflow_runtime import __main__, log_events


def _events(text: str) -> list[dict]:
    return [json.loads(line[1:]) for line in text.split("\n") if line.startswith(log_events.MARKER)]


@pytest.fixture
def clean_root():
    root = logging.getLogger()
    handlers, level = list(root.handlers), root.level
    yield root
    root.handlers[:] = handlers
    root.setLevel(level)


def test_records_are_events_with_their_level_and_source(clean_root, monkeypatch, capsys):
    monkeypatch.setenv(log_events.ENV, "1")
    log_events.install()
    log_events.take_over()
    logging.getLogger("etl.load").info("loaded %d rows", 3)
    logging.getLogger("etl.load").warning("multi\nline")
    events = _events(capsys.readouterr().out)
    assert [e["level"] for e in events] == ["info", "warning"]
    assert events[0]["event"] == "loaded 3 rows"
    assert events[0]["logger"] == "etl.load"
    assert events[0]["filename"] == "test_log_events.py"
    assert isinstance(events[0]["lineno"], int)
    assert events[1]["event"] == "multi\nline"


def test_nothing_changes_without_the_agent(clean_root, monkeypatch, capsys):
    monkeypatch.delenv(log_events.ENV, raising=False)
    before = list(clean_root.handlers)
    log_events.install()
    assert clean_root.handlers == before
    logging.getLogger("etl").warning("plain")
    assert _events(capsys.readouterr().out) == []


def test_install_is_idempotent(clean_root, monkeypatch, capsys):
    monkeypatch.setenv(log_events.ENV, "1")
    log_events.install()
    log_events.install()
    logging.getLogger("x").warning("once")
    assert len(_events(capsys.readouterr().out)) == 1


def _raise_chain():
    try:
        raise KeyError("inner")
    except KeyError as exc:
        raise ValueError("outer") from exc


def test_the_task_module_cannot_take_the_records_back(clean_root, tmp_path, monkeypatch, capsys):
    """A DAG file's imports configure logging themselves (Airflow sets up its
    own console renderer on import). The runtime takes the root logger back
    after the import, so the task's records stay events, at INFO, and import
    time INFO chatter stays out."""
    monkeypatch.setenv(log_events.ENV, "1")
    out = tmp_path / "rv.json"
    monkeypatch.setenv("LEOFLOW_RETURN_VALUE_PATH", str(out))
    (tmp_path / "selfconf.py").write_text(
        "import logging, sys\n"
        "logging.basicConfig(stream=sys.stdout, level=logging.WARNING, force=True,\n"
        "                    format='PLAIN %(levelname)s %(message)s')\n"
        "logging.getLogger('lib').info('import time chatter')\n"
        "def task():\n"
        "    logging.getLogger('selfconf').info('kept as an event')\n"
        "    return 1\n"
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    assert __main__.main(["selfconf:task"]) == 0
    text = capsys.readouterr().out
    assert "PLAIN" not in text
    assert "import time chatter" not in text
    events = _events(text)
    assert [(e["level"], e["logger"], e["event"]) for e in events] == [
        ("info", "selfconf", "kept as an event")
    ]


def test_error_detail_keeps_user_frames_and_the_cause():
    try:
        _raise_chain()
    except ValueError as exc:
        detail = log_events.error_detail(exc)
    assert [d["exc_type"] for d in detail] == ["ValueError", "KeyError"]
    assert [d["is_cause"] for d in detail] == [False, True]
    assert detail[0]["exc_value"] == "outer"
    names = [f["name"] for f in detail[0]["frames"]]
    assert "_raise_chain" in names
    assert all(set(f) == {"filename", "lineno", "name"} for f in detail[0]["frames"])
    assert detail[0]["exc_notes"] == [] and detail[0]["syntax_error"] is None


def test_a_failing_task_is_one_error_event_without_runtime_frames(
    clean_root, tmp_path, monkeypatch, capsys
):
    monkeypatch.setenv(log_events.ENV, "1")
    (tmp_path / "failmod.py").write_text(
        "import logging\n"
        "def task():\n"
        "    logging.getLogger('failmod').warning('about to fail')\n"
        "    raise RuntimeError('boom')\n"
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    assert __main__.main(["failmod:task"]) == 1
    captured = capsys.readouterr()
    events = _events(captured.out)
    assert events[0]["level"] == "warning" and events[0]["event"] == "about to fail"
    err = events[-1]
    assert err["level"] == "error" and err["logger"] == "task"
    assert err["event"] == "Task failed with exception"
    detail = err["error_detail"][0]
    assert detail["exc_type"] == "RuntimeError" and detail["exc_value"] == "boom"
    files = [f["filename"] for f in detail["frames"]]
    assert files and files[-1].endswith("failmod.py")
    assert not any("leoflow_runtime" in f for f in files), files
    # No second, plain traceback on stderr.
    assert "Traceback" not in captured.err


def test_a_failing_task_raises_as_before_without_the_agent(clean_root, tmp_path, monkeypatch):
    monkeypatch.delenv(log_events.ENV, raising=False)
    (tmp_path / "failmod2.py").write_text("def task():\n    raise RuntimeError('boom')\n")
    monkeypatch.syspath_prepend(str(tmp_path))
    with pytest.raises(RuntimeError):
        __main__.main(["failmod2:task"])
