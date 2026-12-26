"""Structured log events for the task log (#2754).

When the agent sets ``DEXAFLOW_LOG_EVENTS=1``, each Python logging record and
the task's error are written to stdout as one line: the ASCII record separator
(``MARKER``), then a JSON object with the keys of an Airflow structured log
record (``level``, ``logger``, ``event``, ``filename``, ``lineno`` and, for an
exception, ``error_detail``). The control plane stores each with its own level,
logger, source and traceback, and the UI's log viewer renders them as
Airflow's does. Without the variable nothing changes, so a task run by hand
prints what it always printed.
"""

from __future__ import annotations

import json
import logging
import os
import sys
import traceback

MARKER = "\x1e"
ENV = "DEXAFLOW_LOG_EVENTS"

# Frames of this package and of the interpreter's own start-up are not the
# user's code; they are left out of a traceback, as Airflow leaves out its
# task runner's.
_RUNTIME_DIR = os.path.dirname(os.path.abspath(__file__)) + os.sep


def enabled() -> bool:
    """Whether the agent asked for structured events."""
    return os.environ.get(ENV) == "1"


def _runtime_frame(filename: str) -> bool:
    return filename.startswith(_RUNTIME_DIR) or filename.startswith("<frozen ")


def error_detail(exc: BaseException) -> list[dict]:
    """Describe exc as Airflow's structured logs do: the exception, then each
    exception that caused it (``is_cause``), with the frames of user code."""
    out: list[dict] = []
    seen: set[int] = set()
    is_cause = False
    current: BaseException | None = exc
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        frames = [
            {"filename": f.filename, "lineno": f.lineno or 0, "name": f.name}
            for f in traceback.extract_tb(current.__traceback__)
            if not _runtime_frame(f.filename)
        ]
        syntax = None
        if isinstance(current, SyntaxError):
            syntax = "".join(traceback.format_exception_only(type(current), current)).strip()
        out.append({
            "exc_type": type(current).__name__,
            "exc_value": str(current),
            "exc_notes": [str(n) for n in getattr(current, "__notes__", ())],
            "syntax_error": syntax,
            "is_cause": is_cause,
            "frames": frames,
        })
        if current.__cause__ is not None:
            current = current.__cause__
        elif current.__suppress_context__:
            current = None
        else:
            current = current.__context__
        is_cause = True
    return out


def _write(event: dict) -> None:
    sys.stdout.write(MARKER + json.dumps(event, default=str) + "\n")
    sys.stdout.flush()


class _EventHandler(logging.Handler):
    """Writes each record as one structured event line."""

    def emit(self, record: logging.LogRecord) -> None:
        try:
            event = {
                "level": record.levelname.lower(),
                "logger": record.name,
                "event": record.getMessage(),
                "filename": record.filename,
                "lineno": record.lineno,
            }
            if record.exc_info and record.exc_info[1] is not None:
                event["error_detail"] = error_detail(record.exc_info[1])
            _write(event)
        except Exception:  # noqa: BLE001 (logging must never fail the task)
            self.handleError(record)


def install() -> None:
    """Route logging records to structured events, when the agent asked for them.

    The root logger gets the event handler once; its level is left alone
    until take_over, so a DAG file's import time INFO lines stay out.
    """
    if not enabled():
        return
    root = logging.getLogger()
    if not any(isinstance(h, _EventHandler) for h in root.handlers):
        root.addHandler(_EventHandler())


def take_over() -> None:
    """Take the root logger back after the task's module is imported.

    Importing a DAG file configures logging in its own way (Airflow installs
    its console renderer on import), which would print records as plain text
    again. The root logger keeps only the event handler, at the INFO level
    Airflow gives task logs unless someone lowered it, so ``log.info`` reaches
    the task log as it does on Airflow.
    """
    if not enabled():
        return
    root = logging.getLogger()
    keep = [h for h in root.handlers if isinstance(h, _EventHandler)] or [_EventHandler()]
    root.handlers[:] = keep[:1]
    if root.level == logging.NOTSET or root.level > logging.INFO:
        root.setLevel(logging.INFO)
    _take_over_structlog()


# The renderers structlog ends a pipeline with: each turns the event into the
# text it prints. take_over swaps a known one for _structlog_event, and leaves
# any other pipeline alone rather than guess where its text is made.
_STRUCTLOG_RENDERERS = (
    "ConsoleRenderer", "JSONRenderer", "KeyValueRenderer", "LogfmtRenderer",
)

# Keys of a structlog event that are its frame or the event itself, not fields
# to show beside the message.
_STRUCTLOG_OWN_KEYS = frozenset({
    "event", "level", "log_level", "logger", "logger_name", "timestamp", "loc",
    "filename", "lineno", "func_name", "pathname", "module", "process",
    "process_name", "thread", "thread_name", "exc_info", "exception", "stack",
    "positional_args",
})


def _take_over_structlog() -> None:
    """Make the records logged through structlog events too (#2852).

    Airflow 3 and its providers log through structlog, which the Task SDK sets
    up on import with a console renderer writing text straight to the stream,
    past the logging handler. The renderer at the end of that pipeline is
    swapped for _structlog_event, so each record keeps its level, logger and
    source; the processors before it (level, logger name, call site, secret
    masking) still run. Without structlog nothing changes."""
    try:
        import structlog
    except ImportError:
        return
    processors = list(structlog.get_config().get("processors") or ())
    if not processors or processors[-1] is _structlog_event:
        return
    if type(processors[-1]).__name__ not in _STRUCTLOG_RENDERERS:
        return
    processors[-1] = _structlog_event
    structlog.configure(processors=processors)


def _structlog_source(event_dict: dict) -> tuple[str, int]:
    """The file and line a structlog record names: Airflow's ``loc``
    (``file.py:12``), else the call site's filename and lineno."""
    loc = event_dict.get("loc")
    if isinstance(loc, str) and ":" in loc:
        name, _, line = loc.rpartition(":")
        if line.isdigit():
            return name, int(line)
    filename = event_dict.get("filename") or ""
    try:
        lineno = int(event_dict.get("lineno") or 0)
    except (TypeError, ValueError):
        lineno = 0
    return os.path.basename(str(filename)), lineno


def _structlog_error(event_dict: dict) -> BaseException | None:
    """The exception a structlog record still carries (``log.exception`` sets
    exc_info, which a rendering processor removes), or None."""
    info = event_dict.get("exc_info")
    if isinstance(info, BaseException):
        return info
    if isinstance(info, tuple) and len(info) == 3:
        return info[1]
    if info is True:
        return sys.exc_info()[1]
    return None


def _structlog_event(_logger, method_name: str, event_dict: dict):
    """The last processor of the structlog pipeline: write the record as one
    event and drop it, so the renderer it replaces prints nothing. Fields
    beyond the record's own (a warning's ``category``, an operator's bound
    values) follow the message as ``key=value``, as the console showed them."""
    import structlog

    message = str(event_dict.get("event", ""))
    extras = [f"{k}={v}" for k, v in event_dict.items() if k not in _STRUCTLOG_OWN_KEYS]
    if extras:
        message = f"{message} {' '.join(extras)}"
    filename, lineno = _structlog_source(event_dict)
    level = str(event_dict.get("level") or event_dict.get("log_level") or method_name)
    event = {
        "level": level.lower(),
        "logger": str(event_dict.get("logger") or event_dict.get("logger_name") or ""),
        "event": message,
        "filename": filename,
        "lineno": lineno,
    }
    exc = _structlog_error(event_dict)
    rendered = event_dict.get("exception")
    if exc is not None:
        event["error_detail"] = error_detail(exc)
    elif isinstance(rendered, list) and rendered:
        # A pipeline that rendered the exception already (dict_tracebacks, as
        # Airflow's JSON one) left it in Airflow's error_detail shape.
        event["error_detail"] = rendered
    elif rendered:
        event["event"] = f"{message}\n{rendered}"
    try:
        _write(event)
    except Exception:  # noqa: BLE001, S110 (logging must never fail the task)
        pass
    raise structlog.DropEvent


def task_failed(exc: BaseException) -> None:
    """Write the task's error as one event carrying its traceback."""
    _write({
        "level": "error",
        "logger": "task",
        "event": "Task failed with exception",
        "error_detail": error_detail(exc),
    })
