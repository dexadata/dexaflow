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
        except Exception:  # noqa: BLE001 — logging must never fail the task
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


def task_failed(exc: BaseException) -> None:
    """Write the task's error as one event carrying its traceback."""
    _write({
        "level": "error",
        "logger": "task",
        "event": "Task failed with exception",
        "error_detail": error_detail(exc),
    })
