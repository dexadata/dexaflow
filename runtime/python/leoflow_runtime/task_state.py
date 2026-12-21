"""The task state store, ``context["task_state_store"]`` (ADR 0124, #2854).

Airflow 3.3 gives a running task a small JSON key/value store scoped to its
task instance: it survives the task's retries and is wiped when the task
instance is cleared. The Task SDK's ``ResumableJobMixin`` keeps the id of the
external job it submitted there and reattaches to it on the next try.

The runtime has no channel to the control plane. The agent listens on a Unix
socket, named by ``DEXAFLOW_TASK_STATE_SOCKET``, and forwards each request with
the attempt's credential. One JSON line goes each way per request.
"""

import json
import logging
import os
import socket
from datetime import timedelta

SOCKET_ENV = "DEXAFLOW_TASK_STATE_SOCKET"

# Airflow's default [state_store] max_value_storage_bytes. The control plane
# refuses a larger value; the runtime says so before sending it.
MAX_VALUE_BYTES = 65535

# A forwarded call takes at most 30 s in the agent; this leaves it room.
_TIMEOUT_SECONDS = 45.0

log = logging.getLogger("airflow.task")


class TaskStateStoreError(RuntimeError):
    """A task state request the control plane refused or could not serve."""


def _never_expire():
    try:
        from airflow.sdk.execution_time.context import NEVER_EXPIRE
    except ImportError:
        return timedelta.max
    return NEVER_EXPIRE


class TaskStateStore:
    """The Task SDK's ``TaskStateStoreAccessor`` methods, served through the
    agent. Values are JSON (``str``, ``int``, ``float``, ``bool``, ``list``,
    ``dict``); ``None`` cannot be stored."""

    def __init__(self, path: str) -> None:
        self._path = path
        self._unserved_warned = False

    def __repr__(self) -> str:
        return "<TaskStateStore>"

    def _call(self, request: dict) -> dict | None:
        """Sends one request and returns the answer, or None when the control
        plane serves no state store (an older release), as before ADR 0124."""
        line = json.dumps(request, separators=(",", ":")).encode() + b"\n"
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as s:
            s.settimeout(_TIMEOUT_SECONDS)
            s.connect(self._path)
            s.sendall(line)
            buf = b""
            while not buf.endswith(b"\n"):
                chunk = s.recv(65536)
                if not chunk:
                    break
                buf += chunk
        if not buf:
            raise TaskStateStoreError("the agent closed the task state connection unanswered")
        resp = json.loads(buf)
        if resp.get("ok"):
            return resp
        if resp.get("code") == "unimplemented":
            if not self._unserved_warned:
                self._unserved_warned = True
                log.warning("the control plane serves no task state store; values are not kept")
            return None
        raise TaskStateStoreError(
            f"task state {request.get('op')} failed: {resp.get('code')}: {resp.get('error')}")

    def get(self, key: str, default=None):
        """Return the stored value, or ``default`` if the key does not exist."""
        resp = self._call({"op": "get", "key": key})
        if resp is None or not resp.get("found"):
            return default
        return resp.get("value")

    def set(self, key: str, value, *, retention: timedelta | None = None) -> None:
        """Write or overwrite the value for ``key``. ``retention`` is a
        ``timedelta``, ``NEVER_EXPIRE``, or ``None`` for the default
        (``retention.task_state_store_days``, 30 days)."""
        if value is None:
            raise ValueError("Cannot set value as None")
        request = {"op": "set", "key": key, "value": value}
        if retention is not None:
            if retention == _never_expire():
                request["never_expire"] = True
            else:
                seconds = int(retention.total_seconds())
                if seconds <= 0:
                    raise ValueError("retention must be positive")
                request["retention_seconds"] = seconds
        size = len(json.dumps(value))
        if size > MAX_VALUE_BYTES:
            raise ValueError(
                f"Task store value for key {key!r} is {size} bytes, more than the "
                f"{MAX_VALUE_BYTES} bytes Dexaflow keeps")
        self._call(request)

    def delete(self, key: str) -> None:
        """Delete a single key. No-op if the key does not exist."""
        self._call({"op": "delete", "key": key})

    def clear(self) -> None:
        """Delete all keys for this task instance."""
        self._call({"op": "clear"})


def from_env():
    """The store when the agent offers one, else None (the key stays out of the
    context, as before ADR 0124)."""
    path = os.environ.get(SOCKET_ENV, "")
    return TaskStateStore(path) if path else None
