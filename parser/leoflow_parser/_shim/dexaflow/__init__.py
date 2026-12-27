"""Dexaflow authoring primitives available to a ``dag.py`` at parse time (ADR 0043,
ADR 0130).

Only structure is recorded here; the heavy config (project, granularity,
connection) lives in ``dexaflow.yaml`` and is resolved by the Go compiler after
parsing. A ``dag.py`` is never executed at runtime, so these stubs exist solely
for the parser/shim.
"""
from __future__ import annotations

import json

from airflow._core import BaseOperator


class _DbtGroup(BaseOperator):
    """Placeholder for a dbt project embedded as a task group. It registers into
    the active DAG and participates in ``>>`` wiring like any task; the compiler
    maps it to a ``dbt_group`` task that the Go compiler later expands into one
    task per dbt node, namespaced under the group name."""

    __leoflow_dbt_group__ = True


def dbt_group(name: str) -> _DbtGroup:
    """Embed a dbt project (configured under ``dexaflow.yaml`` ``dbt_groups: <name>``)
    as a task group. Returns the placeholder operator for ``>>`` wiring; its
    ``task_id`` is the group name."""
    return _DbtGroup(task_id=name)


_ACTIONS = ("sql", "http", "job")


def _seconds(name: str, value):
    """A duration in whole seconds: an int or a timedelta. None stays unset."""
    if value is None:
        return None
    if hasattr(value, "total_seconds"):
        value = value.total_seconds()
        if value != int(value):
            raise ValueError(f"remote(): {name} must be a whole number of seconds")
        return int(value)
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f"remote(): {name} must be a whole number of seconds or a timedelta")
    return value


def _http_spec(http) -> dict:
    if not isinstance(http, dict):
        raise TypeError(
            "remote(): http must be a dict with endpoint and optional method, headers, body")
    spec = dict(http)
    body = spec.get("body")
    if isinstance(body, (dict, list)):
        # A structured body is sent as JSON, compact so dag.json stays stable.
        spec["body"] = json.dumps(body, separators=(",", ":"))
    return spec


def _remote_spec(connection, sql, http, job, poll_interval, max_poll_interval, timeout,
                 cancel_on_stop, attach, hold_pool_slot) -> dict:
    if not isinstance(connection, str) or not connection:
        raise ValueError("remote(): connection must name a managed connection")
    actions = zip(_ACTIONS, (sql, http, job), strict=True)
    given = [name for name, value in actions if value is not None]
    if len(given) != 1:
        raise ValueError("remote(): pass exactly one of sql, http or job")
    spec: dict = {"conn_id": connection}
    if sql is not None:
        if not isinstance(sql, str):
            raise TypeError("remote(): sql must be a string")
        spec["sql"] = sql
    if http is not None:
        spec["http"] = _http_spec(http)
    if job is not None:
        if not isinstance(job, dict):
            raise TypeError("remote(): job must be a dict of the connector's parameters")
        spec["job"] = job
    for key, name, value in (("poll_interval_seconds", "poll_interval", poll_interval),
                             ("max_poll_interval_seconds", "max_poll_interval", max_poll_interval),
                             ("timeout_seconds", "timeout", timeout),
                             ("attach_seconds", "attach", attach)):
        seconds = _seconds(name, value)
        if seconds is not None:
            spec[key] = seconds
    if cancel_on_stop is not None:
        if not isinstance(cancel_on_stop, bool):
            raise TypeError("remote(): cancel_on_stop must be a bool")
        spec["cancel_on_stop"] = cancel_on_stop
    if not isinstance(hold_pool_slot, bool):
        raise TypeError("remote(): hold_pool_slot must be a bool")
    if hold_pool_slot:
        spec["hold_pool_slot"] = True
    return spec


class _Remote(BaseOperator):
    """A Dexa Engine remote task (ADR 0130): it submits a statement, an HTTP
    request or a job to the system of ``connection`` and follows it from short
    pokes, holding no pod while the work runs. The compiler maps it to a task of
    type ``remote``; scheduling arguments (retries, pool, ...) work as on any
    task."""

    __dexaflow_remote__ = True

    def __init__(self, task_id: str, *, remote_spec: dict, **kwargs):
        super().__init__(task_id=task_id, **kwargs)
        self.remote_spec = remote_spec


def remote(task_id: str, *, connection: str = "", sql: str | None = None,
           http: dict | None = None, job: dict | None = None, poll_interval=None,
           max_poll_interval=None, timeout=None, cancel_on_stop: bool | None = None,
           attach=None, hold_pool_slot: bool = False, **kwargs) -> _Remote:
    """Place a remote task: exactly one of ``sql`` (a statement), ``http`` (a dict
    with ``endpoint``, a path under the connection's host, and optional
    ``method``, ``headers`` and ``body``) or ``job`` (the connector's
    parameters). ``poll_interval`` and ``max_poll_interval`` (seconds or a
    timedelta) set the wait between pokes, which doubles up to the max;
    ``timeout`` bounds the job's run from its first submit (one day when
    unset). ``attach`` (seconds or a timedelta) is how long the first pod
    follows the job before it detaches, two minutes when unset and 0 to detach
    at once; ``hold_pool_slot`` keeps the pool slot while the task waits.
    Experimental: the compiler and the server refuse it unless the engine is
    enabled."""
    spec = _remote_spec(connection, sql, http, job, poll_interval, max_poll_interval, timeout,
                        cancel_on_stop, attach, hold_pool_slot)
    return _Remote(task_id, remote_spec=spec, **kwargs)
