"""Dexaflow authoring primitives, available to a ``dag.py`` at RUN time (#17).

This is the twin of ``parser/leoflow_parser/_shim/dexaflow``. The two exist for
opposite halves of a DAG's life and must export the same public names:

* the parser shim is on ``sys.path`` only while the compiler parses, is
  dependency-free by ADR 0024, and derives from the parser's own ``airflow``
  shim;
* this one ships in the task image and the Lite per-DAG venv, and derives from
  the real Task SDK.

A ``dag.py`` is not a compile-time-only artifact: ``runner.py`` re-imports the
module for every ``python`` task, so every top-level import in the user's DAG
runs again inside the task pod. Without this package the hybrid shape we
document, ``from dexaflow import dbt_group`` over a ``dag.py`` with Python
tasks around the group (ADR 0043), compiled green and then died on its own
first line with ``ModuleNotFoundError``, in Lite and in Pro alike. DAGs written
before the rename import the same names as ``leoflow``, a re-export of this
package.

Deriving from the real ``BaseOperator`` is load-bearing, not tidiness:
``pull >> models`` dispatches to the *real* operator's ``__rshift__``, so a
bare stub with its own ``__rshift__`` would never be consulted.
"""
from __future__ import annotations

from airflow.sdk.bases.operator import BaseOperator


class _DbtGroup(BaseOperator):
    """Placeholder for a dbt project embedded as a task group. It registers into
    the active DAG and participates in ``>>`` wiring like any task; the Go
    compiler expands it into one task per dbt node, namespaced under the group
    name, so this object itself is never scheduled."""

    __leoflow_dbt_group__ = True

    def execute(self, context):  # noqa: ARG002 - the SDK passes it; we never use it
        raise RuntimeError(
            "dexaflow: dbt_group is expanded at compile time into one task per dbt "
            "model; this placeholder should never execute. Reaching it means the "
            "compiled DAG was not produced by `dexaflow compile`."
        )


def dbt_group(name: str) -> _DbtGroup:
    """Embed a dbt project (configured under ``dexaflow.yaml`` ``dbt_groups: <name>``)
    as a task group. Returns the placeholder operator for ``>>`` wiring; its
    ``task_id`` is the group name."""
    return _DbtGroup(task_id=name)


class _Remote(BaseOperator):
    """A Dexa Engine remote task (ADR 0130). The compiler reads its arguments
    from the parser's twin; in the task pod this object only registers into the
    DAG and wires like a task, since the engine runtime, not Python, runs it."""

    __dexaflow_remote__ = True

    def execute(self, context):  # noqa: ARG002 - the SDK passes it; we never use it
        raise RuntimeError(
            "dexaflow: a remote task runs on Dexa Engine, the native runtime; this "
            "Python object should never execute. Reaching it means the compiled DAG "
            "was not produced by `dexaflow compile`."
        )


def remote(task_id: str, *, connection: str = "", sql: str | None = None,
           http: dict | None = None, job: dict | None = None, poll_interval=None,
           max_poll_interval=None, timeout=None, cancel_on_stop: bool | None = None,
           attach=None, hold_pool_slot: bool = False, **kwargs) -> _Remote:
    """Place a remote task: exactly one of ``sql``, ``http`` or ``job`` submitted
    to the system of ``connection`` and followed from short pokes (ADR 0130). The
    compiler checks the arguments; at run time they are accepted unchanged so a
    ``dag.py`` that compiled also imports in the task pod."""
    del connection, sql, http, job, poll_interval, max_poll_interval, timeout, cancel_on_stop
    del attach, hold_pool_slot
    return _Remote(task_id=task_id, **kwargs)
