"""Dexaflow authoring primitives available to a ``dag.py`` at parse time (ADR 0043,
ADR 0126).

Only structure is recorded here; the heavy config (project, granularity,
connection) lives in ``dexaflow.yaml`` and is resolved by the Go compiler after
parsing. A ``dag.py`` is never executed at runtime, so these stubs exist solely
for the parser/shim.
"""
from __future__ import annotations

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


class _Stream(BaseOperator):
    """Placeholder for a stream declared under ``dexaflow.yaml`` ``streams:`` (ADR
    0126). It registers into the active DAG and takes part in ``>>`` wiring; the
    compiler maps it to a ``stream_group`` task that the Go compiler replaces with
    the stream's plan, data and commit tasks, in a task group named after it."""

    __dexaflow_stream__ = True

    def __init__(self, name: str, **kwargs):
        super().__init__(task_id=name, **kwargs)
        self.stream_name = name


def stream(name: str) -> _Stream:
    """Place the stream ``name`` (configured under ``dexaflow.yaml`` ``streams:
    <name>``) in this DAG. Returns the placeholder operator for ``>>`` wiring;
    its ``task_id`` is the stream name."""
    return _Stream(name=name)
