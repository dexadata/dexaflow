"""Shim of the pre-3 `airflow.utils.task_group` module: the same TaskGroup as
`airflow.sdk` (#2338)."""
from airflow._core import TaskGroup, task_group

__all__ = ["TaskGroup", "task_group"]
