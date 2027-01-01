"""The in-pod branch decision (ADR 0064 D1).

A branch or short-circuit task runs like any python task. Its result is then
read as Airflow reads it: a branch task's result names the task ids to follow,
a short-circuit task's result is a condition. The decision is written to the
file the agent names in ``LEOFLOW_BRANCH_PATH``; the agent reports it with the
task's success, and the control plane checks it again before storing it.
"""

from __future__ import annotations

import json
import os
from collections.abc import Iterable

BRANCH_KIND_ENV = "LEOFLOW_BRANCH_KIND"
BRANCH_PATH_ENV = "LEOFLOW_BRANCH_PATH"
BRANCH_TASK_IDS_ENV = "LEOFLOW_BRANCH_TASK_IDS"
BRANCH_DOWNSTREAM_ENV = "LEOFLOW_BRANCH_DOWNSTREAM"
BRANCH_GROUPS_ENV = "LEOFLOW_BRANCH_GROUPS"
BRANCH_ANCESTORS_ENV = "LEOFLOW_BRANCH_ANCESTORS"

# The XCom key Airflow's SkipMixin pushes the decision under. Display only: the
# XCom tab shows it as Airflow does, and nothing reads it back.
SKIPMIXIN_KEY = "skipmixin_key"


class BranchDecisionError(RuntimeError):
    """A branch callable returned something Airflow refuses. The task fails and
    takes a retry, as on Airflow."""


def normalise(result, dag_task_ids: set[str],
              groups: dict[str, list[str]] | None = None) -> list[str]:
    """Normalise a branch callable's result with Airflow's rules: a ``str`` is
    one id, an iterable of ``str`` is a set of ids, ``None`` is none. A task
    group id stands for the group's root tasks (#2349), as Airflow expands it.
    Anything else, a member that is not a ``str`` or an id the DAG does not
    declare is refused. The ids come back sorted."""
    if isinstance(result, str):
        ids = {result}
    elif result is None:
        ids = set()
    elif isinstance(result, Iterable):
        ids = set(result)
        wrong = sorted((repr(i), type(i).__name__) for i in ids if not isinstance(i, str))
        if wrong:
            raise BranchDecisionError(
                "'branch_task_ids' expected all task IDs are strings. "
                f"Invalid tasks found: {wrong}.")
    else:
        raise BranchDecisionError(
            "'branch_task_ids' must be either None, a task ID, or an Iterable of IDs, "
            f"but got {type(result).__name__!r}.")
    if groups:
        expanded = set()
        for i in ids:
            expanded.update(groups[i] if i in groups else (i,))
        ids = expanded
    unknown = sorted(ids - dag_task_ids)
    if unknown:
        raise BranchDecisionError(
            f"'branch_task_ids' must contain only valid task_ids. Invalid tasks found: {unknown}.")
    return sorted(ids)


def _ids(env: str) -> list[str]:
    raw = os.environ.get(env)
    return json.loads(raw) if raw else []


def _groups() -> dict[str, list[str]]:
    raw = os.environ.get(BRANCH_GROUPS_ENV)
    return json.loads(raw) if raw else {}


def record(result, pushed: dict, log) -> bool:
    """Write the decision of a branch or short-circuit task, when the agent asked
    for one, and add the skipmixin_key XCom to ``pushed``. Returns True when the
    decision skips at least one downstream task (so the caller omits
    ``return_value``, matching Airflow 3.3). A plain task, or an agent that set
    no path, writes nothing and returns False."""
    kind = os.environ.get(BRANCH_KIND_ENV)
    path = os.environ.get(BRANCH_PATH_ENV)
    if not kind or not path:
        return False
    children = _ids(BRANCH_DOWNSTREAM_ENV)
    skipped = False
    if kind == "short_circuit":
        falsy = not bool(result)
        decision = {"short_circuit_falsy": falsy}
        log(f"short-circuit condition is {'falsy' if falsy else 'truthy'}")
        if falsy and children:
            pushed[SKIPMIXIN_KEY] = {"skipped": children}
            skipped = True
    elif kind == "branch":
        follow = normalise(result, set(_ids(BRANCH_TASK_IDS_ENV)), _groups())
        ancestors = set(_ids(BRANCH_ANCESTORS_ENV))
        for task_id in follow:
            if task_id not in children:
                log(f"branch chose {task_id!r}, which is not a direct downstream task: "
                    "it selects only what lies below it")
        decision = {"follow_task_ids": follow}
        log(f"branch follows {follow}")
        if any(task_id in ancestors for task_id in follow):
            followed = list(children)
        else:
            followed = [c for c in children if c in follow]
        if children:
            pushed[SKIPMIXIN_KEY] = {"followed": followed}
            skipped = len(followed) < len(children)
    else:
        raise BranchDecisionError(f"unknown branch kind {kind!r}")
    with open(path, "w", encoding="utf-8") as fh:
        json.dump(decision, fh)
    return skipped
