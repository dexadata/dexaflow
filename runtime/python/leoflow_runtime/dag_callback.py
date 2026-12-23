"""Run a DAG's on_failure_callback or on_success_callback (ADR 0113).

The control plane runs a DAG-level callback once, when a run settles, as the
run's callback attempt: ``python -m leoflow_runtime --dag-callback <kind>
<module>``. The runtime imports the DAG module, finds the DAG by the run's
dag_id and calls every callable with the context Airflow 3.2 builds in
``DagRun.execute_dag_callbacks``:

- with a relevant task instance (the failed one that ended last for a failed
  run, the succeeded one that ended last for a successful run), the task
  context built for that task instance, plus ``reason``;
- without one, only ``dag``, ``run_id`` and ``reason``.

The agent delivers the relevant task instance as LEOFLOW_DAG_CALLBACK_TI (JSON)
and the run's end as LEOFLOW_RUN_END_DATE. A callable that raises does not stop
the others; the attempt then exits 1 and the errors are its failure reason.
"""

from __future__ import annotations

import json
import os
import sys
import traceback

from leoflow_runtime import runner

# The reason Airflow adds to a DAG callback's context, by callback kind.
REASONS = {"on_failure": "task_failure", "on_success": "success"}


class _CallbackTaskInstance(runner._StandaloneTaskInstance):
    """The relevant task instance of a DAG callback: the identity, try, state
    and times of the task instance the control plane picked, and an XCom pull
    that reads every task of the run, that task included."""

    def __init__(self, task, relevant: dict) -> None:
        super().__init__(task)
        self.map_index = _int(relevant.get("map_index"), -1)
        # The control plane sends the task's attempt budget; Airflow's
        # max_tries is the retries on top of the first try.
        self.max_tries = max(_int(relevant.get("max_tries"), self.try_number) - 1, 0)
        self.state = relevant.get("state") or self.state
        self.start_date = runner._parse_dt(relevant.get("start_date"))
        self.end_date = runner._parse_dt(relevant.get("end_date"))
        self.duration = None
        if self.start_date is not None and self.end_date is not None:
            self.duration = (self.end_date - self.start_date).total_seconds()
        # The task's value was pushed by its own attempt, which has ended.
        self._reader_id = None


def _int(value, default: int) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def _relevant_task_instance() -> dict | None:
    raw = os.environ.get("LEOFLOW_DAG_CALLBACK_TI")
    if not raw:
        return None
    try:
        decoded = json.loads(raw)
    except (TypeError, ValueError):
        return None
    return decoded if isinstance(decoded, dict) and decoded.get("task_id") else None


def _find_dag(module_name: str, dag_id: str):
    for dag in runner._import_dags(module_name):
        if getattr(dag, "dag_id", None) == dag_id:
            return dag
    return None


def build_context(dag, kind: str) -> dict:
    """The context Airflow 3.2 hands the DAG's ``kind`` callback."""
    reason = REASONS[kind]
    run_id = os.environ.get("LEOFLOW_RUN_ID", "")
    relevant = _relevant_task_instance()
    if relevant is None:
        return {"dag": dag, "run_id": run_id, "reason": reason}
    # The task context is the relevant task instance's: its id and try.
    os.environ["LEOFLOW_TASK_ID"] = str(relevant["task_id"])
    os.environ["LEOFLOW_TRY_NUMBER"] = str(_int(relevant.get("try_number"), 1))
    task = dag.task_dict.get(relevant["task_id"])
    ti = _CallbackTaskInstance(task, relevant)
    context = runner._operator_context(task, ti=ti)
    context["dag"] = dag
    end = runner._parse_dt(os.environ.get("LEOFLOW_RUN_END_DATE"))
    context["dag_run"].end_date = end
    context["reason"] = reason
    # A DAG callback has no task state store of its own; the relevant task's
    # is its task's, not the callback's (ADR 0124).
    context.pop("task_state_store", None)
    return context


def _report(kind: str, callback, exc: BaseException) -> str:
    name = getattr(callback, "__qualname__", None) or repr(callback)
    line = f"DAG {kind}_callback {name} raised {type(exc).__name__}: {exc}"
    print(f"ERROR: {line}", file=sys.stderr, flush=True)
    traceback.print_exception(exc, file=sys.stderr)
    sys.stderr.flush()
    path = os.environ.get(runner.CALLBACK_ERROR_PATH_ENV)
    if path:
        try:
            with open(path, "a", encoding="utf-8") as fh:
                fh.write(line.replace("\n", " ")[:500] + "\n")
        except OSError as werr:
            runner._lifecycle(f"could not record the callback error for the agent: {werr}")
    return line


def _fail(message: str) -> int:
    print(f"ERROR: {message}", file=sys.stderr, flush=True)
    return 1


def run_dag_callback(kind: str, module_name: str) -> int:
    """Run the DAG's ``kind`` callback ("on_failure" or "on_success") from
    module_name and return the process exit code: 0 when every callable
    returned, 1 when the DAG cannot be loaded, declares no such callback, or a
    callable raised."""
    if kind not in REASONS:
        return _fail(f"unknown DAG callback {kind!r}: want on_failure or on_success")
    dag_id = os.environ.get("LEOFLOW_DAG_ID", "")
    runner._lifecycle(f"running the DAG {kind}_callback of {dag_id}")
    try:
        dag = _find_dag(module_name, dag_id)
    except Exception as exc:  # noqa: BLE001 (any import error fails the attempt with its reason)
        traceback.print_exception(exc, file=sys.stderr)
        return _fail(f"importing {module_name} raised {type(exc).__name__}: {exc}")
    if dag is None:
        return _fail(f"no DAG {dag_id!r} in module {module_name}")
    callbacks = runner._normalize_callbacks(getattr(dag, f"{kind}_callback", None))
    if not callbacks:
        return _fail(f"DAG {dag_id!r} declares no {kind}_callback")
    context = build_context(dag, kind)
    failed = 0
    for callback in callbacks:
        try:
            callback(context)
        except Exception as exc:  # noqa: BLE001 (one failing callable must not stop the others)
            _report(kind, callback, exc)
            failed += 1
    if failed:
        return _fail(f"{failed} of {len(callbacks)} DAG {kind}_callback callables raised")
    runner._lifecycle(f"DAG {kind}_callback done")
    return 0
