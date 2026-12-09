"""Resume a retried dbt group from where the attempt before stopped (#569, ADR 0112).

A fused dbt group (granularity level or folder) runs one ``dbt build --select
<members>``. Rebuilding the whole group on a retry redoes every model that had
already succeeded, so the compile wraps that command in::

    python -m leoflow_runtime --dbt-resume dbt build --select ... [flags]

Each attempt keeps dbt's ``run_results.json`` and a small marker under a
directory that outlives the attempt: the run's staging volume on Kubernetes
(``LEOFLOW_STAGING_DIR``, opt in), or the per-run directory the Lite executor
names (``LEOFLOW_DBT_RESUME_DIR``). The next attempt runs ``dbt retry`` against
them, which re-runs only the nodes that failed or were skipped, only when all of
these hold:

* it is a retry (try number above 1) and the marker was written by the attempt
  right before it, under the same attempt budget: a clear restores the budget
  (``max_tries``), and a cleared task means "run this again", so it rebuilds;
* that attempt ran the same DAG version, so the project and the selection are
  the ones the results describe;
* that attempt failed and left its run results, from dbt 1.6 or later (the
  first with ``dbt retry``).

Anything else runs the full build. An attempt killed before dbt finished (out
of memory, evicted) writes no marker, so the next one rebuilds the group too.
"""

from __future__ import annotations

import contextlib
import json
import os
import re
import shutil
import signal
import subprocess
import sys
import tempfile

MARKER = "attempt.json"
RESULTS = "run_results.json"
# Flags a dbt retry takes from its own command line: dbt reads every other one
# (the selection, --defer and --state of a Slim CI build, --target) from the
# run results of the attempt it resumes.
_PASSTHROUGH = ("--project-dir", "--profiles-dir")


def _log(msg: str) -> None:
    print(f"dexaflow dbt resume: {msg}", file=sys.stderr, flush=True)


def _state_root() -> str:
    return (
        os.environ.get("LEOFLOW_STAGING_DIR")
        or os.environ.get("DEXAFLOW_STAGING_DIR")
        or os.environ.get("LEOFLOW_DBT_RESUME_DIR")
        or ""
    )


def _task_dir(root: str) -> str:
    task = os.environ.get("LEOFLOW_TASK_ID", "") or "task"
    return os.path.join(root, ".dexaflow-dbt", re.sub(r"[^A-Za-z0-9_.-]", "_", task))


def _env_int(name: str) -> int:
    try:
        return int(os.environ.get(name, "0"))
    except ValueError:
        return 0


def _flag(argv: list[str], name: str) -> str | None:
    for i, arg in enumerate(argv):
        if arg == name and i + 1 < len(argv):
            return argv[i + 1]
        if arg.startswith(name + "="):
            return arg.split("=", 1)[1]
    return None


def _dbt_version_at_least(version: str, want: tuple[int, int]) -> bool:
    parts = re.findall(r"\d+", version or "")
    if len(parts) < 2:
        return False
    return (int(parts[0]), int(parts[1])) >= want


def _load_json(path: str):
    try:
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    except (OSError, ValueError):
        return None


def _resume_reason(task_dir: str, try_number: int, max_tries: int, dag_version: str) -> str | None:
    """Return None when this attempt can resume, else why it cannot."""
    if try_number <= 1:
        return "first attempt"
    marker = _load_json(os.path.join(task_dir, MARKER))
    if not isinstance(marker, dict):
        return "the attempt before left no record (it may have been killed)"
    if marker.get("try_number") != try_number - 1:
        return "the record is not from the attempt right before this one"
    if marker.get("max_tries") != max_tries:
        return "the task was cleared, which runs it again from the start"
    if not dag_version or marker.get("dag_version") != dag_version:
        return "the attempt before ran another DAG version"
    if marker.get("exit_code") == 0:
        return "the attempt before succeeded"
    results = _load_json(os.path.join(task_dir, RESULTS))
    if not isinstance(results, dict) or not isinstance(results.get("results"), list):
        return "the attempt before left no run results"
    version = (results.get("metadata") or {}).get("dbt_version", "")
    if not _dbt_version_at_least(version, (1, 6)):
        return f"dbt {version or 'of unknown version'} has no dbt retry (1.6 or later)"
    return None


def _retry_command(argv: list[str], task_dir: str) -> list[str]:
    cmd = [argv[0], "retry", "--state", task_dir]
    for name in _PASSTHROUGH:
        value = _flag(argv, name)
        if value is not None:
            cmd += [name, value]
    return cmd


def _target_dir(argv: list[str]) -> str:
    target = os.environ.get("DBT_TARGET_PATH")
    if target:
        return target
    return os.path.join(_flag(argv, "--project-dir") or ".", "target")


def _run(cmd: list[str]) -> int:
    """Run dbt in the foreground, passing on the signals a stop sends."""
    proc = subprocess.Popen(cmd)  # noqa: S603 - the compiled dbt command
    forwarded = (signal.SIGTERM, signal.SIGINT)
    previous = {s: signal.getsignal(s) for s in forwarded}

    def forward(signum, _frame):
        proc.send_signal(signum)

    for s in forwarded:
        signal.signal(s, forward)
    try:
        return proc.wait()
    finally:
        for s, handler in previous.items():
            signal.signal(s, handler)


def _write_marker(task_dir: str, marker: dict) -> None:
    fd, tmp = tempfile.mkstemp(dir=task_dir, prefix=".attempt-")
    with os.fdopen(fd, "w", encoding="utf-8") as f:
        json.dump(marker, f)
    os.replace(tmp, os.path.join(task_dir, MARKER))


def _results_stamp(argv: list[str]) -> int | None:
    try:
        return os.stat(os.path.join(_target_dir(argv), RESULTS)).st_mtime_ns
    except OSError:
        return None


def _keep_results(argv: list[str], task_dir: str, before: int | None) -> None:
    src = os.path.join(_target_dir(argv), RESULTS)
    dst = os.path.join(task_dir, RESULTS)
    after = _results_stamp(argv)
    if after is not None and after != before:
        shutil.copyfile(src, dst + ".tmp")
        os.replace(dst + ".tmp", dst)
    else:
        # dbt stopped before writing results: the next attempt has nothing to
        # resume from, and must not resume from an older attempt's.
        with contextlib.suppress(FileNotFoundError):
            os.remove(dst)


def run_resumable(argv: list[str]) -> int:
    """Run the dbt command argv, or resume it with dbt retry; return dbt's code."""
    if not argv:
        _log("no dbt command given")
        return 2
    root = _state_root()
    if not root:
        _log("no staging volume, so a retry rebuilds the whole group")
        return _run(argv)
    task_dir = _task_dir(root)
    try_number = _env_int("LEOFLOW_TRY_NUMBER")
    max_tries = _env_int("LEOFLOW_MAX_TRIES")
    dag_version = os.environ.get("LEOFLOW_DAG_VERSION", "")
    try:
        os.makedirs(task_dir, mode=0o700, exist_ok=True)
    except OSError as exc:
        _log(f"cannot use {task_dir} ({exc}), so a retry rebuilds the whole group")
        return _run(argv)

    reason = _resume_reason(task_dir, try_number, max_tries, dag_version)
    if reason is None:
        cmd = _retry_command(argv, task_dir)
        _log(f"try {try_number}: resuming from the results of try {try_number - 1}")
    else:
        cmd = argv
        if try_number > 1:
            _log(f"try {try_number}: rebuilding the whole group, {reason}")
    # Drop the record before dbt starts, so an attempt killed midway leaves none.
    with contextlib.suppress(FileNotFoundError):
        os.remove(os.path.join(task_dir, MARKER))

    before = _results_stamp(argv)
    code = _run(cmd)
    if code == 0:
        shutil.rmtree(task_dir, ignore_errors=True)
        return 0
    try:
        _keep_results(argv, task_dir, before)
        _write_marker(
            task_dir,
            {
                "try_number": try_number,
                "max_tries": max_tries,
                "dag_version": dag_version,
                "exit_code": code,
            },
        )
    except OSError as exc:
        _log(f"could not keep this attempt's results ({exc}); a retry rebuilds the group")
    return code
