"""CLI entry point.

Modes:
  python -m leoflow_runtime <module:callable>      # run a @task / Python entrypoint
  python -m leoflow_runtime --operator <class>     # run a captured Airflow operator
                                                   # (args from LEOFLOW_OPERATOR_ARGS JSON)
  python -m leoflow_runtime --bash <command>       # render {{ }} with the run context,
                                                   # then exec bash -c in place (#382)
  python -m leoflow_runtime --bash-output <module> # pass a bash task's last line of
                                                   # output through its output_processor
  python -m leoflow_runtime --dag-callback <on_failure|on_success> <module>
                                                   # a DAG-level callback, once per
                                                   # settled run (ADR 0113)
  python -m leoflow_runtime --dbt-resume dbt build ...
                                                   # a fused dbt group; a retry resumes
                                                   # with dbt retry (#569)
"""

from __future__ import annotations

import json
import os
import sys
import tempfile

from leoflow_runtime import log_events
from leoflow_runtime.runner import run, run_bash, run_bash_output, run_operator


def _dbt_profiles_dir() -> str:
    """Directory the generated dbt profiles.yml is written to.

    Defense in depth (#882): NEVER fall back to os.getcwd(). In Lite the CWD is the
    dbt project in the user's working tree, and profiles.yml carries the connection
    secret in clear — writing it there clobbers the repo's versioned file, a git-add
    from leaking a credential. When DBT_PROFILES_DIR is unset, use a private scratch
    dir instead. In practice the Lite executor and the pod base image both set
    DBT_PROFILES_DIR; this guards any path that forgot to.
    """
    d = os.environ.get("DBT_PROFILES_DIR")
    if not d:
        d = tempfile.mkdtemp(prefix="leoflow-dbt-")
    # 0700 so the dir holding profiles.yml (which carries the secret) is not
    # world-listable — mkdtemp is already 0700, but an env-provided dir (the pod's
    # /tmp/leoflow/dbt, created fresh) would otherwise inherit the umask (~0755).
    os.makedirs(d, mode=0o700, exist_ok=True)
    try:
        os.chmod(d, 0o700)  # tighten even if it pre-existed / umask widened it
    except OSError:
        pass
    return d


def main(argv: list[str] | None = None) -> int:
    """Dispatch to the entrypoint runner, the generic operator executor, or bash.

    When the agent asks for structured log events (#2754), logging records go
    to the task log as events and a task that raises ends as one error event
    with its traceback and exit code 1, instead of the interpreter's traceback
    printed line by line to stderr.
    """
    log_events.install()
    if not log_events.enabled():
        return _dispatch(sys.argv[1:] if argv is None else argv)
    try:
        return _dispatch(sys.argv[1:] if argv is None else argv)
    except Exception as exc:  # noqa: BLE001 (every task error ends here)
        log_events.task_failed(exc)
        return 1


def _dispatch(args: list[str]) -> int:
    """Run the mode args name and return the process exit code."""
    if len(args) == 2 and args[0] == "--bash":
        # Render the command with the run context, then exec bash in place (#382).
        run_bash(args[1])
        return 0
    if len(args) == 2 and args[0] == "--bash-output":
        # A bash task's output_processor, after its command succeeded (#2996).
        run_bash_output(args[1])
        return 0
    if args and args[0] == "--dbt-profile" and len(args) in (3, 4):
        # Generate profiles.yml from the delivered managed connection (ADR 0043),
        # so a dbt task needs no credential baked into the image. An optional 4th
        # arg overrides the dbt target schema.
        from leoflow_runtime.dbt import write_dbt_profile

        profiles_dir = _dbt_profiles_dir()
        schema = args[3] if len(args) == 4 else None
        write_dbt_profile(args[1], args[2], profiles_dir, schema=schema)
        return 0
    if args and args[0] == "--dbt-default-duckdb" and len(args) in (2, 3):
        # Zero-config local warehouse (Lite): write a default duckdb profiles.yml when
        # a dbt group has no managed connection. Optional 3rd arg is the DB file path.
        from leoflow_runtime.dbt import write_dbt_default_duckdb

        profiles_dir = _dbt_profiles_dir()
        db_path = args[2] if len(args) == 3 else ""
        write_dbt_default_duckdb(args[1], profiles_dir, db_path)
        return 0
    if len(args) >= 2 and args[0] == "--dbt-resume":
        # A fused dbt group's build: a retry resumes it with dbt retry (#569).
        from leoflow_runtime.dbt_resume import run_resumable

        return run_resumable(args[1:])
    if len(args) == 3 and args[0] == "--dag-callback":
        from leoflow_runtime.dag_callback import REASONS, run_dag_callback

        if args[1] not in REASONS:
            print(f"unknown DAG callback {args[1]!r}: want on_failure or on_success",
                  file=sys.stderr)
            return 2
        return run_dag_callback(args[1], args[2])
    if len(args) == 2 and args[0] == "--operator":
        raw = os.environ.get("LEOFLOW_OPERATOR_ARGS", "{}")
        try:
            operator_args = json.loads(raw)
        except (TypeError, ValueError) as exc:
            print(f"invalid LEOFLOW_OPERATOR_ARGS JSON: {exc}", file=sys.stderr)
            return 2
        run_operator(args[1], operator_args)
        return 0
    if len(args) == 1 and not args[0].startswith("--"):
        run(args[0])
        return 0
    print(
        "usage: python -m leoflow_runtime <module:callable>\n"
        "   or: python -m leoflow_runtime --operator <dotted.class>",
        file=sys.stderr,
    )
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
