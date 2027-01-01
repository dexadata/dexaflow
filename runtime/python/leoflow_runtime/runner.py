"""Run a user task callable and capture its return value."""

from __future__ import annotations

import contextlib
import contextvars
import importlib
import importlib.util
import inspect
import json
import os
import shlex
import signal
import socket
import sys
import threading
import traceback
from collections.abc import Mapping
from datetime import datetime, timedelta, timezone

from leoflow_runtime import branch, log_events, task_state
from leoflow_runtime._paths import USER_DIRS, user_module_file
from leoflow_runtime.xcom import input_names as xcom_input_names
from leoflow_runtime.xcom import read_raw as read_xcom_raw

# Lifecycle messages are prefixed so the user can distinguish runtime-emitted
# lines from their own print(). They go to stdout (not stderr) on purpose:
# stderr maps to log level=error in the UI, which would visually scream on
# every successful run.
_LIFECYCLE_PREFIX = "[dexaflow]"


def _lifecycle(msg: str) -> None:
    """Emit a one-line lifecycle event the user sees in the UI log panel."""
    print(f"{_LIFECYCLE_PREFIX} {msg}", flush=True)


# NOTE: an earlier iteration wrapped the runtime lifecycle in
# ``::group::Pre task execution`` / ``::group::Post task execution`` markers
# the Airflow 3.2 SPA's log viewer recognizes as drill-down sections. In
# practice the SPA renders our markers as <details open={hash-only}> elements
# that default to COLLAPSED (no hash → open=false) and the controlled-component
# toggle does not respond to clicks, so users could not expand the groups to
# see their print() / lifecycle output. The net effect was the OPPOSITE of the
# intent: lifecycle info was hidden by default with no reliable way to reveal
# it. Until the SPA-side toggle bug is addressed, we emit lifecycle lines flat
# Airflow's standard "no groups → everything visible" layout. The Pre/Post
# drill-down can be reintroduced once the SPA renders them correctly.

DEFAULT_RETURN_VALUE_PATH = "/tmp/leoflow_return_value.json"  # noqa: S108


def _current_context(context: dict):
    """Make ``context`` what ``get_current_context()`` returns while the user's
    code runs, as Airflow's task runner does around ``execute`` (#2480). Without
    the Task SDK (a bare runtime) there is nothing to set."""
    try:
        from airflow.sdk.execution_time.context import set_current_context
    except ImportError:
        return contextlib.nullcontext(context)
    return set_current_context(context)


class TaskTerminated(BaseException):
    """The agent stopped the task with SIGTERM while its operator ran (#2854).

    A BaseException, as Airflow's AirflowTaskTerminated is: the handler raises
    it from whatever frame execute is in, and an ``except Exception`` in a
    polling loop or a retry wrapper must not swallow the stop."""


@contextlib.contextmanager
def _on_kill_at_sigterm(op, class_name: str):
    """While the operator's execute runs, answer SIGTERM as Airflow's task
    runner does (#2854): call the operator's on_kill once, so a job it started
    elsewhere (a BigQuery job, a Dataproc batch, a pod) is cancelled, then fail
    the attempt with TaskTerminated. The agent sends SIGTERM when it stops the
    task (pod deletion or preemption, execution_timeout, mark failed, a clear)
    and kills the process group once its grace has passed.

    Only the process that installed the handler acts on it: a child forked
    from it (multiprocessing) inherits the handler and must not run on_kill
    again. Outside the main thread no handler can be installed, and the task
    keeps the default (immediate) end."""
    if threading.current_thread() is not threading.main_thread():
        yield
        return
    pid = os.getpid()
    fired = False

    def _handler(signum, _frame):
        nonlocal fired
        if os.getpid() != pid:
            # A forked child (multiprocessing, os.fork) inherited this handler.
            # It must end on SIGTERM as it would have without it, so that
            # pool.terminate() and Process.terminate() still work.
            signal.signal(signal.SIGTERM, signal.SIG_DFL)
            os.kill(os.getpid(), signal.SIGTERM)
            return
        if fired:
            return
        fired = True
        _lifecycle(f"received SIGTERM: stopping {class_name}, calling on_kill()")
        on_kill = getattr(op, "on_kill", None)
        if callable(on_kill):
            try:
                on_kill()
            except Exception as exc:  # noqa: BLE001 (the attempt fails either way)
                _lifecycle(f"on_kill() failed: {type(exc).__name__}: {exc}")
        raise TaskTerminated(f"{class_name} was stopped by SIGTERM")

    previous = signal.signal(signal.SIGTERM, _handler)
    try:
        yield
    finally:
        signal.signal(signal.SIGTERM, previous)


def _run_execute(op, context: dict):
    """Run ``op.execute(context)`` as the Task SDK's task runner does (#2853).

    The Task SDK wraps every operator's execute in ExecutorSafeguard, which
    checks that the task runner started it: called bare it logs "execute cannot
    be called outside of the Task Runner!", and an operator built with
    allow_nested_operators=False raises instead of running. Like the runner,
    set the safeguard's tracker to the operator in a copy of the current
    contextvars context, so the change does not outlive the call. Without the
    Task SDK there is no safeguard to satisfy."""
    try:
        from airflow.sdk.bases.operator import ExecutorSafeguard
    except ImportError:
        return op.execute(context)
    ctx = contextvars.copy_context()
    ctx.run(ExecutorSafeguard.tracker.set, op)
    return ctx.run(op.execute, context)


def _load_call_args() -> dict:
    """Decode LEOFLOW_CALL_ARGS_JSON, the compile-time TaskFlow literals (#115).

    The parser captures literal call args of a ``@task`` invocation
    (``shard(n=0)`` → ``{"n": 0}``) and the agent stamps the result as the
    LEOFLOW_CALL_ARGS_JSON env var. Malformed JSON is silently dropped: the
    parser's contract is to emit valid JSON, and dying with a JSON error the
    user did not write would be worse than running with the function's
    defaults. The env name is call_args (not params) to leave Airflow's
    DAG-run params term free for a future feature (#148).
    """
    raw = os.environ.get("LEOFLOW_CALL_ARGS_JSON", "")
    if not raw:
        return {}
    try:
        decoded = json.loads(raw)
    except (TypeError, ValueError):
        return {}
    return decoded if isinstance(decoded, dict) else {}


def _resolve_kwargs(fn, context: dict, call_args: dict | None = None) -> dict:
    """Resolve each of fn's parameters from compile-time literals, upstream XCom, and
    the run context, so a TaskFlow @task gets the same context a captured operator does.

    Injection paths, by precedence (highest first):

    - **LEOFLOW_XCOM_<PARAM>**: an upstream task's ``return_value`` (the agent fetches it).
    - **LEOFLOW_CALL_ARGS_JSON** (#115): the literal args the user wrote at the @task call
      site (``shard(n=0)``), captured by the parser at compile time.
    - **run context** (the keys :func:`_operator_context` builds: ds, ts, logical_date,
      params, run_id, ti, dag_run, task, ...): injected for a param whose name is a
      context key, and for a ``**kwargs`` catch-all, mirroring Airflow's TaskFlow context
      injection. Lowest precedence, so an explicit call_arg/XCom binding is never
      overridden and existing tasks are unchanged.

    Parameters with no binding are left unset so the function's defaults apply (or it
    raises TypeError if it has none: exactly Airflow's semantics).
    """
    if call_args is None:
        call_args = _load_call_args()
    kwargs: dict = {}
    has_var_kw = False
    for name, param in inspect.signature(fn).parameters.items():
        if param.kind is inspect.Parameter.VAR_POSITIONAL:
            continue
        if param.kind is inspect.Parameter.VAR_KEYWORD:
            has_var_kw = True
            continue
        if name in call_args:
            kwargs[name] = call_args[name]
        # Read the raw env var here (rather than via xcom_pull) so we can log
        # the wire size when the pull succeeds: invaluable when debugging a
        # task that "received None" because the upstream payload didn't arrive.
        # XCom takes precedence over the literal call arg of the same name.
        raw = read_xcom_raw(name)
        if raw is not None:
            kwargs[name] = json.loads(raw)
            _lifecycle(f"pulled {name} ({len(raw)} B)")
        elif name not in kwargs and name in context:
            # Airflow injects context values by matching param name (def f(ds=None)).
            kwargs[name] = context[name]
    if has_var_kw:
        # def f(**context): Airflow passes the whole context. Do not clobber explicit
        # call_arg/XCom bindings already in kwargs.
        for key, value in context.items():
            kwargs.setdefault(key, value)
    return kwargs


def return_value_path() -> str:
    """Return the path the task's return value is written to.

    Overridable via ``LEOFLOW_RETURN_VALUE_PATH`` (primarily for tests).
    """
    return os.environ.get("LEOFLOW_RETURN_VALUE_PATH", DEFAULT_RETURN_VALUE_PATH)


def run(entrypoint: str) -> None:
    """Import and call ``module:callable``, writing a non-None return as JSON.

    The agent reads the file and pushes it as the task's ``return_value`` XCom.
    A None return writes nothing, so downstream tasks see no XCom.

    Emits three lifecycle lines so the UI's log panel is informative even when
    the user function is silent: ``loading <entrypoint>``, ``resolved kwargs:
    {...}`` (when any), and ``returned <repr>`` (success) or no extra line on
    raise (the agent wraps the traceback). All three use ``[dexaflow]`` prefix
    via :func:`_lifecycle` so they are distinguishable from user ``print()``.
    """
    module_name, sep, fn_name = entrypoint.partition(":")
    if not sep or not module_name or not fn_name:
        raise ValueError(f"entrypoint must be 'module:callable', got {entrypoint!r}")

    if fn_name.endswith(_CHOOSE_BRANCH):
        _lifecycle(f"loading {entrypoint}")
        _run_branch_operator(module_name)
        return
    fn_name, nested = _split_nested(fn_name)
    _lifecycle(f"loading {entrypoint}")
    module = _import_task_module(module_name)
    fn = _task_from_dags(module_name) if nested else getattr(module, fn_name)
    # Read the task's on_failure_callback off the loaded @task decorator (it keeps
    # it in .kwargs) BEFORE unwrapping to the raw function: resolving from the
    # object we already hold works even for an unbound `with DAG():` (#424 inc 4b).
    on_failure_callback = _on_failure_from_task_object(fn)
    bash_task = _is_task_bash(fn)
    # The Task SDK's decorator and operator both keep multiple_outputs, the
    # decorator's inferred from a Mapping return annotation when not given.
    # A task with do_xcom_push=False pushes no item either, as the SDK's
    # _push_xcom_if_needed returns before unrolling the result.
    multiple_outputs = bool(getattr(fn, "multiple_outputs", False)) and _pushes_xcom(fn)
    # Airflow TaskFlow @task decorators are not executed when called directly:
    # calling them returns an XComArg (a task reference), not the function's
    # result. Unwrap to the underlying Python function so we run the user's code
    # and capture its real return value.
    if hasattr(fn, "function"):
        fn = fn.function
    elif nested:
        fn = fn.python_callable
    context = _operator_context()
    try:
        call_args = _render_call_args(_load_call_args(), context, fn_name)
    except TemplateRenderError as exc:
        # A template that cannot render fails the attempt before the call, as on
        # Airflow (ADR 0084), and the task's on_failure_callback still runs.
        _lifecycle(str(exc))
        context["exception"] = exc
        _maybe_fire_on_failure_callback(context, on_failure_callback, module_name)
        raise
    # templates_dict reaches the function as on Airflow: as its own parameter
    # when it declares one, and as context["templates_dict"] (#2447).
    context["templates_dict"] = call_args.get(_TEMPLATES_DICT)
    kwargs = _resolve_kwargs(fn, context, call_args)
    if kwargs:
        # Log keys only: the values can carry XCom-pulled secrets or any
        # user payload; per ADR 0032 they belong in the XCom tab, not in the
        # log file. The pulled lines above already report each XCom source
        # and its wire size so the operator can correlate.
        _lifecycle(f"resolved kwargs: {sorted(kwargs.keys())}")

    try:
        with _current_context(context):
            result = fn(**kwargs)
    except Exception as exc:  # noqa: BLE001, surface user errors to the log
        if _is_skip_exc(exc):
            _signal_skip(exc, fn_name)  # writes the file + SystemExit when wired
        _signal_final_failure(exc, fn_name)
        _lifecycle(f"user function {fn_name} raised {type(exc).__name__}: {exc}")
        # Stdout is line-buffered or `-u` unbuffered; flush stderr too so the
        # ordering in the log panel matches the wall-clock order.
        sys.stdout.flush()
        sys.stderr.flush()
        # Run the @task's on_failure_callback on its terminal attempt, before the
        # re-raise, so the task's own failed outcome is unchanged (#424 inc 4b).
        # Airflow hands the callback the error as context["exception"].
        context["exception"] = exc
        _maybe_fire_on_failure_callback(context, on_failure_callback, module_name)
        # Re-raise so Python's default handler emits the traceback to stderr:
        # the agent captures it.
        raise

    if bash_task:
        # @task.bash (#2337): the function returned the command; run it like a
        # bash task. exec replaces this process; the return only matters when a
        # test stubs exec out.
        _exec_task_bash(fn_name, result)
        return
    if multiple_outputs:
        _push_multiple_outputs(result, context["ti"])
    _write_return(result)
    # A branch or short-circuit task writes its decision for the agent (ADR 0064
    # D1); an invalid result raises here and fails the task, as on Airflow.
    branch.record(result, context["ti"].pushed, _lifecycle)
    # A @task can push custom-keyed XComs via context["ti"].xcom_push: ship them the
    # same way operators do (multi-key XCom parity for native tasks, ADR 0040).
    _write_xcom_pushes(context["ti"].pushed)


_NESTED = "#nested"
# _CHOOSE_BRANCH marks the task of a BaseBranchOperator subclass (#2349): the
# runtime builds it from the DAG module and calls its choose_branch.
_CHOOSE_BRANCH = "#choose_branch"


def _run_branch_operator(module_name: str) -> None:
    """Run a BaseBranchOperator subclass as Airflow's BaseBranchOperator.execute
    does (#2349): render the task's template fields, call choose_branch(context)
    and follow what it returns. The task comes from the DAG module, as dag.py
    builds it, so the subclass keeps every argument it was given. The returned
    ids, group ids included, become the branch decision, and the result is the
    task's return_value, as on Airflow."""
    op = _locked_for_execution(_task_from_dags(module_name))
    log_events.take_over()
    class_name = type(op).__name__
    context = _operator_context(task=op)
    context["params"] = {**_task_params(op), **context["params"]}
    on_failure_callback = _on_failure_from_task_object(op)
    try:
        _render_operator_fields(op, class_name, context)
    except TemplateRenderError as exc:
        _lifecycle(str(exc))
        context["exception"] = exc
        _maybe_fire_on_failure_callback(context, on_failure_callback, module_name)
        raise
    _lifecycle(f"executing {class_name}.choose_branch()")
    try:
        with _current_context(context):
            result = op.choose_branch(context)
    except Exception as exc:  # noqa: BLE001 (surface user errors to the log)
        if _is_skip_exc(exc):
            _signal_skip(exc, class_name)
        _signal_final_failure(exc, class_name)
        _lifecycle(f"{class_name}.choose_branch raised {type(exc).__name__}: {exc}")
        sys.stdout.flush()
        sys.stderr.flush()
        context["exception"] = exc
        _maybe_fire_on_failure_callback(context, on_failure_callback, module_name)
        raise
    _write_return(result)
    branch.record(result, context["ti"].pushed, _lifecycle)
    _write_xcom_pushes(context["ti"].pushed)


def _split_nested(fn_name: str) -> tuple[str, bool]:
    """Split the compiler's ``#nested`` mark off a callable name. The compiler
    writes it for a callable declared inside a function, such as a @task made
    by a task group helper (#2338): it is no module attribute, and a module
    attribute of the same name may be another function."""
    if fn_name.endswith(_NESTED):
        return fn_name[: -len(_NESTED)], True
    return fn_name, False


def _task_from_dags(module_name: str):
    """Return the task LEOFLOW_TASK_ID of the DAGs module_name declares (the
    DAG LEOFLOW_DAG_ID first), as Airflow built it when the module ran."""
    task_id = os.environ.get("LEOFLOW_TASK_ID", "")
    dag_id = os.environ.get("LEOFLOW_DAG_ID", "")
    dags = _import_dags(module_name)
    for dag in sorted(dags, key=lambda d: getattr(d, "dag_id", None) != dag_id):
        task = dag.task_dict.get(task_id)
        if task is not None:
            return task
    raise LookupError(f"no task {task_id!r} in the DAGs of {module_name}: "
                      "its callable is declared inside a function and is found through its task")


def _is_task_bash(obj) -> bool:
    """Report whether ``obj`` is a function decorated with ``@task.bash``, or
    the task such a function built. The Task SDK's decorator keeps the operator
    class it builds, which names itself ``@task.bash``; a plain ``@task``
    builds another one."""
    operator_class = getattr(obj, "operator_class", type(obj))
    return getattr(operator_class, "custom_operator_name", None) == "@task.bash"


def _exec_task_bash(fn_name: str, command) -> None:
    """Run the command a ``@task.bash`` function returned, as Airflow does: it
    must be a non-empty string, its templates are rendered with the run
    context, and bash replaces this process (see :func:`run_bash`)."""
    if not isinstance(command, str) or not command.strip():
        raise TypeError(
            f"@task.bash function {fn_name} must return a non-empty string, the "
            f"command to run; it returned {type(command).__name__}")
    _lifecycle(f"running the command @task.bash function {fn_name} returned")
    sys.stdout.flush()
    sys.stderr.flush()
    run_bash(command)


def _pushes_xcom(obj) -> bool:
    """Report whether a loaded task pushes its result: the compiled
    do_xcom_push=False the agent passes (the DAG's default_args included), else
    do_xcom_push kept in ``.kwargs`` by a TaskFlow decorator and as an attribute
    by an operator."""
    if os.environ.get("LEOFLOW_NO_XCOM_PUSH") == "1":
        return False
    kwargs = getattr(obj, "kwargs", None)
    if isinstance(kwargs, dict) and "do_xcom_push" in kwargs:
        return bool(kwargs["do_xcom_push"])
    return bool(getattr(obj, "do_xcom_push", True))


def _push_multiple_outputs(result, ti) -> None:
    """Push each item of a multiple_outputs task's result under its own key, as
    the Task SDK does, besides the whole result as return_value (#3110). A None
    result pushes nothing; a result that is not a dict, or a key that is not a
    string, fails the task with the SDK's TypeError."""
    if result is None:
        return
    if not isinstance(result, Mapping):
        raise TypeError(
            f"Returned output was type {type(result)} expected dictionary for multiple_outputs")
    for key in result:
        if not isinstance(key, str):
            raise TypeError(
                "Returned dictionary keys must be strings when using "
                f"multiple_outputs, found {key} ({type(key)}) instead")
    for key, value in result.items():
        ti.xcom_push(key=key, value=value)


def _write_return(result) -> None:
    """Write a non-None return as JSON to the return-value file (the agent pushes
    it as the task's return_value XCom). A None return writes nothing."""
    if result is None:
        _lifecycle("returned None (no XCom pushed)")
        return
    try:
        payload = json.dumps(result)
    except (TypeError, ValueError):
        # Airflow operators can return non-JSON objects; stringify so the XCom is
        # at least usable rather than failing the task on serialization.
        payload = json.dumps(repr(result))
    _lifecycle(f"returned {type(result).__name__} ({len(payload)} B XCom)")
    with open(return_value_path(), "w", encoding="utf-8") as fh:
        fh.write(payload)


class TemplateRenderError(RuntimeError):
    """TemplateRenderError fails a task attempt whose templates cannot render.

    A template that fails to render must never run as its raw ``{{ ... }}`` text
    (#1845, ADR 0084): the attempt fails before ``execute()`` or ``bash -c``, as on
    Airflow. ``field`` names the template field that failed, or is None when it
    cannot be identified; the message carries the Jinja error.
    """

    def __init__(self, field: str | None, owner: str, error: BaseException) -> None:
        self.field = field
        where = f"template field {field!r} of {owner}" if field else f"template fields of {owner}"
        super().__init__(f"{where} failed to render: {type(error).__name__}: {error}")


# _TEMPLATES_DICT is the call_args key the compiler stores a PythonOperator's or
# a @task's templates_dict under (#2447).
_TEMPLATES_DICT = "templates_dict"


def _render_call_args(call_args: dict, context: dict, fn_name: str) -> dict:
    """Jinja-render the string values of a Python task's literal call args.

    Airflow renders ``op_args``, ``op_kwargs`` and ``templates_dict`` of a
    ``PythonOperator`` and the arguments of a ``@task`` call before calling the
    function, so ``op_kwargs={"day": "{{ ds }}"}`` passes the date. Before #2447
    the runtime passed the raw ``{{ ds }}`` text. Strings are rendered inside
    lists and dicts too; a value without template markers is unchanged, and the
    result is a string, as with Airflow's default (non-native) rendering. A value
    that cannot render raises :class:`TemplateRenderError` naming the argument
    (ADR 0084)."""
    if not call_args or not any(_has_template(v) for v in call_args.values()):
        return call_args
    try:
        from jinja2.sandbox import SandboxedEnvironment
    except ImportError as exc:
        raise TemplateRenderError(None, f"task function {fn_name!r}", exc) from exc
    env = SandboxedEnvironment()
    rendered = {}
    for name, value in call_args.items():
        try:
            rendered[name] = _render_value(env, value, context)
        except Exception as exc:  # noqa: BLE001 (any render failure fails the attempt)
            raise TemplateRenderError(name, f"task function {fn_name!r}", exc) from exc
    return rendered


def _has_template(value) -> bool:
    if isinstance(value, str):
        return "{{" in value or "{%" in value
    if isinstance(value, list):
        return any(_has_template(v) for v in value)
    if isinstance(value, dict):
        return any(_has_template(v) for v in value.values())
    return False


def _render_value(env, value, context: dict):
    if isinstance(value, str):
        if "{{" not in value and "{%" not in value:
            return value
        return env.from_string(value).render(**context)
    if isinstance(value, list):
        return [_render_value(env, v, context) for v in value]
    if isinstance(value, dict):
        return {k: _render_value(env, v, context) for k, v in value.items()}
    return value


def _render_bash(command: str, context: dict) -> str:
    """Jinja-render a bash command with the run context (ds/params/var/conn/...), so a
    native bash task can template like Airflow (ADR 0040 parity). A command with no
    template markers is returned unchanged. A command that cannot render (a Jinja
    error, a sandbox refusal, or no jinja2 in the image) raises
    :class:`TemplateRenderError` instead of running the raw template (ADR 0084)."""
    if "{{" not in command and "{%" not in command:
        return command
    try:
        from jinja2.sandbox import SandboxedEnvironment
    except ImportError as exc:
        raise TemplateRenderError("bash_command", "the bash task", exc) from exc
    try:
        # A SandboxedEnvironment (what Airflow uses for templating) refuses access to
        # Python internals, so a template-injection payload (e.g. {{ ''.__class__ }})
        # fails closed instead of executing. autoescape stays off on purpose: this
        # renders a shell command, not HTML: HTML-escaping would corrupt it. Secrets
        # should be referenced as $AIRFLOW_VAR_*/$AIRFLOW_CONN_* env vars rather than
        # rendered into the command string (see the env-secrets delivery path).
        #
        # finalize shell-quotes every interpolated VALUE (issue #489). The template
        # text is the DAG author's (write:dag) trusted structure; the values it
        # interpolates: `params` is the run's `conf`, which anyone with execute:dag
        # supplies: are untrusted data. Quoting each rendered value with shlex.quote
        # keeps a metacharacter payload ("x; rm -rf /", "$(...)") a single inert
        # argument instead of shell syntax. Safe values (dates, plain words) contain
        # no metacharacters, so shlex.quote returns them unchanged: the common case
        # is byte-identical. This is the boundary the sandbox does NOT cover: it
        # governs what the template may evaluate, not what the result means to bash.
        env = SandboxedEnvironment(finalize=lambda value: shlex.quote(str(value)))
        return env.from_string(command).render(**context)
    except Exception as exc:  # noqa: BLE001 (any render failure fails the attempt)
        raise TemplateRenderError("bash_command", "the bash task", exc) from exc


# BashOperator's own arguments (#2996). The agent passes env, append_env and cwd
# here as JSON when the command or one of them needs rendering; without it the
# command runs in the environment and directory the agent gave this process.
BASH_SPEC_ENV = "LEOFLOW_BASH_SPEC"
# When the agent keeps the last line of a bash task's output as its return value,
# it sets this and the runtime writes BASH_OUTPUT_MARKER on stdout and stderr
# right before bash replaces it: the agent counts only what comes after, so the
# runtime's own lines (and a @task.bash function's prints) are never the last line.
BASH_OUTPUT_MARKER_ENV = "DEXAFLOW_BASH_OUTPUT_MARKER"
BASH_OUTPUT_MARKER = "\x1fdexaflow:bash-output-starts"
# The file the agent writes the last line to for the --bash-output mode.
BASH_OUTPUT_PATH_ENV = "LEOFLOW_BASH_OUTPUT_PATH"
# The task context variables BashOperator.get_env always adds to env.
_CONTEXT_ENV_PREFIX = "AIRFLOW_CTX_"


class BashCwdError(RuntimeError):
    """BashCwdError fails a bash task whose cwd does not exist or is not a
    directory, with Airflow's own message."""


def run_bash(command: str) -> None:
    """Render a bash command with the run context, then exec ``bash -c`` in place so
    bash's stdout/stderr/exit code flow to the agent unchanged (ADR 0040). The agent
    only routes a command here when it, an env value or cwd is a template; plain
    bash stays a direct ``bash -c`` (no Python needed in bash-only images). A
    template that cannot render fails the attempt without running anything (ADR
    0084), and so does a cwd that is not a directory, as on Airflow (#2996)."""
    context = _operator_context()
    spec = _bash_spec()
    try:
        rendered = _render_bash(command, context)
        env = _bash_env(spec, context)
        cwd = _bash_cwd(spec, context)
    except (TemplateRenderError, BashCwdError) as exc:
        _lifecycle(str(exc))
        raise
    if rendered != command:
        _lifecycle("rendered bash command from the run context")
    _mark_bash_output()
    if cwd is not None:
        os.chdir(cwd)
    # Intentionally exec bash by PATH (the agent ran the task as `bash -c` before this
    # render hop); replacing the process keeps bash's stdout/stderr/exit code intact.
    if env is None:
        os.execvp("bash", ["bash", "-c", rendered])  # noqa: S606,S607 (deliberate bash exec)
    else:
        os.execvpe("bash", ["bash", "-c", rendered], env)  # noqa: S606,S607 (same)


def _bash_spec() -> dict:
    raw = os.environ.get(BASH_SPEC_ENV)
    return json.loads(raw) if raw else {}


def _render_field(value: str, field: str, context: dict) -> str:
    """Render one BashOperator template field other than bash_command. Unlike
    the command its values are not shell quoted: env values and cwd reach the
    process as they are, never through the shell."""
    if "{{" not in value and "{%" not in value:
        return value
    try:
        from jinja2.sandbox import SandboxedEnvironment
    except ImportError as exc:
        raise TemplateRenderError(field, "the bash task", exc) from exc
    try:
        return SandboxedEnvironment().from_string(value).render(**context)
    except Exception as exc:  # noqa: BLE001 (any render failure fails the attempt)
        raise TemplateRenderError(field, "the bash task", exc) from exc


def _bash_env(spec: dict, context: dict) -> dict | None:
    """The process environment BashOperator.get_env builds: None (keep this
    process's) without env; env added to it with append_env; otherwise env
    alone. The AIRFLOW_CTX_ variables are added last, as Airflow does."""
    if "env" not in spec:
        return None
    env = {name: _render_field(value, "env", context) for name, value in spec["env"].items()}
    if spec.get("append_env"):
        return {**os.environ, **env}
    env.update({k: v for k, v in os.environ.items() if k.startswith(_CONTEXT_ENV_PREFIX)})
    return env


def _bash_cwd(spec: dict, context: dict) -> str | None:
    cwd = spec.get("cwd")
    if not cwd:
        return None
    cwd = _render_field(cwd, "cwd", context)
    if not os.path.exists(cwd):
        raise BashCwdError(f"Can not find the cwd: {cwd}")
    if not os.path.isdir(cwd):
        raise BashCwdError(f"The cwd {cwd} must be a directory")
    return cwd


def _mark_bash_output() -> None:
    """Flush this process's output, then mark where bash's starts when the
    agent asked (BASH_OUTPUT_MARKER_ENV)."""
    sys.stdout.flush()
    sys.stderr.flush()
    if os.environ.get(BASH_OUTPUT_MARKER_ENV) != "1":
        return
    for stream in (sys.stdout, sys.stderr):
        stream.write(BASH_OUTPUT_MARKER + "\n")
        stream.flush()


def run_bash_output(module_name: str) -> None:
    """Pass a bash task's last line of output through its output_processor and
    write the result as the return value (#2996), as BashOperator.execute
    returns ``output_processor(output)``. The agent runs this mode after the
    command succeeded, with the line in BASH_OUTPUT_PATH_ENV. A None result
    pushes nothing; an error fails the task."""
    with open(os.environ[BASH_OUTPUT_PATH_ENV], encoding="utf-8") as fh:
        line = fh.read()
    task = _task_from_dags(module_name)
    _lifecycle("passing the last line of output through output_processor")
    _write_return(task.output_processor(line))


# Env var carrying the upstream task_id -> return_value map for ti.xcom_pull. It must
# NOT start with XCOM_ENV_PREFIX ("LEOFLOW_XCOM_"): _merge_operator_xcom consumes every
# such var as a param-bound operator kwarg, and would otherwise inject this whole map
# as a bogus `by_task=` kwarg (a real collision the live GCP chain test caught).
UPSTREAM_XCOM_ENV = "LEOFLOW_UPSTREAM_XCOM"

# A reschedule-mode sensor that pokes not-ready writes its requested next-poke time
# to RESCHEDULE_PATH_ENV and exits with RESCHEDULE_EXIT_CODE; the agent reads both and
# reports up_for_reschedule instead of failure (ADR 0040 Phase B, #380). 75 is
# sysexits' EX_TEMPFAIL ("temporary failure, reattempt later"): semantically exact,
# and distinct from the 0/1 success/failure the agent already maps.
RESCHEDULE_PATH_ENV = "LEOFLOW_RESCHEDULE_PATH"
RESCHEDULE_EXIT_CODE = 75

# A task that raises AirflowSkipException writes the exception's message to
# SKIP_PATH_ENV and exits with SKIP_EXIT_CODE; the agent reads both and reports
# the attempt skipped (#2347). 99 is the code Airflow's BashOperator skips on.
SKIP_PATH_ENV = "LEOFLOW_SKIP_PATH"
SKIP_EXIT_CODE = 99
# The skip reason is shown on the task instance; keep it short.
_SKIP_REASON_LIMIT = 1000

# A task that raises AirflowFailException, or a sensor that raises
# AirflowSensorTimeout, fails without spending its retries, as on Airflow. The
# runtime writes the exception's class name to FINAL_FAILURE_PATH_ENV and lets
# the exception fail the process as usual; the agent reads the file and reports
# the failure as final. The exit code is unchanged, so the FILE is the signal.
FINAL_FAILURE_PATH_ENV = "LEOFLOW_FINAL_FAILURE_PATH"
_FINAL_FAILURE_EXCEPTIONS = frozenset({"AirflowFailException", "AirflowSensorTimeout"})
# Set once this attempt's failure is final, so the on_failure_callback treats
# the attempt as the last one.
_final_failure = False


UPSTREAM_TASK_IDS_ENV = "LEOFLOW_UPSTREAM_TASK_IDS"

# The file a failing on_failure_callback is recorded in, one line per callback,
# for the agent to add to the task's failure reason (#2565).
CALLBACK_ERROR_PATH_ENV = "LEOFLOW_CALLBACK_ERROR_PATH"

# When this process started: the runtime runs once per attempt, so it stands
# for the attempt's start_date on the task instance (#2565).
_ATTEMPT_STARTED_AT = datetime.now(timezone.utc)
UPSTREAM_XCOM_OMITTED_ENV = "LEOFLOW_UPSTREAM_XCOM_OMITTED"

# The path of a file holding the whole upstream map, set when the map is too
# large for one environment variable (#2455). The runtime reads it instead of
# UPSTREAM_XCOM_ENV, so nothing is omitted; UPSTREAM_XCOM_OMITTED_ENV is still
# set for a runtime older than the file.
UPSTREAM_XCOM_FILE_ENV = "LEOFLOW_UPSTREAM_XCOM_FILE"


class XComNotDeliveredError(LookupError):
    """XComNotDeliveredError is raised by ``ti.xcom_pull`` for a value Dexaflow
    does not deliver to the task: a task that is not an ancestor of it in the
    DAG, another DAG, an upstream value too large to deliver, or a key of an
    ancestor whose keys were not delivered (#3110).
    Airflow would return the value; returning None instead let the task run on
    with the wrong data (#2452)."""


def _load_id_list(name: str) -> list[str] | None:
    """Decode a JSON array of task ids from env var ``name``. None when the agent
    did not set it (an agent older than #2452), so the caller keeps the old
    tolerant behavior."""
    raw = os.environ.get(name)
    if raw is None:
        return None
    try:
        decoded = json.loads(raw)
    except (TypeError, ValueError):
        return None
    return [str(v) for v in decoded] if isinstance(decoded, list) else None


def _load_xcom_by_task() -> dict:
    """Decode UPSTREAM_XCOM_ENV: the map of upstream ``task_id`` to its decoded
    ``return_value`` the agent delivers so ``ti.xcom_pull`` can resolve it (chained
    operators). Malformed/absent → empty: a missing upstream pulls as None, never a
    crash."""
    raw = os.environ.get(UPSTREAM_XCOM_ENV)
    path = os.environ.get(UPSTREAM_XCOM_FILE_ENV)
    if path:
        # The whole map, when it is too large for the environment (#2455).
        with open(path, encoding="utf-8") as f:
            raw = f.read()
    if not raw:
        return {}
    try:
        decoded = json.loads(raw)
    except (TypeError, ValueError):
        return {}
    return decoded if isinstance(decoded, dict) else {}


# UPSTREAM_XCOM_KEYS_FILE_ENV names the file of the keys other than return_value
# the task's ancestors stored (#3110): {"values": {task: {key: value}},
# "complete": {task: bool}, "omitted": {task: [key]}}. An agent or a control
# plane older than the file sets none, and a pull with a key then raises.
UPSTREAM_XCOM_KEYS_FILE_ENV = "LEOFLOW_UPSTREAM_XCOM_KEYS_FILE"


def _load_xcom_keys() -> dict | None:
    """Decode the keys file named by UPSTREAM_XCOM_KEYS_FILE_ENV, None when the
    agent wrote none or it cannot be read, which keeps a pull with a key
    raising rather than answering without the keys."""
    path = os.environ.get(UPSTREAM_XCOM_KEYS_FILE_ENV)
    if not path:
        return None
    try:
        with open(path, encoding="utf-8") as f:
            decoded = json.load(f)
    except (OSError, TypeError, ValueError):
        return None
    if not isinstance(decoded, dict):
        return None
    return {name: decoded.get(name) if isinstance(decoded.get(name), dict) else {}
            for name in ("values", "complete", "omitted")}


# The docs section listing what the task context carries and what it does not.
CONTEXT_DOCS_URL = (
    "https://dexaflow.dexadata.ai/author-dags/operators-sensors/#the-full-run-context")


class NotProvidedError(AttributeError):
    """NotProvidedError is raised for a context attribute Dexaflow does not provide.

    The runtime builds the Airflow context itself (ADR 0040), so its task
    instance, task, DAG and DAG run objects carry the attributes the runtime has
    data for and no others. A provider that reaches for another one gets this
    error, which names the attribute, instead of a bare AttributeError deep inside
    the provider (#1843). It is an AttributeError, so ``hasattr`` and
    ``getattr(obj, name, default)`` keep working. The message links the docs
    section that lists what the context carries (#2474).
    """

    def __init__(self, owner: str, name: str) -> None:
        super().__init__(
            f"{owner} has no attribute {name!r}: Dexaflow does not provide it in the "
            f"task context yet (see {CONTEXT_DOCS_URL})")
        self.name = name


class _ContextObject:
    """Base of the context stand-ins: an attribute that is not set raises
    :class:`NotProvidedError` naming it. Dunder lookups keep the plain
    AttributeError so copy, pickle and introspection behave as usual."""

    _owner = "context object"

    def __getattr__(self, name: str):
        if name.startswith("__"):
            raise AttributeError(name)
        raise NotProvidedError(self._owner, name)


class _StandaloneTask(_ContextObject):
    """The ``task`` key when the runtime holds no operator object: a ``@task``
    function or a bash command. It carries the task's identity only; an operator
    run hands the real operator instead."""

    _owner = "the task"

    def __init__(self, task_id: str, dag_id: str) -> None:
        self.task_id = task_id
        self.dag_id = dag_id


class _StandaloneDag(_ContextObject):
    """The ``dag`` key. The runtime does not load the DAG object (an operator is
    built on its own, a bash task imports no Python), so it carries the DAG's
    identity only."""

    _owner = "the DAG"

    def __init__(self, dag_id: str) -> None:
        self.dag_id = dag_id


class _StandaloneDagRun(_ContextObject):
    """The ``dag_run`` key, shaped like the Task SDK's DagRun for the fields the
    agent delivers: ``dag_id``, ``run_id``, ``logical_date``, the data interval,
    ``run_type`` (LEOFLOW_RUN_TYPE, the Task SDK's DagRunType value), ``conf``
    (LEOFLOW_RUN_CONF, the run conf alone, without the param defaults that
    ``params`` layers under it), ``start_date`` (LEOFLOW_RUN_START_DATE),
    ``run_after`` (LEOFLOW_RUN_AFTER, when the run became due) and ``state``
    (LEOFLOW_RUN_STATE) (#2474). ``end_date`` is None, as on a running run. A
    control plane that does not deliver one of these leaves the attribute
    missing rather than invented. The fields listed in
    ``tests/test_task_sdk_context_contract.py`` are not delivered to the pod, so
    they are not provided."""

    _owner = "the DAG run"

    def __init__(self, dag_id: str, run_id: str) -> None:
        self.dag_id = dag_id
        self.run_id = run_id
        self.logical_date = _parse_dt(os.environ.get("LEOFLOW_TS"))
        self.data_interval_start = _parse_dt(os.environ.get("LEOFLOW_DATA_INTERVAL_START"))
        self.data_interval_end = _parse_dt(os.environ.get("LEOFLOW_DATA_INTERVAL_END"))
        run_type = os.environ.get("LEOFLOW_RUN_TYPE")
        if run_type:
            self.run_type = run_type
        raw_conf = os.environ.get("LEOFLOW_RUN_CONF")
        if raw_conf is not None:
            self.conf = _json_object(raw_conf)
        # BigQueryInsertJobOperator and the other BigQuery job operators read
        # start_date to name their job (#2473); Google Workflows reads run_after.
        for attr, env in (("start_date", "LEOFLOW_RUN_START_DATE"),
                          ("run_after", "LEOFLOW_RUN_AFTER")):
            value = _parse_dt(os.environ.get(env))
            if value is not None:
                setattr(self, attr, value)
        state = os.environ.get("LEOFLOW_RUN_STATE")
        if state:
            self.state = state
        # The task runs while its run does, and a running run has no end yet.
        self.end_date = None


def _json_object(raw: str | None) -> dict:
    """Decode a JSON object from the agent's env; anything else (unset, malformed,
    or not an object such as "null") is an empty dict."""
    if not raw:
        return {}
    try:
        decoded = json.loads(raw)
    except (TypeError, ValueError):
        return {}
    return decoded if isinstance(decoded, dict) else {}


def _env_int(name: str, default: int) -> int:
    """Read an integer from the agent's env, or ``default`` when unset or invalid."""
    try:
        return int(os.environ.get(name, str(default)))
    except (TypeError, ValueError):
        return default


class _StandaloneTaskInstance(_ContextObject):
    """A minimal, tolerant TaskInstance stand-in for a standalone operator run (ADR
    0040 Phase A).

    Almost every provider operator calls ``context["ti"].xcom_push(...)`` at the end
    of ``execute()`` to persist its UI operator link (see Airflow's
    ``.../links/base.py``); a few read ``try_number``. Dexaflow propagates only the
    operator's ``execute()`` return value as the downstream XCom (see
    :func:`_write_return`), so ``xcom_push``/``xcom_pull`` are deliberate no-ops,
    they drop the UI link and any extra keyed XCom that Dexaflow does not consume,
    rather than crashing the task *after* its real side effect (which on retry would
    re-run a non-idempotent operator). Identity fields come from the agent's env.
    Attributes beyond these are intentionally absent: an operator that needs the real
    metastore then fails loudly, with a :class:`NotProvidedError` naming the
    attribute, rather than running silently wrong.
    """

    _owner = "the task instance"

    def __init__(self, task=None) -> None:
        self.task_id = os.environ.get("LEOFLOW_TASK_ID", "")
        self.dag_id = os.environ.get("LEOFLOW_DAG_ID", "")
        self.run_id = os.environ.get("LEOFLOW_RUN_ID", "")
        self.map_index = -1
        self.try_number = _env_int("LEOFLOW_TRY_NUMBER", 1)
        # Airflow's max_tries: the retries on top of the first try, so
        # "try_number <= max_tries" means a retry follows. The agent delivers
        # the whole attempt budget (retries + 1); without it this attempt is
        # the last, as the on_failure_callback gate treats it.
        self.max_tries = max(_env_int("LEOFLOW_MAX_TRIES", self.try_number) - 1, 0)
        self.task = task if task is not None else _StandaloneTask(self.task_id, self.dag_id)
        # What a failure callback commonly formats into its alert (#2565). The
        # log page URL comes from the control plane's public URL; without one it
        # is empty, never an error, so the alert still goes out.
        self.log_url = os.environ.get("LEOFLOW_LOG_URL", "")
        self.hostname = socket.gethostname()
        self.operator = type(task).__name__ if task is not None else ""
        self.state = "running"
        self.start_date = _ATTEMPT_STARTED_AT
        self.end_date = None
        self.duration = None
        self._xcom_by_task = _load_xcom_by_task()
        self._xcom_keys = _load_xcom_keys()
        self._upstream_ids = _load_id_list(UPSTREAM_TASK_IDS_ENV)
        # With the map in a file, every value was delivered (#2455).
        self._omitted = (set() if os.environ.get(UPSTREAM_XCOM_FILE_ENV)
                         else set(_load_id_list(UPSTREAM_XCOM_OMITTED_ENV) or []))
        self.pushed: dict = {}
        # The task whose own pushes are not delivered, so a pull of it reads
        # the default. A DAG callback's task instance reads every task (ADR 0113).
        self._reader_id = self.task_id

    @property
    def stats_tags(self) -> dict[str, str]:
        """Metric tags for this task instance, shaped like the Task SDK's (dag_id and
        task_id; no team_name, Dexaflow has no multi-team runs). Operators built on the
        SDK's ResumableJobMixin (``durable=True``, the default in Airflow 3.3, e.g.
        BigQueryInsertJobOperator) read ``ti.stats_tags`` before submitting their job,
        so without it they crashed before doing any work."""
        return {"dag_id": self.dag_id, "task_id": self.task_id}

    def xcom_push(self, key=None, value=None, *args, **kwargs) -> None:
        """Capture the push (keyed by ``key``) so the operator's UI deep-link buttons
        (operator_extra_links) can be computed after execute(): see
        :func:`_extra_links` (ADR 0040, #375). Dexaflow still propagates only the
        execute() return value downstream (:func:`_write_return`), not these pushes."""
        if key is not None:
            self.pushed[key] = value

    def xcom_pull(self, task_ids=None, dag_id=None, key="return_value", *args, **kwargs):
        """Resolve an upstream task's ``return_value``, the Airflow-idiomatic way
        chained operators and PythonOperator callables pass data
        (``ti.xcom_pull('compile')['name']``). The agent delivers the return_value
        of each ancestor (the direct upstreams and the tasks they depend on, #2566)
        in UPSTREAM_XCOM_ENV and their ids in UPSTREAM_TASK_IDS_ENV. ``task_ids`` may
        be a single id (one value) or a list (a list, like Airflow); an ancestor with
        no value resolves to ``default`` (Airflow's kwarg, None unless the caller
        passes one), and so does
        a pull from the task itself, whose earlier pushes are not delivered.

        The other keys an ancestor pushed come from the keys file the agent writes
        (#3110): a key it never pushed resolves to ``default`` once its keys are
        complete. What Dexaflow cannot deliver raises :class:`XComNotDeliveredError`
        instead of returning None (#2452): a task that is not an ancestor, another
        DAG's task, an upstream value too large to deliver, and a key of an ancestor
        whose keys were not delivered.
        """
        default = kwargs.get("default")
        if isinstance(task_ids, (list, tuple)):
            return [self._pull_one(t, dag_id, key, default) for t in task_ids]
        if task_ids is None:
            return default
        return self._pull_one(task_ids, dag_id, key, default)

    def _pull_one(self, task_id, dag_id, key, default):
        if self._upstream_ids is None:
            # An agent older than #2452: no upstream list, keep the tolerant pull.
            if key not in (None, "return_value"):
                return default
            return self._xcom_by_task.get(task_id, default)
        if dag_id is not None and dag_id != self.dag_id:
            raise XComNotDeliveredError(
                f"ti.xcom_pull(dag_id={dag_id!r}) on task {self.task_id!r}: Dexaflow "
                "delivers only the return values of this task's own upstream tasks, not "
                "another DAG's. Pass the value through storage the two DAGs share.")
        if task_id == self._reader_id:
            return default
        if task_id not in self._upstream_ids:
            raise XComNotDeliveredError(
                f"ti.xcom_pull(task_ids={task_id!r}) on task {self.task_id!r}: "
                f"{task_id!r} is not an ancestor of this task (a task it depends on, "
                "directly or through others), so its value is not delivered: it may "
                "still be running. Make it upstream (for example "
                f"{task_id} >> {self.task_id}) and pull it again.")
        if key not in (None, "return_value"):
            return self._pull_key(task_id, key, default)
        if task_id in self._omitted:
            raise XComNotDeliveredError(
                f"ti.xcom_pull(task_ids={task_id!r}) on task {self.task_id!r}: the "
                "upstream's return value is too large to deliver through the environment "
                "(about 96 KiB at most). Store large data outside XCom and return its "
                "location (https://github.com/dexadata/dexaflow/issues/2455).")
        return self._xcom_by_task.get(task_id, default)

    def _pull_key(self, task_id, key, default):
        """Resolve a key other than return_value from the keys file (#3110): the
        value the ancestor stored, or ``default`` for a key it never pushed when
        its keys are complete. Anything the file cannot answer raises."""
        keys = self._xcom_keys
        if keys is not None:
            values = keys["values"].get(task_id)
            if isinstance(values, dict) and key in values:
                return values[key]
            if key in (keys["omitted"].get(task_id) or []):
                raise XComNotDeliveredError(
                    f"ti.xcom_pull(task_ids={task_id!r}, key={key!r}) on task "
                    f"{self.task_id!r}: the upstream's keys are too large to deliver "
                    "together (about 8 MiB at most). Store large data outside XCom "
                    "and push its location instead.")
            if keys["complete"].get(task_id) is True:
                return default
        raise XComNotDeliveredError(
            f"ti.xcom_pull(task_ids={task_id!r}, key={key!r}) on task "
            f"{self.task_id!r}: the keys {task_id!r} pushed were not delivered, "
            "because it did not succeed or the agent or control plane predates "
            "the delivery of keys. Return the value from the upstream task instead.")

    def get_first_reschedule_date(self, context=None):
        """Return when this task first entered reschedule, delivered by the agent as
        LEOFLOW_FIRST_RESCHEDULE_AT (#380), so a reschedule-mode sensor measures its
        run_duration from the first poke and honors its cumulative ``timeout`` across
        re-dispatches. None on the first attempt (not yet rescheduled): the sensor's
        started_at then falls back to now(), as Airflow does for the first poke."""
        return _parse_dt(os.environ.get("LEOFLOW_FIRST_RESCHEDULE_AT"))


def _operator_context(task=None, ti=None) -> dict:
    """The Airflow execution context the runtime hands an operator, a ``@task``
    function and a bash command alike (ADR 0040), built from the agent's env.

    It follows the pinned Task SDK's ``Context``; the keys it leaves out are listed,
    with the reason, in ``tests/test_task_sdk_context_contract.py`` (#1843). ``task``
    is the operator instance on an operator run; otherwise a stand-in carrying the
    task's identity. ``ti`` / ``task_instance`` are a tolerant
    :class:`_StandaloneTaskInstance` (not None) so the near-universal operator-link
    ``ti.xcom_push`` pattern does not crash. The keys the Task SDK derives from the
    logical date (``ds_nodash``, ``ts_nodash``, ``ts_nodash_with_tz``) are set only
    when the run has one, as on Airflow. A DAG callback passes the task instance
    it builds for the relevant task (ADR 0113)."""
    # Coerce non-object conf (e.g. "null") to {} so context["params"].get(...) works.
    params = _json_object(os.environ.get("LEOFLOW_PARAMS"))
    ds = os.environ.get("LEOFLOW_DS", "")
    if ti is None:
        ti = _StandaloneTaskInstance(task)
    run_id = os.environ.get("LEOFLOW_RUN_ID", "")
    # The logical date the agent delivers as LEOFLOW_TS; None on a run without
    # one, where Airflow also has none (#1843).
    logical_date = _parse_dt(os.environ.get("LEOFLOW_TS"))
    ctx = {
        "ds": ds,
        # Airflow writes ts with isoformat(), "+00:00" rather than the "Z" the
        # agent delivers (#3111).
        "ts": (logical_date.isoformat() if logical_date is not None
               else os.environ.get("LEOFLOW_TS", "")),
        "run_id": run_id,
        "params": params,
        "task_instance": ti,
        "ti": ti,
        "task": ti.task,
        "dag": _StandaloneDag(ti.dag_id),
        "dag_run": _StandaloneDagRun(ti.dag_id, run_id),
        "try_number": ti.try_number,
        "logical_date": logical_date,
        "macros": _Macros(),
        "data_interval_start": _parse_dt(os.environ.get("LEOFLOW_DATA_INTERVAL_START")),
        "data_interval_end": _parse_dt(os.environ.get("LEOFLOW_DATA_INTERVAL_END")),
        "task_instance_key_str": f"{ti.dag_id}__{ti.task_id}__{run_id}",
        # A Python task's templates_dict replaces this in run() (#2447); every
        # other task has none, which Airflow also gives as None.
        "templates_dict": None,
        # A Dexaflow run has no partition and a task instance here is never
        # mapped, so these read None, as on Airflow for such a run (#3111).
        "partition_date": None,
        "partition_key": None,
        "map_index_template": None,
    }
    if logical_date is not None:
        ctx.update(_logical_date_keys(logical_date))
        ctx["task_instance_key_str"] = f"{ti.dag_id}__{ti.task_id}__{ctx['ds_nodash']}"
    var, conn = _secrets_accessors()
    if var is not None:
        ctx["var"] = var
        ctx["conn"] = conn
    # The task state store, when the agent offers one (ADR 0124).
    state_store = task_state.from_env()
    if state_store is not None:
        ctx["task_state_store"] = state_store
    return ctx


def _logical_date_keys(logical_date: datetime) -> dict:
    """The keys the Task SDK derives from the logical date, in its formats."""
    ts = logical_date.isoformat()
    return {
        "ds_nodash": logical_date.strftime("%Y%m%d"),
        "ts_nodash": logical_date.strftime("%Y%m%dT%H%M%S"),
        "ts_nodash_with_tz": ts.replace("-", "").replace(":", ""),
    }


def _secrets_accessors():
    """Airflow's var/conn template accessors, so ``{{ var.value.X }}`` / ``{{ var.json.X }}``
    / ``{{ conn.X }}`` resolve from the AIRFLOW_VAR_*/AIRFLOW_CONN_* env the agent delivers
    (ADR 0040). Reuses Airflow's own accessor classes: they read through the secrets
    backends, which include the environment backend. Returns (None, None) when Airflow is
    absent (the runtime's Airflow-free tests), so the keys are simply not injected."""
    try:
        # The Task SDK module (Airflow 3); airflow.utils.context is deprecated.
        from airflow.sdk.execution_time.context import ConnectionAccessor, VariableAccessor
    except Exception:  # noqa: BLE001, older Airflow or none in this env
        try:
            from airflow.utils.context import ConnectionAccessor, VariableAccessor
        except Exception:  # noqa: BLE001, no Airflow in this env
            return None, None
    var = {
        "value": VariableAccessor(deserialize_json=False),
        "json": VariableAccessor(deserialize_json=True),
    }
    return var, ConnectionAccessor()


def _parse_dt(value):
    """Parse an RFC3339 timestamp (the agent's data-interval format) to a datetime, so
    operators can use data_interval_start/end as real datetimes. None when unset or
    unparseable. Tolerates a trailing 'Z' (Python < 3.11 fromisoformat does not)."""
    if not value:
        return None
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00"))
    except (TypeError, ValueError):
        return None


def _merge_operator_xcom(args: dict) -> dict:
    """Inject upstream XCom values into a captured operator's kwargs (ADR 0040
    A1.1). The parser records an operator arg bound to an upstream task's output
    as an xcom_input; the agent fetches that upstream's return_value and delivers
    it as ``LEOFLOW_XCOM_<PARAM>``. Here we decode each and set it on the matching
    kwarg, so ``MyOperator(sql=extract())`` runs with the real upstream SQL. An
    XCom value overrides any same-name literal, matching the @task precedence.
    """
    for param in xcom_input_names():
        raw = read_xcom_raw(param)
        if raw is None:
            continue
        args[param] = json.loads(raw)
        _lifecycle(f"pulled {param} for operator ({len(raw)} B)")
    return args


def _normalize_callbacks(on_failure_callback) -> list:
    """Return a task's on_failure_callback(s) as a list of callables. Airflow 3
    normalises a task's ``on_failure_callback`` to a list (e.g. ``[fn]``); a raw
    ``@task`` decorator keeps whatever was passed to ``@task`` (a callable or a
    list). Accept a bare callable, a list/tuple, or None, and drop anything
    non-callable, so a real Airflow list is called element-by-element, never as a
    (non-callable) list."""
    if on_failure_callback is None:
        return []
    items = (on_failure_callback if isinstance(on_failure_callback, (list, tuple))
             else [on_failure_callback])
    return [c for c in items if callable(c)]


def _on_failure_from_task_object(obj):
    """Pull ``on_failure_callback`` off the loaded task object. A TaskFlow ``@task``
    decorator keeps it in ``.kwargs``; an operator instance exposes it as an
    attribute (Airflow-normalised to a list). Returns the raw value (callable /
    list / None). Resolving from the object the runtime already holds: instead of
    scanning module globals for a bound DAG: is what makes an unbound
    ``with DAG():`` (no module-level DAG variable) work."""
    kwargs = getattr(obj, "kwargs", None)
    if isinstance(kwargs, dict) and "on_failure_callback" in kwargs:
        return kwargs["on_failure_callback"]
    return getattr(obj, "on_failure_callback", None)


def _mark_failed(context) -> None:
    """Set the end of the attempt on the context's task instance before a failure
    callback reads it, as Airflow's task instance carries it by then (#2565)."""
    ti = context.get("ti") if isinstance(context, dict) else None
    if not isinstance(ti, _StandaloneTaskInstance):
        return
    ti.state = "failed"
    ti.end_date = datetime.now(timezone.utc)
    ti.duration = (ti.end_date - ti.start_date).total_seconds()


def _record_callback_error(callback, exc: BaseException) -> None:
    """Make a failing on_failure_callback visible (#2565): the traceback goes to
    the task log at error level, and one line goes to the file the agent names,
    which adds it to the task's failure reason, so an alert that was never sent
    shows on the task instead of failing silently."""
    name = getattr(callback, "__qualname__", None) or repr(callback)
    print(
        f"ERROR: on_failure_callback {name} raised {type(exc).__name__}: {exc}; "
        "the alert it sends was not sent",
        file=sys.stderr,
        flush=True,
    )
    traceback.print_exception(exc, file=sys.stderr)
    sys.stderr.flush()
    path = os.environ.get(CALLBACK_ERROR_PATH_ENV)
    if not path:
        return
    line = f"on_failure_callback {name} raised {type(exc).__name__}: {exc}"
    try:
        with open(path, "a", encoding="utf-8") as fh:
            fh.write(line.replace("\n", " ")[:500] + "\n")
    except OSError as werr:
        _lifecycle(f"could not record the callback error for the agent: {werr}")


def _run_on_failure_callback(on_failure_callback, context, try_number, max_tries) -> None:
    """Run a task's Airflow ``on_failure_callback`` on its FINAL failed attempt
    (#424 inc 4b).

    Airflow calls the callback only when the task instance reaches terminal
    ``failed`` (retries exhausted), never on an intermediate ``up_for_retry``
    attempt. The runtime runs per attempt, so gate on ``try_number >= max_tries``:
    for ``retries: 3``, a fail→fail→success run fires it zero times, and a
    fail×3 run fires it once (on the last).

    ``on_failure_callback`` is whatever the task carries: a callable, or (as
    Airflow normalises it) a list of them. Every callable runs, best-effort and
    anti-loop: one that raises is logged and swallowed so it can neither stop the
    others nor change the task's own failed outcome.
    """
    if try_number < max_tries:
        return
    callbacks = _normalize_callbacks(on_failure_callback)
    if not callbacks:
        return
    _lifecycle("running on_failure_callback")
    _mark_failed(context)
    for callback in callbacks:
        try:
            callback(context)
        except Exception as exc:  # noqa: BLE001, best-effort; never fail the task on its callback
            _record_callback_error(callback, exc)


def _maybe_fire_on_failure_callback(context, on_failure_callback, module_name: str = "") -> None:
    """Fire the task's on_failure_callback if the compiler marked one
    (LEOFLOW_ON_FAILURE_CALLBACK, set by the agent) and this attempt is terminal.
    ``on_failure_callback`` is the raw value read off the loaded task object (a
    callable, a list, or None). When it is empty and ``module_name`` is given, the
    callback is read off the task in the DAG that module declares, where Airflow
    applied the DAG's default_args. Reads try_number/max_tries from the env; a missing
    max_tries defaults to try_number (treat as final). Fully guarded: never raises."""
    if os.environ.get("LEOFLOW_ON_FAILURE_CALLBACK") != "1":
        return
    try_number, max_tries = _attempt_numbers()
    if try_number >= max_tries and not _normalize_callbacks(on_failure_callback) and module_name:
        # The compiler marked a callback the decorator does not carry: it comes
        # from the DAG's default_args (#2441), which Airflow applies to the task
        # in the DAG, so read it off that task.
        on_failure_callback = _callback_from_dag_module(
            module_name, os.environ.get("LEOFLOW_DAG_ID", ""),
            os.environ.get("LEOFLOW_TASK_ID", ""))
    _run_on_failure_callback(on_failure_callback, context, try_number, max_tries)


def _attempt_numbers() -> tuple[int, int]:
    """Return (try_number, max_tries) from the env. A missing or invalid
    max_tries defaults to try_number, so the attempt is treated as the last,
    and so does a final failure (AirflowFailException, AirflowSensorTimeout)."""
    try:
        try_number = int(os.environ.get("LEOFLOW_TRY_NUMBER", "1"))
    except ValueError:
        try_number = 1
    if _final_failure:
        return try_number, try_number
    try:
        max_tries = int(os.environ.get("LEOFLOW_MAX_TRIES", str(try_number)))
    except ValueError:
        max_tries = try_number
    return try_number, max_tries


def _operator_failure_callback(op):
    """Return the on_failure_callback of a captured operator's task (#484).

    run_operator builds the operator from LEOFLOW_OPERATOR_ARGS, and the compiler
    cannot carry a callable there, so the instance it builds has none. The
    callback lives on the task as dag.py declares it: when the compiler marked
    one, the agent passes that file's module in LEOFLOW_CALLBACK_SOURCE, and on
    the terminal attempt the module is imported to read the callback off the
    task with this task_id. Earlier attempts skip the import, as no callback
    runs on them. An operator that sets the callback itself still wins."""
    own = _on_failure_from_task_object(op)
    if _normalize_callbacks(own):
        return own
    source = os.environ.get("LEOFLOW_CALLBACK_SOURCE", "")
    if not source or os.environ.get("LEOFLOW_ON_FAILURE_CALLBACK") != "1":
        return own
    try_number, max_tries = _attempt_numbers()
    if try_number < max_tries:
        return own
    module_name = source.partition(":")[0]
    return _callback_from_dag_module(module_name, os.environ.get("LEOFLOW_DAG_ID", ""), op.task_id)


def _callback_from_dag_module(module_name: str, dag_id: str, task_id: str):
    """Import the DAG module and return the on_failure_callback of its task
    task_id, or None when it cannot be read. Never raises: a callback that
    cannot be loaded is logged, and the task fails with its own error."""
    _lifecycle(f"loading on_failure_callback of {task_id} from {module_name}")
    try:
        dags = _import_dags(module_name)
    except Exception as exc:  # noqa: BLE001 (the task's own failure must stand)
        _lifecycle(f"importing {module_name} for on_failure_callback raised "
                   f"{type(exc).__name__}: {exc} (callback not run)")
        return None
    # dag_id first, as one file can declare several DAGs; then any DAG with the task.
    ordered = sorted(dags, key=lambda d: getattr(d, "dag_id", None) != dag_id)
    for dag in ordered:
        task = dag.task_dict.get(task_id)
        if task is not None:
            return getattr(task, "on_failure_callback", None)
    _lifecycle(f"no task {task_id} in the DAGs of {module_name} (callback not run)")
    return None


def _dag_context():
    """Return Airflow's DagContext (Task SDK first, then Airflow 2), or None."""
    for name in ("airflow.sdk.definitions._internal.contextmanager", "airflow.models.dag"):
        try:
            context = getattr(importlib.import_module(name), "DagContext", None)
        except ImportError:
            continue
        if context is not None and hasattr(context, "current_autoregister_module_name"):
            return context
    return None


def _task_module_name(module_name: str) -> str:
    """The name the task module is imported under: its own, or a private alias
    when it is named like a standard library module (#2564), which its name
    no longer reaches once the standard library comes first."""
    if user_module_file(module_name, USER_DIRS) is None:
        return module_name
    return f"_dexaflow_task_module_{module_name}"


def _import_task_module(module_name: str):
    """Import the task's module (the DAG file, or a module beside it), then take
    the root logger back from whatever logging setup the import ran (#2754)."""
    module = _load_task_module(module_name)
    log_events.take_over()
    return module


def _load_task_module(module_name: str):
    """Load the task's module. A module named like a standard library module is
    loaded from its file under a private alias, so the standard library module
    stays what every other import gets (#2564)."""
    path = user_module_file(module_name, USER_DIRS)
    if path is None:
        return importlib.import_module(module_name)
    alias = _task_module_name(module_name)
    if alias in sys.modules:
        return sys.modules[alias]
    spec = importlib.util.spec_from_file_location(alias, path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[alias] = module
    try:
        spec.loader.exec_module(module)
    except BaseException:
        del sys.modules[alias]
        raise
    return module


def _import_dags(module_name: str) -> list:
    """Import module_name and return the DAGs it declares. A `with DAG():` or a
    called @dag is usually bound to no module variable, so the import runs the
    way Airflow's DagBag runs it: with DagContext auto-registering every DAG
    the module closes. DAGs bound to module variables are added as well."""
    dag_context = _dag_context()
    loaded_as = _task_module_name(module_name)
    if dag_context is not None:
        previous = dag_context.current_autoregister_module_name
        dag_context.current_autoregister_module_name = loaded_as
    try:
        # A module imported earlier ran with no DagContext watching (dag.py can
        # define the operator class itself), so it runs again to register.
        module = sys.modules.get(loaded_as)
        if module is not None:
            module = importlib.reload(module)
        else:
            module = _import_task_module(module_name)
    finally:
        if dag_context is not None:
            dag_context.current_autoregister_module_name = previous
    dags = []
    if dag_context is not None:
        dags = [dag for dag, mod in list(dag_context.autoregistered_dags) if mod is module]
    for value in vars(module).values():
        bound = isinstance(getattr(value, "task_dict", None), dict)
        if bound and all(value is not d for d in dags):
            dags.append(value)
    return dags


# _TYPE_TAG marks an operator argument the compiler could not carry as JSON
# (#2339); _decode_operator_args rebuilds it before the operator is built.
_TYPE_TAG = "__dexaflow_type__"


def _decode_operator_args(args: dict) -> dict:
    """Rebuild the tagged values of the captured operator's args (#2339): a
    ``timedelta`` at any depth from its seconds, and a function (a PythonSensor's
    python_callable) read off this task in the DAG module that declares it. A tag
    the runtime does not know, or a function it cannot read, raises: building the
    operator without it would run the task wrong."""
    tasks: dict[str, object] = {}

    def task_in(module_name: str):
        if module_name not in tasks:
            tasks[module_name] = _task_from_dag_module(module_name)
        return tasks[module_name]

    def decode(value):
        if isinstance(value, list):
            return [decode(item) for item in value]
        if not isinstance(value, dict):
            return value
        kind = value.get(_TYPE_TAG)
        if kind is None:
            return {key: decode(item) for key, item in value.items()}
        if kind == "timedelta":
            return timedelta(seconds=value["seconds"])
        if kind == "task_attr":
            task = task_in(value["module"])
            attr = getattr(task, value["attr"], None)
            if not callable(attr):
                raise RuntimeError(
                    f"task {task.task_id} in {value['module']} has no callable "
                    f"{value['attr']!r} to pass to its operator")
            return attr
        raise RuntimeError(
            f"unknown operator argument type {kind!r}: the task image's runtime is older "
            "than the compiler that built dag.json; rebuild the image")

    return {name: decode(value) for name, value in args.items()}


def _locked_for_execution(op):
    """The copy of op that Airflow's task runner executes
    (``ti.task = ti.task.prepare_for_execution()``). Locked, an assignment to a
    template field inside execute or poke (PythonSensor sets op_kwargs to the
    whole context) skips BaseOperator's XComArg dependency walk, which on an
    unlocked operator recursed through the context's own task. An operator
    without the method is returned as it is."""
    prepare = getattr(op, "prepare_for_execution", None)
    return prepare() if callable(prepare) else op


def _task_from_dag_module(module_name: str):
    """Import the DAG module and return this task (LEOFLOW_DAG_ID, LEOFLOW_TASK_ID)
    as dag.py declares it. Raises when the module has no such task."""
    dag_id = os.environ.get("LEOFLOW_DAG_ID", "")
    task_id = os.environ.get("LEOFLOW_TASK_ID", "")
    _lifecycle(f"loading task {task_id} from {module_name} for its operator arguments")
    dags = _import_dags(module_name)
    # dag_id first, as one file can declare several DAGs; then any DAG with the task.
    for dag in sorted(dags, key=lambda d: getattr(d, "dag_id", None) != dag_id):
        task = dag.task_dict.get(task_id)
        if task is not None:
            return task
    raise RuntimeError(f"no task {task_id} in the DAGs of {module_name}")


def _operator_dag():
    """Return an Airflow DAG named LEOFLOW_DAG_ID for the captured operator to be
    built in (#2850), or None without Airflow or a DAG id. Airflow builds every
    operator inside its DAG; one built without a DAG reads ``adhoc_<owner>`` as
    its dag_id, which provider operators write into job labels and job ids. The
    DAG carries the id only: the operator's default_args travel as its own
    argument (the compiler captures them). Templates keep rendering as they
    did without a DAG, an undefined name as empty text, and a template file
    (a field ending in the operator's template_ext, such as .sql) is read from
    the task's working directory, where the DAG folder is."""
    dag_id = os.environ.get("LEOFLOW_DAG_ID", "")
    if not dag_id:
        return None
    try:
        from airflow.sdk import DAG
    except ImportError:
        try:
            from airflow import DAG
        except ImportError:
            return None
    try:
        from jinja2 import Undefined
    except ImportError:
        return None
    dag = DAG(dag_id=dag_id, schedule=None, template_undefined=Undefined,
              template_searchpath=[os.getcwd()])
    # Airflow's DAG folder is where the DAG file is, the first place it looks
    # for a template file; built here it would be this module's directory.
    dag.fileloc = os.path.join(os.getcwd(), "dag.py")
    return dag


def run_operator(operator_class: str, args: dict) -> None:
    """Instantiate and execute a captured Airflow operator/sensor (ADR 0040 Phase
    A): ``import_string(class)(task_id, **args) → render_template_fields → execute``.
    The provider is installed in the task image (declared via connectors:/
    dependencies:); connections resolve from AIRFLOW_CONN_* exactly as a hook's do.
    """
    _lifecycle(f"loading operator {operator_class}")
    module_name, _, class_name = operator_class.rpartition(".")
    if not module_name:
        raise ValueError(f"operator class must be dotted, got {operator_class!r}")
    op_cls = getattr(importlib.import_module(module_name), class_name)
    log_events.take_over()
    task_id = os.environ.get("LEOFLOW_TASK_ID", class_name)
    kwargs = _merge_operator_xcom(_decode_operator_args(dict(args)))
    dag = _operator_dag()
    if dag is not None:
        kwargs["dag"] = dag
    op = op_cls(task_id=task_id, **kwargs)
    op = _locked_for_execution(op)
    chosen = _capture_branch(op)

    context = _operator_context(task=op)
    # Task-level params= sit on op.params; Airflow renders {{ params.x }} against
    # context["params"], which merges them under the run conf (conf wins, as with
    # dag_run_conf_overrides_params). Without this they render empty (#1841).
    context["params"] = {**_task_params(op), **context["params"]}
    try:
        _render_operator_fields(op, class_name, context)
    except TemplateRenderError as exc:
        # The attempt fails before execute(), as on Airflow (ADR 0084): running
        # with the raw template text would send it to the external system.
        _lifecycle(str(exc))
        context["exception"] = exc
        _maybe_fire_on_failure_callback(context, _operator_failure_callback(op))
        raise

    _lifecycle(f"executing {class_name}.execute()")
    try:
        with _current_context(context), _on_kill_at_sigterm(op, class_name):
            result = _run_execute(op, context)
    except TaskTerminated as exc:
        # Stopped by the agent (#2854): on_kill already ran. The attempt fails,
        # and a terminal attempt still gets its on_failure_callback.
        context["exception"] = exc
        _maybe_fire_on_failure_callback(context, _operator_failure_callback(op))
        raise
    except Exception as exc:  # noqa: BLE001, translate reschedule/deferral; re-raise the rest
        if _is_reschedule_exc(exc):
            _signal_reschedule(exc, class_name)  # writes the file + SystemExit, or raises
        if _is_skip_exc(exc):
            _signal_skip(exc, class_name)  # writes the file + SystemExit when wired
        if _is_deferral_exc(exc):
            raise RuntimeError(
                f"{class_name} asked to defer (deferrable=True), which Dexaflow does not "
                f"support yet (ADR 0040 Phase C, no triggerer). Pass deferrable=False, "
                f"the operator runs synchronously in the pod (poke-style).") from exc
        _signal_final_failure(exc, class_name)
        # A genuine failure (not a reschedule/deferral): run the on_failure_callback
        # on the terminal attempt before re-raising, so the task's failed state is
        # unchanged (#424 inc 4b). The callback comes from the task in dag.py
        # (#484), and gets the error as context["exception"].
        context["exception"] = exc
        _maybe_fire_on_failure_callback(context, _operator_failure_callback(op))
        raise
    _write_return(result)
    if chosen is not None:
        if not chosen:
            raise branch.BranchDecisionError(
                f"{class_name}.execute returned without choosing the tasks to follow")
        branch.record(chosen[-1], context["ti"].pushed, _lifecycle)
    _write_extra_links(op, context["ti"].pushed)
    _write_xcom_pushes(context["ti"].pushed)


def _capture_branch(op) -> list | None:
    """For a branch provider operator (BranchSQLOperator, #2349), replace the
    instance's skip_all_except and do_branch so the ids its execute chooses are
    kept for the agent instead of skipping tasks through Airflow's metadata
    database. Returns the list the chosen ids are appended to, or None for a
    task that is not a branch."""
    if os.environ.get(branch.BRANCH_KIND_ENV) != "branch":
        return None
    chosen: list = []

    def skip_all_except(ti, branch_task_ids):
        chosen.append(branch_task_ids)

    def do_branch(context, branches_to_execute):
        chosen.append(branches_to_execute)
        return branches_to_execute

    op.skip_all_except = skip_all_except
    op.do_branch = do_branch
    return chosen


def _render_operator_fields(op, class_name: str, context: dict) -> None:
    """Render the operator's template fields in place, raising
    :class:`TemplateRenderError` when any of them fails (ADR 0084). Airflow's
    templater logs the failing field through stdlib logging only, so the field is
    found again here: each field's value from before the render is rendered on its
    own, in order, and the first one that raises is the one named."""
    template_fields = tuple(getattr(op, "template_fields", None) or ())
    originals = [(name, getattr(op, name, None)) for name in template_fields]
    try:
        op.render_template_fields(context)
    except Exception as exc:  # noqa: BLE001 (any render failure fails the attempt)
        field = _failing_template_field(op, originals, context)
        raise TemplateRenderError(field, class_name, exc) from exc


def _failing_template_field(op, originals, context) -> str | None:
    """Return the first template field whose original value fails to render on its
    own, or None when none does or the operator has no ``render_template``."""
    render = getattr(op, "render_template", None)
    if not callable(render):
        return None
    for name, value in originals:
        if not value:
            continue
        try:
            render(value, context)
        except Exception:  # noqa: BLE001, S112 (a raise is the answer being looked for)
            return name
    return None


class _Macros:
    """The ``macros`` context key: the Task SDK's macros module, loaded on first
    use so a task that never reads it pays no import, or the runtime's own subset
    (:mod:`leoflow_runtime.macros`) when the SDK is not installed (#1843)."""

    _module = None

    def __getattr__(self, name: str):
        if name.startswith("__"):
            raise AttributeError(name)
        if self._module is None:
            self._module = _load_macros_module()
        return getattr(self._module, name)


def _load_macros_module():
    """Import the Task SDK's macros module, or the runtime's fallback without it."""
    try:
        return importlib.import_module("airflow.sdk.execution_time.macros")
    except ImportError:
        from leoflow_runtime import macros

        return macros


def _task_params(op) -> dict:
    """Return the operator's task-level params as a plain dict. Airflow keeps them
    in a ParamsDict, whose items resolve to their values; anything unreadable
    yields {} so a param problem never hides the run conf."""
    try:
        return dict(getattr(op, "params", None) or {})
    except Exception:  # noqa: BLE001 (e.g. a required Param with no value)
        return {}


def _ti_key():
    """Build the TaskInstanceKey a link's get_link expects, from the run-context env.
    Returns None when Airflow is not importable (e.g. the runtime's Airflow-free unit
    tests), so callers fall back to the format_str path."""
    try:
        from airflow.models.taskinstancekey import TaskInstanceKey
    except Exception:  # noqa: BLE001, no Airflow in this env
        return None
    try:
        try_number = int(os.environ.get("LEOFLOW_TRY_NUMBER", "1"))
    except (TypeError, ValueError):
        try_number = 1
    return TaskInstanceKey(
        dag_id=os.environ.get("LEOFLOW_DAG_ID", ""),
        task_id=os.environ.get("LEOFLOW_TASK_ID", ""),
        run_id=os.environ.get("LEOFLOW_RUN_ID", ""),
        try_number=try_number,
        map_index=-1,
    )


def _generic_link_url(link, op, ti_key, pushed: dict) -> str:
    """Resolve a link's URL the way Airflow's UI does: call ``link.get_link(op,
    ti_key)``, but bridge ``BaseXCom.get_value`` to the params the operator persisted
    via ti.xcom_push (captured in ``pushed``) instead of the metastore we don't have.
    This is provider-agnostic: Google, Amazon, Azure, … all resolve through their own
    get_link (#375 / #379). Best-effort: any failure yields ""."""
    try:
        from airflow.sdk.bases.xcom import BaseXCom
    except Exception:  # noqa: BLE001, no Airflow in this env
        return ""
    orig = BaseXCom.get_value
    BaseXCom.get_value = staticmethod(lambda *, ti_key, key: pushed.get(key))
    try:
        return link.get_link(op, ti_key=ti_key) or ""
    except Exception:  # noqa: BLE001, a malformed link must not fail the task
        return ""
    finally:
        BaseXCom.get_value = orig


def _format_link_url(link, op, pushed: dict) -> str:
    """Fallback for Google-style links (BaseGoogleLink._format_link) when the generic
    get_link path is unavailable (no Airflow): fills the link's format_str from the
    captured params."""
    key = getattr(link, "key", None)
    value = pushed.get(key) if key else None
    if isinstance(value, str) and value.startswith("http"):
        return value
    if not isinstance(value, dict):
        return ""
    fmt = getattr(link, "_format_link", None)
    if not callable(fmt):
        return ""
    conf = {**(getattr(op, "extra_links_params", {}) or {}), **value}
    conf.setdefault("namespace", "default")  # mirrors BaseGoogleLink.get_config
    try:
        return fmt(**conf) or ""
    except Exception:  # noqa: BLE001, best-effort
        return ""


def _extra_links(op, pushed: dict) -> dict:
    """Compute the operator's UI deep-link buttons (operator_extra_links) from the
    params it persisted via ti.xcom_push during execute() (ADR 0040, #375). Primary
    path copies Airflow's own generic resolution (:func:`_generic_link_url`,
    ``link.get_link`` with a bridged XCom), which works for every provider; the
    format_str path (:func:`_format_link_url`) is the fallback when Airflow is absent.
    Best-effort: a link that cannot be computed is skipped, never raised.
    """
    out: dict = {}
    ti_key = _ti_key()
    for link in getattr(op, "operator_extra_links", ()) or ():
        name = getattr(link, "name", None)
        if not name:
            continue
        url = _generic_link_url(link, op, ti_key, pushed) if ti_key is not None else ""
        if not url:
            url = _format_link_url(link, op, pushed)
        if url:
            out[name] = url
    return out


def _write_extra_links(op, pushed: dict) -> None:
    """Write the computed operator_extra_links to LEOFLOW_EXTRA_LINKS_PATH as a
    ``{name: url}`` JSON map for the agent to ship back (ADR 0040, #375). Nothing is
    written when the operator exposes no resolvable link."""
    links = _extra_links(op, pushed)
    if not links:
        return
    path = os.environ.get("LEOFLOW_EXTRA_LINKS_PATH")
    if not path:
        return
    with open(path, "w", encoding="utf-8") as fh:
        json.dump(links, fh)
    _lifecycle(f"extra links: {sorted(links)}")


def _write_xcom_pushes(pushed: dict) -> None:
    """Write the operator's custom-keyed ti.xcom_push values to LEOFLOW_PUSHES_PATH
    as a ``{key: value}`` JSON map for the agent to store as XComs, multi-key XCom, so
    operator pushes show in the XCom tab like Airflow. ``return_value`` is excluded (it
    travels via :func:`_write_return`); nothing is written when there are no custom keys."""
    pushes = {k: v for k, v in pushed.items() if k != "return_value"}
    if not pushes:
        return
    path = os.environ.get("LEOFLOW_PUSHES_PATH")
    if not path:
        return
    with open(path, "w", encoding="utf-8") as fh:
        json.dump(pushes, fh)
    _lifecycle(f"xcom pushes: {sorted(pushes)}")


def _is_reschedule_exc(exc: BaseException) -> bool:
    """True if exc is Airflow's AirflowRescheduleException (matched by name across
    the MRO, so the runtime needn't import Airflow to recognize it). Reschedule
    mode is ADR 0040 Phase B; until then we translate it to a clear error instead
    of leaking a raw traceback (review polish #5)."""
    return any(base.__name__ == "AirflowRescheduleException" for base in type(exc).__mro__)


def _signal_reschedule(exc: BaseException, class_name: str) -> None:
    """A reschedule-mode sensor poked not-ready: if the agent wired
    RESCHEDULE_PATH_ENV, write the requested reschedule time there and exit with the
    reschedule sentinel so the agent reports up_for_reschedule: releasing the pod,
    consuming no retry budget (ADR 0040 Phase B, #380). If unwired (an older agent),
    fall back to a clear error rather than a silent sentinel exit. Never returns."""
    path = os.environ.get(RESCHEDULE_PATH_ENV)
    when = getattr(exc, "reschedule_date", None)
    if not path or when is None:
        raise RuntimeError(
            f"{class_name} asked to reschedule (sensor mode='reschedule'); this build "
            f"is not wired to deliver it (ADR 0040 Phase B, #380). Use mode='poke': "
            f"the sensor holds the worker until its condition is met.") from exc
    with open(path, "w", encoding="utf-8") as fh:
        fh.write(when.isoformat() if hasattr(when, "isoformat") else str(when))
    _lifecycle(f"{class_name} rescheduled until {when}")
    raise SystemExit(RESCHEDULE_EXIT_CODE)


def _is_skip_exc(exc: BaseException) -> bool:
    """True if exc is Airflow's AirflowSkipException or a subclass (matched by name
    across the MRO, so the runtime needn't import Airflow). A sensor with
    soft_fail=True raises it on timeout too."""
    return any(base.__name__ == "AirflowSkipException" for base in type(exc).__mro__)


def _signal_skip(exc: BaseException, name: str) -> None:
    """The task skipped itself (#2347): if the agent wired SKIP_PATH_ENV, write the
    exception's message there and exit with SKIP_EXIT_CODE, so the agent reports the
    attempt skipped. No on_failure_callback runs, as on Airflow. Unwired (an older
    agent), it returns and the exception fails the task as before."""
    path = os.environ.get(SKIP_PATH_ENV)
    if not path:
        return
    reason = str(exc)[:_SKIP_REASON_LIMIT]
    with open(path, "w", encoding="utf-8") as fh:
        fh.write(reason)
    _lifecycle(f"{name} skipped itself" + (f": {reason}" if reason else ""))
    sys.stdout.flush()
    sys.stderr.flush()
    raise SystemExit(SKIP_EXIT_CODE)


def _is_final_failure_exc(exc: BaseException) -> bool:
    """True if exc is Airflow's AirflowFailException or AirflowSensorTimeout, or
    a subclass (matched by name across the MRO, so the runtime needn't import
    Airflow). Airflow fails these without a retry: the task asked to fail for
    good, or a sensor ran out of its timeout."""
    return any(base.__name__ in _FINAL_FAILURE_EXCEPTIONS for base in type(exc).__mro__)


def _signal_final_failure(exc: BaseException, name: str) -> None:
    """Mark this attempt's failure final when exc asks for it: if the agent wired
    FINAL_FAILURE_PATH_ENV, write the exception's class name there, so the agent
    reports the failure without a retry, and treat the attempt as the last for
    the on_failure_callback. Returns either way: the caller re-raises, and the
    task fails with its traceback as before. Unwired (an older agent), nothing
    changes and the task keeps its retries."""
    global _final_failure
    path = os.environ.get(FINAL_FAILURE_PATH_ENV)
    if not path or not _is_final_failure_exc(exc):
        return
    with open(path, "w", encoding="utf-8") as fh:
        fh.write(type(exc).__name__)
    _final_failure = True
    _lifecycle(f"{name} raised {type(exc).__name__}: failing without a retry")


def _is_deferral_exc(exc: BaseException) -> bool:
    """True if exc is Airflow's TaskDeferred (matched by name across the MRO, so the
    runtime needn't import Airflow). A deferrable operator (deferrable=True) raises
    it to suspend onto a trigger; Dexaflow has no triggerer yet (ADR 0040 Phase C),
    so we translate it into a clear "set deferrable=False" error rather than leaking
    a raw TaskDeferred traceback."""
    return any(base.__name__ == "TaskDeferred" for base in type(exc).__mro__)
