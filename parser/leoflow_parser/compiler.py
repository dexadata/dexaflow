"""Compile an Airflow DAG into the canonical Dexaflow dag.json.

The compiler imports the DAG module through Airflow's DagBag (which never runs
task bodies), inspects ``dag.task_dict``, and maps each operator to a Dexaflow
task. It supports Python (including TaskFlow ``@task``), Bash, and HTTP tasks.
"""
from __future__ import annotations

import functools
import inspect
import json
import math
import os
import runpy
import sys
import types
import warnings
from datetime import datetime, time, timedelta, timezone
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from .errors import (
    CompileError,
    MissingModuleError,
    ProviderNotAvailableError,
    UnsupportedConstructError,
    UnsupportedOperatorError,
    source_line,
)

# Per-project config arrives from the Go CLI via this env var. The CLI parses
# dexaflow.yaml with gopkg.in/yaml.v3 and hands the resolved (defaults
# applied) struct here as JSON, so the parser has zero third-party deps and
# the Go side stays the single source of truth for the config schema.
_CONFIG_ENV = "LEOFLOW_PROJECT_CONFIG_JSON"

# The rules the Go scheduler evaluates, with Airflow 3 semantics (ADR 0064 D2).
# one_done, all_skipped and the all_done_* variants are still refused.
_SUPPORTED_TRIGGER_RULES = {
    "all_success",
    "all_failed",
    "all_done",
    "one_success",
    "one_failed",
    "none_failed",
    "none_failed_min_one_success",
    "none_skipped",
    "always",
}


def _synchronous_deferrable(config: dict) -> bool:
    """compat.deferrable from dexaflow.yaml (#2444); refuse is the default."""
    compat = config.get("compat") or {}
    return compat.get("deferrable") == "synchronous"


def compile_dag(
    source: str,
    config_path: str,
    image: str,
    dag_version: str = "dev",
) -> dict[str, Any]:
    """Compile the DAG in ``source`` into a dag.json dictionary."""
    config = _load_config(config_path)
    _PROJECT_IMPORTS.clear()
    dag = _load_dag(source, config.get("dag_id"))
    _warn_unshipped_imports(source, config)
    _reject_unhonored_dag_args(dag)
    _reject_reserved_task_ids(dag)

    spec: dict[str, Any] = {
        "schema_version": "1.0",
        "dag_id": dag.dag_id,
        "dag_version": dag_version,
        "image": image,
        "tasks": [_map_task(task, source, dag, _synchronous_deferrable(config))
                  for task in _ordered_tasks(dag)],
    }
    groups = _task_groups(dag)
    _expand_time_branch_follows(spec["tasks"], groups)
    if groups:
        spec["task_groups"] = groups
    callbacks = _dag_callbacks(dag)
    if callbacks:
        # The callables cannot travel in dag.json: the runtime imports this
        # module and reads them off the DAG (ADR 0113).
        spec["dag_callbacks"] = callbacks
        spec["dag_module"] = Path(source).stem

    schedule = _schedule(dag)
    if schedule is not None:
        spec["schedule"] = schedule
    # dexaflow.yaml names the owner of every DAG of the project; without it the
    # DAG's default_args owner is the owner of its tasks, as on Airflow (#2914).
    owner = config.get("owner") or _default_args_owner(dag)
    if owner:
        spec["owner"] = owner
    doc_md = _doc_md(dag)
    if doc_md:
        # Shown behind the DAG page's "Dag Docs" button (#2910).
        spec["doc_md"] = doc_md
    tags = config.get("tags") or sorted(getattr(dag, "tags", []) or [])
    if tags:
        spec["tags"] = list(tags)
    # Declared secret sets (ADR 0045, ADR 0055): the per-DAG variables/connections
    # a task may receive. Airflow-native keys, distinct from connectors: (pip
    # provider packages, ADR 0038) which is a build concern the parser never emits.
    # Absent or empty declares nothing: omit the key so the compiled shape of a
    # DAG that declares nothing is unchanged (additive/back-compatible).
    connections = config.get("connections")
    if connections:
        spec["connections"] = list(connections)
    variables = config.get("variables")
    if variables:
        spec["variables"] = list(variables)
    default_args = _default_args(config)
    if default_args:
        spec["default_args"] = default_args
    shown_default_args = _shown_default_args(dag)
    if shown_default_args:
        spec["airflow_default_args"] = shown_default_args
    params = _params(dag)
    if params:
        spec["params"] = params
        # JSON objects carry no order once the server decodes them, so the
        # declared order (what the trigger form shows, as in Airflow) goes in
        # its own list. One param has no order to keep.
        if len(params) > 1:
            spec["param_order"] = list(params)
    # Scheduling/metadata attributes the domain + scheduler honor. Emitted only
    # when set, so a DAG that declares none keeps its compiled shape.
    description = getattr(dag, "description", None)
    if isinstance(description, str) and description:
        spec["description"] = description
    start_date = _start_date(dag)
    if start_date:
        spec["start_date"] = start_date
    zone = _schedule_timezone(dag)
    if zone:
        spec["schedule_timezone"] = zone
    mar = getattr(dag, "max_active_runs", None)
    if isinstance(mar, int) and not isinstance(mar, bool) and mar > 0:
        spec["max_active_runs"] = mar
    mat = _max_active_tasks(dag)
    if mat is not None:
        spec["max_active_tasks"] = mat
    if getattr(dag, "catchup", None) is True:
        spec["catchup"] = True
    # Both values are kept: False makes a DAG start active on a server that
    # pauses new DAGs, True the other way round. Unset is omitted and the server
    # setting decides. Read only when the DAG is first registered.
    paused = getattr(dag, "is_paused_upon_creation", None)
    if isinstance(paused, bool):
        spec["is_paused_upon_creation"] = paused
    return spec


# DAG_CALLBACK_TASK_ID is the task id of the attempt that runs a DAG's
# on_failure_callback or on_success_callback once its run settles (ADR 0113).
# It is reserved: a user task with this id would share its row, its token and
# its XCom key with that attempt.
DAG_CALLBACK_TASK_ID = "__dag_callback__"

# The DAG-level callbacks Dexaflow runs, in the order dag_callbacks lists them.
_DAG_CALLBACKS = (("on_failure_callback", "on_failure"),
                  ("on_success_callback", "on_success"))


def _dag_callbacks(dag) -> list[str]:
    """Which DAG-level callbacks the DAG declares (ADR 0113): a callable, a
    Notifier or a non-empty list of them counts; None and an empty list do not."""
    return [name for attr, name in _DAG_CALLBACKS if _is_callback(getattr(dag, attr, None))]


def _reject_reserved_task_ids(dag) -> None:
    if DAG_CALLBACK_TASK_ID in (getattr(dag, "task_dict", None) or {}):
        raise ValueError(
            f"task id {DAG_CALLBACK_TASK_ID!r} in DAG {dag.dag_id!r} is reserved: "
            "Dexaflow runs the DAG's on_failure_callback and on_success_callback "
            "as a task instance with this id. Rename the task.")


_MAX_ACTIVE_TASKS_DOCS = (
    "https://dexaflow.dexadata.ai/author-dags/dag-authoring/"
    "#task-concurrency-per-run-max_active_tasks"
)


def _max_active_tasks(dag) -> int | None:
    """The DAG's max_active_tasks, a cap per DAG run as in Airflow 3 (#2427).

    None when unset, so a DAG that sets none keeps its compiled shape. A value
    that is not a positive integer is refused rather than dropped: the author
    asked for a cap, and running without one would be a silent change. The
    Airflow 2 name ``concurrency``, removed in Airflow 3, is refused by name.
    """
    if hasattr(dag, "concurrency"):
        raise ValueError(
            f"DAG {dag.dag_id!r} sets concurrency={dag.concurrency!r}, which Airflow 3 "
            "removed. Use max_active_tasks instead: it caps the task instances active "
            f"at once in each run of the DAG (see {_MAX_ACTIVE_TASKS_DOCS})."
        )
    value = getattr(dag, "max_active_tasks", None)
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise ValueError(
            f"DAG {dag.dag_id!r} sets max_active_tasks={value!r}; it must be a "
            "positive integer, the number of task instances that may be queued or "
            "running at once in each run of the DAG. Remove it for no cap "
            f"(see {_MAX_ACTIVE_TASKS_DOCS})."
        )
    return value


def _load_config(path: str) -> dict[str, Any]:
    """Resolve the project config, preferring the Go-marshalled JSON in
    ``LEOFLOW_PROJECT_CONFIG_JSON`` (production path: the CLI parses the
    YAML and hands us the result). Falls back to reading ``path`` as JSON
    when the env var is unset: kept for direct test invocation. We do NOT
    fall back to YAML on disk: PyYAML was vendored solely to bridge this
    handshake and was removed at the alpha cut; pointing at a ``.yaml``
    path without the env var yields a clear actionable error rather than
    a silent ImportError."""
    raw = os.environ.get(_CONFIG_ENV)
    if raw is not None:
        if raw.strip() == "":
            return {}
        try:
            data = json.loads(raw)
        except json.JSONDecodeError as exc:  # pragma: no cover - operator error
            raise ValueError(
                f"{_CONFIG_ENV} is set but does not contain valid JSON: {exc}"
            ) from exc
        return data or {}
    if not path:
        raise ValueError(
            f"no project config available: set {_CONFIG_ENV} (the Dexaflow CLI "
            "does this automatically) or pass a JSON config file path"
        )
    if not os.path.isfile(path):
        raise ValueError(
            f"no project config available: {_CONFIG_ENV} is unset and "
            f"{path!r} does not exist. The Dexaflow CLI normally sets the "
            "env var; if you are invoking the parser directly, set it or "
            "pass a path to a JSON config file."
        )
    suffix = os.path.splitext(path)[1].lower()
    if suffix in (".yaml", ".yml"):
        raise ValueError(
            f"YAML config files are no longer parsed in-process (PyYAML was "
            f"removed at the alpha cut). Set {_CONFIG_ENV} to the JSON "
            f"output of `dexaflow compile` config resolution, or convert "
            f"{path!r} to JSON."
        )
    with open(path, encoding="utf-8") as handle:
        return json.loads(handle.read() or "{}") or {}


def _load_dag(source: str, dag_id: str | None):
    """Load the DAG(s) from ``source`` and select one. The default backend is the
    dependency-free structural shim (ADR 0024); set LEOFLOW_PARSER_BACKEND=airflow
    to use the real Airflow DagBag (requires apache-airflow installed)."""
    if os.environ.get("LEOFLOW_PARSER_BACKEND") == "airflow":
        dags, error = _load_dags_airflow(source)
    else:
        dags, error = _load_dags_shim(source)

    if isinstance(error, _Refusal):
        raise error.raise_as(source)
    if error:
        raise CompileError(f"failed to import {source}: {error}", source=source)
    if not dags:
        raise ValueError(f"no DAG found in {source}")
    if dag_id and dag_id in dags:
        return dags[dag_id]
    if dag_id:
        raise ValueError(f"DAG {dag_id!r} not found in {source}; found {sorted(dags)}")
    if len(dags) > 1:
        raise ValueError(f"multiple DAGs in {source}; set dag_id in dexaflow.yaml")
    return next(iter(dags.values()))


def _ensure_shim_on_path() -> None:
    """Put the bundled `airflow` shim first on sys.path so the user's DAG imports
    resolve to it, dropping any real-airflow modules already imported in-process."""
    shim_dir = os.path.join(os.path.dirname(os.path.abspath(__file__)), "_shim")
    try:
        sys.path.remove(shim_dir)
    except ValueError:
        pass
    sys.path.insert(0, shim_dir)
    for name in list(sys.modules):
        if (name == "airflow" or name.startswith("airflow.")) and \
                shim_dir not in (getattr(sys.modules[name], "__file__", "") or ""):
            del sys.modules[name]


# The files of the DAG's folder that its last shim import loaded as modules,
# relative to the folder (#2841). compile_dag compares them with what the
# generated Dockerfile copies.
_PROJECT_IMPORTS: list[str] = []


def _record_project_imports(source_dir: str, source: str, names: set[str]) -> None:
    """Remember the files under ``source_dir`` that the modules in ``names`` were
    loaded from, other than the DAG source itself."""
    folder = Path(source_dir).resolve()
    own = Path(source).resolve()
    # Only installed code inside the DAG folder (a .venv there) is left out;
    # a prefix holding the folder (a project under /usr/local) is not.
    installed = [r for r in _installed_roots() if r != folder and r.is_relative_to(folder)]
    found = set()
    for name in names:
        file = getattr(sys.modules.get(name), "__file__", None)
        if not file:
            continue
        path = Path(file).resolve()
        if path == own or not path.is_relative_to(folder):
            continue
        # A virtualenv in the project (site-packages under it) is installed
        # code, which the image installs from dependencies, not include_paths.
        if any(path.is_relative_to(root) for root in installed):
            continue
        found.add(path.relative_to(folder).as_posix())
    _PROJECT_IMPORTS[:] = sorted(found)


def _installed_roots() -> list[Path]:
    """The directories installed packages load from: every sys.path entry that
    is a site-packages or dist-packages directory, and the interpreter's
    prefixes."""
    roots = {Path(p).resolve() for p in (sys.prefix, sys.base_prefix) if p}
    for entry in sys.path:
        if entry and Path(entry).name in ("site-packages", "dist-packages"):
            roots.add(Path(entry).resolve())
    return sorted(roots)


def _warn_unshipped_imports(source: str, config: dict[str, Any]) -> None:
    """Name on stderr the project modules dag.py imports that the generated
    Dockerfile will not copy (#2841). The parser runs in the project folder,
    where they are, so the compile passes and the task fails in its pod with
    ModuleNotFoundError. The image carries dag.py, the include_paths entries
    and the dbt group projects. A project with its own Dockerfile decides with
    its COPY lines, a dbt group at the root ships everything, and a DAG source
    in a subdirectory is placed apart, so those are left alone. A source
    mode deploy that sends the project as a source package (ADR 0125) carries
    them, and says so in DEXAFLOW_SOURCE_PACKAGE_COMPILE."""
    if os.environ.get("DEXAFLOW_SOURCE_PACKAGE_COMPILE") == "1":
        return
    folder = Path(source).resolve().parent
    if "/" in _clean_project_path(config.get("dag_source") or "dag.py") or config.get("dbt"):
        return
    build = config.get("build") or {}
    if build.get("dockerfile") or (folder / "Dockerfile").exists():
        return
    groups = [_clean_project_path((g or {}).get("project"))
              for g in (config.get("dbt_groups") or {}).values()]
    if "." in groups:
        return
    shipped = [p for p in groups + [_clean_project_path(p) for p in
                                    config.get("include_paths") or []] if p != "."]
    missing = []
    for rel in _PROJECT_IMPORTS:
        if any(rel == p or rel.startswith(p + "/") for p in shipped):
            continue
        entry = rel.split("/", 1)[0] if "/" in rel else rel
        if entry not in missing:
            missing.append(entry)
    if missing:
        listed = ", ".join(missing)
        print(f"warning: {Path(source).name} imports {listed} from the project, which the "
              f"image will not carry, so the task would fail with ModuleNotFoundError; "
              f"add {listed} to include_paths in dexaflow.yaml", file=sys.stderr)


def _clean_project_path(value) -> str:
    """A project-relative path from dexaflow.yaml in one spelling: no leading
    "./", no trailing slash, "." for the project itself."""
    text = str(value or "").strip()
    return os.path.normpath(text).replace(os.sep, "/") if text else "."


def _load_dags_shim(source: str):
    """Exec the DAG file against the structural shim; return ({dag_id: DAG}, error).
    An unsupported operator surfaces as a clear import error (ADR 0024); the
    error is a _Refusal that keeps the class of the refusal and the dag.py line."""
    _ensure_shim_on_path()
    import airflow._core as core  # the shim

    core.reset()
    # Put the DAG's own directory on sys.path so sibling-module imports
    # (`from helpers import ...` next to dag.py) resolve, as Airflow's DagBag does.
    # It goes after the standard library, as Airflow appends its DAGs folder: a
    # sibling email.py or queue.py must not replace the stdlib module for every
    # import the DAG makes (#2564).
    source_dir = os.path.dirname(os.path.abspath(source))
    added_dir = source_dir not in sys.path
    if added_dir:
        sys.path.insert(_after_stdlib(sys.path), source_dir)
        _warn_stdlib_shadows(source_dir)
    before = set(sys.modules)
    try:
        runpy.run_path(source, run_name="__leoflow_dag__")
    except ModuleNotFoundError as exc:
        if _is_removed_core_operator_module(exc.name):
            return {}, _Refusal(UnsupportedOperatorError,
                                _removed_core_operator_hint(exc.name), exc, source)
        if _is_provider_module(exc.name):
            return {}, _Refusal(ProviderNotAvailableError,
                                _provider_import_hint(exc.name), exc, source)
        return {}, _Refusal(_missing_module_class(exc.name),
                            _missing_module_hint(exc.name), exc, source)
    except ImportError as exc:
        # A missing name the shim does not provide (e.g. `chain`, a Branch operator).
        return {}, _Refusal(_import_error_class(exc), _import_error_hint(exc), exc, source)
    except NotImplementedError as exc:
        # A construct the shim deliberately rejects (e.g. dynamic task mapping).
        return {}, _Refusal(UnsupportedConstructError, _unsupported(str(exc)), exc, source)
    finally:
        _record_project_imports(source_dir, source, set(sys.modules) - before)
        # Isolate compiles: drop modules the DAG imported (incl. sibling helpers)
        # and remove its directory, so repeated compiles never serve stale code.
        for name in set(sys.modules) - before:
            del sys.modules[name]
        if added_dir:
            try:
                sys.path.remove(source_dir)
            except ValueError:
                pass
    return dict(core.COLLECTED), None


def _stdlib_dir() -> str:
    """The directory of the standard library this interpreter runs."""
    return os.path.dirname(os.__file__)


def _is_stdlib_entry(entry: str, stdlib: str) -> bool:
    """Whether a sys.path entry holds the standard library: its directory, its
    zip, or a directory under it (lib-dynload) that is not site-packages."""
    entry = os.path.abspath(entry) if entry else ""
    if not entry:
        return False
    if entry == stdlib:
        return True
    if entry.endswith(".zip") and os.path.dirname(entry) == os.path.dirname(stdlib):
        return True
    return entry.startswith(stdlib + os.sep) and \
        not any(part in entry for part in ("site-packages", "dist-packages"))


def _after_stdlib(path: list[str]) -> int:
    """The sys.path index right after the last standard library entry, so a
    directory inserted there loses to the stdlib and beats third-party packages
    (#2564). With no stdlib entry found, the end."""
    stdlib = _stdlib_dir()
    last = -1
    for i, entry in enumerate(path):
        if _is_stdlib_entry(entry, stdlib):
            last = i
    return last + 1 if last >= 0 else len(path)


def _warn_stdlib_shadows(directory: str) -> None:
    """Warn about files in the DAG's directory named like a standard library
    module: the stdlib wins, so `import <name>` there does not reach the file."""
    names = getattr(sys, "stdlib_module_names", frozenset())
    try:
        entries = sorted(os.listdir(directory))
    except OSError:
        return
    for entry in entries:
        stem, ext = os.path.splitext(entry)
        package = not ext and os.path.isfile(os.path.join(directory, entry, "__init__.py"))
        is_module = ext == ".py" or package
        if is_module and stem in names and not stem.startswith("_"):
            print(f"warning: {os.path.join(directory, entry)} is named like the standard "
                  f"library module {stem!r}; `import {stem}` resolves to the standard "
                  "library, as in Airflow. Rename the file to import it.", file=sys.stderr)


class _Refusal:
    """A refusal met while dag.py was imported: the CompileError class that
    names its cause, the message, and the original exception, whose traceback
    holds the dag.py line."""

    def __init__(self, cls: type[CompileError], detail: str, exc: BaseException,
                 source: str) -> None:
        self.cls = cls
        self.detail = detail
        self.exc = exc
        self.line = source_line(exc.__traceback__, source)

    def raise_as(self, source: str) -> CompileError:
        """The CompileError to raise, chained to the original exception so the
        printed traceback keeps its dag.py frame."""
        where = f"{source}, line {self.line}" if self.line else source
        err = self.cls(f"failed to import {where}: {self.detail}",
                       source=source, line=self.line)
        err.__cause__ = self.exc
        return err


def _missing_module_class(name: str | None) -> type[CompileError]:
    """The class for a module that cannot be imported: an Airflow module (or an
    asset, timetable or Cosmos module) is a construct Dexaflow does not support;
    any other module is missing from the compile's interpreter."""
    if not name or name == "airflow" or name.startswith("airflow.") \
            or name == "cosmos" or name.startswith("cosmos."):
        return UnsupportedConstructError
    if any(name == m or name.startswith(m + ".") for m in _ASSET_MODULES):
        return UnsupportedConstructError
    return MissingModuleError


def _import_error_class(exc: ImportError) -> type[CompileError]:
    """The class for a name the shim does not export: an operator or a sensor
    is an unsupported operator, any other name an unsupported construct."""
    missing = _missing_import_name(str(exc)) or ""
    if missing.endswith(("Operator", "Sensor")) and missing != "EmptyOperator":
        return UnsupportedOperatorError
    return UnsupportedConstructError


def _unsupported(detail: str) -> str:
    if "not supported by Dexaflow" in detail:
        return detail
    return (f"{detail}: not supported by Dexaflow "
            f"(supported: Bash, Empty, Http, Python/@task; no dynamic task mapping)")


_SETUP_TEARDOWN_NAMES = frozenset({"setup", "teardown"})
# Airflow's airflow.sdk has no EmptyOperator, so the task image cannot import it
# from there either (#2337); the message names the module that has it.
_EMPTY_OPERATOR_IMPORT = (
    "EmptyOperator is not in airflow.sdk, in Airflow or in Dexaflow: import it with "
    "`from airflow.providers.standard.operators.empty import EmptyOperator`"
)


def _import_error_hint(exc: ImportError) -> str:
    """The message for a name the shim does not export. The setup and teardown
    decorators get their own advice; every other missing
    name keeps the generic not-supported wording."""
    missing = _missing_import_name(str(exc))
    if missing == "EmptyOperator" and "airflow.sdk" in str(exc):
        return _EMPTY_OPERATOR_IMPORT
    if missing in _ASSET_NAMES:
        return _ASSET_REFUSAL.format(what=missing)
    if missing in _TIMETABLE_NAMES:
        return _TIMETABLE_REFUSAL.format(what=missing)
    if missing in _SETUP_TEARDOWN_NAMES:
        from airflow._core import SETUP_TEARDOWN_REFUSAL

        return SETUP_TEARDOWN_REFUSAL
    return _unsupported(str(exc))


# Assets (#2352) and timetables (#2351): named, with the issue that tracks them,
# instead of the generic wording (#2451).
_ASSET_NAMES = frozenset({
    "Asset", "AssetAlias", "AssetAll", "AssetAny", "AssetWatcher", "asset", "Dataset",
    "DatasetAlias",
})
_ASSET_MODULES = ("airflow.datasets", "airflow.sdk.definitions.asset", "airflow.assets")
_ASSET_REFUSAL = (
    "{what}: assets and asset driven schedules are not supported by Dexaflow yet "
    "(https://github.com/dexadata/dexaflow/issues/2352, #2352). Schedule the DAG "
    "with a cron string, or wait on the upstream data with a reschedule-mode sensor."
)
_TIMETABLE_REFUSAL = (
    "{what}: Dexaflow supports one timetable, CronTriggerTimetable(cron, "
    "timezone=...), imported from airflow.sdk (#2351). Use it, a cron string or a "
    "preset such as @daily. airflow.timetables belongs to Airflow's scheduler and is "
    "not in the task image."
)
_TIMETABLE_NAMES = frozenset({
    "CronDataIntervalTimetable", "DeltaDataIntervalTimetable", "DeltaTriggerTimetable",
    "EventsTimetable", "MultipleCronTriggerTimetable", "ContinuousTimetable",
    "NullTimetable", "OnceTimetable", "AssetOrTimeSchedule", "PartitionedAssetTimetable",
    "CronPartitionTimetable", "Timetable",
})
_COSMOS_REFUSAL = (
    "{what}: Astronomer Cosmos (DbtDag, DbtTaskGroup) is not supported by Dexaflow, "
    "which runs dbt projects itself: use dbt_group() from dexaflow "
    "(https://dexaflow.dexadata.ai/author-dags/dbt/)."
)


def _missing_module_hint(name: str | None) -> str:
    """The message for a module the DAG imports that cannot be found while it is
    compiled: an Airflow module the shim does not provide is a Dexaflow
    limitation, any other module is missing from the interpreter that runs the
    compile (#2451)."""
    what = f"module {name!r}"
    if not name:
        return _unsupported(what)
    if any(name == m or name.startswith(m + ".") for m in _ASSET_MODULES):
        return _ASSET_REFUSAL.format(what=what)
    if name == "airflow.timetables" or name.startswith("airflow.timetables."):
        return _TIMETABLE_REFUSAL.format(what=what)
    if name == "cosmos" or name.startswith("cosmos."):
        return _COSMOS_REFUSAL.format(what=what)
    if name == "airflow" or name.startswith("airflow."):
        return _unsupported(what)
    return (
        f"{what} is not installed in the Python that compiles the DAG: the compile "
        "runs dag.py to read its structure, so every module it imports at the top "
        "must import there. Install it in that environment, or import it inside the "
        "task body, which only runs in the task image (declare it in dexaflow.yaml "
        "dependencies:)."
    )


def _missing_import_name(message: str) -> str | None:
    """The name in "cannot import name 'X' from ...", or None."""
    prefix = "cannot import name '"
    start = message.find(prefix)
    if start < 0:
        return None
    start += len(prefix)
    end = message.find("'", start)
    return message[start:end] if end > start else None


_REMOVED_CORE_OPERATORS_PREFIX = "airflow.operators."


def _is_removed_core_operator_module(name: str | None) -> bool:
    """True for a core ``airflow.operators.<x>`` module. These operators were
    removed from Airflow core in 3.0 and relocated to
    apache-airflow-providers-standard, so they are never aliasable: aliasing the
    2.x-only spelling would accept a DAG that no Airflow-3 install can run."""
    return bool(name) and name.startswith(_REMOVED_CORE_OPERATORS_PREFIX)


def _removed_core_operator_hint(name: str) -> str:
    """Actionable message for a removed core-operator import. It names the
    canonical ``airflow.providers.standard.operators.<x>`` replacement (which the
    shim supports) instead of falling through to the generic operator-unsupported
    wording, so a migrating author sees the exact spelling to switch to.

    ``name`` is the failed module, e.g. 'airflow.operators.bash'; the submodule
    tail (``bash``) maps 1:1 onto the standard provider's operators package."""
    submodule = name[len(_REMOVED_CORE_OPERATORS_PREFIX):]
    canonical = "airflow.providers.standard.operators"
    if submodule:
        canonical = f"{canonical}.{submodule}"
    return (
        f"{name!r} was removed from Airflow core in 3.0 and relocated to the "
        f"standard provider. Import from {canonical!r} instead "
        f"(the apache-airflow-providers-standard package). Dexaflow targets "
        f"Airflow 3, so the pre-3 core-operator spelling is not accepted."
    )


def _is_provider_module(name: str | None) -> bool:
    """True for an Airflow provider module (`airflow.providers.<x>`), except the
    bundled `standard` provider, which the shim supplies, so a failure there is
    a real bug, not a missing-dependency the connectors: hint would address."""
    if not name:
        return False
    return name.startswith("airflow.providers.") and not name.startswith(
        "airflow.providers.standard"
    )


def _provider_import_hint(name: str) -> str:
    """Actionable message for a provider hook/operator imported at the DAG module
    top level. Dexaflow parses DAGs without providers installed, so the import
    fails here even when the provider IS declared: the fix is to import it inside
    the @task body (which the parser never executes) and declare it so it lands in
    the task runtime. ADR 0038 #2.

    `name` is the failed module, e.g. 'airflow.providers.postgres'. We do not
    translate it to a connector short name here (that mapping is the Go catalog's
    job); we point at the mechanism so the message stays correct for every
    provider, curated or not."""
    return (
        f"{name!r} is an Airflow provider imported at the DAG module top level, "
        f"which Dexaflow cannot resolve while parsing (providers are not installed "
        f"in the parser). Import the hook/operator INSIDE your @task function, and "
        f"declare the provider in dexaflow.yaml via `connectors:` (short names like "
        f"postgres, http) or `dependencies:` (an explicit pip package) so it is "
        f"installed in the task runtime."
    )


def _load_dags_airflow(source: str):
    """Fallback loader using the real Airflow DagBag (opt-in)."""
    from airflow.dag_processing.dagbag import DagBag

    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        bag = DagBag(dag_folder=source, include_examples=False)
    error = f"{bag.import_errors}" if bag.import_errors else None
    return dict(bag.dags), error


# Airflow's TaskGroup defaults: a group that keeps them emits neither key.
_GROUP_UI_DEFAULTS = {"ui_color": "CornflowerBlue", "ui_fgcolor": "#000"}

_GROUP_NEIGHBORS = ("upstream_group_ids", "downstream_group_ids",
                     "upstream_task_ids", "downstream_task_ids")


def _group_id(group) -> str | None:
    """A group's full id, or None for Airflow's root group (no id)."""
    return getattr(group, "group_id", None) if group is not None else None


def _task_groups(dag) -> list[dict[str, Any]]:
    """The DAG's task groups for dag.json (#2338), in definition order: id,
    parent, and the UI attributes that differ from Airflow's defaults."""
    groups = getattr(dag, "task_groups", None)
    if groups is None:  # real Airflow: every group but the root, by id
        groups = [g for g in (getattr(dag, "task_group_dict", None) or {}).values()]
    out = []
    for group in groups:
        gid = _group_id(group)
        if not gid:
            continue
        entry: dict[str, Any] = {"group_id": gid}
        parent = _group_id(getattr(group, "parent", None) or getattr(group, "parent_group", None))
        if parent:
            entry["parent"] = parent
        if getattr(group, "tooltip", ""):
            entry["tooltip"] = str(group.tooltip)
        for key, default in _GROUP_UI_DEFAULTS.items():
            value = getattr(group, key, default)
            if value and value != default:
                entry[key] = str(value)
        # The groups and tasks wired straight to the group, which the graph
        # draws through the group's join nodes (#2848). Real Airflow keeps the
        # same four sets; the root group's id is None and is left out.
        for key in _GROUP_NEIGHBORS:
            ids = sorted(str(i) for i in (getattr(group, key, None) or ()) if i)
            if ids:
                entry[key] = ids
        out.append(entry)
    return out


def _ordered_tasks(dag) -> list[Any]:
    return [dag.task_dict[task_id] for task_id in sorted(dag.task_dict)]


# A task's literal args (call_args / operator_args) ride as a SINGLE environment
# variable at dispatch (LEOFLOW_CALL_ARGS_JSON / LEOFLOW_OPERATOR_ARGS). POSIX caps
# a single env var at ~128 KiB on Linux; 100 KiB leaves headroom for the rest of
# the process environment. Over that, dispatch fails with a cryptic OS error, so
# gate it at compile with a clear pointer to the right pattern (#149).
_MAX_LITERAL_ARG_BYTES = 100 * 1024


def _check_literal_payload_size(task_id: str, kind: str, payload: dict[str, Any]) -> None:
    """Reject a literal-arg payload too large to ride in one env var at dispatch
    (#149). ``kind`` is "call_args" or "operator_args"; the error names the task,
    the size, and the fix (small constants only; large data via a Connection or
    external storage fetched inside the task)."""
    size = len(json.dumps(payload).encode("utf-8"))
    if size > _MAX_LITERAL_ARG_BYTES:
        raise ValueError(
            f"{kind} on task {task_id!r} is {size} bytes, over the "
            f"{_MAX_LITERAL_ARG_BYTES}-byte compile limit: it rides as a single "
            f"environment variable at dispatch and would exceed the POSIX env-var "
            f"limit, failing the task with a cryptic OS error. Pass small constants "
            f"only: for large data use a Connection or external storage (e.g. S3/GCS) "
            f"and fetch it inside the task."
        )


def _sets_deferrable(task) -> bool:
    args = getattr(task, "__leoflow_args__", None) or {}
    return getattr(task, "deferrable", None) is True or args.get("deferrable") is True


def _reject_deferrable(task) -> None:
    """Refuse an operator that sets ``deferrable=True`` at COMPILE time, before the
    image build: rather than letting it fail inside the pod after ``execute()``
    raises TaskDeferred (the runtime keeps its own reject as defense-in-depth).
    Explicit-kwarg only: an operator whose deferrable defaults through Airflow
    config carries no kwarg here, so this never fires on it. Dexaflow has no
    triggerer, so deferral is not supported; the fix is a synchronous poke, a
    reschedule-mode sensor, or compat.deferrable: synchronous (#2444).
    """
    if _sets_deferrable(task):
        raise ValueError(
            f"task {task.task_id!r} sets deferrable=True, which Dexaflow does not "
            "support (no triggerer). Set deferrable=False so the operator runs "
            "synchronously in the pod (poke-style), or use a reschedule-mode "
            "sensor for a long wait. To compile every deferrable=True of the project "
            "that way without editing the DAG, set in dexaflow.yaml:\n"
            "  compat:\n    deferrable: synchronous"
        )


# ExternalTaskSensor compiles to an external_wait the scheduler evaluates
# against its own tables, with no pod (ADR 0103, #2342). Only the provider's
# own class: a subclass may override poke(), so it stays refused below.
_EXTERNAL_TASK_SENSOR = "airflow.providers.standard.sensors.external_task.ExternalTaskSensor"

# The sensor arguments that would need author code or a state Dexaflow does not
# have, refused by name (ADR 0103 item 1).
_EXTERNAL_WAIT_REFUSED = {
    "execution_date_fn": "a callable, which the scheduler would have to run; use execution_delta",
    "logical_date_fn": "a callable, which the scheduler would have to run; use execution_delta",
    "external_task_group_id": "not supported yet; name the group's tasks in external_task_ids",
    "soft_fail": "not supported yet; the wait fails instead of skipping",
    "never_fail": "not supported yet",
    "exponential_backoff": "not supported; the wait looks again every poke_interval",
    "max_wait": "not supported; the wait looks again every poke_interval",
}
_EXTERNAL_WAIT_STATES = ("allowed_states", "failed_states", "skipped_states")


def _is_external_task_sensor(task) -> bool:
    klass = type(task)
    return (klass.__name__ == "ExternalTaskSensor"
            and getattr(klass, "__leoflow_operator_class__", None) == _EXTERNAL_TASK_SENSOR)


def _external_wait_spec(task, dag) -> dict[str, Any]:
    """Capture an ExternalTaskSensor as JSON literals (ADR 0103 item 1). Every
    value must be a literal: a callable or a Jinja template would make the
    scheduler run the author's code, so it is refused naming the field."""
    args = dict(getattr(dag, "default_args", None) or {})
    args.update(getattr(task, "__leoflow_args__", None) or {})
    where = f"ExternalTaskSensor on task {task.task_id!r}"

    def refuse(field: str, why: str):
        raise ValueError(f"{where}: {field} is {why} (ADR 0103).")

    for field, why in _EXTERNAL_WAIT_REFUSED.items():
        value = args.get(field)
        if value is not None and value is not False:
            refuse(field, why)

    def text(field: str, value) -> str:
        if not isinstance(value, str) or not value:
            refuse(field, f"{value!r}; it must be a non-empty string")
        if "{{" in value or "{%" in value:
            refuse(field, "a Jinja template, which the scheduler would have to render; "
                          "use a literal value")
        return value

    spec: dict[str, Any] = {"external_dag_id": text("external_dag_id", args.get("external_dag_id"))}
    one, many = args.get("external_task_id"), args.get("external_task_ids")
    if one is not None and many is not None:
        refuse("external_task_id", "set together with external_task_ids; set only one")
    ids = [one] if one is not None else list(many or [])
    if ids:
        spec["external_task_ids"] = [text("external_task_ids", i) for i in ids]
    for field in _EXTERNAL_WAIT_STATES:
        states = args.get(field)
        if states is None:
            continue
        if isinstance(states, str) or not isinstance(states, (list, tuple, set, frozenset)):
            refuse(field, f"{states!r}; it must be a list of states")
        spec[field] = [text(field, str(getattr(st, "value", st))) for st in states]
    delta = args.get("execution_delta")
    if delta is not None:
        spec["execution_delta_seconds"] = _whole_seconds(where, "execution_delta", delta)
    if args.get("check_existence"):
        spec["check_existence"] = True
    for field, key in (("poke_interval", "poke_interval_seconds"), ("timeout", "timeout_seconds")):
        value = args.get(field)
        if value is not None:
            seconds = _whole_seconds(where, field, value)
            if seconds < 0:
                refuse(field, "negative")
            spec[key] = seconds
    return spec


def _whole_seconds(where: str, field: str, value) -> int:
    if isinstance(value, bool):
        raise ValueError(f"{where}: {field} is {value!r}; give a timedelta or seconds (ADR 0103).")
    if isinstance(value, timedelta):
        seconds = value.total_seconds()
    elif isinstance(value, (int, float)):
        seconds = float(value)
    else:
        raise ValueError(f"{where}: {field} is {value!r}; give a timedelta or seconds (ADR 0103).")
    if seconds != int(seconds):
        raise ValueError(f"{where}: {field} is {value!r}, which is not a whole number "
                         "of seconds (ADR 0103).")
    return int(seconds)


# TriggerDagRunOperator compiles to a trigger_dag_run task: the scheduler
# creates the run itself, with no pod (ADR 0103 item 4, #2343). Only the
# provider's own class: a subclass may override execute(), so it stays refused.
_TRIGGER_DAG_RUN = "airflow.providers.standard.operators.trigger_dagrun.TriggerDagRunOperator"

# The operator arguments that would need author code or something Dexaflow does
# not have, refused by name.
_TRIGGER_REFUSED = {
    "trigger_run_id_fn": "a callable, which the scheduler would have to run",
    "openlineage_inject_parent_info": "not supported",
}
# The template spellings of the source run's own logical date, the one
# template the scheduler resolves without rendering anything.
_SOURCE_LOGICAL_DATE = {
    "{{ logical_date }}", "{{logical_date}}", "{{ ts }}", "{{ts}}",
    "{{ dag_run.logical_date }}", "{{dag_run.logical_date}}",
}


def _is_trigger_dag_run(task) -> bool:
    klass = type(task)
    captured = klass.__dict__.get("__leoflow_operator_class__")
    if captured is not None:
        return captured == _TRIGGER_DAG_RUN
    return f"{klass.__module__}.{klass.__qualname__}" == _TRIGGER_DAG_RUN


def _trigger_dag_run_spec(task, dag) -> dict[str, Any]:
    """Capture a TriggerDagRunOperator as JSON literals (ADR 0103 item 1). A
    callable or a Jinja template would make the scheduler run the author's
    code, so it is refused naming the field; the one exception is a logical
    date set to the source run's own ({{ logical_date }} and its spellings)."""
    args = dict(getattr(dag, "default_args", None) or {})
    args.update(getattr(task, "__leoflow_args__", None) or {})
    where = f"TriggerDagRunOperator on task {task.task_id!r}"

    def refuse(field: str, why: str):
        raise ValueError(f"{where}: {field} is {why} (ADR 0103).")

    for field, why in _TRIGGER_REFUSED.items():
        value = args.get(field)
        if value is not None and value is not False:
            refuse(field, why)

    def literal(field: str, value):
        if callable(value):
            refuse(field, "a callable, which the scheduler would have to run")
        if isinstance(value, str) and ("{{" in value or "{%" in value):
            refuse(field, "a Jinja template, which the scheduler would have to render; "
                          "use a literal value")
        if isinstance(value, dict):
            for k, v in value.items():
                literal(f"{field}[{k!r}]", v)
        elif isinstance(value, (list, tuple)):
            for i, v in enumerate(value):
                literal(f"{field}[{i}]", v)
        return value

    def text(field: str, value) -> str:
        if not isinstance(value, str) or not value:
            refuse(field, f"{value!r}; it must be a non-empty string")
        return literal(field, value)

    spec: dict[str, Any] = {"trigger_dag_id": text("trigger_dag_id", args.get("trigger_dag_id"))}
    run_id = args.get("trigger_run_id")
    if run_id is not None:
        spec["trigger_run_id"] = text("trigger_run_id", run_id)
    conf = args.get("conf")
    if conf is not None:
        if not isinstance(conf, dict):
            refuse("conf", f"{conf!r}; it must be a dict")
        literal("conf", conf)
        try:
            spec["conf"] = json.loads(json.dumps(conf))
        except (TypeError, ValueError):
            refuse("conf", "not JSON serializable")
    logical = args.get("logical_date")
    if isinstance(logical, str) and logical.strip() in _SOURCE_LOGICAL_DATE:
        spec["logical_date_from_run"] = True
    elif isinstance(logical, datetime):
        if logical.tzinfo is None:
            refuse("logical_date", f"{logical!r}, a naive datetime; give a timezone")
        spec["logical_date"] = logical.isoformat()
    elif isinstance(logical, str):
        literal("logical_date", logical)
        try:
            parsed = datetime.fromisoformat(logical)
        except ValueError:
            refuse("logical_date", f"{logical!r}, not an ISO 8601 time")
        if parsed.tzinfo is None:
            refuse("logical_date", f"{logical!r}, a time with no timezone")
        spec["logical_date"] = parsed.isoformat()
    elif logical is not None:
        refuse("logical_date", f"{logical!r}; give a datetime, an ISO 8601 string or "
                               "\"{{ logical_date }}\"")
    for field in ("reset_dag_run", "wait_for_completion", "skip_when_already_exists",
                  "fail_when_dag_is_paused"):
        if args.get(field):
            spec[field] = True
    for field in ("allowed_states", "failed_states"):
        states = args.get(field)
        if states is None:
            continue
        if isinstance(states, str) or not isinstance(states, (list, tuple, set, frozenset)):
            refuse(field, f"{states!r}; it must be a list of states")
        spec[field] = [text(field, str(getattr(st, "value", st))) for st in states]
    poke = args.get("poke_interval")
    if poke is not None:
        seconds = _whole_seconds(where, "poke_interval", poke)
        if seconds < 0:
            refuse("poke_interval", "negative")
        spec["poke_interval_seconds"] = seconds
    return spec


# ExternalTaskMarker does nothing when it runs: it compiles to a bash task that
# runs `true`, like EmptyOperator, carrying the DAG and task a clear of it
# reaches (ADR 0103 item 6, #2344). Only the provider's own class.
_EXTERNAL_TASK_MARKER = "airflow.providers.standard.sensors.external_task.ExternalTaskMarker"
# The marker's logical date the clear API follows: only the source run's own,
# Airflow's default, in any of its spellings.
_MARKER_SOURCE_DATE = _SOURCE_LOGICAL_DATE | {
    "{{ logical_date.isoformat() }}", "{{logical_date.isoformat()}}",
    "{{ execution_date.isoformat() }}", "{{execution_date.isoformat()}}",
}
_MARKER_DEFAULT_DEPTH = 10


def _is_external_task_marker(task) -> bool:
    klass = type(task)
    captured = klass.__dict__.get("__leoflow_operator_class__")
    if captured is not None:
        return captured == _EXTERNAL_TASK_MARKER
    return f"{klass.__module__}.{klass.__qualname__}" == _EXTERNAL_TASK_MARKER


def _external_task_marker_spec(task, dag) -> dict[str, Any]:
    """Capture an ExternalTaskMarker as JSON literals. The clear API follows
    it into the other DAG's runs at the same logical date, so a template or
    another date is refused naming the field."""
    args = dict(getattr(dag, "default_args", None) or {})
    args.update(getattr(task, "__leoflow_args__", None) or {})
    if not hasattr(task, "__leoflow_args__"):
        # The real Airflow class (golden backend) keeps them as attributes.
        for field in ("external_dag_id", "external_task_id", "logical_date", "recursion_depth"):
            args.setdefault(field, getattr(task, field, None))
    where = f"ExternalTaskMarker on task {task.task_id!r}"

    def refuse(field: str, why: str):
        raise ValueError(f"{where}: {field} is {why} (ADR 0103).")

    def text(field: str, value) -> str:
        if not isinstance(value, str) or not value:
            refuse(field, f"{value!r}; it must be a non-empty string")
        if "{{" in value or "{%" in value:
            refuse(field, "a Jinja template, which the clear would have to render; "
                          "use a literal value")
        return value

    spec: dict[str, Any] = {
        "external_dag_id": text("external_dag_id", args.get("external_dag_id")),
        "external_task_id": text("external_task_id", args.get("external_task_id")),
    }
    for field in ("logical_date", "execution_date"):
        value = args.get(field)
        if value is None:
            continue
        if not isinstance(value, str) or value.strip() not in _MARKER_SOURCE_DATE:
            refuse(field, f"{value!r}; only the run's own logical date (the default) "
                          "is supported")
    depth = args.get("recursion_depth")
    if depth is not None:
        if isinstance(depth, bool) or not isinstance(depth, int) or depth < 2 or depth > 100:
            refuse("recursion_depth", f"{depth!r}; give a whole number from 2 to 100")
        if depth != _MARKER_DEFAULT_DEPTH:
            spec["recursion_depth"] = depth
    return spec


# The standard time sensors compile to a time_wait the scheduler waits on its
# own clock, with no pod (ADR 0103 item 8, #2345). Only the provider's own
# classes: a subclass may override poke(), so it stays refused below.
_TIME_SENSORS = {
    "airflow.providers.standard.sensors.time_delta.TimeDeltaSensor": ("delta", "delta"),
    "airflow.providers.standard.sensors.time_delta.TimeDeltaSensorAsync": ("delta", "delta"),
    "airflow.providers.standard.sensors.time_delta.WaitSensor": ("wait", "time_to_wait"),
    "airflow.providers.standard.sensors.time.TimeSensor": ("time_of_day", "target_time"),
    "airflow.providers.standard.sensors.time.TimeSensorAsync": ("time_of_day", "target_time"),
    "airflow.providers.standard.sensors.date_time.DateTimeSensor": ("datetime", "target_time"),
    "airflow.providers.standard.sensors.date_time.DateTimeSensorAsync": ("datetime", "target_time"),
}


def _time_sensor(task) -> tuple[str, str] | None:
    """(kind, field) of a standard time sensor, from the shim's capture of the
    exact class; a subclass carries no capture of its own."""
    return _TIME_SENSORS.get(type(task).__dict__.get("__leoflow_operator_class__", ""))


def _sensor_args(task, dag) -> dict[str, Any]:
    args = dict(getattr(dag, "default_args", None) or {})
    args.update(getattr(task, "__leoflow_args__", None) or {})
    return args


def _is_template(value) -> bool:
    return isinstance(value, str) and ("{{" in value or "{%" in value)


def _waits_in_scheduler(task, dag) -> bool:
    """A standard time sensor whose target is a literal. A Jinja target keeps
    running in its pod, as before #2345: rendering it in the scheduler would
    run the author's code there (ADR 0103 item 8)."""
    found = _time_sensor(task)
    if found is None:
        return False
    if _is_template(_sensor_args(task, dag).get(found[1])):
        print(f"task {task.task_id!r}: {type(task).__name__} has a templated {found[1]}, "
              "so it runs in its pod instead of waiting in the scheduler", file=sys.stderr)
        return False
    return True


def _time_wait_spec(task, dag, kind: str, field: str) -> dict[str, Any]:
    """Capture a time sensor as JSON literals (ADR 0103 item 8). The target
    must be a literal: rendering a template would make the scheduler run the
    author's code, so it is refused naming the field."""
    args = _sensor_args(task, dag)
    where = f"{type(task).__name__} on task {task.task_id!r}"

    def refuse(why: str):
        raise ValueError(f"{where}: {why} (ADR 0103).")

    value = args.get(field)
    spec: dict[str, Any] = {"kind": kind}
    if kind in ("delta", "wait"):
        seconds = _sensor_seconds(value, refuse, field)
        if kind == "wait" and seconds < 0:
            refuse(f"{field} is negative")
        spec["seconds"] = seconds
    elif kind == "time_of_day":
        if not isinstance(value, time):
            refuse(f"{field} is {value!r}; give a datetime.time")
        # A fraction of a second rounds up, so the wait never ends early.
        whole = min(value.hour * 3600 + value.minute * 60 + value.second
                    + (1 if value.microsecond else 0), 86399)
        spec["time_of_day"] = f"{whole // 3600:02d}:{whole // 60 % 60:02d}:{whole % 60:02d}"
        zone = _start_date_zone(dag)
        if zone:
            spec["timezone"] = zone
    else:
        spec["at"] = _sensor_instant(value, refuse, field)
    # A deferrable TimeSensor or DateTimeSensor defers with no timeout in
    # Airflow; TimeDeltaSensor passes its timeout, WaitSensor has none.
    no_timeout = kind in ("time_of_day", "datetime") and (
        type(task).__name__.endswith("Async") or bool(args.get("deferrable")))
    if no_timeout:
        spec["no_timeout"] = True
    timeout = args.get("timeout")
    if timeout is not None and kind != "wait" and not no_timeout:
        if isinstance(timeout, bool) or not isinstance(timeout, (int, float, timedelta)):
            refuse(f"timeout is {timeout!r}; give a timedelta or seconds")
        seconds = timeout.total_seconds() if isinstance(timeout, timedelta) else float(timeout)
        if seconds < 0:
            refuse("timeout is negative")
        spec["timeout_seconds"] = math.ceil(seconds)
    if args.get("soft_fail"):
        spec["soft_fail"] = True
    return spec


def _sensor_seconds(value, refuse, field: str) -> int:
    """A delta as the provider reads it: a timedelta, or an int (or an int
    string) of minutes. A fraction of a second rounds up."""
    if isinstance(value, timedelta):
        return math.ceil(value.total_seconds())
    if isinstance(value, bool) or value is None:
        refuse(f"{field} is {value!r}; give a timedelta or minutes")
    try:
        return int(value) * 60
    except (TypeError, ValueError):
        refuse(f"{field} is {value!r}; give a timedelta or minutes")
    raise AssertionError("unreachable")


def _sensor_instant(value, refuse, field: str) -> str:
    """A DateTimeSensor target as UTC RFC 3339; a naive one is UTC, Airflow's
    default timezone."""
    if isinstance(value, str):
        try:
            value = datetime.fromisoformat(value)
        except ValueError:
            refuse(f"{field} is {value!r}, which is not an ISO 8601 datetime")
    if not isinstance(value, datetime):
        refuse(f"{field} is {value!r}; give a datetime or an ISO 8601 string")
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    value = value.astimezone(timezone.utc)
    if value.microsecond:
        # A fraction of a second rounds up, so the wait never ends early.
        value = value.replace(microsecond=0) + timedelta(seconds=1)
    return value.strftime("%Y-%m-%dT%H:%M:%SZ")


# LatestOnlyOperator compiles to a latest_only task the scheduler answers from
# the run and the DAG's schedule, with no pod (#2348). Only the standard
# provider's own class: a subclass may override choose_branch, which nothing
# would run, so it stays refused below as a metadata database operator.
_LATEST_ONLY_CLASS = "airflow.providers.standard.operators.latest_only.LatestOnlyOperator"


def _is_latest_only(task) -> bool:
    """The exact LatestOnlyOperator class: the shim's capture of it, or the real
    class (the golden backend)."""
    klass = type(task)
    captured = klass.__dict__.get("__leoflow_operator_class__")
    if captured is not None:
        return captured == _LATEST_ONLY_CLASS
    return f"{klass.__module__}.{klass.__qualname__}" == _LATEST_ONLY_CLASS


# BranchDateTimeOperator and BranchDayOfWeekOperator compile to a time_branch
# task the scheduler decides from the clock or the run's logical date, with no
# pod (#2349). Only the standard provider's own classes: a subclass may
# override choose_branch, which nothing would run, so it stays refused as any
# other branch shape is.
_TIME_BRANCHES = {
    "airflow.providers.standard.operators.datetime.BranchDateTimeOperator": "datetime",
    "airflow.providers.standard.operators.weekday.BranchDayOfWeekOperator": "day_of_week",
}

_WEEK_DAYS = ("MONDAY", "TUESDAY", "WEDNESDAY", "THURSDAY", "FRIDAY", "SATURDAY", "SUNDAY")


def _time_branch(task) -> str | None:
    """The time_branch kind of the exact class, from the shim's capture of it or
    the real class (the golden backend); None for any other task."""
    klass = type(task)
    captured = klass.__dict__.get("__leoflow_operator_class__")
    name = captured if captured is not None else f"{klass.__module__}.{klass.__qualname__}"
    return _TIME_BRANCHES.get(name)


def _time_branch_spec(task, dag, kind: str) -> dict[str, Any]:
    """Capture a time branch as JSON literals (#2349). Each argument must be a
    literal the scheduler can read: a template would make it run the author's
    code, so it is refused naming the argument."""
    args = _sensor_args(task, dag)
    where = f"{type(task).__name__} on task {task.task_id!r}"

    def refuse(why: str):
        raise ValueError(f"{where}: {why} (#2349).")

    def arg(name: str):
        return args[name] if name in args else getattr(task, name, None)

    spec: dict[str, Any] = {
        "kind": kind,
        "follow_if_true": _follow_ids(
            arg("follow_task_ids_if_true"), "follow_task_ids_if_true", refuse),
        "follow_if_false": _follow_ids(
            arg("follow_task_ids_if_false"), "follow_task_ids_if_false", refuse),
    }
    if kind == "datetime":
        lower, upper = arg("target_lower"), arg("target_upper")
        if lower is None and upper is None:
            refuse("target_lower and target_upper are both None; set at least one")
        shapes = set()
        bounds = (("target_lower", "lower", lower), ("target_upper", "upper", upper))
        for name, key, value in bounds:
            if value is None:
                continue
            if isinstance(value, datetime):
                spec[f"{key}_at"] = _branch_instant(value, dag)
                shapes.add("datetime")
            elif isinstance(value, time):
                if value.tzinfo is not None:
                    refuse(f"{name} is {value!r}; give a time without a tzinfo, which the "
                           "DAG's timezone places")
                spec[f"{key}_time"] = _time_text(value)
                shapes.add("time")
            else:
                refuse(f"{name} is {value!r}; give a datetime.datetime or a datetime.time")
        if len(shapes) > 1:
            refuse("target_lower and target_upper mix a datetime and a time, which Airflow "
                   "cannot compare")
    else:
        spec["week_days"] = _iso_week_days(arg("week_day"), refuse)
    if arg("use_task_logical_date"):
        spec["use_logical_date"] = True
    zone = _start_date_zone(dag)
    if zone:
        spec["timezone"] = zone
    return spec


def _follow_ids(value, name: str, refuse) -> list[str]:
    """A follow argument as a list of ids, as BaseBranchOperator reads it: one
    id, or an iterable of ids. Task group ids are expanded once every task is
    compiled (_expand_time_branch_follows)."""
    if isinstance(value, str):
        value = [value]
    if value is None or isinstance(value, (bytes, dict)):
        refuse(f"{name} is {value!r}; give a task id or a list of task ids")
    try:
        ids = list(value)
    except TypeError:
        refuse(f"{name} is {value!r}; give a task id or a list of task ids")
    for item in ids:
        if not isinstance(item, str) or _is_template(item):
            refuse(f"{name} holds {item!r}; give literal task ids")
    return ids


def _time_text(value: time) -> str:
    text = f"{value.hour:02d}:{value.minute:02d}:{value.second:02d}"
    return f"{text}.{value.microsecond:06d}" if value.microsecond else text


def _branch_instant(value: datetime, dag) -> str:
    """A datetime bound in UTC RFC 3339. A naive one is in the DAG's timezone,
    read as Airflow's make_aware does: fold=1, so a wall clock that happens
    twice is its second occurrence, and one a daylight saving change skips
    takes the offset before the change."""
    if value.tzinfo is None:
        zone = getattr(_start_date_value(dag), "tzinfo", None) or timezone.utc
        aware = value.replace(tzinfo=zone, fold=1)
        if aware.astimezone(timezone.utc).astimezone(zone).replace(tzinfo=None) != value:
            aware = value.replace(tzinfo=zone, fold=0)
        value = aware
    value = value.astimezone(timezone.utc)
    layout = "%Y-%m-%dT%H:%M:%S.%fZ" if value.microsecond else "%Y-%m-%dT%H:%M:%SZ"
    return value.strftime(layout)


def _iso_week_days(value, refuse) -> list[int]:
    """week_day as sorted ISO weekdays, as WeekDay.validate_week_day reads it: a
    day's full name in any case, a WeekDay, or an iterable of either."""
    items = [value] if isinstance(value, (str, int)) else value
    try:
        items = list(items)
    except TypeError:
        refuse(f"week_day is {value!r}; give a day's name, a WeekDay, or a set of them")
    days = set()
    for item in items:
        if isinstance(item, str) and item.upper() in _WEEK_DAYS:
            days.add(_WEEK_DAYS.index(item.upper()) + 1)
        elif isinstance(item, int) and not isinstance(item, bool) and type(item) is not int \
                and 1 <= int(item) <= 7:
            # A WeekDay member (an IntEnum); a bare int is refused, as Airflow does.
            days.add(int(item))
        else:
            refuse(f"week_day holds {item!r}; give a day's full name or a WeekDay")
    if not days:
        refuse("week_day is empty")
    return sorted(days)


def _expand_time_branch_follows(tasks: list[dict[str, Any]], groups: list[dict[str, Any]]) -> None:
    """Expand a task group id in a time branch's follow lists to the group's
    root tasks, as Airflow's branch does, and refuse an id that is neither a
    task nor a group of the DAG (Airflow fails the task on it at run time)."""
    task_ids = {t["task_id"] for t in tasks}
    group_ids = {g["group_id"] for g in groups}
    for entry in tasks:
        spec = entry.get("time_branch")
        if spec is None:
            continue
        for key in ("follow_if_true", "follow_if_false"):
            out: list[str] = []
            for item in spec[key]:
                if item in task_ids:
                    found = [item]
                elif item in group_ids:
                    found = _group_roots(tasks, groups, item)
                else:
                    raise ValueError(
                        f"time branch task {entry['task_id']!r}: {key} names {item!r}, which "
                        "is neither a task nor a task group of the DAG (#2349).")
                out.extend(i for i in found if i not in out)
            spec[key] = out


def _group_roots(tasks: list[dict[str, Any]], groups: list[dict[str, Any]],
                 group_id: str) -> list[str]:
    """TaskGroup.roots: the group's tasks, nested groups included, with no
    upstream inside the group. Nesting follows each group's parent, not its id:
    a group under one with prefix_group_id=False does not carry the prefix."""
    parent = {g["group_id"]: g.get("parent") for g in groups}

    def inside(gid: str) -> bool:
        seen = set()
        while gid and gid not in seen:
            if gid == group_id:
                return True
            seen.add(gid)
            gid = parent.get(gid) or ""
        return False

    members = {t["task_id"] for t in tasks if inside(t.get("task_group") or "")}
    return sorted(t["task_id"] for t in tasks if t["task_id"] in members
                  and not members.intersection(t.get("depends_on") or []))


def _downgrade_deferrable(task, entry: dict[str, Any]) -> None:
    """compat.deferrable: synchronous (#2444): run a deferrable=True operator
    synchronously in its pod, and a sensor in mode="reschedule" so a long wait
    frees its pod between pokes. Airflow gives the same result; only where the
    wait happens differs. One stderr line per task says so."""
    args = entry.setdefault("operator_args", {})
    args["deferrable"] = False
    how = ""
    if _is_sensor(entry.get("operator_class", "")):
        args["mode"] = "reschedule"
        how = ' (mode="reschedule")'
    entry["deferrable_downgraded"] = True
    print(f"task {task.task_id!r}: deferrable=True runs synchronously in its pod{how} "
          "(compat.deferrable: synchronous)", file=sys.stderr)


def _is_sensor(operator_class: str) -> bool:
    return ".sensors." in operator_class or operator_class.endswith("Sensor")


# Operators that do their work in the Airflow metadata database, which a task
# pod does not have (#2336). They compiled as airflow_operator and failed on
# their first attempt. Matched on every class of the task's MRO, so a subclass
# is caught too; in the shim a captured class keeps its real name.
_CROSS_DAG_ADVICE = (
    "Run the dependent work in the same DAG, or wait on the upstream DAG's output "
    "(a file, a table, an API) with a reschedule-mode sensor"
)
_METADATA_DB_OPERATORS = {
    "ExternalTaskSensor": ("the state of another DAG's runs and tasks", _CROSS_DAG_ADVICE,
                           "#2340"),
    # Reached only by a subclass: the class itself compiles to a marker.
    "ExternalTaskMarker": ("the state of another DAG's runs and tasks",
                           "Use ExternalTaskMarker itself, which the Dexaflow clear "
                           "follows", "#2344"),
    # Reached only by a subclass: the class itself compiles to trigger_dag_run.
    "TriggerDagRunOperator": ("a new run of another DAG, created by the scheduler",
                              "Use TriggerDagRunOperator itself, which the Dexaflow "
                              "scheduler runs; a subclass's own execute would never run",
                              "#2343"),
    # Reached only by a subclass: the class itself compiles to latest_only.
    "LatestOnlyOperator": ("the DAG's run history",
                           "Use LatestOnlyOperator itself, which the Dexaflow scheduler "
                           "evaluates; a subclass's own choose_branch would never run",
                           "#2349"),
}
_METADATA_DB_DOCS = (
    "https://dexaflow.dexadata.ai/author-dags/operators-sensors/"
    "#operators-that-need-the-airflow-metadata-database"
)


def _class_names(task) -> list[str]:
    """The names of every class in the task's MRO, the task's own first."""
    return [klass.__name__ for klass in type(task).__mro__]


def _reject_metadata_db_operator(task) -> None:
    for base in _class_names(task):
        needs = _METADATA_DB_OPERATORS.get(base)
        if needs is None:
            continue
        what, advice, issue = needs
        name = type(task).__name__
        shown = name if name == base else f"{name} (a {base})"
        raise ValueError(
            f"operator {shown} on task {task.task_id!r} needs {what}, which Airflow "
            "keeps in its metadata database, and a Dexaflow task pod has none: it "
            f"would fail on its first attempt. {advice} (see {_METADATA_DB_DOCS}). "
            f"Support is tracked in https://github.com/dexadata/dexaflow/issues/"
            f"{issue[1:]} ({issue})."
        )


# Operators that cannot work in a Dexaflow task pod (#2449, #2450), matched on
# every class name of the task's MRO and on the captured class path, so a
# subclass is caught too. Each maps to why, and what to do instead.
_IMAGE_TASK_ADVICE = (
    "Run the work as a task of the DAG's own image: a @task, or a BashOperator "
    "calling the tool, with its dependencies declared in dexaflow.yaml")
_POD_OPERATOR_WHY = (
    "starts a pod of its own, outside the admission, pools, secret scoping and log "
    "capture Dexaflow applies to every task")
_UNRUNNABLE_OPERATORS = {
    "KubernetesPodOperator": (_POD_OPERATOR_WHY, _IMAGE_TASK_ADVICE),
    "KubernetesJobOperator": (_POD_OPERATOR_WHY, _IMAGE_TASK_ADVICE),
    "GKEStartPodOperator": (_POD_OPERATOR_WHY, _IMAGE_TASK_ADVICE),
    "GKEStartJobOperator": (_POD_OPERATOR_WHY, _IMAGE_TASK_ADVICE),
    "EksPodOperator": (_POD_OPERATOR_WHY, _IMAGE_TASK_ADVICE),
    "DockerOperator": ("needs a Docker daemon, which a task pod does not have",
                       _IMAGE_TASK_ADVICE),
    "DockerSwarmOperator": ("needs a Docker daemon, which a task pod does not have",
                            _IMAGE_TASK_ADVICE),
}
_UNRUNNABLE_MODULES = {
    "airflow.providers.cncf.kubernetes.operators.pod.": "KubernetesPodOperator",
    "airflow.providers.cncf.kubernetes.operators.job.": "KubernetesJobOperator",
    "airflow.providers.docker.operators.": "DockerOperator",
}
_HITL_MODULE = "airflow.providers.standard.operators.hitl."
_HITL_OPERATORS = frozenset({
    "HITLOperator", "ApprovalOperator", "HITLBranchOperator", "HITLEntryOperator",
})


def _reject_unrunnable_operator(task) -> None:
    """Refuse an operator that compiles but cannot do its work in a task pod:
    human in the loop operators, and the operators that start a pod or a
    container of their own, subclasses included."""
    names = _class_names(task)
    path = getattr(type(task), "__leoflow_operator_class__", "") or ""
    shown = names[0]
    if _HITL_OPERATORS.intersection(names) or path.startswith(_HITL_MODULE):
        raise ValueError(
            f"operator {shown} on task {task.task_id!r} waits for a person to answer in "
            "the Airflow UI, which needs the Airflow API server and a triggerer: "
            "not supported by Dexaflow, which has neither. Wait on the answer with a "
            "reschedule-mode sensor on your own approval store instead.")
    base = next((n for n in names if n in _UNRUNNABLE_OPERATORS), None)
    if base is None:
        base = next((cls for prefix, cls in _UNRUNNABLE_MODULES.items()
                     if path.startswith(prefix)), None)
    if base is not None:
        why, advice = _UNRUNNABLE_OPERATORS[base]
        label = shown if shown == base else f"{shown} (a {base})"
        raise ValueError(
            f"operator {label} on task {task.task_id!r} {why}, so it is not supported "
            f"by Dexaflow. {advice}.")


def _reject_provider_subclass(task) -> None:
    """Refuse a subclass of a captured provider operator (#2450): dag.json would
    name the parent's class path and the pod would run the parent. Checked after
    the branch and short-circuit refusals, which name the real problem first."""
    path = getattr(type(task), "__leoflow_operator_class__", "") or ""
    shown = type(task).__name__
    if path and "__leoflow_operator_class__" not in vars(type(task)):
        parent = next(klass for klass in type(task).__mro__
                      if "__leoflow_operator_class__" in vars(klass))
        raise ValueError(
            f"operator {shown} on task {task.task_id!r} subclasses the provider operator "
            f"{parent.__name__} ({path}). Dexaflow runs a provider operator by its own "
            f"class path, so it would run {parent.__name__} and drop every override of "
            f"{shown}: not supported yet. Call {parent.__name__} from a @task with the "
            "changed arguments, or move the extra logic into a @task before or after it.")


# Task arguments Dexaflow does not honor (#2336, #2448, #2449). A DAG that set
# one ran with other semantics than on Airflow, with no word; the parser refuses
# them instead. One table serves a task's own kwargs and the DAG's default_args,
# so the two cannot diverge. Each entry gives the values that stay accepted
# (Airflow's defaults), the issue that tracks support (or None), and what to do
# instead (or None).
_ALERTS_ADVICE = "Use an alerts: block in dexaflow.yaml."
_SIZE_ADVICE = "Set size: or resources: for the task in dexaflow.yaml."
_ASSETS_ADVICE = ("Assets are not supported yet "
                  "(https://github.com/dexadata/dexaflow/issues/2352).")
_UNHONORED_TASK_ARGS = {
    "wait_for_past_depends_before_skipping": ((False,), None,
                                              "A skip does not wait for the previous run; "
                                              "depends_on_past holds only a task that would "
                                              "start."),
    "priority_weight": ((1,), None, None),
    "weight_rule": ((None, "downstream"), None, None),
    "retry_policy": ((None,), None, "Retries follow retries and retry_delay."),
    "email": ((None, "", ()), None, _ALERTS_ADVICE),
    "sla": ((None,), None, "Airflow 3 removed it; use execution_timeout or an "
            "alerts: block in dexaflow.yaml."),
    "end_date": ((None,), None, "Pause the DAG, or check the date in the task."),
    "executor_config": ((None, {}), None, _SIZE_ADVICE),
    "resources": ((None,), None, _SIZE_ADVICE),
    "queue": ((None, "default"), None, _SIZE_ADVICE),
    "executor": ((None,), None, "Every task runs in its own pod."),
    "run_as_user": ((None,), None, "The pod runs as the image's user."),
    "pre_execute": ((None,), None, "Call the code at the start of a @task."),
    "post_execute": ((None,), None, "Call the code at the end of a @task."),
    "map_index_template": ((None,), "#376", None),
    "render_template_as_native_obj": ((False, None), None, None),
    "inlets": ((None, ()), None, _ASSETS_ADVICE),
    "outlets": ((None, ()), None, _ASSETS_ADVICE),
}

# Task arguments Dexaflow maps into dag.json (or reads to place the task), and
# arguments it accepts and ignores because they change nothing at run time:
# documentation, display names, the owner (dexaflow.yaml carries it) and
# email_on_failure / email_on_retry, which do nothing without email. The guard
# test walks the Task SDK's BaseOperator and fails on an argument in none of the
# tables, so a new one cannot be dropped without a word (#2449).
_MAPPED_TASK_ARGS = frozenset({
    "task_id", "dag", "default_args", "trigger_rule", "retries", "retry_delay",
    "retry_exponential_backoff", "max_retry_delay",
    "execution_timeout", "pool", "pool_slots", "params", "on_failure_callback",
    "start_date", "multiple_outputs", "do_xcom_push", "max_active_tis_per_dag",
    "max_active_tis_per_dagrun", "depends_on_past", "wait_for_downstream",
    "ignore_first_depends_on_past",
})
_COSMETIC_TASK_ARGS = frozenset({
    "owner", "doc", "doc_md", "doc_json", "doc_rst", "doc_yaml", "task_display_name",
    "logger_name", "email_on_failure", "email_on_retry", "allow_nested_operators",
    "task_group",
})

# Callbacks refused on a task, own or from default_args (#424, #2449);
# on_failure_callback is the one Dexaflow runs.
_REFUSED_TASK_CALLBACKS = (
    "on_success_callback", "on_retry_callback", "on_execute_callback",
    "on_skipped_callback",
)

# DAG arguments Dexaflow does not honor, refused for the same reason (#2336,
# #2449). Same shape as the task table.
_TEMPLATE_ADVICE = "Templates render with Airflow's default Jinja environment."
_UNHONORED_DAG_ARGS = {
    "dagrun_timeout": ((None,), None, None),
    "max_consecutive_failed_dag_runs": ((0,), None, None),
    "end_date": ((None,), None, "Pause the DAG when it should stop."),
    "sla_miss_callback": ((None,), None, "Airflow 3 removed SLAs; use an alerts: "
                          "block in dexaflow.yaml."),
    "fail_fast": ((False,), None, "Every task runs to its own end state."),
    "fail_stop": ((False,), None, "Every task runs to its own end state."),
    "deadline": ((None,), None, _ALERTS_ADVICE),
    "render_template_as_native_obj": ((False,), None, _TEMPLATE_ADVICE),
    "user_defined_macros": ((None,), None, _TEMPLATE_ADVICE),
    "user_defined_filters": ((None,), None, _TEMPLATE_ADVICE),
    "template_searchpath": ((None,), None, _TEMPLATE_ADVICE),
    "template_undefined": ((None,), None, _TEMPLATE_ADVICE),
    "jinja_environment_kwargs": ((None,), None, _TEMPLATE_ADVICE),
    "access_control": ((None,), None, "Access follows Dexaflow's roles."),
    "allowed_run_types": ((None,), None, None),
}

# DAG arguments Dexaflow maps into dag.json, and the ones it accepts and ignores.
_MAPPED_DAG_ARGS = frozenset({
    "dag_id", "schedule", "tags", "default_args", "params", "description",
    "start_date", "max_active_runs", "max_active_tasks", "catchup",
    "is_paused_upon_creation", "on_failure_callback", "on_success_callback",
    "doc_md",
})
_COSMETIC_DAG_ARGS = frozenset({
    "dag_display_name", "owner_links", "auto_register",
    "disable_bundle_versioning", "rerun_with_latest_version", "task_group",
})


def _plain(value):
    """The value to compare against an accepted default: an enum's value, a
    priority weight strategy's rule, an empty list as an empty tuple."""
    if isinstance(value, list):
        return tuple(value)
    inner = getattr(value, "value", None)
    if isinstance(inner, str):
        return inner
    strategy = type(value).__name__
    if strategy.endswith("PriorityWeightStrategy"):
        return strategy.strip("_").removesuffix("PriorityWeightStrategy").lower()
    return value


def _accepted(value, defaults: tuple) -> bool:
    """Whether value is one of the accepted defaults. A bool never matches a
    number (True is not priority_weight=1), and None matches only None."""
    plain = _plain(value)
    for default in defaults:
        if plain is None or default is None:
            if plain is default:
                return True
            continue
        if isinstance(plain, bool) != isinstance(default, bool):
            continue
        if plain == default:
            return True
    return False


def _unhonored_message(what: str, origin: str, defaults: tuple, issue, advice) -> str:
    accepted = " or ".join(repr(d) for d in defaults if d != ())
    tail = f" {advice}" if advice else ""
    tracked = (f" Support is planned in https://github.com/dexadata/dexaflow/issues/"
               f"{issue[1:]} ({issue})." if issue else "")
    return (f"{what}{origin} is not honored by Dexaflow, which would ignore it and run "
            f"with different semantics than Airflow. Remove it, or set it to "
            f"{accepted}.{tail}{tracked}")


def _reject_unhonored_dag_args(dag) -> None:
    for name, (defaults, issue, advice) in _UNHONORED_DAG_ARGS.items():
        value = getattr(dag, name, None)
        if _accepted(value, defaults):
            continue
        raise ValueError(_unhonored_message(
            f"{name}={value!r} on DAG {dag.dag_id!r}", "", defaults, issue, advice))


def _reject_unhonored_args(task, dag) -> None:
    own = getattr(task, "__leoflow_args__", None) or {}
    default_args = (getattr(dag, "default_args", None) or {}) if dag is not None else {}
    for name, (defaults, issue, advice) in _UNHONORED_TASK_ARGS.items():
        # A captured operator records its kwargs; a native task keeps each one as
        # an instance attribute (a method such as pre_execute is not one unless
        # the task passed it).
        if name in own:
            value, origin = own[name], "set on the task"
        elif name in vars(task):
            value, origin = vars(task)[name], "set on the task"
        elif name in default_args:
            value, origin = default_args[name], "inherited from the DAG's default_args"
        else:
            continue
        if _accepted(value, defaults):
            continue
        raise ValueError(_unhonored_message(
            f"{name}={value!r} on task {task.task_id!r}", f" ({origin})", defaults,
            issue, advice))


def _map_task(task, source: str, dag=None, synchronous_deferrable: bool = False) -> dict[str, Any]:
    downgrade = False
    if _is_external_task_sensor(task):
        # The scheduler evaluates the wait with no pod (ADR 0103, #2342), so
        # deferrable=True is honored as is and the metadata database refusal
        # does not apply to this class.
        task_type = "external_wait"
    elif _is_latest_only(task):
        # The scheduler answers it with no pod (#2348), so the metadata
        # database refusal does not apply to this class.
        task_type = "latest_only"
    elif _is_external_task_marker(task):
        # It does nothing when it runs (ADR 0103 item 6, #2344): one short
        # pod running `true`, like EmptyOperator; the clear API reads the
        # marker. Not a metadata database operator for this class.
        task_type = "bash"
    elif _time_branch(task):
        # The scheduler decides it with no pod (#2349).
        task_type = "time_branch"
    elif _is_trigger_dag_run(task):
        # The scheduler creates the run with no pod (ADR 0103, #2343), so
        # deferrable=True is honored as is and the metadata database refusal
        # does not apply to this class.
        task_type = "trigger_dag_run"
    elif _waits_in_scheduler(task, dag):
        # The scheduler waits on its own clock with no pod (ADR 0103 item 8,
        # #2345), so deferrable=True is honored as is.
        task_type = "time_wait"
    else:
        _reject_metadata_db_operator(task)
        _reject_unrunnable_operator(task)
        task_type = _operator_type(task)
        if not _is_branch_subclass(task):
            _reject_provider_subclass(task)
        downgrade = (synchronous_deferrable and task_type == "airflow_operator"
                     and _sets_deferrable(task))
        if not downgrade:
            _reject_deferrable(task)
    _reject_unhonored_args(task, dag)
    entry: dict[str, Any] = {"task_id": task.task_id, "type": task_type}
    group = _group_id(getattr(task, "task_group", None))
    if group:
        entry["task_group"] = group

    upstream = sorted(task.upstream_task_ids)
    if upstream:
        entry["depends_on"] = upstream

    rule = _trigger_rule(task, dag)
    if rule != "all_success":
        entry["trigger_rule"] = rule

    _apply_scheduling_attrs(task, dag, entry)

    if task_type == "python":
        entry["entrypoint"] = _python_entrypoint(task, source)
        xcom_input, call_args = _bind_call_arguments(task)
        _capture_templates_dict(task, call_args)
        if xcom_input:
            entry["xcom_input"] = xcom_input
        if call_args:
            _check_literal_payload_size(task.task_id, "call_args", call_args)
            entry["call_args"] = call_args
        _apply_task_params(task, dag, entry)
        branch_kind = _branch_kind(task) or ("branch" if _is_branch_subclass(task) else None)
        if branch_kind:
            entry["branch"] = _branch_entry(task, branch_kind)
        if _is_task_bash(task):
            entry["bash"] = _bash_spec(task, dag, Path(source).stem)
    elif task_type == "bash":
        entry["entrypoint"] = _bash_script_file(task, Path(source).parent, _bash_command(task))
        _apply_task_params(task, dag, entry)
        if _is_external_task_marker(task):
            entry["external_task_marker"] = _external_task_marker_spec(task, dag)
        elif not _is_empty_operator(task):
            entry["bash"] = _bash_spec(task, dag, Path(source).stem)
    elif task_type == "airflow_operator":
        entry["operator_class"] = type(task).__leoflow_operator_class__
        xcom_input, operator_args = _split_operator_args(task, Path(source).stem)
        _add_operator_default_args(task, dag, operator_args)
        if xcom_input:
            entry["xcom_input"] = xcom_input
        if operator_args:
            _check_literal_payload_size(task.task_id, "operator_args", operator_args)
            entry["operator_args"] = operator_args
        if downgrade:
            _downgrade_deferrable(task, entry)
        if _is_branch_operator_class(task):
            entry["branch"] = {"kind": "branch"}
    elif task_type == "external_wait":
        entry["external_wait"] = _external_wait_spec(task, dag)
    elif task_type == "trigger_dag_run":
        entry["trigger_dag_run"] = _trigger_dag_run_spec(task, dag)
    elif task_type == "time_wait":
        entry["time_wait"] = _time_wait_spec(task, dag, *_time_sensor(task))
    elif task_type == "time_branch":
        entry["time_branch"] = _time_branch_spec(task, dag, _time_branch(task))
    if task_type in _POD_TASK_TYPES and not _task_arg(task, dag, "do_xcom_push", True):
        entry["do_xcom_push"] = False
    _check_callbacks(task, task_type, entry, dag)
    if task_type == "airflow_operator" and entry.get(_ON_FAILURE_CALLBACK):
        # The callable cannot travel in operator_args, so the runtime imports
        # this module on the final failed attempt and reads it off the task (#484).
        entry["entrypoint"] = f"{Path(source).stem}:{task.task_id}"
    display = _operator_display_name(task)
    if display:
        entry["operator_name"] = display
    return entry


# The task types the scheduler decides itself, which cannot fail and so never
# run a failure callback.
_SCHEDULER_DECIDED_TYPES = frozenset({"latest_only", "time_branch"})

# _ON_FAILURE_CALLBACK is the one Airflow callback kwarg Dexaflow runs (#424); the
# others stay a loud reject until wired.
_ON_FAILURE_CALLBACK = "on_failure_callback"

# Airflow scheduling attributes captured by the compiler outside a generic
# operator's constructor kwargs (#434): trigger_rule via _trigger_rule, the rest
# via _apply_scheduling_attrs. _split_operator_args skips them so they are not
# mistaken for the operator's own args (and a timedelta does not trip its reject).
_SCHEDULING_ATTR_NAMES = frozenset(
    {"trigger_rule", "retries", "retry_delay", "retry_exponential_backoff", "max_retry_delay",
     "execution_timeout", "pool", "pool_slots", "max_active_tis_per_dag",
     "max_active_tis_per_dagrun", "depends_on_past", "wait_for_downstream",
     "ignore_first_depends_on_past"}
)

# _DEFAULT_POOL is Airflow's default pool and the engine's fallback for a task
# that names none, so a task in it emits no pool key.
_DEFAULT_POOL = "default_pool"

# Task types whose runtime path is Python with a real try/except, so an
# on_failure_callback can run in-process on the task's final failure (#424). A
# bash task execs bash in place (os.execvp), leaving no Python to run it.
_CALLBACK_CAPABLE_TYPES = ("airflow_operator", "python")


def _is_callback(value) -> bool:
    """Report whether ``value`` declares at least one callback.

    Airflow 3 normalises a task's callback attributes to a LIST (``[fn]``), while a
    bare ``@task(on_failure_callback=fn)`` keeps whatever was passed. Both forms are
    real, so both count. This mirrors the runtime's ``_normalize_callbacks``
    (#442): the two must agree, or the compiler marks what the runtime cannot run,
    or drops what it could.

    An empty list declares nothing: marking it would make the runtime re-import
    dag.py on every failure to call no one."""
    if callable(value):
        return True
    if isinstance(value, (list, tuple)):
        return any(callable(item) for item in value)
    return False


def _sets_own(task, name: str) -> bool:
    """Report whether the task passes ``name`` itself, even as None. Airflow fills
    an operator kwarg from the DAG's default_args only when the operator does not
    pass it, so an explicit ``on_failure_callback=None`` opts a task out."""
    if name in vars(task):
        return True
    return name in (getattr(task, "__leoflow_args__", {}) or {})


def _inherited_callback(task, dag, name: str) -> bool:
    """Report whether the task gets callback ``name`` from the DAG's default_args.
    Airflow applies default_args to every operator of the DAG, callbacks included,
    so ``default_args={"on_failure_callback": notify}`` arms every task that does
    not pass its own."""
    if dag is None or _sets_own(task, name):
        return False
    return _is_callback((getattr(dag, "default_args", None) or {}).get(name))


def _has_callback(task, name: str) -> bool:
    """Report whether the task declares ``name``. Native tasks store it as an
    attribute (the shim setattrs every kwarg); a generically-captured operator
    carries it in ``__leoflow_args__``. Check both, in either shape.

    Recognising the list shape matters twice over: it is what marks a supported
    callback so the runtime runs it, AND what makes an UNSUPPORTED one hit the loud
    reject below. A predicate that only accepted a bare callable let the list form
    slip past both: the callback silently never ran, and the error promising that
    would never happen never fired (#470)."""
    if _is_callback(getattr(task, name, None)):
        return True
    return _is_callback((getattr(task, "__leoflow_args__", {}) or {}).get(name))


def _check_callbacks(task, task_type: str, entry: dict, dag=None) -> None:
    """Resolve Airflow lifecycle callbacks (#424). ``on_failure_callback`` is marked
    on a Python-path task (operator or @task) so the runtime runs it; on a bash task
    it is a loud reject (no Python is left to run it). ``on_success_callback`` /
    ``on_retry_callback`` are unsupported everywhere and always a loud reject:
    never a silent drop, which would leave the author thinking their callback runs.

    A callback in the DAG's default_args counts as the task's own, as in Airflow
    (#2441): it used to be dropped without a word."""
    for name in _REFUSED_TASK_CALLBACKS:
        inherited = _inherited_callback(task, dag, name)
        if _has_callback(task, name) or inherited:
            origin = " (inherited from the DAG's default_args)" if inherited else ""
            raise ValueError(
                f"{name} on task {task.task_id!r}{origin} is not supported by Dexaflow "
                "yet, refusing to silently drop it. Use an alerts: block in "
                "dexaflow.yaml, or a downstream @task with a trigger_rule.")
    inherited = _inherited_callback(task, dag, _ON_FAILURE_CALLBACK)
    own = _has_callback(task, _ON_FAILURE_CALLBACK)
    if not (own or inherited):
        return
    if inherited and not own and (_is_empty_operator(task)
                                  or task_type in _SCHEDULER_DECIDED_TYPES):
        # An EmptyOperator does nothing and cannot fail (Airflow does not even
        # execute one), and neither can a latest_only the scheduler answers
        # (#2348) or a time_branch (#2349), so a failure callback it inherits
        # would never run. It is not refused: default_args with a callback and
        # an EmptyOperator is the common Airflow shape, and refusing it failed
        # the whole DAG's compile.
        return
    if _is_task_bash(task):
        # The runtime replaces its process with bash once the function returns
        # the command, so no Python is left to run the callback on failure.
        opt_out = (" (inherited from the DAG's default_args; pass "
                   "on_failure_callback=None on the task to opt it out)") if inherited else ""
        raise ValueError(
            f"on_failure_callback on @task.bash task {task.task_id!r}{opt_out} cannot "
            "run: the command replaces the Python process. Use a @task that runs the "
            "command with subprocess, an alerts: block in dexaflow.yaml, or a "
            "downstream @task with trigger_rule='one_failed'.")
    if task_type in _SCHEDULER_DECIDED_TYPES:
        raise ValueError(
            f"on_failure_callback on {type(task).__name__} task {task.task_id!r} would never "
            "run: Dexaflow answers that operator in the scheduler, where it cannot fail. "
            "Remove the callback.")
    if task_type in _CALLBACK_CAPABLE_TYPES:
        entry[_ON_FAILURE_CALLBACK] = True
        return
    # bash execs bash in place (no Python left), so it cannot run a Python callback.
    if inherited:
        raise ValueError(
            f"on_failure_callback from the DAG's default_args applies to task "
            f"{task.task_id!r} (type {task_type}), which cannot run it: a bash task "
            "leaves no Python to call it. Pass on_failure_callback=None on that task "
            "to opt it out, or use an alerts: block in dexaflow.yaml, or a downstream "
            "@task with trigger_rule='one_failed'.")
    raise ValueError(
        f"on_failure_callback on task {task.task_id!r} (type {task_type}) cannot run: "
        "only a Python-executed task runs it in-process (a provider operator or a "
        "@task). For HTTP use HttpOperator (a provider operator, which runs it); "
        "otherwise use an alerts: block in dexaflow.yaml, or a downstream @task with "
        "trigger_rule='one_failed'.")


# DAG default_args a captured operator does not get through operator_args
# (#2850): the ones the compiler captures into dag.json itself (scheduling
# attributes, the start date, params, callbacks) or refuses by name, and
# deferrable, which _reject_deferrable and compat.deferrable read from the
# task's own arguments only.
_NOT_OPERATOR_DEFAULT_ARGS = frozenset(
    _MAPPED_TASK_ARGS | _SCHEDULING_ATTR_NAMES | set(_UNHONORED_TASK_ARGS)
    | set(_REFUSED_TASK_CALLBACKS) | {"deferrable", "task_group", "doc", "doc_md",
                                     "doc_json", "doc_rst", "doc_yaml"})


def _doc_md(dag) -> str | None:
    """The DAG's doc_md text. Airflow reads a value ending in ".md" as a file
    in its template search path; Dexaflow carries the value as written, since
    such a file is not an input of the version label."""
    doc_md = getattr(dag, "doc_md", None)
    if isinstance(doc_md, str) and doc_md:
        return doc_md
    return None


def _default_args_owner(dag) -> str | None:
    """The owner the DAG's default_args give its tasks, or None when they name
    none or Airflow's own default, "airflow", which the UI shows anyway."""
    owner = (getattr(dag, "default_args", None) or {}).get("owner")
    if isinstance(owner, str) and owner and owner != "airflow":
        return owner
    return None


# default_args keys Airflow never serializes: it stores a has_<key> flag when
# the value is set (_HAS_FLAG_FIELDS in airflow/serialization).
_DEFAULT_ARGS_FLAG_KEYS = frozenset(
    f"on_{x}_callback" for x in ("execute", "failure", "success", "retry", "skipped")
) | {"retry_policy"}

# Past this size the DAG details serve {} rather than grow every version row.
_SHOWN_DEFAULT_ARGS_MAX_BYTES = 64 * 1024


def _iso_duration(value: timedelta) -> str:
    """A timedelta as an ISO 8601 duration, the way pydantic writes it, which is
    how Airflow's API serves one ("PT5M", "P1DT2H", "-PT30S")."""
    sign = "-" if value < timedelta(0) else ""
    value = abs(value)
    years, days = divmod(value.days, 365)
    hours, rest = divmod(value.seconds, 3600)
    minutes, seconds = divmod(rest, 60)
    out = "P" + (f"{years}Y" if years else "") + (f"{days}D" if days else "")
    clock = (f"{hours}H" if hours else "") + (f"{minutes}M" if minutes else "")
    if value.microseconds:
        clock += f"{seconds}.{value.microseconds:06d}".rstrip("0") + "S"
    elif seconds:
        clock += f"{seconds}S"
    if clock:
        out += "T" + clock
    elif out == "P":
        out = "PT0S"
    return sign + out


def _shown_value(value: Any) -> Any:
    """A default_args value as Airflow's API serves it: JSON values as they
    are, durations and dates as ISO strings, anything else as its str()."""
    if value is None or isinstance(value, (bool, int, float, str)):
        return value
    if isinstance(value, timedelta):
        return _iso_duration(value)
    if isinstance(value, datetime):
        text = value.isoformat()
        if value.utcoffset() == timedelta(0):
            text = text[: -len("+00:00")] + "Z" if text.endswith("+00:00") else text
        return text
    if hasattr(value, "isoformat"):
        return value.isoformat()
    if isinstance(value, dict):
        return {str(k): _shown_value(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_shown_value(v) for v in value]
    return str(value)


def _shown_default_args(dag) -> dict[str, Any] | None:
    """The DAG's default_args as GET /api/v2/dags/{dag_id}/details shows them on
    Airflow (#3112), or None when there are none or they are too large to keep.
    Display only: the scheduler reads the typed default_args."""
    default_args = getattr(dag, "default_args", None) or {}
    if not default_args:
        return None
    out: dict[str, Any] = {}
    for key, value in default_args.items():
        if key in _DEFAULT_ARGS_FLAG_KEYS:
            if value:
                out[f"has_{key}"] = True
            continue
        out[str(key)] = _shown_value(value)
    if not out or len(json.dumps(out, default=str)) > _SHOWN_DEFAULT_ARGS_MAX_BYTES:
        return None
    return out


def _add_operator_default_args(task, dag, operator_args: dict[str, Any]) -> None:
    """Carry the DAG's default_args to a captured operator as its own
    ``default_args`` kwarg (#2850). Airflow applies them to every operator of the
    DAG, keeping the ones its constructor accepts, so ``gcp_conn_id``,
    ``location`` or ``owner`` set once in default_args configure every task.
    A task group's default_args layer over the DAG's. The runtime passes the
    kwarg on and Airflow filters it, as on Airflow; the operator's own
    arguments, and default_args it passes itself, win. A value dag.json cannot
    hold is named on stderr and left out."""
    defaults = dict((getattr(dag, "default_args", None) or {}) if dag is not None else {})
    # A task group's default_args (outer groups already folded in) sit between
    # the DAG's and the task's own, as Airflow layers them.
    group = getattr(task, "task_group", None)
    defaults.update(getattr(group, "default_args", None) or {})
    carried: dict[str, Any] = {}
    for name, value in defaults.items():
        if name in _NOT_OPERATOR_DEFAULT_ARGS:
            if name == "deferrable" and value is True:
                print(f"task {task.task_id!r}: deferrable=True in default_args is not "
                      "applied; the operator runs synchronously in its pod. Set it on "
                      "the task to have the compile handle it.", file=sys.stderr)
            continue
        encoded = None if _is_function(value) else _encode_operator_value(task, name, value)
        if encoded is None or not _is_json_literal(encoded):
            print(f"task {task.task_id!r}: the DAG's default_args {name!r} is a "
                  f"{type(value).__name__}, which Dexaflow cannot carry in dag.json; "
                  "the operator runs without it. Pass it on the task instead.",
                  file=sys.stderr)
            continue
        carried[name] = encoded
    own = operator_args.get("default_args")
    if isinstance(own, dict):
        carried.update(own)
    if carried:
        operator_args["default_args"] = carried


def _split_operator_args(task, module: str) -> tuple[dict[str, list[str]], dict[str, Any]]:
    """Split a captured operator's constructor kwargs into XCom inputs and JSON
    literals (ADR 0040 A1.1).

    - An arg bound to an upstream task's output (``MyOperator(sql=extract())``)
      becomes an **xcom_input** (``arg → [upstream_task_ids…]``) so the agent
      fetches the upstream's return_value and the runtime injects it. A list of
      outputs is fan-in, mirroring the @task path (:func:`_bind_call_arguments`).
    - A JSON-serialisable literal becomes an **operator_arg**, carried verbatim
      in dag.json and delivered via LEOFLOW_OPERATOR_ARGS.
    - A ``timedelta``, at any depth, is carried as a tagged number of seconds and
      a function (``PythonSensor(python_callable=f)``) as a reference to the
      task's attribute in ``module``; the runtime rebuilds both (#2339). See
      :func:`_encode_operator_value`.

    An arg that is none of these (a datetime, an arbitrary object) is a
    **loud compile error**, not a silent drop: the generic executor cannot carry
    it across dag.json, and dropping it would run the operator wrong. Move that
    logic into a @task, or pass a JSON-serialisable value / an upstream output.
    """
    raw = getattr(task, "__leoflow_args__", {}) or {}
    xcom: dict[str, list[str]] = {}
    operator_args: dict[str, Any] = {}
    for name, value in raw.items():
        # Airflow scheduling attributes (trigger_rule + retries/retry_delay/
        # execution_timeout) are captured separately: _trigger_rule and
        # _apply_scheduling_attrs (#434): NOT as operator constructor args. Skip
        # them here: they are not the operator's own kwargs, and a timedelta
        # (retry_delay/execution_timeout) would otherwise trip the non-serialisable
        # reject below and fail an otherwise-valid provider operator at compile.
        if name in _SCHEDULING_ATTR_NAMES:
            continue
        # on_failure_callback cannot be serialised into dag.json, but it is
        # SUPPORTED (#424 inc 4, #484): the runtime imports dag.py (the task's
        # entrypoint) and calls it in the task process on the final failure.
        # Accept it here as a marker (see _has_callback) instead of the
        # non-serialisable reject.
        #
        # Both shapes, because Airflow 3 normalises the attribute to a list. Testing
        # only `callable` sent the list form on to the serialiser, which rejected it
        # as "a list Dexaflow cannot carry": an error naming the wrong cause for a
        # construct that is in fact supported (#470).
        if name == _ON_FAILURE_CALLBACK and _is_callback(value):
            continue
        single_upstream = getattr(getattr(value, "operator", None), "task_id", None)
        if single_upstream:
            xcom[name] = [single_upstream]
            continue
        if isinstance(value, (list, tuple)) and value and all(
                getattr(getattr(item, "operator", None), "task_id", None)
                for item in value):
            xcom[name] = [item.operator.task_id for item in value]
            continue
        if _is_function(value):
            operator_args[name] = {_TYPE_TAG: "task_attr", "module": module, "attr": name}
            continue
        encoded = _encode_operator_value(task, name, value)
        if _is_json_literal(encoded):
            operator_args[name] = encoded
            continue
        raise ValueError(
            f"operator argument {name!r} on task {task.task_id} is a "
            f"{type(value).__name__}, which Dexaflow cannot carry in dag.json; "
            f"pass a JSON-serialisable value or an upstream task's output, or "
            f"move the logic into a @task")
    return xcom, operator_args


# _TYPE_TAG marks an operator_args value the runtime rebuilds before it builds the
# operator (#2339): {"__dexaflow_type__": "timedelta", "seconds": 90.0}, or
# {"__dexaflow_type__": "task_attr", "module": "dag", "attr": "python_callable"},
# a function the runtime reads off the task in that module.
_TYPE_TAG = "__dexaflow_type__"


def _is_function(value) -> bool:
    """Reports whether value is a function the runtime can read off the task. A
    class or another callable object (a Notifier) is not one."""
    return isinstance(value, (types.FunctionType, types.MethodType, functools.partial))


def _encode_operator_value(task, name: str, value):
    """Return value with every ``timedelta`` in it, at any depth, replaced by its
    tagged number of seconds. Other values are returned as they are; the caller
    checks they are JSON. A dict that already carries the tag is refused, as the
    runtime would rebuild it into something else."""
    if isinstance(value, timedelta):
        return {_TYPE_TAG: "timedelta", "seconds": value.total_seconds()}
    if isinstance(value, dict):
        if _TYPE_TAG in value:
            raise ValueError(
                f"operator argument {name!r} on task {task.task_id} has a dict with the "
                f"key {_TYPE_TAG!r}, which Dexaflow reserves; rename the key")
        return {k: _encode_operator_value(task, name, v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_encode_operator_value(task, name, v) for v in value]
    return value


def _operator_type(task) -> str:
    name = type(task).__name__
    # A dbt group placeholder (ADR 0043): the Go compiler expands it into one task
    # per dbt node after parsing. It carries no operator semantics here.
    if getattr(type(task), "__leoflow_dbt_group__", False):
        return "dbt_group"
    # EmptyOperator (#2337) does nothing, so it compiles to a bash task that runs
    # `true`: one short pod, and no new task type for the scheduler to learn.
    if _is_empty_operator(task):
        return "bash"
    # @task.bash (#2337) is a python task: the runtime calls the function in the
    # pod and runs the command it returns. Checked here because the class name
    # carries "Bash", which the fast path below would read as a BashOperator.
    if _is_task_bash(task):
        return "python"
    # The supported branch operators (ADR 0064) are python tasks with a branch
    # property, matched on their exact class: a subclass may override execute or
    # choose_branch, which the runtime never calls.
    if _branch_kind(task):
        return "python"
    # A user's own BaseBranchOperator subclass (#2349) is a branch python task
    # too: the runtime builds it from the DAG module and calls choose_branch.
    if _is_branch_subclass(task):
        return "python"
    # BranchSQLOperator (#2349) runs as the captured provider operator it is;
    # the runtime reads the ids its execute chooses.
    if _is_branch_operator_class(task):
        return "airflow_operator"
    # Every other branch shape is refused BEFORE the substring catch-alls below
    # (#225): its class name carries "Python", so the legacy substring match
    # translated it to a plain python task, and every branch it meant to skip
    # ran. A BaseBranchOperator subclass is a branch operator whatever its name
    # says (LatestOnlyOperator escaped this check that way, #2336).
    if "BaseBranchOperator" in _class_names(task)[1:]:
        name = f"{name} (a BaseBranchOperator)"
    for marker, feature in (
        ("Branch", "this form of branching (@task.branch, BranchPythonOperator, "
                   "@task.short_circuit, ShortCircuitOperator, BranchDateTimeOperator, "
                   "BranchDayOfWeekOperator, BranchSQLOperator and your own subclass of "
                   "BaseBranchOperator are; a subclass of any other branch operator "
                   "is not)"),
        ("ShortCircuit", "this form of short-circuit (only @task.short_circuit and "
                         "ShortCircuitOperator themselves are; a subclass is not)"),
        ("Virtualenv", "a per-task virtualenv (@task.virtualenv / "
                       "PythonVirtualenvOperator); declare the packages in dexaflow.yaml "
                       "dependencies: and use @task"),
        ("ExternalPython", "an external interpreter (@task.external_python / "
                           "ExternalPythonOperator); declare the packages in "
                           "dexaflow.yaml dependencies: and use @task"),
    ):
        if marker in name:
            raise UnsupportedOperatorError(
                f"unsupported operator {name!r} on task {task.task_id!r}: "
                f"{feature} is not supported by Dexaflow yet: refusing to "
                "silently mistranslate. See docs/dag-authoring.md for the "
                "current supported operator list."
            )
    # Any captured provider operator / sensor / transfer runs through the generic
    # executor (ADR 0040 Phase A): import_string(class)(**args).execute(context). Only
    # _generic-captured classes carry __leoflow_operator_class__; the bundled shim
    # operators (Bash/Python/Http) do not. This check MUST precede the substring
    # fast-path below: a long-tail operator whose class name happens to contain
    # Bash/Http/Python (e.g. AcmePythonModelOperator) would otherwise be mistranslated
    # into a native task, silently dropping its operator_class: the same
    # silent-mistranslation class as the HttpSensor regression guarded below.
    if getattr(type(task), "__leoflow_operator_class__", None):
        return "airflow_operator"
    # The native fast path is for the BUNDLED shim operators only (which carry no
    # __leoflow_operator_class__, so they fall through to here). A SENSOR whose class
    # name happens to contain Bash/Http/Python (HttpSensor, BashSensor, PythonSensor)
    # must NOT be mistranslated into a native one-shot task: sensors run via the
    # generic poke executor in their own pod. (An e2e caught HttpSensor silently
    # becoming an inline http_api call.) Airflow sensors conventionally end in "Sensor".
    if not name.endswith("Sensor"):
        if "Bash" in name:
            return "bash"
        # "Http" no longer maps to the native inline http_api (ADR 0047): an
        # HttpOperator is a captured provider operator (handled above) and runs in
        # a pod. The native inline path was the control-plane SSRF surface (H5).
        if "Python" in name:
            return "python"
    raise UnsupportedOperatorError(
        f"unsupported operator {name!r} on task {task.task_id!r}: a custom operator "
        "class is not supported by Dexaflow, which runs @task functions, BashOperator, "
        "EmptyOperator and provider operators by their class path. Move the logic of "
        f"{name}.execute into a @task; the task body can import the class and call "
        "it there.")


# The supported branch operators of real Airflow (LEOFLOW_PARSER_BACKEND=airflow)
# by qualified class name, and their ADR 0064 kind. The shim marks its own
# classes with __leoflow_branch__ instead.
_AIRFLOW_BRANCH_CLASSES = {
    "airflow.providers.standard.operators.python.BranchPythonOperator": "branch",
    "airflow.providers.standard.operators.python.ShortCircuitOperator": "short_circuit",
    "airflow.providers.standard.decorators.branch_python._BranchPythonDecoratedOperator":
        "branch",
    "airflow.providers.standard.decorators.short_circuit._ShortCircuitDecoratedOperator":
        "short_circuit",
}


def _branch_kind(task) -> str | None:
    """The ADR 0064 branch kind of a supported branch operator, else None. Only
    the exact class counts, never a subclass."""
    klass = type(task)
    kind = klass.__dict__.get("__leoflow_branch__")
    if kind:
        return kind
    return _AIRFLOW_BRANCH_CLASSES.get(f"{klass.__module__}.{klass.__qualname__}")


# The provider branch operators that run as a captured airflow_operator task
# with a branch of kind branch (#2349), by exact class: a subclass would run as
# its parent. internal/domain BranchOperatorClasses holds the same list.
_BRANCH_OPERATOR_CLASSES = frozenset({
    "airflow.providers.common.sql.operators.sql.BranchSQLOperator",
})


def _is_branch_operator_class(task) -> bool:
    return type(task).__dict__.get("__leoflow_operator_class__") in _BRANCH_OPERATOR_CLASSES


# The methods of Airflow's BaseBranchOperator a subclass must leave alone: the
# runtime calls choose_branch and applies the decision itself, so an override of
# any of these would never run.
_BRANCH_FLOW_METHODS = ("execute", "do_branch", "skip_all_except")


def _is_branch_subclass(task) -> bool:
    """Report whether the task is a user's own subclass of BaseBranchOperator
    (#2349): the nearest class Airflow defines in its MRO is BaseBranchOperator
    itself. A subclass of another branch operator (BranchSQLOperator,
    LatestOnlyOperator) is not. Raises when the subclass overrides how the
    decision is applied, or does not implement choose_branch."""
    mro = type(task).__mro__
    nearest = next((i for i, klass in enumerate(mro)
                    if klass.__module__.split(".")[0] == "airflow"), 0)
    if nearest == 0 or mro[nearest].__name__ != "BaseBranchOperator":
        return False
    own = mro[:nearest]
    name = type(task).__name__
    overridden = [m for m in _BRANCH_FLOW_METHODS if any(m in vars(k) for k in own)]
    if overridden:
        raise ValueError(
            f"operator {name} on task {task.task_id!r} overrides "
            f"{', '.join(overridden)} of BaseBranchOperator. Dexaflow runs a "
            "BaseBranchOperator subclass by calling its choose_branch and applies the "
            "decision itself, so the override would never run. Put the logic in "
            "choose_branch.")
    if not any("choose_branch" in vars(k) for k in own):
        raise ValueError(
            f"operator {name} on task {task.task_id!r} subclasses BaseBranchOperator "
            "but does not implement choose_branch(self, context), which returns the "
            "task ids or task group ids to follow.")
    return True


def _branch_entry(task, kind: str) -> dict[str, Any]:
    """The dag.json branch property of a supported branch operator (ADR 0064 D3).
    ignore_downstream_trigger_rules is emitted only when False: true is the
    default, so a DAG that leaves it alone keeps the shorter spec."""
    entry: dict[str, Any] = {"kind": kind}
    own = getattr(task, "__leoflow_own__", None)
    passed = own is None or "ignore_downstream_trigger_rules" in own
    if kind != "short_circuit":
        if own is not None and "ignore_downstream_trigger_rules" in own:
            raise ValueError(
                f"ignore_downstream_trigger_rules on task {task.task_id!r} belongs to "
                "ShortCircuitOperator and @task.short_circuit; a branch task skips only "
                "the direct children it did not choose")
        return entry
    if passed and getattr(task, "ignore_downstream_trigger_rules", True) is False:
        entry["ignore_downstream_trigger_rules"] = False
    return entry


def _trigger_rule(task, dag=None) -> str:
    """The task's trigger rule. A rule the task does not pass itself comes from
    the DAG's default_args, as in Airflow (#2448): it used to be dropped, so a
    DAG-wide all_done ran every task as all_success. Under the real Airflow
    backend the operator has already applied default_args."""
    rule = task.trigger_rule
    own = getattr(task, "__leoflow_own__", None)
    if own is not None and "trigger_rule" not in own and dag is not None:
        rule = (getattr(dag, "default_args", None) or {}).get("trigger_rule", rule)
    value = getattr(rule, "value", str(rule))
    if value not in _SUPPORTED_TRIGGER_RULES:
        raise UnsupportedConstructError(
            f"unsupported trigger rule {value!r} on task {task.task_id}")
    return value


def _sched_attr(task, dag, name: str):
    """Resolve an Airflow scheduling attribute (retries/retry_delay/execution_timeout)
    the way Airflow does: the value set on the operator wins; otherwise the DAG's
    default_args supplies it (#434). Returns None when neither sets it, so the task
    emits no key and the Go side's dexaflow.yaml defaults still apply."""
    value = getattr(task, name, None)
    if value is None and dag is not None:
        value = (getattr(dag, "default_args", None) or {}).get(name)
    return value


def _seconds(value) -> int | None:
    """Coerce an Airflow duration (a timedelta, or a bare int/float of seconds) to a
    whole number of seconds. None stays None."""
    if value is None:
        return None
    total = value.total_seconds() if hasattr(value, "total_seconds") else value
    return int(total)


def _backoff_multiplier(task, value) -> float | None:
    """Airflow's retry_exponential_backoff as the multiplier dag.json carries
    (#2454), or None when the delay stays constant. Airflow 3 reads True as 2.0
    and False as 0, and backs off only for a multiplier above 0 other than 1."""
    if value is None:
        return None
    if isinstance(value, bool):
        value = 2.0 if value else 0.0
    if not isinstance(value, (int, float)):
        raise ValueError(
            f"retry_exponential_backoff={value!r} on task {task.task_id!r}: "
            "want a number (the multiplier) or a bool")
    value = float(value)
    if value <= 0 or value == 1:
        return None
    return value


def _apply_scheduling_attrs(task, dag, entry: dict[str, Any]) -> None:
    """Capture retries / retry_delay / execution_timeout / pool / pool_slots (operator or
    default_args) onto the task entry, converting durations to seconds. Silently dropping these:
    the pre-#434 behavior: made a migrated DAG's retries=3 run once with no retry."""
    retries = _sched_attr(task, dag, "retries")
    if retries is not None:
        entry["retries"] = int(retries)
    retry_delay = _seconds(_sched_attr(task, dag, "retry_delay"))
    if retry_delay is not None:
        entry["retry_delay_seconds"] = retry_delay
    backoff = _backoff_multiplier(task, _sched_attr(task, dag, "retry_exponential_backoff"))
    if backoff is not None:
        entry["retry_exponential_backoff"] = backoff
        # max_retry_delay caps only a growing delay, as in Airflow, so it is
        # emitted only with a multiplier; 0 means no cap there too.
        max_retry_delay = _seconds(_sched_attr(task, dag, "max_retry_delay"))
        if max_retry_delay:
            entry["max_retry_delay_seconds"] = max_retry_delay
    execution_timeout = _seconds(_sched_attr(task, dag, "execution_timeout"))
    if execution_timeout is not None:
        entry["execution_timeout_seconds"] = execution_timeout
    # pool_slots (ADR 0066): how many slots of its pool the task takes. 1 is
    # both Airflow's and the engine's default, so only a larger value is emitted
    # and a dag.json that does not use it stays byte-identical.
    pool_slots = _sched_attr(task, dag, "pool_slots")
    if pool_slots is not None and int(pool_slots) != 1:
        entry["pool_slots"] = int(pool_slots)
    # pool (ADR 0053): the named, cross-DAG slot budget the task is admitted
    # against. Dropping it put every task in default_pool, whatever it named.
    pool = _sched_attr(task, dag, "pool")
    if pool is not None and str(pool) not in ("", _DEFAULT_POOL):
        entry["pool"] = str(pool)
    # max_active_tis_per_dag / _per_dagrun (#2428): the task's own concurrency
    # caps. None (Airflow's default) means unlimited and emits nothing.
    # A value the task passes itself wins, None included, as in Airflow, where
    # default_args fill only what the task leaves out.
    own = getattr(task, "__leoflow_own__", None)
    for name in ("max_active_tis_per_dag", "max_active_tis_per_dagrun"):
        cap = getattr(task, name, None) if own and name in own else _sched_attr(task, dag, name)
        if cap is None:
            continue
        if isinstance(cap, bool) or not isinstance(cap, int) or cap < 1:
            raise ValueError(
                f"{name}={cap!r} on task {task.task_id!r} must be a positive integer, "
                "or None for no cap")
        entry[name] = cap
    _apply_past_deps(task, dag, entry)


# The previous-run conditions (#2350), in the order dag.json carries them.
_PAST_DEP_ARGS = ("depends_on_past", "wait_for_downstream", "ignore_first_depends_on_past")


def _apply_past_deps(task, dag, entry: dict[str, Any]) -> None:
    """Carry depends_on_past, wait_for_downstream and ignore_first_depends_on_past
    (#2350). A value the task passes itself wins over default_args, as in
    Airflow; wait_for_downstream implies depends_on_past, as Airflow's
    BaseOperator does; ignore_first_depends_on_past means nothing without
    depends_on_past, so it is carried only with it. Only True is emitted, so a
    DAG that sets none keeps a byte-identical dag.json."""
    flags = {}
    for name in _PAST_DEP_ARGS:
        value = _sched_attr(task, dag, name)
        if value is None:
            value = False
        if not isinstance(value, bool):
            raise ValueError(
                f"{name}={value!r} on task {task.task_id!r} must be True or False")
        flags[name] = value
    if flags["wait_for_downstream"]:
        flags["depends_on_past"] = True
    if not flags["depends_on_past"]:
        return
    for name in _PAST_DEP_ARGS:
        if flags[name]:
            entry[name] = True


def _python_entrypoint(task, source: str) -> str:
    """Return ``module:callable`` for a python task. A callable declared inside
    a function (a @task made by a task group helper, #2338) is no module
    attribute, so it gets the ``#nested`` mark and the runtime finds it
    through its task in the DAG instead of by name."""
    if _is_branch_subclass(task):
        # The runtime finds the operator through its task in the DAG (#2349).
        return f"{Path(source).stem}:{task.task_id}#choose_branch"
    callable_obj = getattr(task, "python_callable", None)
    name = getattr(callable_obj, "__name__", task.task_id)
    nested = "<locals>" in getattr(callable_obj, "__qualname__", "")
    return f"{Path(source).stem}:{name}{'#nested' if nested else ''}"


def _bind_call_arguments(task) -> tuple[dict[str, list[str]], dict[str, Any]]:
    """Split a TaskFlow task's bound arguments into XCom inputs and literal call args.

    For ``transform(extract())`` the operator stores ``extract``'s XComArg as
    one argument; for ``shard(0)`` it stores the literal ``0``; for
    ``combine([a(), b(), c()])`` it stores a list of XComArgs (fan-in).
    Binding all of them against the callable's signature lets us split by type:

    - **xcom_input**: ``param_name → [upstream_task_ids…]``. ALWAYS a list,
      even for a single upstream (uniform schema). The agent fetches every
      upstream's ``return_value`` at dispatch time; for fan-in (len > 1)
      the runtime receives a JSON array, so the function parameter is the
      list of upstream values, in declaration order.
    - **call_args** (#115): ``param_name → JSON-serialisable literal``. The
      agent stamps the whole map as LEOFLOW_CALL_ARGS_JSON; the runtime
      decodes and delivers it to the function. Named call_args (not params)
      to keep Airflow's DAG-run params term free (#148).

    Arguments that are neither (e.g. a non-serialisable Python object) are
    silently dropped so the function falls back to its default: matching the
    pre-existing tolerance of the parser. An XComArg always wins precedence
    via the runtime layer, where the merge happens deterministically.
    """
    callable_obj = getattr(task, "python_callable", None)
    if callable_obj is None:
        return {}, {}
    op_args = getattr(task, "op_args", ()) or ()
    op_kwargs = getattr(task, "op_kwargs", {}) or {}
    try:
        bound = inspect.signature(callable_obj).bind_partial(*op_args, **op_kwargs)
    except (TypeError, ValueError):
        return {}, {}
    xcom: dict[str, list[str]] = {}
    call_args: dict[str, Any] = {}
    for name, value in bound.arguments.items():
        operator = getattr(value, "operator", None)
        single_upstream = getattr(operator, "task_id", None)
        if single_upstream:
            xcom[name] = [single_upstream]
            continue
        # Fan-in: `combine([a(), b(), c()])` binds a list of XComArgs to one
        # parameter. The agent fetches each upstream and the runtime receives
        # them as a JSON array (in declaration order). A mixed list with any
        # non-XComArg item is ambiguous (literal vs. upstream): fall through
        # to the literal path so json.dumps rejects it cleanly.
        if isinstance(value, (list, tuple)) and value and all(
                getattr(getattr(item, "operator", None), "task_id", None)
                for item in value):
            xcom[name] = [item.operator.task_id for item in value]
            continue
        if _is_json_literal(value):
            call_args[name] = value
    return xcom, call_args


def _capture_templates_dict(task, call_args: dict[str, Any]) -> None:
    """Carry a Python task's templates_dict in its call_args (#2447): the runtime
    renders it like the other call args and hands it to the function as the
    templates_dict context key, as Airflow does. It used to be dropped."""
    value = getattr(task, "templates_dict", None)
    if value is None:
        return
    if not isinstance(value, dict) or not _is_json_literal(value):
        raise ValueError(
            f"templates_dict on task {task.task_id!r} is a {type(value).__name__} "
            "Dexaflow cannot carry in dag.json; pass a dict of strings and other JSON "
            "values")
    call_args["templates_dict"] = value


def _is_json_literal(value: Any) -> bool:
    """Reports whether value is safely round-trippable through JSON.

    The runtime delivers params via LEOFLOW_PARAMS, so a value that
    survives ``json.dumps`` cleanly is the safe-to-capture set. Anything
    else (a class instance, a tuple of objects, a function) is dropped so
    we never emit invalid JSON into dag.json.
    """
    try:
        json.dumps(value)
    except (TypeError, ValueError):
        return False
    return True


def _apply_task_params(task, dag, entry: dict[str, Any]) -> None:
    """Capture a bash or ``@task`` task's own ``params=`` as ``entry["params"]``.

    The control plane layers them between the DAG's param defaults and the run
    conf into the task's ``params`` context (#1843); a captured operator carries
    them in ``operator_args`` instead. Airflow merges the DAG's params into every
    task's, so a key whose value equals the DAG default is left out: the control
    plane already layers that default. A ``Param`` contributes its value, and a
    required one (no value) is left out. A value that is not JSON is a loud
    compile error, as for an operator argument.
    """
    declared = getattr(task, "params", None)
    if not declared:
        return
    dag_params = getattr(dag, "params", None) or {}
    out: dict[str, Any] = {}
    for name in list(declared):
        has_value, value = _task_param_value(declared, name)
        if not has_value:
            continue
        if name in dag_params and _task_param_value(dag_params, name) == (True, value):
            continue
        if not _is_json_literal(value):
            raise ValueError(
                f"param {name!r} on task {task.task_id!r} is a {type(value).__name__}, "
                "which Dexaflow cannot carry in dag.json; pass a JSON-serialisable value")
        out[name] = value
    if out:
        entry["params"] = out


def _task_param_value(params, name: str) -> tuple[bool, Any]:
    """Return ``(has_value, value)`` for one task param. Reads the ``Param``
    itself (Airflow's ``ParamsDict.get_param``, or the shim's plain dict) rather
    than resolving it, so a required Param without a value does not raise."""
    get_param = getattr(params, "get_param", None)
    value = get_param(name) if callable(get_param) else params[name]
    if hasattr(value, "has_default"):  # the parser shim's Param
        return value.has_default, value.default
    if hasattr(value, "has_value"):  # Airflow's Param
        return value.has_value, value.value
    return True, value


# The task types that run in a pod and so have a return value to push or not
# (do_xcom_push, #2996). The scheduler decided ones push nothing of their own.
_POD_TASK_TYPES = frozenset({"python", "bash", "airflow_operator"})


def _task_arg(task, dag, name: str, default):
    """An operator argument the way Airflow resolves it: the value the task (or
    its task group's default_args) passed, None included, then the DAG's
    default_args, then Airflow's default. Under the real Airflow backend the
    operator already applied default_args, so its attribute is the answer."""
    own = getattr(task, "__leoflow_own__", None)
    if own is None:
        return getattr(task, name, default)
    if name in own:
        return getattr(task, name)
    defaults = (getattr(dag, "default_args", None) or {}) if dag is not None else {}
    return defaults.get(name, default)


# BashOperator's own constructor arguments (#2996), each honored through the
# task's `bash` entry. The guard test walks the installed BashOperator and
# fails on one missing here, so a provider bump cannot drop one silently.
_BASH_OPERATOR_ARGS = frozenset({
    "bash_command", "env", "append_env", "output_encoding", "skip_on_exit_code",
    "cwd", "output_processor",
})

# Airflow's default for skip_on_exit_code.
_BASH_SKIP_DEFAULT = 99


def _bash_spec(task, dag, module: str) -> dict[str, Any]:
    """Capture what Airflow's BashOperator does around its command (#2996): the
    exit codes that skip, env, append_env, cwd and output_processor. The last
    line of output becomes the return value whenever this entry is present.
    output_encoding must name UTF-8, which is how Dexaflow reads task output.
    A value Dexaflow cannot carry is refused, naming the argument."""
    where = f"on task {task.task_id!r}"
    spec: dict[str, Any] = {
        "skip_on_exit_code": _skip_codes(
            _task_arg(task, dag, "skip_on_exit_code", _BASH_SKIP_DEFAULT), where),
    }
    env = _task_arg(task, dag, "env", None)
    if env is not None:
        spec["env"] = _bash_env(env, where)
    # Without env, Airflow's get_env runs with the inherited environment and
    # append_env changes nothing, so it is common in default_args.
    if env is not None and _task_arg(task, dag, "append_env", False):
        spec["append_env"] = True
    cwd = _task_arg(task, dag, "cwd", None)
    if cwd is not None:
        if not isinstance(cwd, str) or not cwd:
            raise ValueError(f"cwd {where} must be a non-empty string, the directory the "
                             f"command runs in; got {cwd!r}")
        spec["cwd"] = cwd
    _check_output_encoding(_task_arg(task, dag, "output_encoding", "utf-8"), where)
    processor = _task_arg(task, dag, "output_processor", None)
    if processor is not None and not _is_default_output_processor(task, processor):
        if not callable(processor):
            raise ValueError(f"output_processor {where} must be a callable that takes the "
                             f"last line of output; got {processor!r}")
        spec["output_processor"] = module
    return spec


def _skip_codes(value, where: str) -> list[int]:
    """BashOperator's skip_on_exit_code as the exit codes it matches. Airflow
    keeps an int as [int], None as [], and tests `exit_code in value` for any
    container, so the codes are the ones of 0 to 255 the container holds."""
    if value is None:
        return []
    if isinstance(value, int):
        return [int(value)] if 0 <= value <= 255 else []
    try:
        return [code for code in range(256) if code in value]
    except TypeError:
        raise ValueError(
            f"skip_on_exit_code={value!r} {where} must be an int, a container of ints "
            "(a list, a tuple, a set, a range) or None") from None


def _bash_env(env, where: str) -> dict[str, str]:
    """BashOperator's env, checked as the process environment it becomes: a
    dict of non-empty names without '=' to strings. Values may be templates;
    an upstream task's output cannot travel in dag.json."""
    if not isinstance(env, dict):
        raise ValueError(f"env {where} must be a dict of variable names to strings; "
                         f"got {type(env).__name__}")
    out: dict[str, str] = {}
    for name, value in env.items():
        if getattr(getattr(value, "operator", None), "task_id", None):
            raise ValueError(
                f"env on {where[3:]} gets an upstream task's output in {name!r}, which "
                "dag.json cannot carry: use a template, such as "
                "\"{{ ti.xcom_pull(task_ids='...') }}\", in the value instead")
        if not isinstance(name, str) or not isinstance(value, str):
            raise ValueError(f"env {where}: {name!r} must map a string name to a string "
                             f"value, as a process environment does; got {value!r}")
        if not name:
            raise ValueError(f"env {where} has a variable with an empty name")
        if "=" in name or "\0" in name or "\0" in value:
            raise ValueError(f"env {where}: {name!r} cannot be a variable of a process "
                             "environment (a name with '=' or a NUL character)")
        out[name] = value
    if _copies_compile_environment(out):
        raise ValueError(
            f"env {where} copies the environment of the process compiling the DAG "
            "(env={**os.environ, ...}), which dag.json would store with its secrets and "
            "the task would run with: pass only your own variables with append_env=True, "
            "which adds them to the task's environment at run time")
    return out


def _copies_compile_environment(env: dict[str, str]) -> bool:
    """Whether env holds every variable of this process's environment, as
    env={**os.environ, ...} does. The parser's own LEOFLOW_ and DEXAFLOW_
    variables, which a DAG may have read before they were set, are left out."""
    own = {name: value for name, value in os.environ.items()
           if not name.startswith(("LEOFLOW_", "DEXAFLOW_"))}
    return bool(own) and all(env.get(name) == value for name, value in own.items())


def _check_output_encoding(value, where: str) -> None:
    """Refuse an output_encoding other than UTF-8: the agent reads every task's
    output as UTF-8, so another codec would change the return value."""
    import codecs
    try:
        name = codecs.lookup(value).name if isinstance(value, str) else None
    except LookupError:
        name = None
    if name == "utf-8":
        return
    raise ValueError(
        f"output_encoding={value!r} {where} is not supported: Dexaflow reads task "
        "output as UTF-8 (bytes that are not are kept as \\x escapes, as Airflow's "
        "errors='backslashreplace' does). Remove output_encoding, or make the command "
        "write UTF-8, for example with iconv.")


def _is_default_output_processor(task, processor) -> bool:
    """Whether processor is BashOperator's own default (lambda result: result)
    under the real Airflow backend; the shim leaves it unset."""
    import inspect
    for klass in type(task).__mro__:
        if klass.__name__ == "BashOperator" and "__init__" in vars(klass):
            param = inspect.signature(klass.__init__).parameters.get("output_processor")
            return param is not None and processor is param.default
    return False


# _EMPTY_COMMAND is what an EmptyOperator runs (#2337): bash's no-op builtin.
_EMPTY_COMMAND = "true"


def _is_empty_operator(task) -> bool:
    """An EmptyOperator or a subclass, from the shim or from real Airflow (the
    golden backend). A captured provider class is never one."""
    if getattr(type(task), "__leoflow_operator_class__", None):
        return False
    return "EmptyOperator" in _class_names(task)


# The operator names Airflow shows for a task whose compiled type would name
# another class (#2912): the TaskFlow decorators' custom_operator_name, and
# EmptyOperator, which runs as a bash no-op. The server serves each with the
# class Airflow does, so a name outside this set is never emitted.
_OPERATOR_DISPLAY_NAMES = frozenset({
    "@task", "@task.branch", "@task.short_circuit", "@task.bash", "@task.sensor",
})


def _operator_display_name(task) -> str | None:
    """The name Airflow shows for ``task`` when it is not the class Dexaflow
    compiles it to, or None. Only EmptyOperator itself counts: Airflow shows a
    subclass under its own name, which has no class Dexaflow can serve."""
    custom = getattr(task, "custom_operator_name", None)
    if isinstance(custom, str) and custom in _OPERATOR_DISPLAY_NAMES:
        return custom
    if _is_empty_operator(task) and type(task).__name__ == "EmptyOperator":
        return "EmptyOperator"
    return None


def _is_task_bash(task) -> bool:
    """A @task.bash task: the shim's marker, or real Airflow's decorated
    operator, which names itself "@task.bash"."""
    return bool(getattr(type(task), "__leoflow_task_bash__", False)) or \
        getattr(task, "custom_operator_name", None) == "@task.bash"


def _bash_command(task) -> str:
    if _is_empty_operator(task) or _is_external_task_marker(task):
        return _EMPTY_COMMAND
    return getattr(task, "bash_command", "") or ""


# BashOperator's template_ext: a bash_command ending in one of these names a
# script file that Airflow reads and renders as the command (#2840).
_BASH_TEMPLATE_EXT = (".sh", ".bash")


def _bash_script_file(task, dag_folder: Path, command: str) -> str:
    """Return the command a bash task runs: ``command`` itself, or, when it ends in
    ``.sh`` or ``.bash``, the contents of that file (#2840). Airflow reads such a
    command from the DAG folder and renders it as a template before running it;
    reading it here versions the script with the DAG, and the runtime renders it
    like any bash command. A trailing space keeps the path a plain command, as
    on Airflow. A file that is missing, outside the DAG folder or too large to
    pass to bash as one argument is refused, naming the task."""
    if not command.endswith(_BASH_TEMPLATE_EXT):
        return command
    folder = dag_folder.resolve()
    path = (folder / command).resolve()
    where = f"bash_command {command!r} on task {task.task_id!r}"
    if not path.is_relative_to(folder):
        raise ValueError(f"{where} names a script outside the DAG folder; Airflow reads "
                         "a .sh or .bash command from the DAG folder. Move the script "
                         "next to dag.py, or add a space after the name to run it as a "
                         "command.")
    if not path.is_file():
        raise ValueError(f"{where}: script file {command} not found next to dag.py. Airflow "
                         "reads a .sh or .bash command from the DAG folder and renders it; "
                         "add the file, or add a space after the name to run it as a "
                         "command.")
    try:
        text = path.read_text(encoding="utf-8")
    except UnicodeDecodeError as exc:
        raise ValueError(f"{where}: the script is not UTF-8 text ({exc.reason}).") from exc
    if "{%" in text and "{{" not in text:
        # An agent older than 0.6.3 sends only a command with {{ to the
        # runtime's render; one with statements alone would run them through
        # bash unrendered. A bash comment carrying an expression routes it on
        # every agent and renders to a comment.
        text += "\n# {{ '' }}\n"
    size = len(text.encode("utf-8"))
    if size > _MAX_LITERAL_ARG_BYTES:
        raise ValueError(f"{where}: the script is {size} bytes, over the "
                         f"{_MAX_LITERAL_ARG_BYTES}-byte compile limit for a command "
                         "passed to bash as one argument. Ship it with include_paths and "
                         "run it with a space after the name.")
    return text


def _cron_trigger(dag):
    """The DAG's CronTriggerTimetable, from the shim or from real Airflow, or
    None (#2351)."""
    for obj in (getattr(dag, "schedule", None), getattr(dag, "timetable", None)):
        if obj is not None and (
            getattr(type(obj), "__leoflow_cron_trigger__", False)
            or "CronTriggerTimetable" in _class_names(obj)
        ):
            return obj
    return None


def _trigger_attr(trigger, name):
    """An argument of a CronTriggerTimetable: the shim keeps it public, real
    Airflow behind an underscore."""
    if hasattr(trigger, name):
        return getattr(trigger, name)
    return getattr(trigger, "_" + name, None)


def _cron_trigger_schedule(dag, trigger) -> str:
    """The cron expression of a CronTriggerTimetable, refusing the arguments
    Dexaflow has no equivalent for instead of dropping them (#2351)."""
    interval = _trigger_attr(trigger, "interval")
    if interval and (not hasattr(interval, "total_seconds") or interval.total_seconds()):
        raise ValueError(
            f"CronTriggerTimetable(interval={interval!r}) on DAG {dag.dag_id!r} is not "
            "supported by Dexaflow: its runs have no data interval, so the interval "
            "would be dropped. Leave interval unset.")
    if _trigger_attr(trigger, "run_immediately") is not False:
        raise ValueError(
            f"CronTriggerTimetable(run_immediately=...) on DAG {dag.dag_id!r} is not "
            "supported by Dexaflow, which starts a DAG at its next cron time. Leave "
            "run_immediately unset, or trigger the first run by hand.")
    expression = _trigger_attr(trigger, "expression")
    if not isinstance(expression, str) or not expression:
        expression = getattr(trigger, "summary", None)
    if not isinstance(expression, str) or not expression:
        raise ValueError(f"CronTriggerTimetable on DAG {dag.dag_id!r} has no cron expression")
    return expression


def _cron_trigger_zone(trigger) -> str | None:
    """The zone a CronTriggerTimetable reads its cron in, as an IANA name or
    None for UTC (#2351)."""
    zone = _trigger_attr(trigger, "timezone")
    if zone is None:
        return None
    name = zone if isinstance(zone, str) else None
    for attr in ("key", "name", "zone"):
        if name is None and isinstance(getattr(zone, attr, None), str):
            name = getattr(zone, attr)
    if name is None or not _is_zone_name(name):
        raise ValueError(f"CronTriggerTimetable(timezone={zone!r}) is not a zone of the "
                         "IANA database, such as 'Europe/Lisbon'")
    return None if name in _UTC_NAMES else name


def _schedule(dag) -> str | None:
    trigger = _cron_trigger(dag)
    if trigger is not None:
        return _cron_trigger_schedule(dag, trigger)
    timetable = getattr(dag, "timetable", None)
    summary = getattr(timetable, "summary", None)
    if isinstance(summary, str) and summary:
        return summary
    schedule = getattr(dag, "schedule", None)
    if schedule is None or isinstance(schedule, str) and schedule != "@continuous":
        return schedule
    # A schedule Dexaflow cannot run used to compile to no schedule, a DAG
    # that only runs when triggered (#2449).
    if schedule == "@continuous":
        what = "schedule='@continuous' (a new run as soon as the last one ends)"
        advice = "Use a cron string or preset such as @hourly."
    elif hasattr(schedule, "total_seconds"):
        what = f"schedule={schedule!r} (a timedelta)"
        advice = ("Use a cron string or preset instead, for example '*/30 * * * *' "
                  "for every 30 minutes or '@daily'.")
    else:
        what = f"schedule={schedule!r} (a {type(schedule).__name__})"
        advice = ("Use a cron string, a preset, or CronTriggerTimetable(cron, "
                  "timezone=...), the one timetable Dexaflow supports (#2351). Asset "
                  "schedules are tracked in "
                  "https://github.com/dexadata/dexaflow/issues/2352 (#2352).")
    raise ValueError(f"{what} on DAG {dag.dag_id!r} is not supported by Dexaflow, "
                     f"which would run it only when triggered. {advice}")


def _start_date_value(dag):
    """The DAG's start_date as declared, or None."""
    value = getattr(dag, "start_date", None)
    if value is None:
        # Airflow's tutorials set it in default_args; the DAG takes it from there.
        value = (getattr(dag, "default_args", None) or {}).get("start_date")
    return value


def _start_date(dag) -> str | None:
    """Serialize the DAG's start_date to an ISO-8601 string (the domain field is
    a string; the schema wants date-time). Airflow's start_date is a datetime;
    accept anything with isoformat() and fall back to str()."""
    value = _start_date_value(dag)
    if value is None:
        return None
    iso = getattr(value, "isoformat", None)
    if callable(iso):
        return iso()
    text = str(value)
    return text or None


_UTC_NAMES = frozenset({"UTC", "Etc/UTC", "Etc/UCT", "UCT", "Etc/Zulu", "Zulu", "GMT", "Etc/GMT",
                        "Universal", "Etc/Universal"})


def _schedule_timezone(dag) -> str | None:
    """The zone the DAG's cron is read in, as Airflow takes it: the tzinfo of
    the start_date (#2453). An IANA name when the tzinfo has one (zoneinfo's
    ``key``, pendulum's ``name``), else the start_date's offset as ``+HH:MM``.
    None for UTC, a naive start_date (Airflow's default zone, UTC) and no
    start_date, so a UTC DAG keeps its compiled shape. A CronTriggerTimetable
    names its zone itself, which wins, as in Airflow (#2351)."""
    trigger = _cron_trigger(dag)
    if trigger is not None:
        return _cron_trigger_zone(trigger)
    return _start_date_zone(dag)


def _start_date_zone(dag) -> str | None:
    """The DAG's own timezone, Airflow's dag.timezone: the tzinfo of its
    start_date, as _schedule_timezone describes; None for UTC."""
    value = _start_date_value(dag)
    tzinfo = getattr(value, "tzinfo", None)
    if tzinfo is None:
        return None
    for attr in ("key", "name", "zone"):
        name = getattr(tzinfo, attr, None)
        if isinstance(name, str) and _is_zone_name(name):
            return None if name in _UTC_NAMES else name
    offset = value.utcoffset()
    if offset is None or not offset:
        return None
    minutes = int(offset.total_seconds()) // 60
    sign = "-" if minutes < 0 else "+"
    hours, minutes = divmod(abs(minutes), 60)
    return f"{sign}{hours:02d}:{minutes:02d}"


def _is_zone_name(name: str) -> bool:
    """Whether name is a zone of the IANA database, which the server loads."""
    try:
        ZoneInfo(name)
    except (ValueError, ZoneInfoNotFoundError):
        return False
    return True


def _params(dag) -> dict[str, Any]:
    """Emit the DAG's author-declared params as ``{name: {default, schema}}``.

    A bare default (``params={"limit": 5}``) becomes ``{"default": 5, "schema": {}}``;
    a ``Param`` contributes its recorded default plus the JSON Schema it built from
    its kwargs. Returns an empty dict when the DAG declares no params, so the
    compiler omits the key and the compiled shape of a param-free DAG is unchanged.
    """
    declared = getattr(dag, "params", None)
    if not declared:
        return {}
    out: dict[str, Any] = {}
    for name, value in declared.items():
        schema = getattr(value, "schema", None)
        entry: dict[str, Any] = {"schema": dict(schema) if schema else {}}
        # Omit `default` for a required Param (one declared with no default), so
        # the trigger-time check can distinguish required from a null default. A
        # bare value (params={"limit": 5}) has no has_default attr → it IS its
        # own default.
        if getattr(value, "has_default", True):
            entry["default"] = getattr(value, "default", value)
        out[name] = entry
    return out


def _default_args(config: dict[str, Any]) -> dict[str, Any]:
    defaults = config.get("defaults") or {}
    out: dict[str, Any] = {}
    for key in ("retries", "retry_delay_seconds", "execution_timeout_seconds"):
        if key in defaults:
            out[key] = defaults[key]
    return out
