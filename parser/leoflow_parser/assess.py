"""Assess an existing Airflow DAG file: what compiles on Dexaflow and what does not.

``compile`` answers for one DAG and stops at the first refusal. A migration asks
about a folder of files written for another system, so this module reuses the
compiler's own loader and refusals and differs in three ways: it reports every
DAG of the file and every refused task, it reads past the Airflow 2 spellings a
rename fixes, and it stands in for modules this host lacks. The last two are
always reported, never silent.

Like compile, it runs the top level of the DAG file.
"""
from __future__ import annotations

import ast
import contextlib
import importlib
import importlib.abc
import importlib.machinery
import os
import re
import sys
import types
from pathlib import Path
from typing import Any

from . import compiler
from .errors import CompileError, source_line

# The states of a DAG, best first.
READY = "ready"
ASSUMED = "assumed"
EDITS = "edits"
BLOCKED = "blocked"
UNREADABLE = "unreadable"

_KNOWN_DAG_ARGS = (compiler._MAPPED_DAG_ARGS | compiler._COSMETIC_DAG_ARGS
                   | set(compiler._UNHONORED_DAG_ARGS) | {"concurrency"})
_STANDARD = "airflow.providers.standard."
_REMOVED_MODULE = re.compile(
    r"^airflow\.(operators|sensors)\."
    r"(bash|python|empty|latest_only|trigger_dagrun|weekday|datetime|branch|smooth"
    r"|date_time|external_task|filesystem|time_sensor|time_delta)$")
# Sensors whose module also changed its last segment.
_MOVED_SENSORS = {"time_sensor": "time"}

_READS = frozenset({"read_sql", "read_sql_query", "read_sql_table", "read_gbq", "get_pandas_df",
                    "get_df", "get_records", "fetchall", "fetchmany"})
_WRITES = frozenset({"to_parquet", "to_sql", "to_gbq", "to_csv", "insert_rows", "copy_expert",
                     "bulk_load", "load_table_from_dataframe", "write_pandas"})
_REMOTE_MODULES = (
    "airflow.providers.google.cloud.operators.bigquery",
    "airflow.providers.snowflake.operators.",
    "airflow.providers.databricks.operators.",
    "airflow.providers.common.sql.operators.",
    "airflow.providers.amazon.aws.operators.athena",
    "airflow.providers.amazon.aws.operators.redshift_data",
)


class _UnresolvedOperator(Exception):
    """An operator whose class comes from a module this host does not have."""


def _stand_in_base(path: str) -> type:
    def refuse_operator(cls, *_args, **_kwargs):
        if cls.__name__.endswith(("Operator", "Sensor")) or \
                path.endswith(("Operator", "Sensor")):
            raise _UnresolvedOperator(path)
        return object.__new__(cls)

    return type("StandInBase", (), {"__new__": refuse_operator,
                                    "__init__": lambda self, *a, **k: None})


class _StandIn:
    """Any value of a module that is not installed here."""

    def __init__(self, path: str) -> None:
        self.__dict__["_path"] = path

    def __getattr__(self, name: str):
        if name.startswith("__"):
            raise AttributeError(name)
        return _StandIn(f"{self._path}.{name}")

    def __call__(self, *args, **kwargs):
        if self._path.endswith(("Operator", "Sensor")):
            raise _UnresolvedOperator(self._path)
        # A decorator keeps the function it wraps.
        if len(args) == 1 and not kwargs and isinstance(args[0], types.FunctionType):
            return args[0]
        return _StandIn(f"{self._path}()")

    def __getitem__(self, key):
        return _StandIn(f"{self._path}[]")

    def __mro_entries__(self, _bases):
        return (_stand_in_base(self._path),)

    def __iter__(self):
        return iter(())

    def __enter__(self):
        return self

    def __exit__(self, *_exc):
        return False

    def __repr__(self) -> str:
        return f"<stand-in {self._path}>"


class _StandInModule(types.ModuleType):
    def __getattr__(self, name: str):
        if name.startswith("__"):
            raise AttributeError(name)
        return _StandIn(f"{self.__name__}.{name}")


def _canonical_module(name: str) -> str | None:
    """Where Airflow 3 keeps a module of Airflow 2's core, or None."""
    match = _REMOVED_MODULE.match(name)
    if not match:
        return None
    kind, tail = match.groups()
    return f"{_STANDARD}{kind}.{_MOVED_SENSORS.get(tail, tail)}"


class _Finder(importlib.abc.MetaPathFinder, importlib.abc.Loader):
    """Runs after every other finder: serves the Airflow 2 module names from
    their Airflow 3 place, and a stand-in for a module the user's own code
    imports and this host lacks. An import made by installed code keeps its
    ImportError, which that code may rely on."""

    def __init__(self, folders: list[str], source: str) -> None:
        self.folders = [os.path.realpath(f) + os.sep for f in folders]
        self.source = os.path.realpath(source)
        self.renamed: dict[str, int | None] = {}
        self.missing: set[str] = set()

    def _importer(self) -> tuple[str | None, int | None]:
        frame = sys._getframe(1)
        while frame is not None:
            file = frame.f_code.co_filename
            if not file.startswith("<frozen importlib") and file != __file__:
                return os.path.realpath(file), frame.f_lineno
            frame = frame.f_back
        return None, None

    def _is_user_code(self, file: str | None) -> bool:
        return bool(file) and "site-packages" not in file and (
            file == self.source or any(file.startswith(f) for f in self.folders))

    def find_spec(self, fullname, path=None, target=None):
        file, line = self._importer()
        if fullname in ("airflow.sensors",) and self._is_user_code(file):
            return importlib.machinery.ModuleSpec(fullname, self, is_package=True)
        if _canonical_module(fullname):
            self.renamed.setdefault(fullname, line if file == self.source else None)
            return importlib.machinery.ModuleSpec(fullname, self)
        root = fullname.partition(".")[0]
        if root in ("airflow", "cosmos", "leoflow", "dexaflow"):
            return None
        if root not in self.missing and not self._is_user_code(file):
            return None
        self.missing.add(root)
        return importlib.machinery.ModuleSpec(fullname, self, is_package=True)

    def create_module(self, spec):
        canonical = _canonical_module(spec.name)
        if canonical:
            target = importlib.import_module(canonical)
            module = types.ModuleType(spec.name)
            module.__getattr__ = lambda name: getattr(target, name)
            return module
        if spec.name == "airflow.sensors":
            return types.ModuleType(spec.name)
        return _StandInModule(spec.name)

    def exec_module(self, module):
        pass


@contextlib.contextmanager
def _user_paths(paths: list[str]):
    """The folders Airflow would have on sys.path, after the standard library."""
    added = [p for p in paths if p not in sys.path]
    at = compiler._after_stdlib(sys.path)
    sys.path[at:at] = added
    try:
        yield
    finally:
        for path in added:
            with contextlib.suppress(ValueError):
                sys.path.remove(path)


@contextlib.contextmanager
def _unknown_dag_args(found: dict[str, list[str]]):
    """Record the DAG arguments neither Airflow 3 nor the compiler knows, which
    the shim takes and the compiler never sees."""
    compiler._ensure_shim_on_path()
    import airflow._core as core

    original = core.DAG.__init__

    def init(self, dag_id, *args, **kwargs):
        original(self, dag_id, *args, **kwargs)
        found[dag_id] = sorted(set(kwargs) - _KNOWN_DAG_ARGS)

    core.DAG.__init__ = init
    try:
        yield
    finally:
        core.DAG.__init__ = original


def _finding(code: str, message: str, *, line: int | None = None,
             task_id: str | None = None) -> dict[str, Any]:
    out: dict[str, Any] = {"code": code, "message": message}
    if line:
        out["line"] = line
    if task_id:
        out["task_id"] = task_id
    return out


def _refusal(exc: Exception, source: str, task_id: str | None = None) -> dict[str, Any]:
    """The finding for an exception of the loader or the compiler."""
    line = getattr(exc, "line", None) or source_line(exc.__traceback__, source)
    # The place is in the finding already.
    message = re.sub(rf"^failed to import {re.escape(source)}(, line \d+)?: ", "", str(exc))
    if "<stand-in " in message:
        return _finding("missing_module", "the DAG's structure depends on a module that is not "
                        f"installed here: {message}", line=line, task_id=task_id)
    if "dynamic task mapping (" in message:
        code = "dynamic_task_mapping"
    elif isinstance(exc, CompileError) and exc.code != CompileError.code:
        code = exc.code
    else:
        code = "unsupported_setting"
    return _finding(code, message, line=line, task_id=task_id)


def _missing_shim_name(exc: BaseException) -> str | None:
    """The Airflow name a DAG file read that the shim does not have, or None
    when the error is the file's own."""
    if not isinstance(exc, AttributeError) or not exc.name or exc.obj is None:
        return None
    obj = exc.obj
    if isinstance(obj, types.ModuleType):
        owner = name = obj.__name__
        module = obj
    else:
        cls = obj if isinstance(obj, type) else type(obj)
        owner, name = cls.__name__, cls.__module__
        module = sys.modules.get(name)
    # Names of a provider are captured on the fly and have no file.
    shim = os.path.join(os.path.dirname(os.path.abspath(__file__)), "_shim", "")
    file = getattr(module, "__file__", None) or ""
    if name.partition(".")[0] != "airflow" and not file.startswith(shim):
        return None
    return f"{owner}.{exc.name}"


def _unreadable(exc: BaseException, source: str) -> dict[str, Any]:
    if isinstance(exc, _UnresolvedOperator):
        return _finding(
            "missing_module",
            f"{exc} is an operator of a module that is not installed here, so its task "
            "cannot be assessed. Point --python-path at the folder that holds it, such "
            "as the plugins folder.", line=source_line(exc.__traceback__, source))
    line = exc.lineno if isinstance(exc, SyntaxError) and exc.filename == source \
        else source_line(exc.__traceback__, source)
    return _finding("dag_file_error", f"{type(exc).__name__}: {exc}", line=line)


def _edits(finder: _Finder, unknown: list[str]) -> list[dict[str, Any]]:
    out = [_finding("renamed_import",
                    f"import {name} from {_canonical_module(name)}, its place since Airflow 3.0",
                    line=line)
           for name, line in sorted(finder.renamed.items(), key=lambda i: (i[1] or 0, i[0]))]
    for name in unknown:
        advice = ("write schedule= instead; Dexaflow ignores the old name, so the DAG would "
                  "never run on its own" if name in ("schedule_interval", "timetable")
                  else "remove it")
        out.append(_finding("removed_dag_argument",
                            f"{name}= is not an argument of an Airflow 3 DAG: {advice}"))
    return out


def _refusals(dag, source: str, error: Exception) -> list[dict[str, Any]]:
    """Every refusal of a DAG that does not compile. The compiler raised
    ``error`` and stopped, so the tasks are mapped again one by one."""
    found = [_refusal(error, source)]
    for task in compiler._ordered_tasks(dag):
        try:
            compiler._map_task(task, source, dag)
        except (ValueError, NotImplementedError) as exc:
            entry = _refusal(exc, source, task.task_id)
            if entry["message"] == found[0]["message"]:
                found[0] = entry
            else:
                found.append(entry)
    return found


def _called_names(node: ast.AST) -> list[str]:
    return [n.func.attr if isinstance(n.func, ast.Attribute) else n.func.id
            for n in ast.walk(node)
            if isinstance(n, ast.Call) and isinstance(n.func, (ast.Attribute, ast.Name))]


def _copying_functions(tree: ast.AST) -> dict[str, str]:
    """The functions that read rows from a database and write them out, by name."""
    out = {}
    for node in ast.walk(tree):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            names = _called_names(node)
            read = next((n for n in names if n in _READS), None)
            write = next((n for n in names if n in _WRITES), None)
            if read and write:
                out[node.name] = f"{read} -> {write}"
    return out


def _mapped_calls(tree: ast.AST) -> list[int]:
    return sorted(n.lineno for n in ast.walk(tree)
                  if isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute)
                  and n.func.attr in ("expand", "expand_kwargs"))


def _candidates(spec: dict[str, Any], copying: dict[str, str]) -> list[dict[str, str]]:
    """The tasks that do the two jobs Dexa Engine is for (ADR 0126): moving rows
    and waiting on a warehouse. A hint to look at, read off names alone."""
    out = []
    for task in spec["tasks"]:
        cls = task.get("operator_class", "")
        function = task.get("entrypoint", "").rpartition(":")[2] if task["type"] == "python" else ""
        if ".transfers." in cls:
            kind, what = "data_movement", cls.rpartition(".")[2]
        elif cls.startswith(_REMOTE_MODULES):
            kind, what = "remote_wait", cls.rpartition(".")[2]
        elif function in copying:
            kind, what = "data_movement", copying[function]
        else:
            continue
        out.append({"task_id": task["task_id"], "kind": kind, "what": what})
    return out


def _assess_dag(dag, source: str, finder: _Finder, unknown: list[str],
                copying: dict[str, str]) -> dict[str, Any]:
    entry: dict[str, Any] = {"dag_id": dag.dag_id, "tasks": len(dag.task_dict),
                             "operators": {}, "engine_candidates": []}
    edits = _edits(finder, unknown)
    try:
        spec = compiler.compile_loaded_dag(dag, source, {}, "assess.invalid/assess:dag", "assess")
    except (ValueError, NotImplementedError) as exc:
        refusals = _refusals(dag, source, exc)
        known = [f for f in refusals if f["code"] != "missing_module"]
        entry["status"] = BLOCKED if known else UNREADABLE
        entry["findings"] = refusals + edits
        return entry
    for task in spec["tasks"]:
        cls = task.get("operator_class")
        if cls:
            entry["operators"][cls] = entry["operators"].get(cls, 0) + 1
    entry["operators"] = dict(sorted(entry["operators"].items()))
    entry["engine_candidates"] = _candidates(spec, copying)
    entry["status"] = EDITS if edits else ASSUMED if finder.missing else READY
    entry["findings"] = edits
    return entry


def _file_entry(status: str, findings: list[dict[str, Any]]) -> dict[str, Any]:
    """The entry of a file whose DAGs are unknown because it did not load."""
    return {"dag_id": None, "status": status, "tasks": 0, "findings": findings,
            "operators": {}, "engine_candidates": []}


def assess_file(source: str, python_path: list[str] | None = None) -> dict[str, Any]:
    """Assess every DAG ``source`` defines. ``python_path`` holds the folders
    Airflow had on sys.path: the DAGs folder and the plugins folder."""
    paths = [os.path.abspath(p) for p in python_path or []]
    report: dict[str, Any] = {"source": source, "dags": [], "missing_modules": [],
                              "mapped_calls": []}
    try:
        tree = ast.parse(Path(source).read_bytes(), filename=source)
    except (SyntaxError, ValueError) as exc:
        report["dags"].append(_file_entry(UNREADABLE, [_unreadable(exc, source)]))
        return report
    report["mapped_calls"] = _mapped_calls(tree)

    finder = _Finder([os.path.dirname(os.path.abspath(source)), *paths], source)
    unknown: dict[str, list[str]] = {}
    before = set(sys.modules)
    with _user_paths(paths), _unknown_dag_args(unknown):
        sys.meta_path.append(finder)
        try:
            dags, error = compiler._load_dags_shim(source)
            if error is not None:
                refusal = error.raise_as(source)
                report["dags"].append(_file_entry(
                    BLOCKED, [_refusal(refusal, source), *_edits(finder, [])]))
            else:
                copying = _copying_functions(tree)
                report["dags"] = [
                    _assess_dag(dag, source, finder, unknown.get(dag_id, []), copying)
                    for dag_id, dag in dags.items()]
        except KeyboardInterrupt:
            raise
        except BaseException as exc:  # noqa: BLE001 - the user's file may raise anything
            name = _missing_shim_name(exc)
            if name:
                status, finding = BLOCKED, _finding(
                    "unsupported_construct", f"{name} is not supported by Dexaflow",
                    line=source_line(exc.__traceback__, source))
            else:
                status, finding = UNREADABLE, _unreadable(exc, source)
            report["dags"] = [_file_entry(status, [finding, *_edits(finder, [])])]
        finally:
            sys.meta_path.remove(finder)
            for name in set(sys.modules) - before:
                if name.partition(".")[0] in finder.missing:
                    del sys.modules[name]
    report["missing_modules"] = sorted(finder.missing)
    return report
