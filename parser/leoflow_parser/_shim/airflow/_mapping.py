"""Dynamic task mapping in the shim (ADR 0131, #2966).

``@task`` ``.expand(**kwargs)`` and ``.partial(**kwargs).expand(**kwargs)``
build an ordinary python operator that also carries the mapped arguments, in
call order, as ``__dexaflow_mapping__``; the compiler writes them to dag.json
as ``mapping.expand``. The forms not supported yet (``expand_kwargs``,
``XComArg.map`` and ``.zip``, classic operators, task groups) keep the
refusal in ``_core``.

Mapping is experimental: the compiler turns it on for one compile only when
``DEXAFLOW_EXPERIMENTAL_TASK_MAPPING=1`` (``enabled_for``); otherwise every
form raises the same refusal as before, at the dag.py line that used it.
"""
from __future__ import annotations

import contextlib
import inspect

from airflow._core import MAPPING_REFUSAL, XComArg

# DEFAULT_MAX_MAP_LENGTH is the cap on one expansion that the compiler checks
# for literal lists, the default of the server's scheduler.max_map_length and
# Airflow's core.max_map_length. It mirrors domain.DefaultMaxMapLength.
DEFAULT_MAX_MAP_LENGTH = 1024

_STATE = {"enabled": False}


class MappingError(ValueError):
    """An expand() or partial() call the compiler refuses: a wrong argument, a
    value it cannot map over, or a product above the cap. The compiler turns it
    into a CompileError that names the dag.py line."""


@contextlib.contextmanager
def enabled_for(enabled: bool):
    """Turn mapping on or off for the duration of one compile."""
    previous = _STATE["enabled"]
    _STATE["enabled"] = enabled
    try:
        yield
    finally:
        _STATE["enabled"] = previous


def _require_enabled() -> None:
    if not _STATE["enabled"]:
        raise NotImplementedError(MAPPING_REFUSAL)


def refuse(*_args, **_kwargs):
    """The forms of mapping that are not supported yet, switch or not."""
    raise NotImplementedError(MAPPING_REFUSAL)


def _is_json_value(value) -> bool:
    if value is None or isinstance(value, (bool, int, float, str)):
        return True
    if isinstance(value, (list, tuple)):
        return all(_is_json_value(v) for v in value)
    if isinstance(value, dict):
        return all(isinstance(k, str) and _is_json_value(v) for k, v in value.items())
    return False


def _first_non_json(values):
    return next(v for v in values if not _is_json_value(v))


def _mapped_source(task_id: str, param: str, value):
    """The dag.json entry of one mapped argument: its literal values or the
    upstream task whose whole output it maps over."""
    if isinstance(value, XComArg):
        upstream = value.operator
        if getattr(upstream, "__dexaflow_mapping__", None):
            raise NotImplementedError(
                f"task {task_id!r} expands {param!r} over the output of mapped task "
                f"{upstream.task_id!r}: mapping over the output of mapped task "
                f"{upstream.task_id!r} is not supported by Dexaflow yet (ADR 0131); "
                "reduce it in a task first and map over that task's output")
        return {"param": param, "from_task": upstream.task_id}, upstream
    if not isinstance(value, (list, tuple)):
        raise MappingError(
            f"task {task_id!r} expands {param!r} over a {type(value).__name__}: "
            "expand() takes a list or tuple of JSON values, or an upstream task's output")
    if not value:
        raise MappingError(
            f"task {task_id!r} expands {param!r} over an empty list, so it would "
            "always be skipped: remove the task or map over an upstream's output")
    if not all(_is_json_value(v) for v in value):
        bad = _first_non_json(value)
        raise MappingError(
            f"task {task_id!r} expands {param!r} over a list with a "
            f"{type(bad).__name__}, which Dexaflow cannot carry in dag.json: map over "
            "JSON values, or over an upstream task's output")
    return {"param": param, "values": list(value)}, None


def _check_names(func, task_id: str, fixed: dict, mapped: dict) -> None:
    """Bind the partial and mapped names against the function, as Airflow does
    when the mapped operator is built, so an unknown or repeated name fails
    here rather than in the task pod."""
    for name in mapped:
        if name in fixed:
            raise MappingError(
                f"task {task_id!r} gets argument {name!r} from both partial() and "
                "expand(): pass it to one of them")
    try:
        inspect.signature(func).bind_partial(**fixed, **dict.fromkeys(mapped))
    except TypeError as exc:
        raise MappingError(f"expand() on task {task_id!r}: {exc}") from None


def _check_cap(task_id: str, entries: list[dict]) -> None:
    product = 1
    for entry in entries:
        if "values" in entry:
            product *= len(entry["values"])
    if product > DEFAULT_MAX_MAP_LENGTH:
        raise MappingError(
            f"task {task_id!r} expands into {product} instances, above the cap of "
            f"{DEFAULT_MAX_MAP_LENGTH} (scheduler.max_map_length): split the lists "
            "or map over an upstream task's output")


def build(func, op_class, dec_kwargs: dict, fixed: dict, args: tuple, mapped: dict):
    """Build the mapped operator for ``func`` and return its XComArg."""
    _require_enabled()
    task_id = dec_kwargs.get("task_id") or func.__name__
    if args:
        raise MappingError(f"expand() on task {task_id!r} takes keyword arguments only")
    if not mapped:
        raise MappingError(
            f"expand() on task {task_id!r} needs at least one keyword argument to map over")
    _check_names(func, task_id, fixed, mapped)
    entries = []
    upstreams = []
    for param, value in mapped.items():
        entry, upstream = _mapped_source(task_id, param, value)
        entries.append(entry)
        if upstream is not None:
            upstreams.append(upstream)
    _check_cap(task_id, entries)

    op_kwargs = dict(dec_kwargs)
    op_kwargs.pop("task_id", None)
    op = op_class(task_id=task_id, **op_kwargs)
    op.python_callable = func
    op.op_args = ()
    op.op_kwargs = dict(fixed)
    op.function = func
    op.__dexaflow_mapping__ = entries
    for upstream in upstreams:
        op.upstream_task_ids.add(upstream.task_id)
    return op


class PartialTask:
    """What ``@task``'s ``.partial(**kwargs)`` returns: the fixed arguments,
    waiting for ``.expand(**kwargs)``. Each expand builds a new task."""

    def __init__(self, maker, fixed: dict):
        self._maker = maker
        self._fixed = dict(fixed)

    def expand(self, *args, **mapped):
        return self._maker(self._fixed, args, mapped)

    expand_kwargs = refuse


def partial(maker, task_id: str, args: tuple, fixed: dict) -> PartialTask:
    """``.partial(**kwargs)``: keyword arguments only, as on Airflow."""
    _require_enabled()
    if args:
        raise MappingError(f"partial() on task {task_id!r} takes keyword arguments only")
    return PartialTask(maker, fixed)
