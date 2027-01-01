"""Shim of `airflow.sdk`: DAG, the @task TaskFlow decorator, and base operators."""
from __future__ import annotations

import functools

from airflow._core import (
    DAG,
    MAPPING_REFUSAL,
    BaseOperator,
    Label,
    Param,
    TaskGroup,
    Variable,
    XComArg,
    chain,
    cross_downstream,
    task_group,
)
from airflow._names import (
    BaseHook,
    BaseNotifier,
    BaseSensorOperator,
    Connection,
    Context,
    Metadata,
    ObjectStoragePath,
    ParamsDict,
    PokeReturnValue,
    TriggerRule,
    WeightRule,
    get_current_context,
    get_parsing_context,
    literal,
)
from airflow.sdk.timetables import CronTriggerTimetable

# EmptyOperator is not exported: Airflow's airflow.sdk has no such name, so a DAG
# importing it from here would compile and then fail to import in the task pod.
# It lives in airflow.providers.standard.operators.empty, as in Airflow.
__all__ = [
    "CronTriggerTimetable",
    "DAG",
    "BaseOperator",
    "Label",
    "Param",
    "TaskGroup",
    "Variable",
    "XComArg",
    "chain",
    "cross_downstream",
    "task",
    "task_group",
    "dag",
    "PythonOperator",
    "BaseHook",
    "BaseNotifier",
    "BaseSensorOperator",
    "Connection",
    "Context",
    "Metadata",
    "ObjectStoragePath",
    "ParamsDict",
    "PokeReturnValue",
    "TriggerRule",
    "WeightRule",
    "get_current_context",
    "get_parsing_context",
    "literal",
]


class PythonOperator(BaseOperator):
    """Classic PythonOperator (name carries 'Python' -> Dexaflow 'python')."""


class _TaskBranchOperator(PythonOperator):
    """The @task.branch shape: a python task whose result names the downstream
    task ids to follow (ADR 0064). The marker is read on this exact class only,
    so a subclass is not taken for a supported branch operator."""

    __leoflow_branch__ = "branch"
    custom_operator_name = "@task.branch"


class _TaskShortCircuitOperator(PythonOperator):
    """The @task.short_circuit shape: a python task whose falsy result skips
    its downstream (ADR 0064)."""

    __leoflow_branch__ = "short_circuit"
    custom_operator_name = "@task.short_circuit"


class _TaskBashOperator(PythonOperator):
    """The @task.bash shape (#2337): the decorated function runs in the task pod
    and returns the command, which the runtime then runs with bash. It compiles
    to a python task; the marker tells the compiler which one it is."""

    __leoflow_task_bash__ = True
    custom_operator_name = "@task.bash"


class _TaskSensorOperator(PythonOperator):
    """The @task.sensor shape (#2339): the decorated function is the poke, run by
    the standard provider's PythonSensor in the task pod. The compiler sees a
    captured PythonSensor whose python_callable the runtime reads off the task, so
    poke_interval, timeout and mode behave as on Airflow. The call's arguments
    become op_args and op_kwargs, which must be JSON values."""

    __leoflow_operator_class__ = "airflow.providers.standard.sensors.python.PythonSensor"
    custom_operator_name = "@task.sensor"

    def __init__(self, task_id, **kwargs):
        self._sensor_kwargs = {k: v for k, v in kwargs.items() if k != "dag"}
        super().__init__(task_id, **kwargs)

    @property
    def __leoflow_args__(self):
        for value in list(self.op_args) + list(self.op_kwargs.values()):
            if any(True for _ in _iter_xcomargs(value)):
                raise ValueError(
                    f"@task.sensor {self.task_id!r} is called with an upstream task's "
                    "output, which Dexaflow cannot pass to a sensor yet (#2339): pull it "
                    "inside the function with ti.xcom_pull(task_ids=...)")
        args = dict(self._sensor_kwargs, python_callable=self.python_callable)
        if self.op_args:
            args["op_args"] = list(self.op_args)
        if self.op_kwargs:
            args["op_kwargs"] = dict(self.op_kwargs)
        return args


def _iter_xcomargs(value):
    """Yield every XComArg in value, recursing through lists/tuples/sets/dicts."""
    if isinstance(value, XComArg):
        yield value
    elif isinstance(value, (list, tuple, set)):
        for item in value:
            yield from _iter_xcomargs(item)
    elif isinstance(value, dict):
        for item in value.values():
            yield from _iter_xcomargs(item)


# Operator kwargs .override() cannot honor. The runtime reads a @task's
# on_failure_callback off the module-level decorator, which never sees an
# override, so accepting one here would run the wrong callback or none (#1681).
_OVERRIDE_REJECTED = ("on_failure_callback",)


def _task_factory(func, op_class, dec_kwargs, *, mappable):
    """Build the callable a TaskFlow decorator returns for ``func``.

    Calling it builds an ``op_class`` operator and returns an XComArg, wiring
    upstream edges from any XComArg arguments (including those nested in
    lists/dicts, e.g. a fan-in). ``dec_kwargs`` are the operator kwargs given to
    the decorator; a ``task_id`` among them replaces the function name, which
    stays the task's entrypoint either way (the compiler reads it off
    ``python_callable``)."""

    @functools.wraps(func)
    def maker(*args, **kwargs):
        # @task(trigger_rule=…, …) decorator kwargs apply to the operator.
        op_kwargs = dict(dec_kwargs)
        task_id = op_kwargs.pop("task_id", None) or func.__name__
        op = op_class(task_id=task_id, **op_kwargs)
        if op_class is PythonOperator:
            # Airflow's _PythonDecoratedOperator names itself "@task"; a
            # classic PythonOperator keeps its class name (#2912).
            op.custom_operator_name = "@task"
        op.python_callable = func
        op.op_args = args
        op.op_kwargs = kwargs
        op.function = func  # parity with the SDK's @task (.function unwrap)
        for value in list(args) + list(kwargs.values()):
            for xarg in _iter_xcomargs(value):
                op.upstream_task_ids.add(xarg.operator.task_id)
        return XComArg(op)

    def override(**kwargs):
        """Airflow's ``_TaskDecorator.override``: a new task factory whose operator
        kwargs are the decorator's with ``kwargs`` merged over them. The original
        is left unchanged, and the result can be overridden again."""
        for name in _OVERRIDE_REJECTED:
            if name in kwargs:
                raise NotImplementedError(
                    f"{name} in .override(...) on task {func.__name__!r} (set it on "
                    "the @task(...) decorator instead)")
        return _task_factory(func, op_class, {**dec_kwargs, **kwargs}, mappable=mappable)

    maker.function = func
    maker.kwargs = dict(dec_kwargs)
    maker.override = override
    if mappable:
        def _no_dynamic_mapping(*_a, **_k):
            raise NotImplementedError(MAPPING_REFUSAL)

        maker.expand = _no_dynamic_mapping
        maker.expand_kwargs = _no_dynamic_mapping
        maker.partial = _no_dynamic_mapping
    return maker


def task(fn=None, **dec_kwargs):
    """TaskFlow @task: calling the wrapped function builds a python operator and
    returns an XComArg. ``.override(**kwargs)`` returns a copy with different
    operator kwargs (``task_id`` included), as in Airflow."""

    def wrap(func):
        return _task_factory(func, PythonOperator, dec_kwargs, mappable=True)

    return wrap(fn) if callable(fn) else wrap


def _task_branch(fn=None, **dec_kwargs):
    """@task.branch: the function returns the task ids to follow."""

    def wrap(func):
        return _task_factory(func, _TaskBranchOperator, dec_kwargs, mappable=True)

    return wrap(fn) if callable(fn) else wrap


def _task_short_circuit(fn=None, **dec_kwargs):
    """@task.short_circuit: a falsy result skips the downstream tasks."""

    def wrap(func):
        return _task_factory(func, _TaskShortCircuitOperator, dec_kwargs, mappable=True)

    return wrap(fn) if callable(fn) else wrap


def _task_sensor(fn=None, **dec_kwargs):
    """@task.sensor: the function is the sensor's poke and returns a bool or a
    PokeReturnValue. It runs as the standard PythonSensor (#2339)."""

    def wrap(func):
        return _task_factory(func, _TaskSensorOperator, dec_kwargs, mappable=True)

    return wrap(fn) if callable(fn) else wrap


def _task_bash(fn=None, **dec_kwargs):
    """@task.bash: the function returns the bash command to run. The parser
    never calls it; the runtime does, in the pod, and runs the result."""

    def wrap(func):
        return _task_factory(func, _TaskBashOperator, dec_kwargs, mappable=True)

    return wrap(fn) if callable(fn) else wrap


_DEPENDENCIES_ADVICE = (
    "declare the packages in dexaflow.yaml dependencies: and use @task, which runs "
    "in the DAG's image")
_IMAGE_TASK_ADVICE = (
    "run the work as a task of the DAG's own image (a @task, or a BashOperator "
    "calling the tool), with its dependencies declared in dexaflow.yaml")

_BRANCH_TASK_ADVICE = (
    "use @task.branch (or BranchPythonOperator, BranchDateTimeOperator, "
    "BranchDayOfWeekOperator, BranchSQLOperator, or a BaseBranchOperator subclass) "
    "with dependencies declared in dexaflow.yaml")

# TaskFlow decorators Dexaflow cannot run (#2450, #2451, #3098), each with why
# and what to do instead. Using one raises at decoration, which the compiler
# reports with the message as given.
_REFUSED_DECORATORS = {
    "docker": ("needs a Docker daemon, which a task pod does not have",
               _IMAGE_TASK_ADVICE),
    "kubernetes": ("starts a pod of its own, outside the admission, pools, secret "
                   "scoping and log capture Dexaflow applies to every task",
                   _IMAGE_TASK_ADVICE),
    "virtualenv": ("builds a virtualenv per task", _DEPENDENCIES_ADVICE),
    "external_python": ("runs another interpreter", _DEPENDENCIES_ADVICE),
    "branch_virtualenv": ("builds a virtualenv per task", _BRANCH_TASK_ADVICE),
    "branch_external_python": ("runs another interpreter", _BRANCH_TASK_ADVICE),
    "branch_kubernetes": ("starts a pod of its own, outside the admission, pools, "
                          "secret scoping and log capture Dexaflow applies to every task",
                          _BRANCH_TASK_ADVICE),
    "branch_docker": ("needs a Docker daemon, which a task pod does not have",
                      _BRANCH_TASK_ADVICE),
    "branch_cmd": ("runs an external command to pick a branch", _BRANCH_TASK_ADVICE),
    "setup": ("declares a setup/teardown pair, which Dexaflow does not model yet",
              "use a regular @task and downstream trigger_rule='all_done' for cleanup"),
    "teardown": ("declares a setup/teardown pair, which Dexaflow does not model yet",
                 "use a regular @task with trigger_rule='all_done' for cleanup"),
    "pyspark": ("needs a Spark session from a Spark connection",
                "create the session inside a @task"),
    "run_if": ("skips the task on a condition, which needs skip support Dexaflow "
               "does not have yet (#2347)",
               "check the condition at the start of the @task and return early"),
    "skip_if": ("skips the task on a condition, which needs skip support Dexaflow "
                "does not have yet (#2347)",
                "check the condition at the start of the @task and return early"),
}


def _refused_decorator(name):
    why, advice = _REFUSED_DECORATORS[name]

    def refuse(*_args, **_kwargs):
        raise NotImplementedError(
            f"@task.{name} {why}, so it is not supported by Dexaflow: {advice}")

    return refuse


# @task.branch, @task.short_circuit, @task.bash and @task.sensor are attributes of
# the @task decorator in the TaskFlow API; so are the decorators refused above.
task.branch = _task_branch
task.short_circuit = _task_short_circuit
task.bash = _task_bash
task.sensor = _task_sensor
for _name in _REFUSED_DECORATORS:
    setattr(task, _name, _refused_decorator(_name))


def dag(dag_id=None, **dag_kwargs):
    """TaskFlow @dag: decorate a function that defines a DAG's tasks. Calling the
    decorated function builds a DAG (id defaults to the function name) and collects
    the tasks its body defines within the DAG context: exactly like a
    ``with DAG(...)`` block. Used bare (``@dag``) the first argument is the
    decorated function; with arguments (``@dag(schedule=…)``) it is the dag_id."""
    func = dag_id if callable(dag_id) else None
    explicit_id = None if callable(dag_id) else dag_id

    def wrap(defining_fn):
        @functools.wraps(defining_fn)
        def factory(*args, **kwargs):
            built = DAG(explicit_id or defining_fn.__name__, **dag_kwargs)
            with built:
                defining_fn(*args, **kwargs)
            return built

        return factory

    return wrap(func) if func is not None else wrap
