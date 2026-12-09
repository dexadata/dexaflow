"""Shim of ``airflow.providers.standard.operators.python``.

PythonOperator, BranchPythonOperator and ShortCircuitOperator compile (ADR 0064
for the last two). The other operators of the module are exported so a DAG
that imports one gets its own refusal from the compiler (#2451), not a bare
ImportError: the virtualenv and external interpreter operators are replaced by
the DAG image's dependencies."""
from airflow._core import BaseOperator


class PythonOperator(BaseOperator):
    """Name carries 'Python' -> Dexaflow 'python'."""


class BranchPythonOperator(PythonOperator):
    """A python task whose result names the downstream task ids to follow. The
    marker is read on this exact class only: a subclass is refused."""

    __leoflow_branch__ = "branch"


class ShortCircuitOperator(PythonOperator):
    """A python task whose falsy result skips its downstream. The marker is
    read on this exact class only: a subclass is refused."""

    __leoflow_branch__ = "short_circuit"


class PythonVirtualenvOperator(PythonOperator):
    """Refused by the compiler (the 'Virtualenv' marker)."""


class BranchPythonVirtualenvOperator(PythonOperator):
    """Refused by the compiler (the 'Branch' marker)."""


class ExternalPythonOperator(PythonOperator):
    """Refused by the compiler (the 'ExternalPython' marker)."""


class BranchExternalPythonOperator(PythonOperator):
    """Refused by the compiler (the 'Branch' marker)."""


__all__ = [
    "BranchExternalPythonOperator",
    "BranchPythonOperator",
    "BranchPythonVirtualenvOperator",
    "ExternalPythonOperator",
    "PythonOperator",
    "PythonVirtualenvOperator",
    "ShortCircuitOperator",
]
