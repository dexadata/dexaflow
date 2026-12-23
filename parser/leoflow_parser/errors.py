"""Exception classes for the DAG compile refusals.

Every refusal is a ``CompileError``, a ``ValueError``, so a caller that catches
``ValueError`` keeps working. The subclass says why the DAG was refused, and
``code`` carries the same thing as a fixed string: a caller that must not
forward the message (which can quote user text) can still map the class or the
code to a useful error.

An error in the user's own code (a ``NameError``, a ``TypeError`` raised by
dag.py itself) is not a refusal and is not wrapped: it surfaces with its own
class and its own traceback.
"""
from __future__ import annotations

import os
from types import TracebackType


class CompileError(ValueError):
    """A DAG the compiler refuses. ``source`` is the DAG file and ``line`` the
    line of that file where the refused construct is, when it is known."""

    code = "compile_error"

    def __init__(self, message: str, *, source: str | None = None,
                 line: int | None = None) -> None:
        super().__init__(message)
        self.source = source
        self.line = line


class UnsupportedConstructError(CompileError):
    """A construct Dexaflow does not support, such as dynamic task mapping, an
    asset schedule or a name of Airflow the shim does not provide."""

    code = "unsupported_construct"


class UnsupportedOperatorError(CompileError):
    """An operator Dexaflow does not run: a custom operator class, a form of
    branching it does not translate, or a pre-Airflow-3 operator import."""

    code = "unsupported_operator"


class MissingModuleError(CompileError):
    """A module dag.py imports at the top level that is not installed in the
    Python that compiles the DAG."""

    code = "missing_module"


class ProviderNotAvailableError(CompileError):
    """An Airflow provider imported at the top level of dag.py: providers are
    not installed in the parser, so the import belongs inside the task body."""

    code = "provider_not_available"


def source_line(tb: TracebackType | None, source: str) -> int | None:
    """The line of ``source`` in the deepest frame of ``tb`` that runs it, or
    None when no frame of the traceback is in that file."""
    target = os.path.realpath(source)
    line = None
    while tb is not None:
        if os.path.realpath(tb.tb_frame.f_code.co_filename) == target:
            line = tb.tb_lineno
        tb = tb.tb_next
    return line
