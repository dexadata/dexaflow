"""Dexaflow task runtime: the helper that runs inside every task container.

It runs the user's Python callable, captures its return value as an XCom, and
exposes upstream XCom inputs. The leoflow-agent invokes ``python -m
leoflow_runtime <module:callable>`` and ships the captured return value back to
the control plane.
"""

# First, before any other import: the standard library must win over the
# task's own directories (#2564).
from leoflow_runtime import _paths  # noqa: F401, I001
from leoflow_runtime.runner import run
from leoflow_runtime.xcom import xcom_pull

__all__ = ["run", "xcom_pull"]
