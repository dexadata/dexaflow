"""Keep the standard library ahead of the task's own directories (#2564).

The task's directory reaches ``sys.path`` ahead of the standard library: the
image sets ``PYTHONPATH`` to it, and ``python -m`` puts the working directory
first. A DAG folder file named like a standard library module (``email.py``,
``queue.py``, ``logging.py``) then replaced that module for every import the
task made, the runtime's own included. Airflow appends its DAGs folder to
``sys.path``, so the standard library wins there.

This module imports only ``os`` and ``sys``, which the interpreter loaded
before any of the task's directories could be searched, and the package
imports it first, so it runs before any other import of the runtime.
"""

import os
import sys


def _is_stdlib_entry(entry: str, stdlib: str) -> bool:
    """Whether a sys.path entry holds the standard library: its directory, its
    zip, or a directory under it (lib-dynload) that is not site-packages."""
    if not entry:
        return False
    entry = os.path.abspath(entry)
    if entry == stdlib:
        return True
    if entry.endswith(".zip") and os.path.dirname(entry) == os.path.dirname(stdlib):
        return True
    return entry.startswith(stdlib + os.sep) and \
        not any(part in entry for part in ("site-packages", "dist-packages"))


def stdlib_first(path: list[str], stdlib: str | None = None) -> list[str]:
    """Move the entries ahead of the standard library to right after it, in
    place, and return them. They still win over third-party packages, as they
    did; only the standard library now wins over them. Nothing moves when no
    entry is the standard library."""
    stdlib = stdlib or os.path.dirname(os.__file__)
    positions = [i for i, entry in enumerate(path) if _is_stdlib_entry(entry, stdlib)]
    if not positions or positions[0] == 0:
        return []
    first, last = positions[0], positions[-1]
    moved = path[:first]
    del path[:first]
    at = last - first + 1
    path[at:at] = moved
    return moved


def user_module_file(name: str, dirs: list[str]) -> str | None:
    """The file of a task module named like a standard library module, found
    in the task's own directories, or None. Such a module cannot be imported
    by its name once the standard library comes first, so the runtime loads it
    from this file instead."""
    if name not in getattr(sys, "stdlib_module_names", ()):
        return None
    for directory in dirs:
        candidate = os.path.join(directory or os.getcwd(), f"{name}.py")
        if os.path.isfile(candidate):
            return candidate
    return None


USER_DIRS = stdlib_first(sys.path)
