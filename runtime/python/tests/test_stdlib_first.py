"""The standard library wins over the task's own directories (#2564)."""
from __future__ import annotations

import json
import os
import subprocess
import sys
import textwrap
from pathlib import Path

from leoflow_runtime._paths import stdlib_first, user_module_file

STDLIB = "/usr/lib/python3.12"


def test_entries_ahead_of_the_stdlib_move_right_after_it():
    path = ["/home/leoflow", "", "/usr/lib/python312.zip",
            STDLIB, STDLIB + "/lib-dynload", "/usr/lib/python3.12/site-packages"]
    moved = stdlib_first(path, STDLIB)
    assert moved == ["/home/leoflow", ""]
    assert path == ["/usr/lib/python312.zip", STDLIB, STDLIB + "/lib-dynload",
                    "/home/leoflow", "", "/usr/lib/python3.12/site-packages"]


def test_nothing_moves_when_the_stdlib_already_comes_first():
    path = [STDLIB, "/home/leoflow"]
    assert stdlib_first(path, STDLIB) == []
    assert path == [STDLIB, "/home/leoflow"]


def test_nothing_moves_without_a_stdlib_entry():
    path = ["/a", "/b"]
    assert stdlib_first(path, STDLIB) == []
    assert path == ["/a", "/b"]


def test_user_module_file_only_for_stdlib_names(tmp_path):
    (tmp_path / "wave.py").write_text("X = 1\n")
    (tmp_path / "helpers.py").write_text("X = 1\n")
    assert user_module_file("wave", [str(tmp_path)]) == str(tmp_path / "wave.py")
    assert user_module_file("helpers", [str(tmp_path)]) is None
    assert user_module_file("queue", [str(tmp_path)]) is None


def _run(tmp_path: Path, entrypoint: str) -> subprocess.CompletedProcess:
    runtime_root = Path(__file__).resolve().parents[1]
    env = dict(os.environ)
    env["PYTHONPATH"] = os.pathsep.join([str(tmp_path), str(runtime_root)])
    env["LEOFLOW_RETURN_VALUE_PATH"] = str(tmp_path / "out.json")
    return subprocess.run(  # noqa: S603 (the test's own interpreter)
        [sys.executable, "-m", "leoflow_runtime", entrypoint],
        cwd=tmp_path, env=env, capture_output=True, text=True, timeout=60, check=False)


def test_a_sibling_named_like_a_stdlib_module_does_not_replace_it(tmp_path):
    # json.py beside the task would replace json for the runtime itself.
    (tmp_path / "json.py").write_text("raise RuntimeError('the sibling json.py was imported')\n")
    (tmp_path / "dagmod.py").write_text(textwrap.dedent("""
        import json
        def fn():
            return json.dumps({"ok": True})
    """))
    proc = _run(tmp_path, "dagmod:fn")
    assert proc.returncode == 0, proc.stderr
    assert json.loads((tmp_path / "out.json").read_text()) == '{"ok": true}'


def test_a_task_module_named_like_a_stdlib_module_still_runs(tmp_path):
    (tmp_path / "wave.py").write_text(textwrap.dedent("""
        import queue
        def fn():
            return queue.Queue.__name__
    """))
    proc = _run(tmp_path, "wave:fn")
    assert proc.returncode == 0, proc.stderr
    assert json.loads((tmp_path / "out.json").read_text()) == "Queue"
