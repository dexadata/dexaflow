"""Parity of the Dexa Engine Bash pilot with the runtime's own rendering (#2943).

Every templated Bash command of the example and test DAGs, a list of edge
cases and a few thousand generated templates are rendered by both paths: the
runtime's ``_render_bash`` with the context it builds from the agent's
environment, and the ``dexaflow-engine bash`` binary. For each one the engine
either renders the same bytes or hands the command to the Python runtime; it
never renders a command the runtime would refuse, and never renders one
differently. The commands of the example DAGs must render natively, so the
pilot covers what users write today.

The test needs the engine binary: ``DEXAFLOW_ENGINE_CONTRACT_BINARY``, or a build at
``engine/target/{debug,release}/dexaflow-engine``. Without one it is skipped;
with the variable set, a missing binary fails the run.
"""

from __future__ import annotations

import ast
import os
import random
import subprocess
from pathlib import Path

import pytest

from leoflow_runtime import runner

REPO = Path(__file__).resolve().parents[3]
FALLBACK_EXIT = 99


def _engine_binary() -> Path | None:
    explicit = os.environ.get("DEXAFLOW_ENGINE_CONTRACT_BINARY")
    if explicit:
        # The contract job names its build: a missing binary there fails the
        # run instead of skipping it.
        path = Path(explicit)
        if not path.is_file():
            raise RuntimeError(f"DEXAFLOW_ENGINE_CONTRACT_BINARY={explicit} is not a file")
        return path
    for profile in ("debug", "release"):
        candidate = REPO / "engine" / "target" / profile / "dexaflow-engine"
        if candidate.exists():
            return candidate
    return None


ENGINE = _engine_binary()
pytestmark = pytest.mark.skipif(ENGINE is None, reason="dexaflow-engine is not built")

CONTEXTS = {
    "scheduled": {
        "LEOFLOW_DS": "2026-03-04",
        "LEOFLOW_TS": "2026-03-04T05:06:07Z",
        "LEOFLOW_RUN_ID": "scheduled__2026-03-04T05:06:07+00:00",
        "LEOFLOW_PARAMS": (
            '{"run_label": "nightly batch", "region": "us-east1", "sample_size": 500,'
            ' "neg": -3, "flag": true, "none": null, "ratio": 0.5, "list": [1, 2],'
            ' "nested": {"k": "v w", "n": 7}, "quote": "it\'s", "inj": "$(id); exit 9",'
            ' "empty": "", "items": "shadowed", "unicode": "caf\\u00e9",'
            ' "big": 123456789012345678901234567890}'
        ),
    },
    "offset": {
        "LEOFLOW_DS": "2026-03-05",
        "LEOFLOW_TS": "2026-03-04T23:30:00-03:00",
        "LEOFLOW_RUN_ID": "manual__x",
        "LEOFLOW_PARAMS": '{"a": "1"}',
    },
    "bare": {},
    "odd_params": {"LEOFLOW_DS": "d", "LEOFLOW_PARAMS": '{"x": NaN, "y": "ok"}'},
    "not_object": {"LEOFLOW_DS": "d", "LEOFLOW_PARAMS": "[1, 2]"},
    "fraction": {"LEOFLOW_TS": "2026-03-04T05:06:07.250000+00:00"},
}

EDGE_CASES = [
    "echo {{ ds }}",
    "echo {{ds}}",
    "echo {{ ds }}\n",
    "echo {{ ds }}\n\n",
    "echo {{ ds }}\r\n",
    "echo {{ ds }} {{ ts }} {{ run_id }}",
    "echo {{ ds_nodash }} {{ ts_nodash }} {{ ts_nodash_with_tz }}",
    "echo {{ params.run_label }} {{ params.sample_size }} {{ params.neg }}",
    "echo {{ params.nested.k }} {{ params.nested.n }}",
    "echo {{ params.quote }} {{ params.inj }} {{ params.empty }} {{ params.unicode }}",
    "echo {{ params.flag }} {{ params.none }} {{ params.ratio }} {{ params.list }}",
    "echo {{ params.items }} {{ params.missing }} {{ params.big }} {{ params }}",
    "echo {{ params.nested }} {{ params.run_label.x }} {{ params._x }}",
    "echo {{ missing }} {{ missing.attr }}",
    "echo {{ ds | upper }} {{ ds ~ 'x' }} {{ ds.upper() }} {{ 1 + 1 }}",
    "echo {{- ds }} {{ ds -}} {{+ ds }}",
    "echo {% if params.flag %}yes{% endif %}",
    "echo {% raw %}{{ ds }}{% endraw %}",
    "echo {# note #}{{ ds }}",
    "echo {{ ds",
    "echo }} {{ ds }} }}",
    "echo {{ var.value.region }} {{ conn.db.host }} {{ macros.ds_add(ds, 1) }}",
    "echo {{ dag_run.run_id }} {{ ti.try_number }} {{ task.task_id }}",
    "echo {{ logical_date }} {{ data_interval_start }}",
    "echo '{{ ds }}' \"{{ ds }}\"",
    "echo {{ ds }}{{ ds }}",
    "{{ ds }}",
    "",
]


# The Airflow conformance DAGs (#3072) use every template Airflow offers, on
# purpose, to compare runs with the reference. The pilot renders a subset and
# hands the rest to the runtime, so those commands are checked for identical
# rendering or a fallback, not for native rendering.
CONFORMANCE = REPO / "test" / "conformance"


def _dag_paths(conformance: bool) -> list[Path]:
    """The DAG files of the repository's examples and test DAGs, split between the
    conformance suite (``conformance=True``) and everything else."""
    paths = []
    for root in ("examples", "test"):
        for path in sorted((REPO / root).rglob("*.py")):
            if path.is_relative_to(CONFORMANCE) == conformance:
                paths.append(path)
    return paths


def _dag_bash_commands(conformance: bool = False) -> list[str]:
    """The templated ``bash_command`` string literals of the DAGs ``_dag_paths``
    names (an f-string or a computed value is left out)."""
    out = []
    for path in _dag_paths(conformance):
        try:
            tree = ast.parse(path.read_text(encoding="utf-8"))
        except (SyntaxError, UnicodeDecodeError):
            continue
        for node in ast.walk(tree):
            if isinstance(node, ast.keyword) and node.arg == "bash_command":
                value = node.value
                if isinstance(value, ast.Constant) and isinstance(value.value, str):
                    if "{{" in value.value or "{%" in value.value:
                        out.append(value.value)
    return out


_LITERALS = ["echo ", "x", " ", "\t", "\n", "'", '"', "$(id)", ";", "-", "}}", "{", "}"]
_RARE_LITERALS = ["\r", "{#c#}"]
_NAMES = [
    "ds", "ts", "run_id", "ds_nodash", "ts_nodash", "ts_nodash_with_tz", "params.run_label",
    "params.sample_size", "params.nested.k", "params.inj", "params.quote", "params.a", "params.y",
]
_RARE_NAMES = [
    "params", "params.nested", "params.flag", "params.items", "params.missing", "missing",
    "_x", "ds.x", "1", "ds | upper", "ds ~ ds",
]
_SPACES = ["", " ", "  ", "\t", "\n", "-", "+"]


def _generated(count: int) -> list[str]:
    """Templates built from literal text and expressions, most of them well formed,
    some with a broken delimiter, a statement or whitespace control mixed in."""
    rng = random.Random(2943)  # noqa: S311 (a fixed seed for test data)
    out = []
    for _ in range(count):
        parts = []
        for _ in range(rng.randint(1, 5)):
            literals = _LITERALS + _RARE_LITERALS if rng.random() < 0.05 else _LITERALS
            parts.append("".join(rng.choice(literals) for _ in range(rng.randint(0, 3))))
            spaces = _SPACES if rng.random() < 0.05 else _SPACES[:5]
            name = rng.choice(_RARE_NAMES if rng.random() < 0.05 else _NAMES)
            expr = rng.choice(spaces) + name + rng.choice(spaces)
            opener, closer = "{{", "}}"
            roll = rng.random()
            if roll < 0.02:
                closer = ""
            elif roll < 0.04:
                opener, closer = "{%", "%}"
            parts.append(opener + expr + closer)
        if rng.random() < 0.3:
            parts.append("\n" * rng.randint(1, 2))
        out.append("".join(parts))
    return out


def _python(command: str, env: dict, monkeypatch) -> str | None:
    """The runtime's rendering of ``command``, or None when it refuses it."""
    for key in ("LEOFLOW_DS", "LEOFLOW_TS", "LEOFLOW_RUN_ID", "LEOFLOW_PARAMS"):
        monkeypatch.delenv(key, raising=False)
    for key, value in env.items():
        monkeypatch.setenv(key, value)
    try:
        return runner._render_bash(command, runner._operator_context())
    except runner.TemplateRenderError:
        return None


def _engine(command: str, env: dict, stub_dir: Path) -> str | None:
    """The engine's rendering of ``command``, or None when it hands it to the runtime.
    ``bash`` on the engine's PATH is a stub that writes what it was asked to run."""
    out_file = stub_dir / "rendered"
    out_file.unlink(missing_ok=True)
    child_env = {"PATH": str(stub_dir), "STUB_OUT": str(out_file), **env}
    proc = subprocess.run(  # noqa: S603 (the engine binary under test)
        [str(ENGINE), "bash", command, "--fallback", "/bin/sh", "-c", f"exit {FALLBACK_EXIT}"],
        env=child_env,
        capture_output=True,
        check=False,
    )
    if proc.returncode == FALLBACK_EXIT:
        return None
    assert proc.returncode == 0, (command, proc.returncode, proc.stderr)
    return out_file.read_bytes().decode("utf-8")


@pytest.fixture
def stub_dir(tmp_path: Path) -> Path:
    stub = tmp_path / "bash"
    stub.write_text('#!/bin/sh\nprintf "%s" "$2" > "$STUB_OUT"\n')
    stub.chmod(0o700)
    return tmp_path


def _check(commands, monkeypatch, stub_dir) -> tuple[int, list[str]]:
    native, fell_back = 0, []
    for name, env in CONTEXTS.items():
        for command in commands:
            if not ("{{" in command or "{%" in command):
                continue
            engine = _engine(command, env, stub_dir)
            python = _python(command, env, monkeypatch)
            if engine is None:
                fell_back.append(f"{name}: {command!r}")
                continue
            native += 1
            assert python is not None, f"{name}: the runtime refuses {command!r}"
            assert engine == python, f"{name}: {command!r}: engine {engine!r} != runtime {python!r}"
    return native, fell_back


def test_example_dag_commands_render_natively_and_identically(monkeypatch, stub_dir):
    commands = _dag_bash_commands()
    assert commands, "no templated bash_command found in examples/ or test/"
    for command in commands:
        env = CONTEXTS["scheduled"]
        engine = _engine(command, env, stub_dir)
        assert engine is not None, f"the pilot must render {command!r} natively"
        assert engine == _python(command, env, monkeypatch)


def test_conformance_dag_commands_render_identically_or_fall_back(monkeypatch, stub_dir):
    commands = _dag_bash_commands(conformance=True)
    assert commands, "no templated bash_command found in test/conformance/"
    _check(commands, monkeypatch, stub_dir)


def test_edge_cases_render_identically_or_fall_back(monkeypatch, stub_dir):
    native, fell_back = _check(EDGE_CASES, monkeypatch, stub_dir)
    assert native >= 20, (native, fell_back)
    assert fell_back, "the edge cases include templates only the runtime renders"


def test_generated_templates_render_identically_or_fall_back(monkeypatch, stub_dir):
    native, fell_back = _check(_generated(1500), monkeypatch, stub_dir)
    # Only the first context has every value the generator names, so most
    # renderings elsewhere fall back; about 1,000 of the 9,000 render natively
    # and are compared byte for byte.
    assert native > 800, (native, len(fell_back))
