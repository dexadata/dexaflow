#!/usr/bin/env python3
"""Compile the DAG and dexaflow.yaml examples in the docs (#2579).

A page can show a DAG that no longer compiles after a parser change, or a
dexaflow.yaml with a key the schema dropped, and nothing failed: the reader
copying it found out. This check extracts the examples from the Markdown under
website/content/ and checks each one the way `dexaflow compile` would:

- A fenced ``python`` block that declares a DAG (``DAG(`` or ``@dag``) is
  compiled with the parser (leoflow_parser.compiler.compile_dag, the
  structural shim backend, in a fresh interpreter per block) and the result is
  validated against internal/domain/schemas/dag-schema.json.
- A fenced ``yaml`` block with a top-level ``dag_id:`` key is a dexaflow.yaml
  and is validated against internal/domain/schemas/leoflow-yaml-schema.json.
  When the page also has DAG blocks, the first such dexaflow.yaml is handed to
  each of them as its project config, as the CLI does.

A block that is a fragment on purpose (an elided body, a wrong example shown
to explain an error) opts out with an HTML comment on the line before the
fence: ``<!-- docs-example: skip (reason) -->``. The reason is required.

Skipped trees: website/content/project/ (ADRs and other records describe the
release they were written for) and website/content/reference/go/ (generated).

Usage:
  scripts/check-docs-examples.py [root]     # check (default: this repo)
  scripts/check-docs-examples.py --self-test

Needs Python 3.11+ with jsonschema and PyYAML (the parser's test extras).
"""

from __future__ import annotations

import json
import os
import pathlib
import re
import subprocess
import sys
import tempfile

FENCE = re.compile(
    r"^(?P<indent>[ \t]*)```(?P<lang>[\w-]*)[^\n]*\n(?P<body>.*?)^(?P=indent)```",
    re.DOTALL | re.MULTILINE,
)
DAG_RE = re.compile(r"\bDAG\(|@dag\b")
YAML_DAG_ID = re.compile(r"^dag_id:", re.MULTILINE)
SKIP_RE = re.compile(r"<!--\s*docs-example:\s*skip\s*\((?P<reason>[^)]+)\)\s*-->\s*$")
SKIP_TREES = ("project/", "reference/go/")

COMPILE_SNIPPET = """
import json, sys
from leoflow_parser.compiler import compile_dag
spec = compile_dag(sys.argv[1], "", "example:docs")
json.dump(spec, sys.stdout)
"""


def blocks(text: str):
    """Yield (line, lang, body, skip_reason) for each fenced block of text."""
    for m in FENCE.finditer(text):
        line = text.count("\n", 0, m.start()) + 1
        before = text[: m.start()].rstrip("\n").rsplit("\n", 1)[-1]
        skip = SKIP_RE.search(before)
        reason = skip.group("reason").strip() if skip else None
        yield line, m.group("lang"), _dedent(m.group("body"), m.group("indent")), reason


def _dedent(body: str, indent: str) -> str:
    if not indent:
        return body
    return "\n".join(ln.removeprefix(indent) for ln in body.split("\n"))


def pages(root: pathlib.Path):
    content = root / "website" / "content"
    for path in sorted(content.rglob("*.md")):
        rel = path.relative_to(content).as_posix()
        if rel.startswith(SKIP_TREES):
            continue
        yield path


def _schema_errors(validator, doc) -> list[str]:
    errs = sorted(validator.iter_errors(doc), key=lambda e: list(e.absolute_path))
    out = []
    for e in errs[:3]:
        where = "/".join(str(p) for p in e.absolute_path) or "(top level)"
        out.append(f"{where}: {e.message}")
    return out


def compile_dag_block(root: pathlib.Path, body: str, config: dict) -> tuple[dict | None, str]:
    """Compile one DAG block in a fresh interpreter; return (spec, error)."""
    with tempfile.TemporaryDirectory() as tmp:
        src = pathlib.Path(tmp) / "dag.py"
        src.write_text(body)
        env = dict(os.environ)
        env["LEOFLOW_PROJECT_CONFIG_JSON"] = json.dumps(config)
        env["PYTHONPATH"] = str(root / "parser") + os.pathsep + env.get("PYTHONPATH", "")
        env.pop("LEOFLOW_PARSER_BACKEND", None)
        proc = subprocess.run(
            [sys.executable, "-c", COMPILE_SNIPPET, str(src)],
            capture_output=True,
            check=False,
            text=True,
            env=env,
            cwd=tmp,
            timeout=60,
        )
        if proc.returncode != 0:
            lines = [ln for ln in proc.stderr.strip().splitlines() if ln.strip()]
            return None, lines[-1] if lines else f"exit {proc.returncode}"
        return json.loads(proc.stdout), ""


def check(root: pathlib.Path) -> int:
    import jsonschema
    import yaml

    schemas = root / "internal" / "domain" / "schemas"
    dag_v = jsonschema.Draft202012Validator(json.loads((schemas / "dag-schema.json").read_text()))
    cfg_v = jsonschema.Draft202012Validator(
        json.loads((schemas / "leoflow-yaml-schema.json").read_text())
    )

    failures: list[str] = []
    counts = {"dag": 0, "yaml": 0, "skipped": 0}
    for path in pages(root):
        rel = path.relative_to(root).as_posix()
        text = path.read_text()
        config: dict | None = None
        dags: list[tuple[int, str]] = []
        for line, lang, body, reason in blocks(text):
            is_dag = lang == "python" and DAG_RE.search(body)
            is_cfg = lang in ("yaml", "yml") and YAML_DAG_ID.search(body)
            if not (is_dag or is_cfg):
                continue
            if reason is not None:
                counts["skipped"] += 1
                continue
            if is_cfg:
                counts["yaml"] += 1
                try:
                    doc = yaml.safe_load(body)
                except yaml.YAMLError as exc:
                    failures.append(f"{rel}:{line}: dexaflow.yaml does not parse: {exc}")
                    continue
                errs = _schema_errors(cfg_v, doc)
                for err in errs:
                    failures.append(f"{rel}:{line}: dexaflow.yaml: {err}")
                if config is None and not errs:
                    config = doc
            else:
                dags.append((line, body))
        for line, body in dags:
            counts["dag"] += 1
            cfg = dict(config or {})
            # A page's dexaflow.yaml names one DAG; a second DAG block on the
            # page is another example, so it is compiled on its own.
            spec, err = compile_dag_block(root, body, cfg)
            if err and cfg.get("dag_id") and "not found in" in err:
                spec, err = compile_dag_block(root, body, {})
            if err:
                failures.append(f"{rel}:{line}: DAG does not compile: {err}")
                continue
            # A dbt_group placeholder is expanded by the CLI from the dbt
            # project (ADR 0042), and a stream_group from the streams: of
            # dexaflow.yaml (#2948), which the page does not carry; the
            # parser's part, compiling the DAG around it, is what is checked.
            spec["tasks"] = [t for t in spec.get("tasks", []) if t.get("type") not in ("dbt_group", "stream_group")]
            for e in _schema_errors(dag_v, spec):
                failures.append(f"{rel}:{line}: compiled DAG: {e}")

    for f in failures:
        print(f"FAIL {f}")
    print(
        f"check-docs-examples: {counts['dag']} DAG and {counts['yaml']} dexaflow.yaml "
        f"examples checked, {counts['skipped']} skipped, {len(failures)} failing"
    )
    if failures:
        print(
            "Fix the example, or mark a deliberate fragment with "
            "<!-- docs-example: skip (reason) --> on the line before its fence."
        )
    return 1 if failures else 0


def self_test(root: pathlib.Path) -> int:
    """Plant a good page, a broken DAG, a bad dexaflow.yaml and a skipped
    fragment in a scratch tree that borrows this repo's parser and schemas."""
    good_dag = (
        "from airflow.sdk import DAG\n"
        "from airflow.providers.standard.operators.bash import BashOperator\n"
        "with DAG(dag_id='hello', schedule=None) as dag:\n"
        "    BashOperator(task_id='hi', bash_command='echo hi')\n"
    )
    cases = {
        "good": (f"```yaml\ndag_id: hello\n```\n\n```python\n{good_dag}```\n", 0),
        "broken-dag": (
            "```python\nfrom airflow import DAG\nwith DAG(dag_id='x') as d:\n    undefined()\n```\n",
            1,
        ),
        "bad-yaml": ("```yaml\ndag_id: hello\nno_such_key: 1\n```\n", 1),
        "skipped": (
            "<!-- docs-example: skip (an elided body) -->\n```python\nwith DAG(...):\n    ...\n```\n",
            0,
        ),
    }
    ok = True
    for name, (page, want) in cases.items():
        with tempfile.TemporaryDirectory() as tmp:
            t = pathlib.Path(tmp)
            (t / "website" / "content").mkdir(parents=True)
            (t / "website" / "content" / "page.md").write_text(page)
            (t / "internal" / "domain").mkdir(parents=True)
            (t / "internal" / "domain" / "schemas").symlink_to(
                root / "internal" / "domain" / "schemas"
            )
            (t / "parser").symlink_to(root / "parser")
            got = check(t)
        status = "ok  " if got == want else "FAIL"
        ok = ok and got == want
        print(f"  {status} {name}: exit {got}, want {want}")
    print(
        "OK: check-docs-examples.py --self-test"
        if ok
        else "FAIL: check-docs-examples.py --self-test"
    )
    return 0 if ok else 1


def main(argv: list[str]) -> int:
    here = pathlib.Path(__file__).resolve().parent.parent
    if argv[:1] == ["--self-test"]:
        return self_test(here)
    root = pathlib.Path(argv[0]).resolve() if argv else here
    return check(root)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
