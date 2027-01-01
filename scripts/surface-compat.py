#!/usr/bin/env python3
"""Find what a change removes from the stable surfaces that are not an API.

ADR 0133 declares stable, beside the proto, the OpenAPI document and pkg/
(scripts/api-compat.sh compares those), five surfaces that a user writes
against: the Helm values, dexaflow.yaml, the DAG schema, the CLI and the server
settings. This script reads each from a checkout and prints what the new
checkout lost against the old one:

  helm       every property path of helm/dexaflow/values.schema.json and the
             values of each enum
  project    every property path of docs/api/dexaflow-yaml-schema.json
  dag        every property path of docs/api/dag-schema.json
  setting    every variable and key of the generated tables of
             website/content/reference/configuration.md
  cli        every command and flag of website/content/reference/cli/*.md

Adding is never a break. Removing or renaming is, except for what the
Experimental table of website/content/project/stability.md names: a path, key,
variable or flag that starts with one of the backticked names in that table is
left out on both sides, so it may change in any minor.

Usage:
  surface-compat.py <old-checkout> <new-checkout>   exit 1 when something was removed
  surface-compat.py --list <checkout>               print every item it reads
  surface-compat.py --experimental <checkout>       print the Experimental names
  surface-compat.py --self-test

Exit status: 0 nothing removed, 1 something removed (listed on stdout), 2 a
surface could not be read (a gate that did not look must not pass).
"""

from __future__ import annotations

import json
import os
import re
import sys
import tempfile

HELM_SCHEMA = "helm/dexaflow/values.schema.json"
PROJECT_SCHEMA = "docs/api/dexaflow-yaml-schema.json"
# The name of the same schema before 0.6.5 (the rename to Dexaflow), so a
# check against an older GA still reads it.
PROJECT_SCHEMA_OLD = "docs/api/leoflow-yaml-schema.json"
DAG_SCHEMA = "docs/api/dag-schema.json"
CONFIG_PAGE = "website/content/reference/configuration.md"
CLI_DIR = "website/content/reference/cli"
STABILITY_PAGE = "website/content/project/stability.md"


class SurfaceError(Exception):
    pass


def _read(root: str, rel: str) -> str:
    path = os.path.join(root, rel)
    try:
        with open(path, encoding="utf-8") as f:
            return f.read()
    except OSError as e:
        raise SurfaceError(f"cannot read {rel}: {e}") from e


def _resolve(doc: dict, node: dict, seen: frozenset) -> tuple[dict, frozenset]:
    ref = node.get("$ref")
    if not isinstance(ref, str) or not ref.startswith("#/"):
        return node, seen
    if ref in seen:
        return {}, seen
    target = doc
    for part in ref[2:].split("/"):
        target = target.get(part, {}) if isinstance(target, dict) else {}
    return (target if isinstance(target, dict) else {}), seen | {ref}


def schema_paths(doc: dict) -> set[str]:
    """Every property path of a JSON schema, with `[]` for array items and
    `*` for a map's values, plus `path=value` for each enum value."""
    out: set[str] = set()

    def walk(node, path: str, seen: frozenset, depth: int) -> None:
        if not isinstance(node, dict) or depth > 40:
            return
        node, seen = _resolve(doc, node, seen)
        if path and isinstance(node.get("enum"), list):
            for v in node["enum"]:
                out.add(f"{path}={json.dumps(v, sort_keys=True)}")
        for key in ("allOf", "anyOf", "oneOf"):
            for sub in node.get(key, []) or []:
                walk(sub, path, seen, depth + 1)
        for name, sub in (node.get("properties") or {}).items():
            p = f"{path}.{name}" if path else name
            out.add(p)
            walk(sub, p, seen, depth + 1)
        items = node.get("items")
        if isinstance(items, dict):
            walk(items, f"{path}[]", seen, depth + 1)
        extra = node.get("additionalProperties")
        if isinstance(extra, dict) and extra:
            walk(extra, f"{path}.*" if path else "*", seen, depth + 1)

    walk(doc, "", frozenset(), 0)
    return out


def _schema(root: str, rel: str, kind: str) -> set[str]:
    try:
        doc = json.loads(_read(root, rel))
    except json.JSONDecodeError as e:
        raise SurfaceError(f"{rel} is not JSON: {e}") from e
    paths = schema_paths(doc)
    if not paths:
        raise SurfaceError(f"{rel} has no property")
    return {f"{kind} {p}" for p in paths}


_BLOCK = re.compile(r"<!-- BEGIN GENERATED configref settings[^>]*-->(.*?)<!-- END GENERATED configref -->", re.S)
_TICK = re.compile(r"`([^`]+)`")


def settings(root: str, names: list[str] | None = None) -> set[str]:
    """Every DEXAFLOW_* variable and dotted key of the generated settings
    tables, read from the first two columns of each row. A row whose variable
    or key is Experimental is left out whole, so the variable of an
    Experimental key goes with it."""
    out: set[str] = set()
    names = names or []
    rows = 0
    for block in _BLOCK.findall(_read(root, CONFIG_PAGE)):
        for line in block.splitlines():
            if not line.startswith("| `"):
                continue
            cells = [c.strip() for c in line.strip().strip("|").split("|")]
            row = [n for cell in cells[:2] for n in _TICK.findall(cell)]
            rows += 1
            if any(_is_experimental(f"setting {n}", names) for n in row):
                continue
            out.update(f"setting {n}" for n in row)
    if not rows:
        raise SurfaceError(f"{CONFIG_PAGE} has no generated settings table")
    return out


_TITLE = re.compile(r'^title:\s*"?([^"\n]+)"?\s*$', re.M)
_FLAG = re.compile(r"^\s+(?:-\w, )?(--[A-Za-z0-9][A-Za-z0-9-]*)", re.M)


def cli(root: str) -> set[str]:
    """Every command (the page title) and every flag of its own Options
    block (inherited flags belong to the parent's page)."""
    out: set[str] = set()
    d = os.path.join(root, CLI_DIR)
    try:
        names = sorted(os.listdir(d))
    except OSError as e:
        raise SurfaceError(f"cannot list {CLI_DIR}: {e}") from e
    for name in names:
        if not name.endswith(".md") or name == "_index.md":
            continue
        text = _read(root, f"{CLI_DIR}/{name}")
        m = _TITLE.search(text)
        if not m:
            continue
        cmd = m.group(1).strip()
        out.add(f"cli {cmd}")
        own = re.search(r"### Options\n\n```\n(.*?)```", text, re.S)
        if own:
            for flag in _FLAG.findall(own.group(1)):
                if flag != "--help":
                    out.add(f"cli {cmd} {flag}")
    if not out:
        raise SurfaceError(f"{CLI_DIR} has no command page")
    return out


def experimental(root: str) -> list[str]:
    """The backticked names of the Experimental table of the stability page.
    A release from before the page (ADR 0133) declares nothing Experimental."""
    if not os.path.exists(os.path.join(root, STABILITY_PAGE)):
        return []
    text = _read(root, STABILITY_PAGE)
    m = re.search(r"^## Experimental\n(.*?)(?=^## )", text, re.S | re.M)
    if not m:
        return []
    names: list[str] = []
    for line in m.group(1).splitlines():
        if line.startswith("|") and not line.startswith("|---"):
            names += [n for n in _TICK.findall(line) if n.strip()]
    return names


def surfaces(root: str, names: list[str] | None = None) -> set[str]:
    items = set()
    items |= _schema(root, HELM_SCHEMA, "helm")
    project = PROJECT_SCHEMA
    if not os.path.exists(os.path.join(root, project)) and os.path.exists(os.path.join(root, PROJECT_SCHEMA_OLD)):
        project = PROJECT_SCHEMA_OLD
    items |= _schema(root, project, "project")
    items |= _schema(root, DAG_SCHEMA, "dag")
    items |= settings(root, names)
    items |= cli(root)
    return items


def _is_experimental(item: str, names: list[str]) -> bool:
    # "kind path": the path, the key, the variable or "cmd --flag".
    rest = item.split(" ", 1)[1]
    for n in names:
        if rest == n or rest.startswith(n + ".") or rest.startswith(n + "=") or rest.startswith(n + "[") or rest.endswith(" " + n):
            return True
    return False


def removed(old: str, new: str) -> list[str]:
    names = experimental(old) + experimental(new)
    gone = surfaces(old, names) - surfaces(new, names)
    return sorted(i for i in gone if not _is_experimental(i, names))


def main(argv: list[str]) -> int:
    if argv[:1] == ["--self-test"]:
        return self_test()
    try:
        if len(argv) == 2 and argv[0] == "--list":
            for i in sorted(surfaces(argv[1])):
                print(i)
            return 0
        if len(argv) == 2 and argv[0] == "--experimental":
            for n in experimental(argv[1]):
                print(n)
            return 0
        if len(argv) != 2:
            print(__doc__.split("Usage:")[1].split("Exit status")[0], file=sys.stderr)
            return 2
        gone = removed(argv[0], argv[1])
    except SurfaceError as e:
        print(f"surface-compat: {e}", file=sys.stderr)
        return 2
    for i in gone:
        print(i)
    return 1 if gone else 0


def self_test() -> int:
    fails = 0

    def eq(got, want, name):
        nonlocal fails
        if got == want:
            print(f"  ok   {name}")
        else:
            print(f"  FAIL {name}\n    got:  {got!r}\n    want: {want!r}")
            fails += 1

    doc = {
        "$defs": {"task": {"type": "object", "properties": {"retries": {"type": "integer"}, "size": {"enum": [1, 2]}}}},
        "properties": {
            "a": {"type": "object", "properties": {"b": {"type": "string"}}},
            "tasks": {"type": "object", "additionalProperties": {"$ref": "#/$defs/task"}},
            "list": {"type": "array", "items": {"properties": {"x": {}}}},
            "loop": {"$ref": "#"},
        },
    }
    paths = schema_paths(doc)
    eq("a.b" in paths, True, "a nested property is a path")
    eq("tasks.*.retries" in paths, True, "a map's values are walked through $ref")
    eq("tasks.*.size=2" in paths, True, "each enum value is an item")
    eq("list[].x" in paths, True, "array items are walked")
    eq(all(not p.startswith("loop.loop.loop") for p in paths), True, "a recursive $ref stops")

    def tree(d, files):
        for rel, body in files.items():
            p = os.path.join(d, rel)
            os.makedirs(os.path.dirname(p), exist_ok=True)
            with open(p, "w", encoding="utf-8") as f:
                f.write(body)

    def base_files(helm_props, setting_rows, flags, experimental_rows=""):
        schema = json.dumps({"properties": helm_props})
        rows = "\n".join(setting_rows)
        opts = "\n".join(f"      {f} string   x" for f in flags)
        return {
            HELM_SCHEMA: schema,
            PROJECT_SCHEMA: json.dumps({"properties": {"dag_id": {}}}),
            DAG_SCHEMA: json.dumps({"properties": {"tasks": {}}}),
            CONFIG_PAGE: f"x\n<!-- BEGIN GENERATED configref settings server. -->\n\n| Variable | Key |\n|---|---|\n{rows}\n\n<!-- END GENERATED configref -->\n",
            f"{CLI_DIR}/_index.md": "---\ntitle: CLI\n---\n",
            f"{CLI_DIR}/dexaflow_run.md": f'---\ntitle: "dexaflow run"\n---\n\n### Options\n\n```\n  -h, --help   help\n{opts}\n```\n\n### Options inherited from parent commands\n\n```\n      --config string   x\n```\n',
            STABILITY_PAGE: f"# s\n\n## Experimental\n\n| Feature | How | Record |\n|---|---|---|\n{experimental_rows}\n\n## Beta\n\n| x | `beta.thing` | y |\n",
        }

    rows = ["| `DEXAFLOW_A` | `a.one` |", "| `DEXAFLOW_TICK` | `scheduler.incremental_tick` |"]
    with tempfile.TemporaryDirectory() as t:
        old, new = os.path.join(t, "old"), os.path.join(t, "new")
        exp = "| Tick | `scheduler.incremental_tick` | ADR |\n| Pilot | `DEXAFLOW_ENGINE_BASH` | ADR |"
        tree(old, base_files({"image": {"properties": {"tag": {}}}, "mode": {"enum": ["a", "b"]}}, rows, ["--wait", "--target"], exp))
        tree(new, base_files({"image": {"properties": {"tag": {}, "digest": {}}}, "mode": {"enum": ["a", "b", "c"]}}, rows, ["--wait", "--target", "--new"], exp))
        eq(removed(old, new), [], "additions pass")
        eq("cli dexaflow run --config" in surfaces(old), False, "inherited flags belong to the parent page")
        eq("cli dexaflow run --help" in surfaces(old), False, "--help is not counted")
        tree(new, base_files({"image": {"properties": {}}, "mode": {"enum": ["a"]}}, rows[1:], ["--wait"], exp))
        eq(
            removed(old, new),
            ["cli dexaflow run --target", "helm image.tag", 'helm mode="b"', "setting DEXAFLOW_A", "setting a.one"],
            "a removed value, enum value, setting and flag are listed",
        )
        tree(new, base_files({"image": {"properties": {"tag": {}}}, "mode": {"enum": ["a", "b"]}}, rows[:1], ["--wait", "--target"], exp))
        eq(removed(old, new), [], "a setting the Experimental table names may go")
        os.remove(os.path.join(new, DAG_SCHEMA))
        try:
            removed(old, new)
            eq("no error", "SurfaceError", "a missing surface is an error")
        except SurfaceError:
            eq(True, True, "a missing surface is an error, never a pass")

    if fails:
        print("surface-compat self-test: FAIL")
        return 1
    print("surface-compat self-test: PASS")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
