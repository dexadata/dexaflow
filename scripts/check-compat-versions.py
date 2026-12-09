#!/usr/bin/env python3
"""Fail when the compatibility table and the CI workflows disagree (#2579).

website/data/compatibility.yaml is the single source of the versions the docs
cite (#2580). Its "Tested in CI" rows are a claim about the workflows, and
nothing checked the claim: a page could say Postgres 13 while CI ran 16. This
check reads the current release line (the first entry of `lines`) and the
files under .github/workflows/, and fails when one names a version the other
does not:

- PostgreSQL: the majors of the "Tested in CI" rows whose version is a bare
  major equal the majors of every `postgres:N` image in the workflows.
- Redis: the major of the "Tested in CI" row equals the majors of every
  `redis:N` image.
- Kubernetes: a "Tested in CI" row `1.A to 1.B` equals the minors of the
  `kindest/node:v1.N` images.
- Helm: every `azure/setup-helm` version starts with the "Tested in CI" row.
- Python (DAG runtime): the "Tested in CI" row equals every workflow's
  `PYTHON_VERSION`.

Each mismatch names the table row and the workflow lines. Fix whichever is
wrong, in the pull request that changes the other.

Usage:
  scripts/check-compat-versions.py [root]   # check (default: this repo)
  scripts/check-compat-versions.py --self-test

Needs Python 3 with PyYAML.
"""

from __future__ import annotations

import pathlib
import re
import sys
import tempfile

TESTED = "Tested in CI"


def _tested(rows: list[dict], platform: str) -> list[str]:
    return [str(r["version"]) for r in rows if r["platform"] == platform and r["status"] == TESTED]


def _scan(wf_dir: pathlib.Path, pattern: str) -> dict[str, list[str]]:
    """Map each match of pattern's first group to the workflow lines it is on."""
    found: dict[str, list[str]] = {}
    rx = re.compile(pattern)
    for path in sorted(wf_dir.glob("*.y*ml")):
        for n, line in enumerate(path.read_text().splitlines(), 1):
            if line.lstrip().startswith("#"):
                continue
            for m in rx.finditer(line):
                found.setdefault(m.group(1), []).append(f"{path.name}:{n}")
    return found


def _helm_versions(wf_dir: pathlib.Path) -> dict[str, list[str]]:
    found: dict[str, list[str]] = {}
    for path in sorted(wf_dir.glob("*.y*ml")):
        lines = path.read_text().splitlines()
        for i, line in enumerate(lines):
            if "azure/setup-helm@" not in line:
                continue
            for j in range(i + 1, min(i + 5, len(lines))):
                m = re.match(r"\s*version:\s*[\"']?(v[0-9][^\"'\s]*)", lines[j])
                if m:
                    found.setdefault(m.group(1), []).append(f"{path.name}:{j + 1}")
                    break
    return found


def _where(found: dict[str, list[str]], keys) -> str:
    return "; ".join(f"{k} at {', '.join(found[k][:3])}" for k in sorted(keys))


def check(root: pathlib.Path) -> int:
    import yaml

    data = yaml.safe_load((root / "website" / "data" / "compatibility.yaml").read_text())
    line = data["lines"][0]
    rows = line["rows"]
    wf = root / ".github" / "workflows"
    errors: list[str] = []
    table = f"website/data/compatibility.yaml ({line['line']})"

    def compare(what: str, claimed: set[str], used: dict[str, list[str]]) -> None:
        for v in sorted(claimed - set(used)):
            errors.append(f"{what}: {table} says {v} is tested in CI, but no workflow uses it")
        extra = set(used) - claimed
        if extra:
            errors.append(
                f"{what}: workflows use {_where(used, extra)}, "
                f"which {table} does not list as tested in CI"
            )

    pg = {v for v in _tested(rows, "PostgreSQL") if re.fullmatch(r"\d+", v)}
    compare("PostgreSQL", pg, _scan(wf, r"\bpostgres:(\d+)\b(?!/)"))

    redis = {m.group(1) for v in _tested(rows, "Redis") if (m := re.match(r"(\d+)\b", v))}
    compare("Redis", redis, _scan(wf, r"\bredis:(\d+)(?:[.\-\w]*)(?=[\s\"'\],;]|$)(?!/)"))

    kube: set[str] = set()
    for v in _tested(rows, "Kubernetes"):
        m = re.fullmatch(r"1\.(\d+) to 1\.(\d+)", v)
        if m:
            kube |= {f"1.{n}" for n in range(int(m.group(1)), int(m.group(2)) + 1)}
    compare("Kubernetes (kind node images)", kube, _scan(wf, r"kindest/node:v(1\.\d+)\."))

    helm = _tested(rows, "Helm")
    used_helm = _helm_versions(wf)
    for v, where in sorted(used_helm.items()):
        if not any(v == h or v.startswith(h + ".") for h in helm):
            errors.append(
                f"Helm: workflows install {v} at {', '.join(where[:3])}, "
                f"which {table} does not list as tested in CI ({', '.join(helm) or 'none'})"
            )

    py = set(_tested(rows, "Python (DAG runtime)"))
    compare("Python (DAG runtime)", py, _scan(wf, r"^\s*PYTHON_VERSION:\s*[\"']?(3\.\d+)"))

    for e in errors:
        print(f"FAIL {e}")
    print(f"check-compat-versions: {len(errors)} mismatches between {table} and the workflows")
    return 1 if errors else 0


def self_test(root: pathlib.Path) -> int:
    """Plant one mismatch per rule in a scratch tree and expect each to fail."""
    table = (
        "lines:\n- line: 9.9.x\n  rows:\n"
        "  - {platform: PostgreSQL, version: '18', status: Tested in CI, evidence: x}\n"
        "  - {platform: PostgreSQL, version: '15', status: Supported, evidence: x}\n"
        "  - {platform: Redis, version: '7, standalone', status: Tested in CI, evidence: x}\n"
        "  - {platform: Kubernetes, version: 1.30 to 1.31, status: Tested in CI, evidence: x}\n"
        "  - {platform: Helm, version: v4.2, status: Tested in CI, evidence: x}\n"
        "  - {platform: Python (DAG runtime), version: '3.11', status: Tested in CI, evidence: x}\n"
    )
    good = (
        'env:\n  PYTHON_VERSION: "3.11"\n'
        "services:\n  pg:\n    image: mirror.gcr.io/library/postgres:18\n"
        "  r:\n    image: mirror.gcr.io/library/redis:7-alpine\n"
        "  url: redis://redis:6379/0 postgres://u@postgres:5432/x\n"
        "steps:\n  - uses: azure/setup-helm@abc # v5\n    with:\n      version: v4.2.0\n"
        "  - run: kind create --image kindest/node:v1.30.4\n"
        "  - run: kind create --image kindest/node:v1.31.0\n"
    )
    cases = {
        "good": (good, 0),
        "postgres-extra": (good + "  - run: docker run postgres:13\n", 1),
        "postgres-missing": (good.replace("postgres:18", "postgres:16"), 1),
        "redis": (good.replace("redis:7-alpine", "redis:8"), 1),
        "kind": (good.replace("v1.31.0", "v1.32.0"), 1),
        "helm": (good.replace("v4.2.0", "v3.17.0"), 1),
        "python": (good.replace('"3.11"', '"3.12"'), 1),
    }
    ok = True
    for name, (workflow, want) in cases.items():
        with tempfile.TemporaryDirectory() as tmp:
            t = pathlib.Path(tmp)
            (t / "website" / "data").mkdir(parents=True)
            (t / "website" / "data" / "compatibility.yaml").write_text(table)
            (t / ".github" / "workflows").mkdir(parents=True)
            (t / ".github" / "workflows" / "ci.yaml").write_text(workflow)
            got = check(t)
        ok = ok and got == want
        print(f"  {'ok  ' if got == want else 'FAIL'} {name}: exit {got}, want {want}")
    print(
        "OK: check-compat-versions.py --self-test"
        if ok
        else "FAIL: check-compat-versions.py --self-test"
    )
    return 0 if ok else 1


def main(argv: list[str]) -> int:
    here = pathlib.Path(__file__).resolve().parent.parent
    if argv[:1] == ["--self-test"]:
        return self_test(here)
    return check(pathlib.Path(argv[0]).resolve() if argv else here)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
