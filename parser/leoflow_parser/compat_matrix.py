"""The Airflow compatibility matrix, generated from the parser's own tables (#3073).

Every construct, operator, decorator and argument the compiler refuses lives in
a table of compiler.py or of the bundled shim. This module renders those tables
as the matrix of website/content/author-dags/compatibility-matrix.md, between
its generated markers, so the page cannot promise more than the parser accepts:

    python -m leoflow_parser.compat_matrix --write   # regenerate the page
    python -m leoflow_parser.compat_matrix --check   # exit 1 when it is stale

The parser tests run the check, so a table changed without the page fails CI.
"""
from __future__ import annotations

import argparse
import re
import sys
from pathlib import Path

from . import compiler

BEGIN = "<!-- BEGIN GENERATED compatmatrix -->"
END = "<!-- END GENERATED compatmatrix -->"
PAGE = (Path(__file__).resolve().parents[2]
        / "website" / "content" / "author-dags" / "compatibility-matrix.md")

_ISSUE = re.compile(r"(?<![\w/])#(\d+)\b")
_URL_ISSUE = re.compile(r"https://github\.com/dexadata/dexaflow/issues/(\d+)(?:, #\1\b)?")


def _shim():
    """The shim modules that hold refusal tables, imported the way the compiler
    puts them on the path."""
    compiler._ensure_shim_on_path()
    from airflow import (
        _core,  # noqa: PLC0415 (the shim, only on the path now)
        sdk,  # noqa: PLC0415
    )
    return _core, sdk


def _cell(text: str | None) -> str:
    """One table cell: issue links instead of bare numbers and full URLs, no
    pipes or newlines."""
    if not text:
        return ""
    text = _URL_ISSUE.sub(lambda m: f"#{m.group(1)}", text)
    text = text.replace("|", "\\|").replace("\n", " ")
    text = re.sub(r"\s+", " ", text).strip()
    text = text.replace(" ,", ",").replace("( ", "(").replace(" )", ")")
    text = _ISSUE.sub(
        lambda m: f"[#{m.group(1)}](https://github.com/dexadata/dexaflow/issues/{m.group(1)})",
        text)
    return re.sub(r"\s+", " ", text).strip()


def _code(name: str) -> str:
    return f"`{name}`"


def _defaults(values: tuple) -> str:
    shown = []
    for value in values:
        if value is None:
            shown.append("`None`")
        elif value == ():
            shown.append("`[]`")
        else:
            shown.append(f"`{value!r}`")
    return ", ".join(shown)


def _table(header: tuple[str, ...], rows: list[tuple[str, ...]]) -> list[str]:
    out = ["| " + " | ".join(header) + " |", "|" + " --- |" * len(header)]
    out += ["| " + " | ".join(row) + " |" for row in rows]
    return out


def _constructs(core) -> list[tuple[str, ...]]:
    rows = [
        ("Dynamic task mapping (`.expand`, `.partial`, `.expand_kwargs`, `.map`, `.zip`)",
         "Refused", _cell(core.MAPPING_REFUSAL + ": not supported by Dexaflow. "
                          "Write each task, or loop inside one @task. Planned after 1.0 (#376).")),
        ("Setup and teardown tasks", "Refused", _cell(core.SETUP_TEARDOWN_REFUSAL)),
        ("Indexing a task's output (`result['key']`)", "Refused",
         _cell(core.XCOM_INDEX_REFUSAL)),
        ("Assets, datasets and asset schedules", "Refused",
         _cell(compiler._ASSET_REFUSAL.format(what="Assets"))),
        ("Timetables other than `CronTriggerTimetable`", "Refused",
         _cell(compiler._TIMETABLE_REFUSAL.format(what="Other timetables"))),
        ("Astronomer Cosmos (`DbtDag`, `DbtTaskGroup`)", "Refused",
         _cell(compiler._COSMOS_REFUSAL.format(what="Cosmos"))),
        ("`deferrable=True`", "Refused unless `compat.deferrable: synchronous`",
         "Dexaflow has no triggerer. Set `deferrable=False`, use a reschedule-mode "
         "sensor, or set `compat: {deferrable: synchronous}` in `dexaflow.yaml`."),
    ]
    return rows


def _timetables() -> str:
    return ", ".join(_code(n) for n in sorted(compiler._TIMETABLE_NAMES))


def _assets() -> str:
    return ", ".join(_code(n) for n in sorted(compiler._ASSET_NAMES))


def render() -> str:
    core, sdk = _shim()
    lines: list[str] = []

    lines += ["### Constructs", ""]
    lines += _table(("Construct", "Status", "Reason, or what to do instead"),
                    _constructs(core))
    lines += ["", f"Asset names refused by name: {_assets()}.", "",
              f"Timetables refused by name: {_timetables()}.", ""]

    lines += ["### Operators", ""]
    rows = []
    for name, (why, advice) in sorted(compiler._UNRUNNABLE_OPERATORS.items()):
        rows.append((_code(name), "Refused", _cell(f"It {why}. {advice}.")))
    for name, (what, advice, issue) in sorted(compiler._METADATA_DB_OPERATORS.items()):
        rows.append((_code(name) + " subclass", "Refused",
                     _cell(f"Needs {what}, kept in Airflow's metadata database. "
                           f"{advice}. Tracked in {issue}.")))
    for name in sorted(compiler._HITL_OPERATORS):
        rows.append((_code(name), "Refused", "Human in the loop operators are not supported."))
    lines += _table(("Operator", "Status", "Reason, or what to do instead"), rows)
    lines += [""]

    lines += ["### TaskFlow decorators", ""]
    rows = [(_code(f"@task.{name}"), "Refused", _cell(f"It {why}. Instead, {advice}."))
            for name, (why, advice) in sorted(sdk._REFUSED_DECORATORS.items())]
    lines += _table(("Decorator", "Status", "Reason, or what to do instead"), rows)
    lines += [""]

    lines += ["### Trigger rules", ""]
    lines += ["Supported: " + ", ".join(_code(r) for r in sorted(compiler._SUPPORTED_TRIGGER_RULES))
              + ". Any other trigger rule is refused.", ""]

    for title, table in (("Task arguments", compiler._UNHONORED_TASK_ARGS),
                         ("DAG arguments", compiler._UNHONORED_DAG_ARGS)):
        lines += [f"### {title} accepted only at their default", ""]
        rows = []
        for name, (defaults, issue, advice) in sorted(table.items()):
            note = advice or ""
            if issue:
                note = (note + f" Tracked in {issue}.").strip()
            rows.append((_code(name), _defaults(defaults), _cell(note)))
        lines += _table(("Argument", "Accepted values", "Note"), rows)
        lines += [""]

    lines += ["### Task callbacks", ""]
    lines += ["`on_failure_callback` runs. Refused on a task, own or from `default_args`: "
              + ", ".join(_code(c) for c in compiler._REFUSED_TASK_CALLBACKS) + ".", ""]

    lines += ["### `ExternalTaskSensor` and `TriggerDagRunOperator` arguments", ""]
    rows = [(_code(f"ExternalTaskSensor({name}=...)"), _cell(why))
            for name, why in sorted(compiler._EXTERNAL_WAIT_REFUSED.items())]
    rows += [(_code(f"TriggerDagRunOperator({name}=...)"), _cell(why))
             for name, why in sorted(compiler._TRIGGER_REFUSED.items())]
    lines += _table(("Argument", "Why it is refused"), rows)
    return "\n".join(lines).rstrip() + "\n"


def _replace(page: str, body: str) -> str:
    start, end = page.find(BEGIN), page.find(END)
    if start < 0 or end < start:
        raise SystemExit(f"{PAGE}: generated markers not found")
    return page[:start + len(BEGIN)] + "\n" + body + page[end:]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--write", action="store_true")
    mode.add_argument("--check", action="store_true")
    args = parser.parse_args(argv)
    page = PAGE.read_text()
    want = _replace(page, render())
    if args.write:
        PAGE.write_text(want)
        return 0
    if want != page:
        print(f"{PAGE} is stale: run `make gen-compat-matrix`", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
