"""The compatibility matrix page is generated from the refusal tables (#3073)."""
from __future__ import annotations

from leoflow_parser import compat_matrix, compiler


def test_page_matches_the_refusal_tables():
    page = compat_matrix.PAGE.read_text()
    assert compat_matrix._replace(page, compat_matrix.render()) == page, (
        "website/content/author-dags/compatibility-matrix.md is stale: run "
        "`make gen-compat-matrix`")


def test_every_refused_name_has_a_row():
    body = compat_matrix.render()
    names = [*compiler._UNRUNNABLE_OPERATORS, *compiler._METADATA_DB_OPERATORS,
             *compiler._HITL_OPERATORS, *compiler._UNHONORED_TASK_ARGS,
             *compiler._UNHONORED_DAG_ARGS, *compiler._REFUSED_TASK_CALLBACKS,
             *compiler._EXTERNAL_WAIT_REFUSED, *compiler._TRIGGER_REFUSED,
             *compiler._TIMETABLE_NAMES, *compiler._ASSET_NAMES]
    missing = [n for n in names if f"`{n}" not in body and f"({n}=" not in body]
    assert not missing


def test_issue_numbers_become_links():
    cell = compat_matrix._cell(
        "not supported yet (https://github.com/dexadata/dexaflow/issues/2352, #2352).")
    assert cell == ("not supported yet "
                    "([#2352](https://github.com/dexadata/dexaflow/issues/2352)).")
