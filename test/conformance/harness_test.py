#!/usr/bin/env python3
"""Self-test of harness.py: normalization, the diff rules and the gap list.

Runs with the standard library only:  python3 -I test/conformance/harness_test.py
"""

from __future__ import annotations

import contextlib
import importlib.util
import io
import json
import sys
import tempfile
import unittest
from pathlib import Path
from typing import ClassVar

HERE = Path(__file__).resolve().parent
_spec = importlib.util.spec_from_file_location("conformance_harness", HERE / "harness.py")
harness = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(harness)


class NormalizeTest(unittest.TestCase):
    def test_volatile_keys_keep_only_presence(self):
        got = harness.normalize({"start_date": "2026-12-30T00:00:00Z", "end_date": None, "state": "success"})
        self.assertEqual(got, {"end_date": None, "start_date": "<set>", "state": "success"})

    def test_ignored_keys_are_dropped(self):
        self.assertEqual(harness.normalize({"hostname": "box", "pid": 7, "task_id": "a"}), {"task_id": "a"})

    def test_clock_timestamps_are_masked_but_fixed_dates_kept(self):
        got = harness.normalize({"note": "2026-12-30T10:00:00+00:00", "logical_date": "2020-01-01T12:00:00Z"})
        self.assertEqual(got, {"logical_date": "2020-01-01T12:00:00Z", "note": "<ts>"})

    def test_unordered_lists_are_sorted(self):
        got = harness.normalize({"skipped": ["b", "a"], "other": ["b", "a"]})
        self.assertEqual(got, {"other": ["b", "a"], "skipped": ["a", "b"]})


    def test_xcom_values_only_lose_meaningless_order(self):
        value = {"skipped": ["b", "a"], "start_date": "2026-12-30T00:00:00Z", "rows": [2, 1]}
        self.assertEqual(
            harness.sort_unordered(value),
            {"skipped": ["a", "b"], "start_date": "2026-12-30T00:00:00Z", "rows": [2, 1]},
        )


class DiffTest(unittest.TestCase):
    def test_equal_records_have_no_difference(self):
        rec = {"s": {"final": {"run": {"state": "success"}}}}
        self.assertEqual(harness.diff(rec, rec), [])

    def test_changed_value_is_reported(self):
        ref = {"s": {"final": {"run": {"state": "success"}}}}
        got = {"s": {"final": {"run": {"state": "failed"}}}}
        self.assertEqual(harness.diff(ref, got), [("s/final/run/state", "success", "failed")])

    def test_missing_field_is_reported(self):
        ref = {"s": {"get": {"max_active_tasks": 16}}}
        self.assertEqual(harness.diff(ref, {"s": {"get": {}}}), [("s/get/max_active_tasks", 16, harness.ABSENT)])

    def test_extra_api_field_is_not_a_difference(self):
        ref = {"s": {"final": {"task_instances": {"a": {"state": "success"}}}}}
        got = {"s": {"final": {"task_instances": {"a": {"state": "success", "failure_reason": None}}}}}
        self.assertEqual(harness.diff(ref, got), [])

    def test_extra_xcom_is_a_difference(self):
        ref = {"s": {"final": {"xcom": {"br": {"skipmixin_key": "x"}}}}}
        got = {"s": {"final": {"xcom": {"br": {"skipmixin_key": "x", "return_value": "b"}}}}}
        self.assertEqual(harness.diff(ref, got), [("s/final/xcom/br/return_value", harness.ABSENT, "b")])

    def test_error_body_is_not_compared(self):
        ref = {"s": {"create": {"status": 404, "body": {"detail": "x"}}}}
        got = {"s": {"create": {"status": 404, "body": {"title": "y"}}}}
        self.assertEqual(harness.diff(ref, got), [])


class CompareTest(unittest.TestCase):
    def run_compare(self, ref, got, gaps_toml):
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            (tmp / "ref.json").write_text(json.dumps(ref))
            (tmp / "got.json").write_text(json.dumps(got))
            (tmp / "gaps.toml").write_text(gaps_toml)
            args = harness.argparse.Namespace(
                reference=str(tmp / "ref.json"), observed=str(tmp / "got.json"),
                gaps=str(tmp / "gaps.toml"), report=str(tmp / "report.md"),
            )
            with contextlib.redirect_stdout(io.StringIO()):
                code = harness.cmd_compare(args)
            return code, (tmp / "report.md").read_text()

    REF: ClassVar[dict] = {"s": {"final": {"run": {"state": "success"}}}}
    GOT: ClassVar[dict] = {"s": {"final": {"run": {"state": "failed"}}}}

    def test_unknown_difference_fails(self):
        code, report = self.run_compare(self.REF, self.GOT, "")
        self.assertEqual(code, 1)
        self.assertIn("s/final/run/state", report)

    def test_listed_gap_passes(self):
        gaps = '[[gap]]\nid = "run-state"\npaths = ["*/run/state"]\nreason = "known."\n'
        code, _ = self.run_compare(self.REF, self.GOT, gaps)
        self.assertEqual(code, 0)

    def test_gap_that_no_longer_shows_up_fails(self):
        gaps = '[[gap]]\nid = "run-state"\npaths = ["*/run/state"]\nreason = "known."\n'
        code, report = self.run_compare(self.REF, self.REF, gaps)
        self.assertEqual(code, 1)
        self.assertIn("no longer show up", report)

    def test_flaky_gap_may_be_absent(self):
        gaps = '[[gap]]\nid = "race"\npaths = ["*/run/state"]\nreason = "race."\nflaky = true\n'
        code, _ = self.run_compare(self.REF, self.REF, gaps)
        self.assertEqual(code, 0)

    def test_gap_without_reason_is_refused(self):
        with self.assertRaises(SystemExit):
            self.run_compare(self.REF, self.GOT, '[[gap]]\nid = "x"\npaths = ["*"]\n')


class DagSetTest(unittest.TestCase):
    def test_every_dag_file_names_its_own_dag_id(self):
        for path in sorted(harness.DAGS_DIR.glob("*.py")):
            with self.subTest(dag=path.stem):
                self.assertIn(f'dag_id="{path.stem}"', path.read_text())

    def test_every_scenario_names_a_dag_of_the_set(self):
        dags = set(harness.dag_ids())
        for name, spec in harness.SCENARIOS.items():
            if spec["dag"] is not None:
                with self.subTest(scenario=name):
                    self.assertIn(spec["dag"], dags)

    def test_known_gaps_file_parses(self):
        gaps = harness.load_gaps(HERE / "known-gaps.toml")
        ids = [g["id"] for g in gaps]
        self.assertEqual(len(ids), len(set(ids)), "gap ids must be unique")


if __name__ == "__main__":
    sys.exit(0 if unittest.main(exit=False).result.wasSuccessful() else 1)
