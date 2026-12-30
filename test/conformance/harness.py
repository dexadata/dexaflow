#!/usr/bin/env python3
"""Conformance harness with Apache Airflow as the reference.

The same DAG set (test/conformance/dags) runs on Apache Airflow and on
Dexaflow, through the same `/api/v2/` calls, and this script records what
each one did and compares the two records.

    harness.py run --base URL --out FILE [--airflow-auth]
        Drives every scenario against a running server whose DAG folder (or
        Local workspace) holds the DAG set, and writes the observations.

    harness.py compare REFERENCE OBSERVED [--gaps known-gaps.toml] [--report FILE]
        Compares the observations of Dexaflow with the reference recorded on
        Airflow. A difference listed in known-gaps.toml is a known gap of
        Dexaflow; any other difference fails, and so does a listed gap that no
        longer shows up (so the list stays true when a gap is closed).

It uses the Python standard library only, so it runs from any interpreter of
3.11 or later without a virtual environment.
"""

from __future__ import annotations

import argparse
import concurrent.futures
import fnmatch
import json
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

import tomllib

HERE = Path(__file__).resolve().parent
DAGS_DIR = HERE / "dags"

RUN_ID = "conformance"
LOGICAL_DATE = "2020-01-01T12:00:00Z"
TERMINAL_RUN = {"success", "failed"}
TERMINAL_TI = {"success", "failed", "skipped", "upstream_failed", "removed"}
WAIT_SECONDS = 300

# Fields whose value depends on the clock, the host or the install. Only
# whether they are set is compared.
VOLATILE_KEYS = {
    "created_at",
    "dag_display_name",
    "dag_version",
    "dag_versions",
    "duration",
    "end_date",
    "executor",
    "file_token",
    "fileloc",
    "hostname",
    "id",
    "last_expired",
    "last_heartbeat_at",
    "last_parse_duration",
    "last_parsed",
    "last_parsed_time",
    "last_scheduling_decision",
    "pid",
    "queued_at",
    "queued_when",
    "relative_fileloc",
    "run_after",
    "scheduled_when",
    "start_date",
    "timestamp",
    "unixname",
    "updated_at",
}
# Fields that describe the install or the worker, not the behaviour under test.
# They are left out of the record.
IGNORED_KEYS = {
    "bundle_name",
    "bundle_version",
    "hostname",
    "last_scheduling_decision",
    "pid",
    "queued_when",
    "scheduled_when",
    "triggering_user_name",
    "unixname",
}
# Lists whose order carries no meaning (Airflow builds them from a set).
UNORDERED_KEYS = {"followed", "skipped"}
TIMESTAMP = re.compile(r"^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}")
FIXED_DATE_PREFIX = "2020-01-0"


class Api:
    """A small JSON client for `/api/v2/`."""

    def __init__(self, base: str, token: str | None = None):
        self.base = base.rstrip("/")
        self.token = token

    def call(self, method: str, path: str, body=None, query: dict | None = None):
        url = self.base + path
        if query:
            url += "?" + urllib.parse.urlencode(query, doseq=True)
        data = None if body is None else json.dumps(body).encode()
        headers = {"Accept": "application/json"}
        if data is not None:
            headers["Content-Type"] = "application/json"
        if self.token:
            headers["Authorization"] = f"Bearer {self.token}"
        req = urllib.request.Request(url, data=data, method=method, headers=headers)
        try:
            with urllib.request.urlopen(req, timeout=60) as resp:
                raw = resp.read()
                return resp.status, (json.loads(raw) if raw else None)
        except urllib.error.HTTPError as err:
            raw = err.read()
            try:
                payload = json.loads(raw) if raw else None
            except ValueError:
                payload = raw.decode(errors="replace")[:500]
            return err.code, payload

    def get(self, path: str, **query):
        return self.call("GET", path, query=query or None)


def airflow_token(base: str) -> str:
    """Returns a token from the simple auth manager (all users admin)."""
    with urllib.request.urlopen(base.rstrip("/") + "/auth/token", timeout=30) as resp:
        return json.load(resp)["access_token"]


# ---------------------------------------------------------------------------
# Normalization
# ---------------------------------------------------------------------------


def normalize(value, key: str | None = None):
    """Replaces values that depend on the clock or the host with markers."""
    if key in VOLATILE_KEYS:
        return None if value is None else "<set>"
    if isinstance(value, dict):
        return {k: normalize(v, k) for k, v in sorted(value.items()) if k not in IGNORED_KEYS}
    if isinstance(value, list):
        items = [normalize(v) for v in value]
        if key in UNORDERED_KEYS:
            items.sort(key=lambda v: json.dumps(v, sort_keys=True))
        return items
    if isinstance(value, str) and TIMESTAMP.match(value) and not value.startswith(FIXED_DATE_PREFIX):
        return "<ts>"
    return value


def sort_unordered(value, key: str | None = None):
    """Sorts the lists of UNORDERED_KEYS anywhere in a value, and changes nothing else.

    XCom values go through this instead of normalize: they are what the task
    returned, so only an order that carries no meaning is taken out.
    """
    if isinstance(value, dict):
        return {k: sort_unordered(v, k) for k, v in value.items()}
    if isinstance(value, list):
        items = [sort_unordered(v) for v in value]
        if key in UNORDERED_KEYS:
            items.sort(key=lambda v: json.dumps(v, sort_keys=True))
        return items
    return value


def flatten(value, prefix: str, out: dict):
    """Flattens nested JSON into path -> leaf value, lists indexed by position."""
    if isinstance(value, dict) and value:
        for k, v in value.items():
            flatten(v, f"{prefix}/{k}", out)
    elif isinstance(value, list) and value:
        for i, v in enumerate(value):
            flatten(v, f"{prefix}/{i}", out)
    else:
        out[prefix] = value
    return out


# ---------------------------------------------------------------------------
# Scenarios
# ---------------------------------------------------------------------------
#
# A scenario is a list of steps run in order against one DAG (or none). Every
# DAG in dags/ that has no scenario of its own gets DEFAULT_STEPS. Steps:
#
#   ("trigger", {...})          POST dagRuns (run_id, logical_date, conf)
#   ("wait", run_id)            wait until the run and all its tasks finish
#   ("wait_ti", task_id, state) wait until a task instance of the run reaches a state
#   ("snap", label, run_id)     record the run, its tasks, tries and XComs
#   ("get", label, path)        record one normalized GET
#   ("call", label, method, path, body)  send a request and record its status
#
# Paths may hold {dag} and {run}, filled from the scenario.

DEFAULT_STEPS = [("trigger", {}), ("wait", RUN_ID), ("snap", "final", RUN_ID)]

RUN_PATH = "/api/v2/dags/{dag}/dagRuns/{run}"


def _clear_tasks(task_ids, downstream, only_failed=False):
    return {
        "dry_run": False,
        "dag_run_id": RUN_ID,
        "task_ids": task_ids,
        "include_downstream": downstream,
        "include_upstream": False,
        "only_failed": only_failed,
        "reset_dag_runs": True,
    }


SCENARIOS: dict[str, dict] = {
    "ctx_python": {
        "dag": "ctx_python",
        "steps": [
            ("trigger", {"conf": {"size": 5}}),
            ("wait", RUN_ID),
            ("snap", "final", RUN_ID),
            ("get", "dag", "/api/v2/dags/{dag}"),
            ("get", "dag_details", "/api/v2/dags/{dag}/details"),
            ("get", "tasks", "/api/v2/dags/{dag}/tasks"),
        ],
    },
    "ctx_templates": {
        "dag": "ctx_templates",
        "steps": [
            ("trigger", {"conf": {"label": "from-conf", "extra": "yes"}}),
            ("wait", RUN_ID),
            ("snap", "final", RUN_ID),
        ],
    },
    "act_clear_run": {
        "dag": "act_clear_run",
        "steps": [
            ("trigger", {}),
            ("wait", RUN_ID),
            ("snap", "before", RUN_ID),
            ("call", "clear", "POST", RUN_PATH + "/clear", {"dry_run": False}),
            ("wait", RUN_ID),
            ("snap", "after", RUN_ID),
        ],
    },
    "act_clear_failed": {
        "dag": "act_clear_failed",
        "steps": [
            ("call", "var_on", "POST", "/api/v2/variables", {"key": "conformance_fail", "value": "1"}),
            ("trigger", {}),
            ("wait", RUN_ID),
            ("snap", "failed", RUN_ID),
            ("call", "var_off", "PATCH", "/api/v2/variables/conformance_fail",
             {"key": "conformance_fail", "value": "0"}),
            ("call", "clear", "POST", "/api/v2/dags/{dag}/clearTaskInstances",
             _clear_tasks(["gate"], True)),
            ("wait", RUN_ID),
            ("snap", "cleared", RUN_ID),
        ],
    },
    "act_mark": {
        "dag": "act_mark",
        "steps": [
            ("trigger", {}),
            ("wait", RUN_ID),
            ("snap", "failed", RUN_ID),
            ("call", "mark_task", "PATCH", RUN_PATH + "/taskInstances/broken", {"new_state": "success"}),
            ("wait", RUN_ID),
            ("snap", "task_marked", RUN_ID),
            ("call", "mark_run", "PATCH", RUN_PATH, {"state": "failed"}),
            ("snap", "run_marked", RUN_ID),
        ],
    },
    "act_notes": {
        "dag": "act_notes",
        "steps": [
            ("trigger", {}),
            ("wait", RUN_ID),
            ("call", "run_note", "PATCH", RUN_PATH, {"note": "run note"}),
            ("call", "ti_note", "PATCH", RUN_PATH + "/taskInstances/only", {"note": "task note"}),
            ("snap", "final", RUN_ID),
        ],
    },
    "st_clear": {
        "dag": "st_clear",
        "steps": [
            ("trigger", {}),
            ("wait", RUN_ID),
            ("snap", "first", RUN_ID),
            ("call", "clear", "POST", "/api/v2/dags/{dag}/clearTaskInstances", _clear_tasks(["count"], False)),
            ("wait", RUN_ID),
            ("snap", "cleared", RUN_ID),
        ],
    },
    "rt_up_for_retry": {
        "dag": "rt_up_for_retry",
        "steps": [
            ("trigger", {}),
            ("wait_ti", "flaky", "up_for_retry"),
            ("snap", "waiting", RUN_ID),
            ("wait", RUN_ID),
            ("snap", "final", RUN_ID),
        ],
    },
    "act_runs_order": {
        "dag": "act_runs_order",
        "steps": [
            ("trigger", {"run_id": "early", "logical_date": "2020-01-01T00:00:00Z"}),
            ("trigger", {"run_id": "late", "logical_date": "2020-01-02T00:00:00Z"}),
            ("wait", "early"),
            ("wait", "late"),
            ("get", "asc", "/api/v2/dags/{dag}/dagRuns?order_by=logical_date"),
            ("get", "desc", "/api/v2/dags/{dag}/dagRuns?order_by=-logical_date"),
        ],
    },
    "conn_reader": {
        "dag": "conn_reader",
        "steps": [
            ("call", "create", "POST", "/api/v2/connections", {
                "connection_id": "conformance_conn", "conn_type": "postgres", "host": "db.example",
                "login": "reader", "password": "s3cret", "port": 5432, "schema": "sales",
                "extra": json.dumps({"sslmode": "require"}),
            }),
            ("call", "edit_description", "PATCH",
             "/api/v2/connections/conformance_conn?update_mask=description", {
                 "connection_id": "conformance_conn", "conn_type": "postgres", "description": "edited",
             }),
            ("call", "edit_login", "PATCH", "/api/v2/connections/conformance_conn?update_mask=login", {
                "connection_id": "conformance_conn", "conn_type": "postgres", "login": "writer",
            }),
            ("get", "connection", "/api/v2/connections/conformance_conn"),
            ("trigger", {}),
            ("wait", RUN_ID),
            ("snap", "final", RUN_ID),
        ],
    },
    "api_variable": {
        "dag": None,
        "steps": [
            ("call", "create", "POST", "/api/v2/variables",
             {"key": "conformance_var", "value": "v1", "description": "first"}),
            ("call", "edit_value", "PATCH", "/api/v2/variables/conformance_var?update_mask=value",
             {"key": "conformance_var", "value": "v2"}),
            ("get", "variable", "/api/v2/variables/conformance_var"),
        ],
    },
    "api_pool": {
        "dag": None,
        "steps": [
            ("call", "create", "POST", "/api/v2/pools",
             {"name": "conformance_pool", "slots": 2, "description": "two slots"}),
            ("call", "edit_slots", "PATCH", "/api/v2/pools/conformance_pool?update_mask=slots",
             {"pool": "conformance_pool", "slots": 3, "include_deferred": False}),
            ("get", "pool", "/api/v2/pools/conformance_pool"),
        ],
    },
}


def all_scenarios() -> dict[str, dict]:
    """Every scenario: the explicit ones, plus the default for each other DAG."""
    out = dict(SCENARIOS)
    for path in sorted(DAGS_DIR.glob("*.py")):
        if path.stem not in out:
            out[path.stem] = {"dag": path.stem, "steps": DEFAULT_STEPS}
    return dict(sorted(out.items()))


def dag_ids() -> list[str]:
    return sorted(p.stem for p in DAGS_DIR.glob("*.py"))


# ---------------------------------------------------------------------------
# Running
# ---------------------------------------------------------------------------


class Runner:
    def __init__(self, api: Api, wait_seconds: int):
        self.api = api
        self.wait_seconds = wait_seconds

    def fill(self, path: str, dag: str | None, run: str = RUN_ID) -> str:
        return path.replace("{dag}", dag or "").replace("{run}", run)

    def wait_registered(self, dags: list[str], timeout: int) -> list[str]:
        """Waits for every DAG to be served and unpauses it; returns the missing ones."""
        deadline = time.monotonic() + timeout
        pending = set(dags)
        while pending and time.monotonic() < deadline:
            for dag in sorted(pending):
                status, _ = self.api.get(f"/api/v2/dags/{dag}")
                if status == 200:
                    self.api.call("PATCH", f"/api/v2/dags/{dag}", {"is_paused": False})
                    pending.discard(dag)
            if pending:
                time.sleep(2)
        return sorted(pending)

    def wait_run(self, dag: str, run: str) -> str:
        deadline = time.monotonic() + self.wait_seconds
        state = "unknown"
        while time.monotonic() < deadline:
            status, body = self.api.get(f"/api/v2/dags/{dag}/dagRuns/{run}")
            if status == 200:
                state = body.get("state")
                if state in TERMINAL_RUN:
                    _, tis = self.api.get(f"/api/v2/dags/{dag}/dagRuns/{run}/taskInstances", limit=100)
                    items = (tis or {}).get("task_instances", [])
                    if all(t.get("state") in TERMINAL_TI for t in items):
                        return state
            time.sleep(1)
        return f"timeout ({state})"

    def wait_ti(self, dag: str, task_id: str, state: str, run: str = RUN_ID) -> str:
        deadline = time.monotonic() + self.wait_seconds
        seen = "unknown"
        while time.monotonic() < deadline:
            status, body = self.api.get(f"/api/v2/dags/{dag}/dagRuns/{run}/taskInstances/{task_id}")
            if status == 200:
                seen = body.get("state")
                if seen == state:
                    return state
            time.sleep(0.5)
        return f"timeout ({seen})"

    def snapshot(self, dag: str, run: str) -> dict:
        base = f"/api/v2/dags/{dag}/dagRuns/{run}"
        status, body = self.api.get(base)
        snap = {"run": normalize(body) if status == 200 else {"_status": status}}
        status, body = self.api.get(base + "/taskInstances", limit=100)
        items = (body or {}).get("task_instances", []) if status == 200 else []
        tis, tries, xcoms = {}, {}, {}
        for ti in sorted(items, key=lambda t: (t.get("task_id"), t.get("map_index", -1))):
            task_id = ti["task_id"]
            tis[task_id] = normalize(ti)
            t_status, t_body = self.api.get(f"{base}/taskInstances/{task_id}/tries")
            if t_status == 200:
                tries[task_id] = sorted(
                    [{"try_number": t.get("try_number"), "state": t.get("state")}
                     for t in t_body.get("task_instances", [])],
                    key=lambda t: t["try_number"] or 0,
                )
            else:
                tries[task_id] = {"_status": t_status}
            xcoms[task_id] = self.xcoms(base, task_id)
        snap["task_instances"] = tis
        snap["tries"] = tries
        snap["xcom"] = xcoms
        return snap

    def xcoms(self, base: str, task_id: str) -> dict:
        status, body = self.api.get(f"{base}/taskInstances/{task_id}/xcomEntries")
        if status != 200:
            return {"_status": status}
        out = {}
        for entry in body.get("xcom_entries", []):
            key = entry["key"]
            v_status, v_body = self.api.get(
                f"{base}/taskInstances/{task_id}/xcomEntries/{urllib.parse.quote(key)}",
                map_index=entry.get("map_index", -1), deserialize="true", stringify="false",
            )
            out[key] = sort_unordered(v_body.get("value")) if v_status == 200 else {"_status": v_status}
        return out

    def run_scenario(self, name: str, spec: dict) -> dict:
        dag = spec["dag"]
        record: dict = {}
        for step in spec["steps"]:
            kind = step[0]
            if kind == "trigger":
                args = step[1]
                body = {
                    "dag_run_id": args.get("run_id", RUN_ID),
                    "logical_date": args.get("logical_date", LOGICAL_DATE),
                    "conf": args.get("conf", {}),
                }
                status, resp = self.api.call("POST", f"/api/v2/dags/{dag}/dagRuns", body)
                record[f"trigger_{body['dag_run_id']}"] = {"status": status}
                if status >= 300:
                    record[f"trigger_{body['dag_run_id']}"]["body"] = resp
            elif kind == "wait":
                record[f"wait_{step[1]}"] = self.wait_run(dag, step[1])
            elif kind == "wait_ti":
                record[f"wait_{step[1]}_{step[2]}"] = self.wait_ti(dag, step[1], step[2])
            elif kind == "snap":
                record[step[1]] = self.snapshot(dag, step[2])
            elif kind == "get":
                status, body = self.api.get(self.fill(step[2], dag))
                record[step[1]] = normalize(body) if status == 200 else {"_status": status}
            elif kind == "call":
                _, label, method, path, body = step
                status, resp = self.api.call(method, self.fill(path, dag), body)
                record[label] = {"status": status}
                if status >= 300:
                    record[label]["body"] = resp
            else:
                raise ValueError(f"unknown step {kind!r} in {name}")
        return record


def cmd_run(args) -> int:
    token = airflow_token(args.base) if args.airflow_auth else None
    api = Api(args.base, token)
    runner = Runner(api, args.wait_seconds)
    scenarios = all_scenarios()
    if args.only:
        scenarios = {k: v for k, v in scenarios.items() if fnmatch.fnmatch(k, args.only)}
    wanted = sorted({s["dag"] for s in scenarios.values() if s["dag"]})
    missing = runner.wait_registered(wanted, args.register_seconds)
    result: dict = {"_meta": {"base": args.base, "label": args.label, "missing_dags": missing}}
    todo = {k: v for k, v in scenarios.items() if v["dag"] not in missing}
    for name, spec in scenarios.items():
        if spec["dag"] in missing:
            result[name] = {"_error": "DAG not registered"}
    with concurrent.futures.ThreadPoolExecutor(max_workers=args.parallel) as pool:
        futures = {pool.submit(runner.run_scenario, k, v): k for k, v in todo.items()}
        for fut in concurrent.futures.as_completed(futures):
            name = futures[fut]
            try:
                result[name] = fut.result()
            except Exception as err:  # noqa: BLE001 - one scenario must not stop the others
                result[name] = {"_error": f"{type(err).__name__}: {err}"}
            print(f"  done {name}", file=sys.stderr)
    out = {k: result[k] for k in sorted(result)}
    Path(args.out).write_text(json.dumps(out, indent=1, sort_keys=True, ensure_ascii=False) + "\n")
    print(f"wrote {args.out}: {len(out) - 1} scenarios, missing DAGs: {missing or 'none'}")
    return 0


# ---------------------------------------------------------------------------
# Comparing
# ---------------------------------------------------------------------------

ABSENT = "<absent>"


def load_gaps(path: Path) -> list[dict]:
    if not path.exists():
        return []
    data = tomllib.loads(path.read_text())
    gaps = data.get("gap", [])
    for gap in gaps:
        for field in ("id", "paths", "reason"):
            if field not in gap:
                raise SystemExit(f"{path}: gap {gap.get('id', '?')} has no {field!r}")
    return gaps


# A field the reference does not have is an addition, which an Airflow client
# ignores, so it is not a difference. Under these parts of the record an
# extra entry does change behaviour (an XCom a task can pull, a try the UI
# lists), so there it counts.
EXTRA_COUNTS = re.compile(r"/(xcom|tries)/")
# The body of a refused call is kept to explain the status, which is compared.
NOT_COMPARED = re.compile(r"/body(/|$)")


def diff(reference: dict, observed: dict) -> list[tuple[str, object, object]]:
    ref = flatten({k: v for k, v in reference.items() if k != "_meta"}, "", {})
    got = flatten({k: v for k, v in observed.items() if k != "_meta"}, "", {})
    out = []
    for path in sorted(set(ref) | set(got)):
        if NOT_COMPARED.search(path):
            continue
        a, b = ref.get(path, ABSENT), got.get(path, ABSENT)
        if a == b or (a == ABSENT and not EXTRA_COUNTS.search(path)):
            continue
        out.append((path.lstrip("/"), a, b))
    return out


def cmd_compare(args) -> int:
    reference = json.loads(Path(args.reference).read_text())
    observed = json.loads(Path(args.observed).read_text())
    gaps = load_gaps(Path(args.gaps))
    diffs = diff(reference, observed)
    matched: dict[str, list] = {g["id"]: [] for g in gaps}
    unknown = []
    for path, a, b in diffs:
        for gap in gaps:
            if any(fnmatch.fnmatchcase(path, pat) for pat in gap["paths"]):
                matched[gap["id"]].append((path, a, b))
                break
        else:
            unknown.append((path, a, b))
    stale = [g for g in gaps if not matched[g["id"]] and not g.get("flaky", False)]

    lines = [
        "# Conformance with Apache Airflow",
        "",
        (
            f"Reference: `{reference.get('_meta', {}).get('label', args.reference)}`. "
            f"Observed: `{observed.get('_meta', {}).get('label', args.observed)}`."
        ),
        "",
        f"- Differences: {len(diffs)}",
        f"- Known gaps that showed up: {sum(1 for v in matched.values() if v)} of {len(gaps)}",
        f"- Differences no gap explains: {len(unknown)}",
        f"- Known gaps that no longer show up: {len(stale)}",
        "",
    ]
    if unknown:
        lines += ["## Differences no gap explains", "", "| path | reference | observed |", "|---|---|---|"]
        lines += [f"| `{p}` | `{_short(a)}` | `{_short(b)}` |" for p, a, b in unknown]
        lines.append("")
    if stale:
        lines += ["## Known gaps that no longer show up", "",
                  "Remove them from known-gaps.toml (the gap is closed) or fix their paths.", ""]
        lines += [f"- `{g['id']}`: {g['reason']}" for g in stale]
        lines.append("")
    lines += ["## Known gaps", ""]
    for gap in gaps:
        issue = f" (#{gap['issue']})" if gap.get("issue") else ""
        lines.append(f"- `{gap['id']}`{issue}: {gap['reason']} {len(matched[gap['id']])} difference(s).")
    report = "\n".join(lines) + "\n"
    if args.report:
        Path(args.report).write_text(report)
    print(report)
    return 1 if unknown or stale else 0


def _short(value, limit: int = 80) -> str:
    text = json.dumps(value, ensure_ascii=False) if not isinstance(value, str) else value
    text = text.replace("|", "\\|").replace("`", "'")
    return text if len(text) <= limit else text[: limit - 3] + "..."


def cmd_list(_args) -> int:
    for dag in dag_ids():
        print(dag)
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    sub = parser.add_subparsers(dest="cmd", required=True)

    run = sub.add_parser("run", help="drive the scenarios against a running server")
    run.add_argument("--base", required=True, help="server URL, for example http://127.0.0.1:8080")
    run.add_argument("--out", required=True, help="observation file to write")
    run.add_argument("--label", default="", help="free text stored in the file, such as a version")
    run.add_argument("--airflow-auth", action="store_true",
                     help="get a token from the simple auth manager (Airflow reference)")
    run.add_argument("--only", help="run only the scenarios matching this glob")
    run.add_argument("--parallel", type=int, default=8)
    run.add_argument("--wait-seconds", type=int, default=WAIT_SECONDS)
    run.add_argument("--register-seconds", type=int, default=600)
    run.set_defaults(func=cmd_run)

    cmp_ = sub.add_parser("compare", help="compare observations with the reference")
    cmp_.add_argument("reference")
    cmp_.add_argument("observed")
    cmp_.add_argument("--gaps", default=str(HERE / "known-gaps.toml"))
    cmp_.add_argument("--report", help="also write the report to this file")
    cmp_.set_defaults(func=cmd_compare)

    lst = sub.add_parser("dags", help="list the DAG ids of the set")
    lst.set_defaults(func=cmd_list)

    args = parser.parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    sys.exit(main())
