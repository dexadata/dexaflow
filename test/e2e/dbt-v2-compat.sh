#!/usr/bin/env bash
# Checks what Dexaflow relies on from dbt against dbt v2 (dbt-oss, the Apache
# 2.0 distribution), with DuckDB (#2616). The image keeps dbt-core 1.x; this
# job tells us whether a user who brings dbt v2 is served, and what breaks
# first, before the default image moves.
#
# Required (the job fails without them):
#   - `dbt parse` writes a manifest whose nodes, parent_map and child_map the
#     compile reads; `dexaflow compile` turns it into one task per node.
#   - The profiles.yml the runtime writes for Lite (--dbt-default-duckdb)
#     works, and each command the compile renders runs with
#     --project-dir/--profiles-dir and DBT_TARGET_PATH/DBT_LOG_PATH.
#   - run_results.json carries metadata.dbt_version, results[].status and args,
#     which the resumable fused retry reads (#569).
#   - `dbt retry --state <dir>` resumes a failed build at the failed node.
#   - Slim CI: `--select state:modified+ --defer --state <dir>`.
# Reported only (a miss degrades a diagnosis, nothing fails):
#   - the log lines the MCP diagnosis parses ("Failure in test", "Runtime
#     Error in model").
#
# Needs Go, Python 3 and network access (dbt v2 fetches its DuckDB driver on
# first use). Run from the repo root:  bash test/e2e/dbt-v2-compat.sh
# DBT_OSS_SPEC overrides the dbt-oss requirement (default: the latest 2.x).
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT
PROJ="$TMP/shop"
PROFILES="$TMP/profiles"
STATE="$TMP/state"
WARNINGS=0
export DO_NOT_TRACK=1 DBT_SEND_ANONYMOUS_USAGE_STATS=false
export PYTHONPATH="$ROOT/parser:$ROOT/runtime/python"

pass() { printf '  \033[32mPASS\033[0m %s\n' "$1"; }
warn() { printf '  \033[33mWARN\033[0m %s\n' "$1"; WARNINGS=$((WARNINGS + 1)); }
fail() { printf '  \033[31mFAIL\033[0m %s\n' "$1"; [ -n "${2:-}" ] && tail -40 "$2"; exit 1; }

echo "==> installing dbt-oss"
python3 -m venv "$TMP/venv"
"$TMP/venv/bin/pip" install -q "${DBT_OSS_SPEC:-dbt-oss>=2,<3}"
DBT="$TMP/venv/bin/dbt"
VERSION="$("$DBT" --version 2>&1 | head -5 | tr '\n' ' ')"
pass "installed: $VERSION"

echo "==> building dexaflow"
(cd "$ROOT" && go build -o "$TMP/dexaflow" ./cmd/dexaflow)

echo "==> a DuckDB project with a seed, two models and a test"
mkdir -p "$PROJ/models" "$PROJ/seeds" "$PROFILES" "$STATE"
cat >"$PROJ/dbt_project.yml" <<'YAML'
name: 'shop'
version: '1.0.0'
profile: 'shop'
model-paths: ["models"]
seed-paths: ["seeds"]
models: { shop: { +materialized: table } }
YAML
printf 'id,v\n1,10\n2,20\n3,30\n' >"$PROJ/seeds/raw.csv"
echo "select id, v from {{ ref('raw') }}" >"$PROJ/models/stg.sql"
# mart fails while the variable broken is set, so a build stops there and a
# retry without it resumes at mart.
cat >"$PROJ/models/mart.sql" <<'SQL'
{% if var('broken', false) %}
select id from a_table_that_does_not_exist
{% else %}
select id, sum(v) as total from {{ ref('stg') }} group by id
{% endif %}
SQL
cat >"$PROJ/models/schema.yml" <<'YAML'
version: 2
models:
  - name: stg
    columns:
      - name: id
        tests: [not_null]
YAML
cat >"$PROJ/dexaflow.yaml" <<'YAML'
schema_version: "1.0"
dag_id: shop
dbt:
  project: .
  manifest: target/manifest.json
  granularity: node
YAML

echo "==> the profiles.yml the runtime writes for Lite"
DBT_PROFILES_DIR="$PROFILES" python3 -m leoflow_runtime --dbt-default-duckdb shop "$TMP/shop.duckdb"
[ -f "$PROFILES/profiles.yml" ] || fail "the runtime wrote no profiles.yml"
pass "profiles.yml written by leoflow_runtime"

dbt_run() { # dbt arguments...; logs to $TMP/dbt.log
  (cd "$PROJ" && DBT_TARGET_PATH=target DBT_LOG_PATH="$TMP/dbtlogs" \
    "$DBT" "$@" --project-dir "$PROJ" --profiles-dir "$PROFILES") >"$TMP/dbt.log" 2>&1
}

echo "==> dbt parse and dexaflow compile"
dbt_run parse || fail "dbt parse failed" "$TMP/dbt.log"
python3 - "$PROJ/target/manifest.json" <<'PY' || fail "the manifest lacks a field the compile reads"
import json, sys
m = json.load(open(sys.argv[1]))
for key in ("nodes", "parent_map", "child_map"):
    assert key in m, f"manifest has no {key}"
for uid, node in m["nodes"].items():
    for field in ("name", "resource_type", "original_file_path", "depends_on"):
        assert field in node, f"{uid} has no {field}"
    assert "nodes" in node["depends_on"], f"{uid} has no depends_on.nodes"
PY
pass "manifest has nodes (name, resource_type, original_file_path, depends_on), parent_map and child_map"
(cd "$PROJ" && "$TMP/dexaflow" compile . >"$TMP/compile.log" 2>&1) || fail "dexaflow compile failed" "$TMP/compile.log"
mapfile -t COMMANDS < <(python3 - "$PROJ/dag.json" <<'PY'
import json, sys
tasks = {t["task_id"]: t for t in json.load(open(sys.argv[1]))["tasks"]}
done, order = set(), []
def visit(tid):
    if tid in done:
        return
    done.add(tid)
    for dep in tasks[tid].get("depends_on") or []:
        visit(dep)
    order.append(tid)
for tid in sorted(tasks):
    visit(tid)
for tid in order:
    print(tasks[tid]["entrypoint"])
PY
)
[ "${#COMMANDS[@]}" -ge 4 ] || fail "compile rendered ${#COMMANDS[@]} tasks, want one per node (seed, 2 models, test)" "$TMP/compile.log"
pass "dexaflow compile rendered ${#COMMANDS[@]} tasks"

echo "==> each rendered command, in dependency order"
for cmd in "${COMMANDS[@]}"; do
  read -r -a argv <<<"$cmd"
  [ "${argv[0]}" = "dbt" ] || fail "rendered command does not start with dbt: $cmd"
  dbt_run "${argv[@]:1}" || fail "$cmd failed" "$TMP/dbt.log"
  pass "$cmd"
done

echo "==> run_results.json, as the resumable retry reads it"
python3 - "$PROJ/target/run_results.json" <<'PY' || fail "run_results.json lacks a field the resumable retry reads"
import json, sys
r = json.load(open(sys.argv[1]))
assert r.get("metadata", {}).get("dbt_version"), "no metadata.dbt_version"
assert r.get("results"), "no results"
assert all("status" in x for x in r["results"]), "a result has no status"
assert "args" in r, "no args"
PY
pass "metadata.dbt_version, results[].status and args are there"

echo "==> a failed build resumes with dbt retry --state"
dbt_run build --vars '{broken: true}' && fail "the broken build succeeded"
cp "$TMP/dbt.log" "$TMP/failed.log"
cp "$PROJ/target/run_results.json" "$STATE/run_results.json"
if grep -q "Runtime Error in model" "$TMP/failed.log"; then
  pass "log names the failing model (Runtime Error in model)"
else
  warn "no \"Runtime Error in model\" line: the MCP diagnosis cannot name the failing model"
fi
dbt_run retry --state "$STATE" || fail "dbt retry --state failed" "$TMP/dbt.log"
python3 - "$PROJ/target/run_results.json" <<'PY' || fail "dbt retry did not resume at the failed node" "$TMP/dbt.log"
import json, sys
names = [x["unique_id"] for x in json.load(open(sys.argv[1]))["results"]]
assert any(n.endswith(".mart") for n in names), f"retry ran {names}, not mart"
assert not any(n.endswith(".raw") for n in names), f"retry ran the seed again: {names}"
PY
pass "dbt retry ran mart only"

echo "==> Slim CI: state:modified+ with --defer"
dbt_run parse || fail "dbt parse failed" "$TMP/dbt.log"
rm -rf "$STATE" && cp -r "$PROJ/target" "$STATE"
echo "select id, v * 2 as v from {{ ref('raw') }}" >"$PROJ/models/stg.sql"
dbt_run build --select state:modified+ --defer --state "$STATE" || fail "Slim CI build failed" "$TMP/dbt.log"
python3 - "$PROJ/target/run_results.json" <<'PY' || fail "state:modified+ selected the wrong nodes" "$TMP/dbt.log"
import json, sys
names = sorted(x["unique_id"].split(".")[-1] if x["unique_id"].startswith("model.") else x["unique_id"]
               for x in json.load(open(sys.argv[1]))["results"])
assert any(n == "stg" for n in names) and any(n == "mart" for n in names), names
assert "seed.shop.raw" not in names, names
PY
pass "state:modified+ built stg and mart, deferred the seed"

echo "==> a failing test names itself in the log"
printf 'id,v\n1,10\n,20\n' >"$PROJ/seeds/raw.csv"
dbt_run build && fail "a build with a null id passed its not_null test"
if grep -q "Failure in test" "$TMP/dbt.log"; then
  pass "log names the failing test (Failure in test)"
else
  warn "no \"Failure in test\" line: the MCP diagnosis cannot name the failing test"
fi

echo
echo "  dbt v2 compatibility: required checks passed, $WARNINGS warning(s) ($VERSION)."
