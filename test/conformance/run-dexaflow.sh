#!/usr/bin/env bash
# Runs the conformance DAG set on Dexaflow Local (subprocess executor) and
# compares what it observed with the reference recorded on Apache Airflow.
#
# Each DAG of test/conformance/dags becomes a project of its own in a
# temporary workspace (Local builds one venv per project), Local boots on a
# reset database with no-auth loopback, the harness drives the same scenarios
# it drove on Airflow, and `harness.py compare` fails on any difference that
# known-gaps.toml does not list, and on any listed gap that no longer shows up.
#
# Needs a local Postgres (docker-compose.dev.yaml) and the parser on PYTHONPATH.
# Knobs (DEXAFLOW_E2E_* as in the other Local scripts):
#   DEXAFLOW_E2E_DB_URL                  database to reset and run on
#   DEXAFLOW_CONFORMANCE_REFERENCE       reference file (default: newest in reference/)
#   DEXAFLOW_CONFORMANCE_OUT             where to keep the observations and report
#   DEXAFLOW_CONFORMANCE_BIN             directory with prebuilt binaries (skips go build)
#   DEXAFLOW_CONFORMANCE_ONLY            glob of scenarios to run (the compare then
#                                        reports the others as missing, so use it
#                                        only while working on a DAG)
#
# Run from the repo root:  PYTHONPATH=parser bash test/conformance/run-dexaflow.sh
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
HERE="$ROOT/test/conformance"
# shellcheck source=test/e2e/lib-lite.sh
. "$ROOT/test/e2e/lib-lite.sh"
LITE_FAIL_TAIL=80

PORT="${DEXAFLOW_CONFORMANCE_PORT:-18297}"
DB_URL="$(lite_db_url)"
BASE="http://127.0.0.1:${PORT}"
PY_HARNESS="${DEXAFLOW_CONFORMANCE_PYTHON:-python3}"
REFERENCE="${DEXAFLOW_CONFORMANCE_REFERENCE:-$(find "$HERE/reference" -name 'airflow-*.json' | sort -V | tail -n 1)}"
OUT="${DEXAFLOW_CONFORMANCE_OUT:-}"
TMP="$(mktemp -d)"
WS="$TMP/ws"
LITE_PID=""
cleanup() {
  [ -n "$LITE_PID" ] && kill "$LITE_PID" 2>/dev/null || true
  # Keep what explains a failure next to the observations.
  cp "$TMP/lite.log" "$OUT/lite.log" 2>/dev/null || true
  [ -d "$TMP/logs" ] && cp -R "$TMP/logs" "$OUT/task-logs" 2>/dev/null || true
  chmod -R u+w "$TMP" 2>/dev/null || true
  rm -rf "$TMP"
}
trap cleanup EXIT
[ -n "$OUT" ] || OUT="$ROOT/.conformance-out"
mkdir -p "$OUT"
[ -f "$REFERENCE" ] || { echo "no reference file in $HERE/reference" >&2; exit 2; }

# Local builds one venv per DAG, each installing the task runtime and the
# Airflow SDK, with uv when it is on PATH (CI installs it; its cache lives
# under the isolated HOME below, so the run shares one) and with pip
# otherwise. Point pip at the user's cache before HOME is isolated, so the
# wheels download once and not once per DAG.
export PIP_CACHE_DIR="${PIP_CACHE_DIR:-${XDG_CACHE_HOME:-$HOME/.cache}/pip}"
mkdir -p "$PIP_CACHE_DIR"

export PYTHONPATH="${PYTHONPATH:-$ROOT/parser}"
export DEXAFLOW_DATABASE_URL="$DB_URL"
export DEXAFLOW_LOGS_DIR="$TMP/logs"
# Isolate HOME so Local reads no ~/.dexaflow/config.yaml admin hash and falls
# back to no-auth loopback, so the API is reachable without a token.
export HOME="$TMP/home"
mkdir -p "$HOME"

if [ -n "${DEXAFLOW_CONFORMANCE_BIN:-}" ]; then
  BIN="$DEXAFLOW_CONFORMANCE_BIN"
else
  echo "==> building binaries"
  BIN="$TMP/bin"
  mkdir -p "$BIN"
  (cd "$ROOT" && lite_build "$BIN")
fi
export PATH="$BIN:$PATH"

echo "==> resetting the database (migrated, empty)"
"$BIN/dexaflow" db reset --yes >/dev/null

echo "==> workspace: one project per DAG of the set"
count=0
ONLY="${DEXAFLOW_CONFORMANCE_ONLY:-*}"
for dag in "$HERE"/dags/*.py; do
  id="$(basename "$dag" .py)"
  # shellcheck disable=SC2053 # ONLY is a glob on purpose
  [[ "$id" == $ONLY ]] || continue
  mkdir -p "$WS/$id"
  cp "$dag" "$WS/$id/dag.py"
  printf 'schema_version: "1.0"\ndag_id: %s\n' "$id" >"$WS/$id/dexaflow.yaml"
  count=$((count + 1))
done
echo "    $count DAGs"

echo "==> booting Local (subprocess executor, no-auth loopback)"
"$BIN/dexaflow" lite --no-up --executor subprocess --port "$PORT" "$WS" >"$TMP/lite.log" 2>&1 &
LITE_PID=$!
ready=""
for _ in $(seq 1 "${LITE_READY_TRIES:-1800}"); do
  if curl -fsS "${BASE}/readyz" >/dev/null 2>&1; then ready=1; break; fi
  kill -0 "$LITE_PID" 2>/dev/null || break
  sleep 1
done
[ -n "$ready" ] || fail "Local did not become ready" "$TMP/lite.log"
pass "Local is ready"

echo "==> running the scenarios"
"$PY_HARNESS" -I "$HERE/harness.py" run --base "$BASE" --only "$ONLY" \
  --label "dexaflow $("$BIN/dexaflow" version 2>/dev/null | head -n 1)" \
  --out "$OUT/dexaflow.json" || fail "the harness stopped" "$TMP/lite.log"
grep -E 'compile|refus|error' "$TMP/lite.log" | grep -v '"level":"INFO"' | tail -n 40 >"$OUT/lite-errors.log" || true

echo "==> comparing with $(basename "$REFERENCE")"
if "$PY_HARNESS" -I "$HERE/harness.py" compare "$REFERENCE" "$OUT/dexaflow.json" \
  --gaps "$HERE/known-gaps.toml" --report "$OUT/report.md"; then
  pass "Dexaflow conforms to the reference, apart from the known gaps"
else
  fail "differences outside known-gaps.toml (report: $OUT/report.md)"
fi
