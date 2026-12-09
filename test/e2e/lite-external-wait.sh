#!/usr/bin/env bash
# End-to-end gate for ExternalTaskSensor without a pod (ADR 0103, #2342).
#
# The scheduler evaluates the wait against its own tables: the task sits in
# deferred, is never dispatched, and ends when its target settles. This drives
# it through Lite, which runs the same scheduler:
#
#   - downstream's wait defers while upstream's run for the same logical date
#     has not run, and nothing is dispatched for it;
#   - upstream's load succeeds and the wait succeeds on a following tick, well
#     before its hour-long poke_interval, so the wake on the target worked;
#   - its downstream task then runs and the run succeeds.
#
# Needs a local Postgres (docker-compose.dev.yaml) and the parser on PYTHONPATH.
# Run from the repo root:  PYTHONPATH=parser bash test/e2e/lite-external-wait.sh
set -euo pipefail

PORT=18097
DB_URL="${LEOFLOW_E2E_DB_URL:-postgres://leoflow:leoflow@localhost:5432/leoflow_dev?sslmode=disable}"
BASE="http://127.0.0.1:${PORT}"
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
TMP="$(mktemp -d)"
WS="$TMP/ws"
LITE_PID=""
pass() { printf '  \033[32mPASS\033[0m %s\n' "$1"; }
fail() { printf '  \033[31mFAIL\033[0m %b\n' "$1"; [ -n "${2:-}" ] && tail -80 "$2"; cleanup; exit 1; }
cleanup() {
  [ -n "$LITE_PID" ] && kill "$LITE_PID" 2>/dev/null || true
  chmod -R u+w "$TMP" 2>/dev/null || true
  rm -rf "$TMP"
}
trap cleanup EXIT

export PYTHONPATH="${PYTHONPATH:-$ROOT/parser}"
export LEOFLOW_DATABASE_URL="$DB_URL"
export LEOFLOW_LOGS_DIR="$TMP/logs"
# Isolate HOME so Lite reads no ~/.dexaflow/config.yaml admin hash and falls back
# to no-auth loopback, so the API is reachable without a token.
export HOME="$TMP/home"
mkdir -p "$HOME"

echo "==> building binaries"
go build -o "$TMP/leoflow" ./cmd/dexaflow
go build -o "$TMP/leoflow-server" ./cmd/dexaflow-server
go build -o "$TMP/leoflow-agent" ./cmd/dexaflow-agent
export PATH="$TMP:$PATH"

echo "==> resetting the database (migrated, empty)"
"$TMP/leoflow" db reset --yes >/dev/null

echo "==> workspace: upstream, and downstream waiting on it without a pod"
mkdir -p "$WS/upstream" "$WS/downstream"
for d in upstream downstream; do
  printf 'schema_version: "1.0"\ndag_id: %s\n' "$d" > "$WS/$d/dexaflow.yaml"
done
cat > "$WS/upstream/dag.py" <<'PY'
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

with DAG("upstream", schedule=None):
    BashOperator(task_id="load", bash_command="sleep 5")
PY
cat > "$WS/downstream/dag.py" <<'PY'
from datetime import timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.sensors.external_task import ExternalTaskSensor
from airflow.sdk import DAG

with DAG("downstream", schedule=None):
    wait = ExternalTaskSensor(
        task_id="wait", external_dag_id="upstream", external_task_id="load",
        allowed_states=["success"], failed_states=["failed"],
        poke_interval=timedelta(hours=1), timeout=timedelta(hours=2),
        mode="reschedule", deferrable=True,
    )
    wait >> BashOperator(task_id="after", bash_command="echo after")
PY

start_lite() { # $1=logfile
  "$TMP/leoflow" lite --no-up --executor subprocess --port "$PORT" "$WS" >"$1" 2>&1 &
  LITE_PID=$!
  disown "$LITE_PID" 2>/dev/null || true
  for _ in $(seq 1 "${LITE_READY_TRIES:-300}"); do
    curl -fsS "${BASE}/readyz" >/dev/null 2>&1 && return 0
    kill -0 "$LITE_PID" 2>/dev/null || { tail -60 "$1"; return 1; }
    sleep 1
  done
  return 1
}

echo "==> booting Lite (subprocess executor, no-auth loopback)"
start_lite "$TMP/lite.log" || fail "Lite did not become ready" "$TMP/lite.log"
for d in upstream downstream; do
  for _ in $(seq 1 120); do grep -q "registered \"$d\"" "$TMP/lite.log" && break; sleep 1; done
  grep -q "registered \"$d\"" "$TMP/lite.log" || fail "$d was not registered" "$TMP/lite.log"
done
pass "Lite registered upstream and downstream"

trigger() { # $1=dag_id $2=logical date -> run id
  curl -fsS -X POST "${BASE}/api/v2/dags/$1/dagRuns" -H 'content-type: application/json' \
    -d "{\"logical_date\": \"$2\"}" | jq -r '.dag_run_id'
}

# state_of DAG RUN TASK: one task instance's state.
state_of() {
  curl -fsS "${BASE}/api/v2/dags/$1/dagRuns/$2/taskInstances" \
    | jq -r --arg t "$3" '.task_instances[] | select(.task_id == $t) | .state'
}

# wait_run DAG RUN: wait until the run is no longer queued or running.
wait_run() {
  local state=""
  for _ in $(seq 1 "${RUN_TRIES:-300}"); do
    state="$(curl -fsS "${BASE}/api/v2/dags/$1/dagRuns/$2" 2>/dev/null | jq -r '.state' || true)"
    case "$state" in success|failed) echo "$state"; return 0 ;; esac
    sleep 1
  done
  echo "${state:-unknown}"
}

# states DAG RUN: "task:state" pairs, sorted, comma separated.
states() {
  curl -fsS "${BASE}/api/v2/dags/$1/dagRuns/$2/taskInstances" \
    | jq -r '[.task_instances[] | "\(.task_id):\(.state)"] | sort | join(",")'
}

expect() { # DAG RUN RUN_STATE TASK_STATES
  local got_run got
  got_run="$(wait_run "$1" "$2")"
  got="$(states "$1" "$2")"
  [ "$got_run" = "$3" ] && [ "$got" = "$4" ] \
    || fail "$1: run $got_run with $got\n  want run $3 with $4" "$TMP/lite.log"
  pass "$1: run $3 with $4"
}

LOGICAL="2026-12-01T06:00:00Z"

echo "==> downstream first: its wait defers and is never dispatched"
DOWN_RUN="$(trigger downstream "$LOGICAL")"
st=""
for _ in $(seq 1 60); do
  st="$(state_of downstream "$DOWN_RUN" wait)"
  [ "$st" = "deferred" ] && break
  sleep 1
done
[ "$st" = "deferred" ] || fail "wait is ${st:-unknown}, want deferred" "$TMP/lite.log"
# A dispatched task would be queued or running; deferred is only ever set by
# the scheduler for a wait it evaluates itself.
sleep 3
st="$(state_of downstream "$DOWN_RUN" wait)"
[ "$st" = "deferred" ] || fail "wait moved to ${st:-unknown} with no upstream run" "$TMP/lite.log"
pass "wait is deferred, with no dispatch"

echo "==> upstream runs; the wait ends on its success, before the hour-long poke"
UP_RUN="$(trigger upstream "$LOGICAL")"
expect upstream "$UP_RUN" success "load:success"
expect downstream "$DOWN_RUN" success "after:success,wait:success"

echo
echo "  ExternalTaskSensor verified end to end through Lite: no pod, woken by"
echo "  its target (#2342)."
