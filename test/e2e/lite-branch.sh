#!/usr/bin/env bash
# End-to-end gate for branching and short-circuit (ADR 0064 D7 item 8, #2347).
#
# The unit tests cover each layer on its own: the compiler emits the branch
# property, the runtime writes the decision file, the agent reports it, the
# control plane stores it and the planner skips the children the task did not
# follow. This drives the whole chain through Lite's subprocess executor, which
# runs the task in a per-DAG venv with the real Airflow SDK, as a pod would:
#
#   - @task.branch picks one of two children; the other is skipped and the join
#     on none_failed_min_one_success runs, so the run succeeds.
#   - BranchPythonOperator returns a list naming one child.
#   - @task.short_circuit returns a falsy value: every task downstream is
#     skipped, the join included (ignore_downstream_trigger_rules defaults true).
#   - Clearing a skipped child alone leaves it skipped, because the planner
#     applies the branch task's stored decision again.
#   - A task raising AirflowSkipException ends skipped: an all_success child
#     is skipped and a none_failed_min_one_success join runs.
#   - LatestOnlyOperator (#2348), answered by the scheduler with no task
#     process: on a daily schedule with catchup, the catch-up runs skip its
#     downstream and the newest one runs it; a manual run always runs it.
#     (The newest run's window ends at the next midnight UTC, so a run of this
#     script that straddles 00:00 UTC can see one more run.)
#
# Needs a local Postgres (docker-compose.dev.yaml) and the parser on PYTHONPATH.
# Run from the repo root:  PYTHONPATH=parser bash test/e2e/lite-branch.sh
set -euo pipefail

PORT=18096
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

echo "==> workspace: four DAGs with branch, short-circuit and latest-only tasks"
mkdir -p "$WS/pick" "$WS/pickop" "$WS/gate" "$WS/latest" "$WS/selfskip"
for d in pick pickop gate latest selfskip; do
  printf 'schema_version: "1.0"\ndag_id: %s\n' "$d" > "$WS/$d/dexaflow.yaml"
done
cat > "$WS/pick/dag.py" <<'PY'
from airflow.sdk import DAG, task


@task.branch
def choose():
    return "left"


@task
def left():
    return "left ran"


@task
def right():
    return "right ran"


@task(trigger_rule="none_failed_min_one_success")
def join():
    return "joined"


with DAG("pick", schedule=None):
    choose() >> [left(), right()] >> join()
PY
cat > "$WS/pickop/dag.py" <<'PY'
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import BranchPythonOperator
from airflow.sdk import DAG


def _choose():
    return ["b"]


with DAG("pickop", schedule=None):
    BranchPythonOperator(task_id="choose", python_callable=_choose) >> [
        BashOperator(task_id="a", bash_command="echo a"),
        BashOperator(task_id="b", bash_command="echo b"),
    ]
PY
cat > "$WS/gate/dag.py" <<'PY'
from airflow.sdk import DAG, task


@task.short_circuit
def gate():
    return 0


@task
def after():
    return "should not run"


@task(trigger_rule="all_done")
def finally_():
    return "should not run either"


with DAG("gate", schedule=None):
    gate() >> after() >> finally_()
PY

cat > "$WS/latest/dag.py" <<'PY'
from datetime import datetime, timedelta, timezone

from airflow.providers.standard.operators.latest_only import LatestOnlyOperator
from airflow.sdk import DAG, task


@task
def publish():
    return "published"


with DAG("latest", schedule="@daily", catchup=True,
         start_date=datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)
         - timedelta(days=3)):
    LatestOnlyOperator(task_id="latest_only") >> publish()
PY

cat > "$WS/selfskip/dag.py" <<'PY'
from airflow.exceptions import AirflowSkipException
from airflow.sdk import DAG, task


@task
def check():
    raise AirflowSkipException("no new file today")


@task
def load():
    return "should not run"


@task
def other():
    return "ran"


@task(trigger_rule="none_failed_min_one_success")
def report():
    return "ran"


with DAG("selfskip", schedule=None):
    c = check()
    c >> load()
    [c, other()] >> report()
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
for d in pick pickop gate latest selfskip; do
  for _ in $(seq 1 120); do grep -q "registered \"$d\"" "$TMP/lite.log" && break; sleep 1; done
  grep -q "registered \"$d\"" "$TMP/lite.log" || fail "$d was not registered" "$TMP/lite.log"
done
pass "Lite registered pick, pickop, gate, latest and selfskip"

trigger() { # $1=dag_id -> run id
  curl -fsS -X POST "${BASE}/api/v2/dags/$1/dagRuns" -H 'content-type: application/json' -d '{}' \
    | jq -r '.dag_run_id'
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

echo "==> @task.branch follows left, skips right, join runs"
PICK_RUN="$(trigger pick)"
expect pick "$PICK_RUN" success "choose:success,join:success,left:success,right:skipped"

echo "==> BranchPythonOperator returns [\"b\"]"
expect pickop "$(trigger pickop)" success "a:skipped,b:success,choose:success"

echo "==> @task.short_circuit returns a falsy value: everything downstream is skipped"
expect gate "$(trigger gate)" success "after:skipped,finally_:skipped,gate:success"

echo "==> a task raising AirflowSkipException ends skipped; all_success below it skips, the join runs"
expect selfskip "$(trigger selfskip)" success "check:skipped,load:skipped,other:success,report:success"

echo "==> clearing the skipped child alone keeps it skipped (the stored decision applies again)"
curl -fsS -X POST "${BASE}/api/v2/dags/pick/clearTaskInstances" -H 'content-type: application/json' \
  -d "{\"dry_run\": false, \"task_ids\": [\"right\"], \"dag_run_id\": \"${PICK_RUN}\", \"only_failed\": false, \"reset_dag_runs\": true}" \
  >/dev/null || fail "clearTaskInstances on right failed" "$TMP/lite.log"
sleep 3
expect pick "$PICK_RUN" success "choose:success,join:success,left:success,right:skipped"

echo "==> LatestOnlyOperator: catch-up runs skip publish, the newest scheduled run and a manual run publish"
# The catchup creates the four daily slots up to today; wait for them to end.
SCHEDULED=""
for _ in $(seq 1 "${RUN_TRIES:-300}"); do
  SCHEDULED="$(curl -fsS "${BASE}/api/v2/dags/latest/dagRuns?limit=50" \
    | jq -r '[.dag_runs[] | select(.run_type == "scheduled")] as $r
             | if ($r | length) >= 4 and all($r[]; .state == "success" or .state == "failed")
               then [$r | sort_by(.logical_date)[] | .dag_run_id] | join(" ") else empty end')"
  [ -n "$SCHEDULED" ] && break
  sleep 1
done
[ -n "$SCHEDULED" ] || fail "latest: the four catch-up runs did not end" "$TMP/lite.log"
read -r -a RUNS <<<"$SCHEDULED"
NEWEST="${RUNS[${#RUNS[@]}-1]}"
for r in "${RUNS[@]}"; do
  if [ "$r" = "$NEWEST" ]; then
    expect latest "$r" success "latest_only:success,publish:success"
  else
    expect latest "$r" success "latest_only:success,publish:skipped"
  fi
done
expect latest "$(trigger latest)" success "latest_only:success,publish:success"

echo
echo "  Branching verified end to end: @task.branch, BranchPythonOperator and"
echo "  @task.short_circuit skip the paths not taken, and LatestOnlyOperator skips"
echo "  the downstream of every run but the latest, through Lite (#2347, #2348)."
