#!/usr/bin/env bash
# End-to-end gate for Airflow task groups (#2338).
#
# The parser tests cover the compiled shape (prefixed ids, group edges expanded
# to the tasks, task_groups) and the runtime tests resolve a callable declared
# inside a function. This drives the whole chain through Lite's subprocess
# executor, which runs each task in a per-DAG venv with the real Airflow SDK,
# as a pod would, on the shape production DAGs use: a helper that builds one
# group per table, a nested group, a @task declared inside the helper whose
# name is also a module-level function, a PythonOperator with a local
# callable, group >> group edges and a @task_group.
#
# Needs a local Postgres (docker-compose.dev.yaml) and the parser on PYTHONPATH.
# Run from the repo root:  PYTHONPATH=parser bash test/e2e/lite-task-groups.sh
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

echo "==> workspace: a DAG whose task groups are built by a helper"
mkdir -p "$WS/tables"
printf 'schema_version: "1.0"\ndag_id: tables\n' > "$WS/tables/dexaflow.yaml"
cat > "$WS/tables/dag.py" <<'PY'
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG, TaskGroup, task, task_group


def load():
    raise RuntimeError("the module-level load ran instead of the group's own")


def table_group(name):
    """The usual production shape: one helper builds a group per table, with
    the tasks declared inside it and a nested group."""
    with TaskGroup(group_id=name, tooltip=f"load {name}") as group:
        with TaskGroup(group_id="stage"):
            @task
            def load():
                return f"loaded {name}"

            staged = load()

        def check(ti):
            got = ti.xcom_pull(task_ids=f"{name}.stage.load")
            if got != f"loaded {name}":
                raise RuntimeError(f"pulled {got!r}")

        staged >> PythonOperator(task_id="check", python_callable=check)
    return group


@task
def start():
    return "go"


@task_group
def report():
    @task
    def summary():
        return "done"

    summary()


with DAG("tables", schedule=None):
    start() >> table_group("sales") >> table_group("stock") >> report()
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
for _ in $(seq 1 120); do grep -q 'registered "tables"' "$TMP/lite.log" && break; sleep 1; done
grep -q 'registered "tables"' "$TMP/lite.log" || fail "tables was not registered" "$TMP/lite.log"
pass "Lite registered tables"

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

echo "==> every task of the nested groups runs its own callable, in group order"
expect tables "$(trigger tables)" success \
  "report.summary:success,sales.check:success,sales.stage.load:success,start:success,stock.check:success,stock.stage.load:success"

echo
echo "  Task groups verified end to end: prefixed ids, group to group edges and"
echo "  callables declared inside a helper, through Lite (#2338)."
