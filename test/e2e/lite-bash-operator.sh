#!/usr/bin/env bash
# End-to-end gate for BashOperator's own semantics (#2996) through Lite's
# subprocess executor, which runs each task with the real agent and the real
# Airflow SDK in a per-DAG venv, as a pod would:
#
#   - The last line a BashOperator writes is its return value: the XCom entry
#     holds it, and a downstream @task gets it through bash_task.output.
#   - env (templated) replaces the environment, cwd is where the command runs.
#   - Exit code 99 skips the task (skip_on_exit_code's default); with
#     skip_on_exit_code=None the same exit fails it.
#   - do_xcom_push=False stores no return value.
#   - stderr shares stdout's stream, so the last line written on either wins.
#   - A failure before the command (a missing cwd, a template that does not
#     render) fails the task even when its exit code is listed as a skip.
#   - @task.bash pushes the last line of its command, not the function's
#     prints, and output_processor transforms it.
#
# Needs a local Postgres (docker-compose.dev.yaml) and the parser on PYTHONPATH.
# Run from the repo root:  PYTHONPATH=parser bash test/e2e/lite-bash-operator.sh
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

echo "==> workspace: two DAGs of BashOperator and @task.bash tasks"
mkdir -p "$WS/bashx" "$WS/bashfail"
for d in bashx bashfail; do
  printf 'schema_version: "1.0"\ndag_id: %s\n' "$d" > "$WS/$d/dexaflow.yaml"
done
cat > "$WS/bashx/dag.py" <<'PY'
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, task


@task
def back(line):
    return "got " + line


@task.bash(output_processor=lambda s: int(s) * 2)
def doubled():
    return "echo 21"


@task.bash
def noisy():
    print("printed by the function")
    return "echo from bash"


with DAG("bashx", schedule=None):
    say = BashOperator(task_id="say", bash_command='echo first; echo "day {{ ds }}"')
    back(say.output)
    BashOperator(task_id="envtask", bash_command='echo "$A-${HOME:-nohome}"',
                 env={"A": "{{ ds_nodash }}"})
    BashOperator(task_id="cwdtask", bash_command="pwd", cwd="/tmp")
    BashOperator(task_id="skip99", bash_command="echo skipping; exit 99")
    BashOperator(task_id="quiet", bash_command="echo x", do_xcom_push=False)
    BashOperator(task_id="mixed", bash_command="echo out; echo last >&2")
    doubled()
    noisy()
PY
cat > "$WS/bashfail/dag.py" <<'PY'
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

with DAG("bashfail", schedule=None):
    BashOperator(task_id="fail99", bash_command="exit 99", skip_on_exit_code=None)
    BashOperator(task_id="badcwd", bash_command="exit 1", cwd="/no/such/dir", skip_on_exit_code=1)
    BashOperator(task_id="badtpl", bash_command="echo {{ no_such_thing.x }}; exit 1",
                 skip_on_exit_code=1)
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
for d in bashx bashfail; do
  for _ in $(seq 1 120); do grep -q "registered \"$d\"" "$TMP/lite.log" && break; sleep 1; done
  grep -q "registered \"$d\"" "$TMP/lite.log" || fail "$d was not registered" "$TMP/lite.log"
done
pass "Lite registered bashx and bashfail"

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

# xcom DAG RUN TASK: the task's return_value XCom, as JSON, or "absent".
xcom() {
  local out
  out="$(curl -fsS "${BASE}/api/v2/dags/$1/dagRuns/$2/taskInstances/$3/xcomEntries/return_value" 2>/dev/null)" \
    || { echo absent; return 0; }
  jq -c '.value' <<<"$out"
}

expect_xcom() { # DAG RUN TASK WANT_JSON
  local got
  got="$(xcom "$1" "$2" "$3")"
  [ "$got" = "$4" ] || fail "$1.$3: return value $got, want $4" "$TMP/lite.log"
  pass "$1.$3 returned $4"
}

echo "==> BashOperator tasks run with Airflow's semantics"
RUN="$(trigger bashx)"
expect bashx "$RUN" success \
  "back:success,cwdtask:success,doubled:success,envtask:success,mixed:success,noisy:success,quiet:success,say:success,skip99:skipped"
DS="$(curl -fsS "${BASE}/api/v2/dags/bashx/dagRuns/$RUN" | jq -r '.logical_date[0:10]')"
DS_NODASH="${DS//-/}"
expect_xcom bashx "$RUN" say "\"day $DS\""
expect_xcom bashx "$RUN" back "\"got day $DS\""
expect_xcom bashx "$RUN" envtask "\"$DS_NODASH-nohome\""
expect_xcom bashx "$RUN" cwdtask '"/tmp"'
expect_xcom bashx "$RUN" quiet absent
expect_xcom bashx "$RUN" skip99 absent
expect_xcom bashx "$RUN" doubled 42
expect_xcom bashx "$RUN" noisy '"from bash"'
expect_xcom bashx "$RUN" mixed '"last"'

echo "==> skip_on_exit_code=None fails on 99, a failure before the command never skips"
expect bashfail "$(trigger bashfail)" failed "badcwd:failed,badtpl:failed,fail99:failed"

echo
echo "  BashOperator verified end to end: the last line is the return value, env,"
echo "  cwd, skip_on_exit_code, do_xcom_push and output_processor behave as on"
echo "  Airflow, through Lite (#2996)."
