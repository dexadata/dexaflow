#!/usr/bin/env bash
# End-to-end gate for a stream (ADR 0126, ADR 0127) through Dexaflow Local's
# subprocess executor, which runs each task with the real agent and the real
# Dexa Engine binary:
#
#   - A streams-only project (no dag.py) compiles, registers and runs its
#     plan, data and commit tasks; the Postgres table lands in a Parquet
#     table on a local directory with every row exactly once.
#   - The data task's engine is killed with SIGKILL mid read; its retry is
#     the live attempt, and the commit publishes only that attempt's files.
#   - Clearing the commit task finds its commit applied and changes nothing;
#     clearing the plan task starts a new generation that replaces the data,
#     so the table still holds every row once.
#   - A stream fanned out to three data tasks (ADR 0126 item 11) reads its
#     session snapshot on the first one; the other two skip themselves and
#     the commit publishes every row once.
#   - An incremental stream (append with an integer cursor) loads only the
#     rows past its cursor on each run; a run with nothing new and a
#     cleared plan skip their data and commit tasks.
#
# Needs a local Postgres where the user may create databases (the E2E Lite
# job's service), Rust to build the engine, and the parser on PYTHONPATH.
# Run from the repo root:  PYTHONPATH=parser bash test/e2e/lite-stream.sh
set -euo pipefail

PORT=18098
DB_URL="${LEOFLOW_E2E_DB_URL:-postgres://leoflow:leoflow@localhost:5432/leoflow_dev?sslmode=disable}"
SOURCE_URL="${LEOFLOW_E2E_SOURCE_URL:-postgres://leoflow:leoflow@localhost:5432/stream_source?sslmode=disable}"
ROWS="${STREAM_ROWS:-2000000}"
BASE="http://127.0.0.1:${PORT}"
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
TMP="$(mktemp -d)"
WS="$TMP/ws"
LAKE="$TMP/lake"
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
export DEXAFLOW_EXPERIMENTAL_ENGINE=1
export HOME="$TMP/home"
mkdir -p "$HOME" "$LAKE"

echo "==> building binaries"
go build -o "$TMP/leoflow" ./cmd/dexaflow
go build -o "$TMP/leoflow-server" ./cmd/dexaflow-server
go build -o "$TMP/leoflow-agent" ./cmd/dexaflow-agent
(cd engine && cargo build --release --locked -q -p dexaflow-engine)
cp engine/target/release/dexaflow-engine "$TMP/dexaflow-engine"
export PATH="$TMP:$PATH"

echo "==> source: $ROWS rows in public.orders"
SOURCE_DB="${SOURCE_URL##*/}"; SOURCE_DB="${SOURCE_DB%%\?*}"
psql "${DB_URL}" -qc "DROP DATABASE IF EXISTS ${SOURCE_DB}" -c "CREATE DATABASE ${SOURCE_DB}"
psql "${SOURCE_URL}" -q <<SQL
CREATE TABLE public.orders (id bigint PRIMARY KEY, amount numeric(12,2), note text, at timestamptz);
INSERT INTO public.orders
  SELECT g, g * 1.5, 'order ' || g, '2026-01-01'::timestamptz + g * interval '1 second'
  FROM generate_series(1, ${ROWS}) g;
ANALYZE public.orders;
CREATE TABLE public.items (id bigint PRIMARY KEY, name text);
INSERT INTO public.items SELECT g, 'item ' || g FROM generate_series(1, 1000) g;
ANALYZE public.items;
CREATE TABLE public.events (id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, kind text);
INSERT INTO public.events (kind) SELECT 'event ' || g FROM generate_series(1, 500) g;
ANALYZE public.events;
SQL

echo "==> resetting the database (migrated, empty)"
"$TMP/leoflow" db reset --yes >/dev/null

echo "==> workspace: a streams-only project"
mkdir -p "$WS/lake_load"
cat > "$WS/lake_load/dexaflow.yaml" <<'YAML'
schema_version: "1.0"
dag_id: lake_load
streams:
  orders:
    source:
      connection: pg
      table: public.orders
    sink:
      connection: lake
      path: raw/orders
tasks:
  orders.data:
    retries: 1
    retry_delay_seconds: 1
  orders.commit:
    retries: 0
YAML
mkdir -p "$WS/fan_load"
cat > "$WS/fan_load/dexaflow.yaml" <<'YAML'
schema_version: "1.0"
dag_id: fan_load
streams:
  items:
    data_tasks: 3
    source:
      connection: pg
      table: public.items
    sink:
      connection: lake
      path: raw/items
YAML
mkdir -p "$WS/inc_load"
cat > "$WS/inc_load/dexaflow.yaml" <<'YAML'
schema_version: "1.0"
dag_id: inc_load
streams:
  events:
    mode: append
    cursor_column: id
    safety_lag_seconds: 0
    source:
      connection: pg
      table: public.events
    sink:
      connection: lake
      path: raw/events
YAML
src_host="$(sed -E 's#^postgres(ql)?://[^@]*@([^:/]+).*#\2#' <<<"$SOURCE_URL")"
src_port="$(sed -nE 's#^postgres(ql)?://[^@]*@[^:/]+:([0-9]+).*#\2#p' <<<"$SOURCE_URL")"
export AIRFLOW_CONN_PG="{\"conn_type\":\"postgres\",\"host\":\"${src_host}\",\"port\":${src_port:-5432},\"login\":\"leoflow\",\"password\":\"leoflow\",\"schema\":\"${SOURCE_DB}\",\"extra\":{\"sslmode\":\"disable\"}}"
export AIRFLOW_CONN_LAKE="{\"conn_type\":\"fs\",\"extra\":{\"path\":\"${LAKE}\"}}"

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

echo "==> booting Local (subprocess executor, no-auth loopback)"
start_lite "$TMP/lite.log" || fail "Local did not become ready" "$TMP/lite.log"
for dag in lake_load fan_load inc_load; do
  for _ in $(seq 1 120); do grep -q "registered \"$dag\"" "$TMP/lite.log" && break; sleep 1; done
  grep -q "registered \"$dag\"" "$TMP/lite.log" || fail "$dag was not registered" "$TMP/lite.log"
done
pass "Local registered the streams-only projects"

wait_run() {
  local state=""
  for _ in $(seq 1 "${RUN_TRIES:-600}"); do
    state="$(curl -fsS "${BASE}/api/v2/dags/$1/dagRuns/$2" 2>/dev/null | jq -r '.state' || true)"
    case "$state" in success|failed) echo "$state"; return 0 ;; esac
    sleep 1
  done
  echo "${state:-unknown}"
}

ti() { # DAG RUN TASK -> the task instance JSON
  curl -fsS "${BASE}/api/v2/dags/$1/dagRuns/$2/taskInstances/$3"
}

xcom() { # DAG RUN TASK -> the return value
  curl -fsS "${BASE}/api/v2/dags/$1/dagRuns/$2/taskInstances/$3/xcomEntries/return_value" | jq -c '.value'
}

# The rows of the table's current snapshot, from its newest metadata file.
visible_rows() { # [TABLE=orders]
  local meta
  meta="$(ls "$LAKE/raw/${1:-orders}/metadata/"v*.metadata.json 2>/dev/null | sort -V | tail -1)"
  [ -n "$meta" ] || { echo 0; return 0; }
  jq -r '.["current-snapshot-id"] as $id | (.snapshots[] | select(."snapshot-id" == $id) | .summary["total-records"]) // "0"' "$meta"
}

clear_task() { # DAG RUN TASK [DOWNSTREAM=false]
  curl -fsS -X POST "${BASE}/api/v2/dags/$1/clearTaskInstances" -H 'content-type: application/json' \
    -d "{\"dry_run\": false, \"task_ids\": [\"$3\"], \"dag_run_id\": \"$2\", \"only_failed\": false, \"reset_dag_runs\": true, \"include_downstream\": ${4:-false}}" \
    >/dev/null || fail "clearTaskInstances on $3 failed" "$TMP/lite.log"
}

echo "==> a run whose data task is killed mid read, then retried"
RUN="$(curl -fsS -X POST "${BASE}/api/v2/dags/lake_load/dagRuns" -H 'content-type: application/json' -d '{}' | jq -r '.dag_run_id')"
killed=""
for _ in $(seq 1 300); do
  state="$(ti lake_load "$RUN" orders.data 2>/dev/null | jq -r '.state' || true)"
  if [ "$state" = "running" ] && pkill -KILL -f "dexaflow-engine stream" 2>/dev/null; then
    killed=yes
    break
  fi
  sleep 0.2
done
[ -n "$killed" ] || fail "the data task's engine was never seen running" "$TMP/lite.log"
got="$(wait_run lake_load "$RUN")"
[ "$got" = success ] || fail "run $got, want success" "$TMP/lite.log"
tries="$(ti lake_load "$RUN" orders.data | jq -r '.try_number')"
[ "$tries" = 2 ] || fail "orders.data ran $tries tries, want 2 (one killed, one retry)" "$TMP/lite.log"
pass "the killed data task was retried and the run succeeded"

commit="$(xcom lake_load "$RUN" orders.commit)"
[ "$(jq -r '.outcome' <<<"$commit")" = applied ] || fail "commit returned $commit, want applied" "$TMP/lite.log"
[ "$(jq -r '.rows' <<<"$commit")" = "$ROWS" ] || fail "commit returned $commit, want $ROWS rows" "$TMP/lite.log"
[ "$(visible_rows)" = "$ROWS" ] || fail "the table holds $(visible_rows) rows, want $ROWS" "$TMP/lite.log"
pass "the table holds every row once ($ROWS)"
first_commit="$(jq -r '.commit_id' <<<"$commit")"

echo "==> clearing the commit task finds its commit applied"
clear_task lake_load "$RUN" orders.commit
sleep 2
got="$(wait_run lake_load "$RUN")"
[ "$got" = success ] || fail "rerun commit: run $got, want success" "$TMP/lite.log"
commit="$(xcom lake_load "$RUN" orders.commit)"
[ "$(jq -r '.outcome' <<<"$commit")" = already_applied ] || fail "rerun commit returned $commit" "$TMP/lite.log"
[ "$(visible_rows)" = "$ROWS" ] || fail "after the rerun commit the table holds $(visible_rows) rows" "$TMP/lite.log"
pass "the rerun commit changed nothing"

echo "==> clearing the plan task starts a new generation that replaces the data"
clear_task lake_load "$RUN" orders.plan true
sleep 2
got="$(wait_run lake_load "$RUN")"
[ "$got" = success ] || fail "rerun plan: run $got, want success" "$TMP/lite.log"
commit="$(xcom lake_load "$RUN" orders.commit)"
[ "$(jq -r '.outcome' <<<"$commit")" = applied ] || fail "rerun plan's commit returned $commit" "$TMP/lite.log"
[ "$(jq -r '.commit_id' <<<"$commit")" != "$first_commit" ] || fail "the rerun plan reused the commit id" "$TMP/lite.log"
[ "$(visible_rows)" = "$ROWS" ] || fail "after the rerun plan the table holds $(visible_rows) rows" "$TMP/lite.log"
pass "the new generation replaced the data, every row still once"

echo "==> a stream fanned out to three data tasks"
FAN_RUN="$(curl -fsS -X POST "${BASE}/api/v2/dags/fan_load/dagRuns" -H 'content-type: application/json' -d '{}' | jq -r '.dag_run_id')"
got="$(wait_run fan_load "$FAN_RUN")"
[ "$got" = success ] || fail "fan out run $got, want success" "$TMP/lite.log"
states="$(for t in items.data_0 items.data_1 items.data_2 items.commit; do ti fan_load "$FAN_RUN" "$t" | jq -r '.state'; done | paste -sd ' ')"
[ "$states" = "success skipped skipped success" ] || fail "data_0 data_1 data_2 commit are $states" "$TMP/lite.log"
commit="$(xcom fan_load "$FAN_RUN" items.commit)"
[ "$(jq -r '.rows' <<<"$commit")" = 1000 ] || fail "fan out commit returned $commit, want 1000 rows" "$TMP/lite.log"
[ "$(visible_rows items)" = 1000 ] || fail "the fanned out table holds $(visible_rows items) rows, want 1000" "$TMP/lite.log"
pass "the snapshot was read on data_0, data_1 and data_2 skipped, every row once"

echo "==> an incremental stream appends only the rows past its cursor"
inc_run() { # -> the run id, after it ends in success
  local run got
  run="$(curl -fsS -X POST "${BASE}/api/v2/dags/inc_load/dagRuns" -H 'content-type: application/json' -d '{}' | jq -r '.dag_run_id')"
  got="$(wait_run inc_load "$run")"
  [ "$got" = success ] || fail "incremental run $got, want success" "$TMP/lite.log"
  echo "$run"
}
inc_states() { # RUN -> the states of data and commit
  for t in events.data events.commit; do ti inc_load "$1" "$t" | jq -r '.state'; done | paste -sd ' '
}
INC1="$(inc_run)"
[ "$(jq -r '.rows' <<<"$(xcom inc_load "$INC1" events.commit)")" = 500 ] || fail "the first incremental run did not load 500 rows" "$TMP/lite.log"
psql "${SOURCE_URL}" -qc "INSERT INTO public.events (kind) SELECT 'late ' || g FROM generate_series(1, 200) g"
INC2="$(inc_run)"
[ "$(jq -r '.rows' <<<"$(xcom inc_load "$INC2" events.commit)")" = 200 ] || fail "the second incremental run did not load the 200 new rows" "$TMP/lite.log"
[ "$(visible_rows events)" = 700 ] || fail "the incremental table holds $(visible_rows events) rows, want 700" "$TMP/lite.log"
pass "two runs loaded 500 then the 200 new rows, 700 once"
INC3="$(inc_run)"
[ "$(inc_states "$INC3")" = "skipped skipped" ] || fail "a run with nothing new: data and commit are $(inc_states "$INC3")" "$TMP/lite.log"
clear_task inc_load "$INC2" events.plan true
sleep 2
got="$(wait_run inc_load "$INC2")"
[ "$got" = success ] || fail "cleared incremental plan: run $got, want success" "$TMP/lite.log"
[ "$(inc_states "$INC2")" = "skipped skipped" ] || fail "the cleared plan's data and commit are $(inc_states "$INC2")" "$TMP/lite.log"
[ "$(visible_rows events)" = 700 ] || fail "after the cleared plan the incremental table holds $(visible_rows events) rows" "$TMP/lite.log"
pass "a run with nothing new and a cleared plan skip, the table still holds 700 once"

grep -q 'AIRFLOW_CONN_PG\|"password":"leoflow"' "$TMP/logs" -r 2>/dev/null \
  && fail "a task log carries the source credential" "$TMP/lite.log"
pass "no task log carries the source credential"

echo
echo "  Stream verified end to end on Local: Postgres to Parquet with a killed"
echo "  and retried data task, a rerun commit and a rerun plan (ADR 0127), and"
echo "  a stream fanned out to three data tasks, and an incremental stream"
echo "  across runs and a cleared plan."
