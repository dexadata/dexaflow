#!/usr/bin/env bash
# Records the reference: runs the conformance DAG set on Apache Airflow and
# writes what it observed to test/conformance/reference/airflow-<version>.json
# (or to the file given as the first argument).
#
# Airflow runs as the docs recommend for a small install: Postgres, the
# LocalExecutor, and one process each for the API server, the scheduler and
# the DAG processor. The simple auth manager makes every user an admin, and the
# harness signs in with its token endpoint.
#
# Needs: a Postgres database for Airflow (DEXAFLOW_CONFORMANCE_AIRFLOW_DB,
# default postgresql+psycopg2://airflow:airflow@localhost:5432/airflow, which is
# reset), and an interpreter with Apache Airflow installed
# (DEXAFLOW_CONFORMANCE_AIRFLOW_VENV, default .venv-airflow in the repo root).
# The README says how to make that venv with the Airflow constraints file.
#
# Run from the repo root:  bash test/conformance/run-airflow.sh
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
HERE="$ROOT/test/conformance"
VENV="${DEXAFLOW_CONFORMANCE_AIRFLOW_VENV:-$ROOT/.venv-airflow}"
DB="${DEXAFLOW_CONFORMANCE_AIRFLOW_DB:-postgresql+psycopg2://airflow:airflow@localhost:5432/airflow}"
PORT="${DEXAFLOW_CONFORMANCE_AIRFLOW_PORT:-18280}"
PY_HARNESS="${DEXAFLOW_CONFORMANCE_PYTHON:-python3}"

[ -x "$VENV/bin/airflow" ] || { echo "no airflow in $VENV (see test/conformance/README.md)" >&2; exit 2; }
VERSION="$("$VENV/bin/airflow" version 2>/dev/null | tail -n 1)"
OUT="${1:-$HERE/reference/airflow-$VERSION.json}"

TMP="$(mktemp -d)"
PIDS=()
cleanup() {
  for pid in "${PIDS[@]}"; do kill "$pid" 2>/dev/null || true; done
  wait 2>/dev/null || true
  [ -n "${KEEP_LOGS:-}" ] || rm -rf "$TMP"
}
trap cleanup EXIT

export PATH="$VENV/bin:$PATH"
export AIRFLOW_HOME="$TMP/home"
export AIRFLOW__CORE__DAGS_FOLDER="$HERE/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=False
export AIRFLOW__CORE__EXECUTOR=LocalExecutor
export AIRFLOW__CORE__PARALLELISM=32
export AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION=False
export AIRFLOW__CORE__AUTH_MANAGER=airflow.api_fastapi.auth.managers.simple.simple_auth_manager.SimpleAuthManager
export AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_ALL_ADMINS=True
export AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="$DB"
export AIRFLOW__API__PORT="$PORT"
export AIRFLOW__API__BASE_URL="http://127.0.0.1:$PORT"
export AIRFLOW__CORE__EXECUTION_API_SERVER_URL="http://127.0.0.1:$PORT/execution/"
export AIRFLOW__DAG_PROCESSOR__REFRESH_INTERVAL=5
export AIRFLOW__SCHEDULER__TASK_QUEUED_TIMEOUT=600
mkdir -p "$AIRFLOW_HOME"

echo "==> Apache Airflow $VERSION: resetting its database"
airflow db reset --yes >"$TMP/db.log" 2>&1 || { tail -40 "$TMP/db.log"; exit 1; }

echo "==> starting the API server, the scheduler and the DAG processor"
airflow api-server --port "$PORT" >"$TMP/api.log" 2>&1 & PIDS+=("$!")
airflow scheduler >"$TMP/scheduler.log" 2>&1 & PIDS+=("$!")
airflow dag-processor >"$TMP/dag-processor.log" 2>&1 & PIDS+=("$!")
for _ in $(seq 1 120); do
  curl -fsS "http://127.0.0.1:$PORT/api/v2/version" >/dev/null 2>&1 && break
  sleep 1
done
curl -fsS "http://127.0.0.1:$PORT/api/v2/version" >/dev/null || { tail -40 "$TMP/api.log"; exit 1; }

echo "==> running the scenarios"
mkdir -p "$(dirname "$OUT")"
"$PY_HARNESS" -I "$HERE/harness.py" run --airflow-auth --base "http://127.0.0.1:$PORT" \
  --label "apache-airflow $VERSION" --out "$OUT" || {
  tail -40 "$TMP/scheduler.log"; exit 1; }
echo "==> reference written to $OUT"
