#!/usr/bin/env bash
#
# Two-process split end-to-end test (ADR 0049).
#
# Proves the api/scheduler role split works as SEPARATE processes cooperating
# only through Postgres (DB-as-truth, ADR 0031): an api-role process (HTTP + UI,
# no scheduler, no agent gRPC) accepts a trigger and writes it to the DB; a
# distinct scheduler-role process (reconciler + dispatch + agent gRPC, no HTTP
# API) picks it up from the DB, dispatches a task pod, and the pod's agent reports
# state back over the scheduler's gRPC; then the api process serves the terminal
# state — all read/written through the shared DB, never in-process.
#
# This reuses the host-process harness of e2e.sh (control plane on the host, task
# pods in k3d dialing back) rather than the Helm chart, so it isolates the Go
# role-gating from cert-manager / in-cluster datastore concerns. The chart's split
# topology is validated separately by helm-unittest + the kind e2e.
#
# Then the standby scenario of ADR 0105 (#2316): a second scheduler-role process
# starts and waits on the leader lock without ticking, the leader is killed with
# SIGKILL, and the standby must take the lock and run a new run to success. The
# chart runs the same two processes as split.scheduler.replicaCount: 2.
#
# With LEOFLOW_E2E_DATASTORE=postgres it is the Postgres-only HA run of ADR
# 0117 (#2736): no Redis at all, a second api process, XCom read back through
# that second process, and a live log tail followed on it while the scheduler
# process receives the lines (LISTEN/NOTIFY across processes). CI runs it next
# to the Redis profile, with no Redis service started.
#
# It also asserts role ISOLATION at the socket level: the api process serves no
# gRPC and the scheduler process serves no HTTP API; each still answers /healthz
# on its metrics port (the kubelet probe target for a scheduler-only pod).
#
# Requirements: k3d, kubectl, docker, jq, curl, the leoflow binaries
# (`make build`), and a running dev database (`make dev-up`). Developer/CI tool.
#
# Usage: test/e2e/split-two-process.sh [cluster-name]
set -euo pipefail
# The fixtures this script runs against name the task namespace and the
# database `leoflow`; the server's own defaults name them dexaflow since 0.6.0
# (#2155), so the fixture names are pinned for the control plane here.
export LEOFLOW_EXECUTOR_TASK_NAMESPACE="${LEOFLOW_EXECUTOR_TASK_NAMESPACE:-leoflow}"
export LEOFLOW_DATABASE_URL="${LEOFLOW_DATABASE_URL:-postgres://leoflow:leoflow@localhost:5432/leoflow?sslmode=disable}"

# shellcheck source=test/e2e/lib.sh
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

CLUSTER="${1:-leoflow-split-e2e}"
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
WORKDIR="$(mktemp -d)"
PY_VERSION="3.11"
BASE_IMAGE="leoflow-base:py${PY_VERSION}"
DAG_IMAGE="leoflow-split-dag:dev"
DAG_ID="splitdag"

# The api process serves HTTP here; the scheduler serves gRPC + its own metrics.
API_HTTP_PORT="${LEOFLOW_E2E_API_HTTP_PORT:-8080}"
API_METRICS_PORT="9090"
# The scheduler binds gRPC + metrics only. Its HTTP addr is set to a port we then
# assert is NOT listening (role=scheduler serves no API).
SCHED_HTTP_PORT="8081"
SCHED_METRICS_PORT="9092"
GRPC_PORT="9091"
API="http://localhost:${API_HTTP_PORT}"
# The second api process of the Postgres-only run.
API2_HTTP_PORT="${LEOFLOW_E2E_API2_HTTP_PORT:-8082}"
API2_METRICS_PORT="9095"
API2="http://localhost:${API2_HTTP_PORT}"
DATASTORE="${LEOFLOW_E2E_DATASTORE:-redis}"
case "$DATASTORE" in redis|postgres) ;; *) echo "LEOFLOW_E2E_DATASTORE must be redis or postgres, not ${DATASTORE}" >&2; exit 2 ;; esac
# Address task pods dial to reach the scheduler process's gRPC on the host.
HOST_ADDR="${LEOFLOW_E2E_HOST_ADDR:-$([ "$(uname -s)" = Linux ] && echo host.k3d.internal || echo host.docker.internal)}"
API_PID=""
API2_PID=""
SCHED_PID=""
SCHED2_PID=""
# The standby scheduler of the ADR 0105 scenario, on ports of its own.
SCHED2_HTTP_PORT="8083"
SCHED2_METRICS_PORT="9094"
GRPC2_PORT="9093"

log()  { printf '\033[1;34m==>\033[0m %s\n' "$*"; }
dump_pods() {
  printf '\033[1;33m--- task pods (namespace leoflow) ---\033[0m\n' >&2
  kubectl get pods -n leoflow -o wide >&2 2>&1 || true
  for p in $(kubectl get pods -n leoflow -o name 2>/dev/null); do
    printf '\033[1;33m--- logs %s ---\033[0m\n' "$p" >&2
    kubectl logs -n leoflow "$p" --all-containers --tail=80 >&2 2>&1 || true
  done
}
fail() { printf '\033[1;31mFAIL:\033[0m %s\n' "$*" >&2; dump_pods; exit 1; }

cleanup() {
  [ -n "$API_PID" ] && kill "$API_PID" 2>/dev/null || true
  [ -n "$API2_PID" ] && kill "$API2_PID" 2>/dev/null || true
  [ -n "$SCHED_PID" ] && kill "$SCHED_PID" 2>/dev/null || true
  [ -n "$SCHED2_PID" ] && kill "$SCHED2_PID" 2>/dev/null || true
  k3d cluster delete "$CLUSTER" >/dev/null 2>&1 || true
  rm -rf "$WORKDIR"
}
trap cleanup EXIT

for tool in k3d kubectl docker jq curl; do
  command -v "$tool" >/dev/null || fail "missing required tool: $tool"
done

log "Scaffolding a minimal two-task DAG ($DAG_ID)"
"$ROOT/bin/leoflow" init "$WORKDIR/$DAG_ID"
# The DAG image must match the k3d node arch, else the pod ErrImagePulls. The
# config loader defaults build.platforms to linux/amd64 (the prod default), which
# breaks on an arm64 host (e.g. Apple Silicon). Pin it to the host arch so this
# e2e runs on any machine (arm64 locally, amd64 in CI).
case "$(uname -m)" in
  arm64|aarch64) HOST_PLATFORM="linux/arm64" ;;
  *)             HOST_PLATFORM="linux/amd64" ;;
esac
cat >> "$WORKDIR/$DAG_ID/dexaflow.yaml" <<YAML
build:
  platforms:
    - ${HOST_PLATFORM}
YAML
log "DAG image platform pinned to ${HOST_PLATFORM} (host arch)"
cat > "$WORKDIR/$DAG_ID/dag.py" <<'PY'
"""splitdag — proves a run flows across two role processes via the DB."""
from __future__ import annotations

from airflow.sdk import DAG, task


@task
def extract() -> str:
    print("split e2e: extract ran in a pod")
    return "payload-split"


@task
def transform(value: str) -> str:
    # Consuming extract's output across two pods proves the scheduler (a separate
    # process from the API) dispatched both and wired their XCom through the DB.
    print(f"split e2e: transform received {value}")
    return value.upper()


@task
def slow() -> None:
    # Long enough for the script to follow its log live on an api process.
    import time

    print("split e2e: slow started", flush=True)
    for i in range(40):
        print(f"split e2e: slow tick {i}", flush=True)
        time.sleep(1)
    print("split e2e: slow done", flush=True)


with DAG("splitdag", schedule=None, catchup=False, tags=["e2e", "split"]):
    transform(extract()) >> slow()
PY
cat > "$WORKDIR/$DAG_ID/Dockerfile" <<DOCKER
FROM ${BASE_IMAGE}
COPY dag.py /home/leoflow/dag.py
ENV PYTHONPATH=/home/leoflow
DOCKER

log "Building the base image"
# --provenance=false: with Docker Desktop's containerd image store, buildx adds
# an attestation manifest that turns the image into a manifest list the DAG's
# `FROM leoflow-base` cannot resolve ("no match for platform in manifest"). A
# plain single-platform image is what the downstream build + k3d import expect.
docker build --provenance=false -f "$ROOT/runtime/Dockerfile" --build-arg "PYTHON_VERSION=${PY_VERSION}" -t "$BASE_IMAGE" "$ROOT"

log "Creating k3d cluster '$CLUSTER'"
k3d cluster create "$CLUSTER" --wait
kubectl create namespace leoflow

# Shared env for BOTH processes — same DB/Redis/secrets so they are one logical
# control plane split across two processes (mirrors the shared datastores + RWX
# logs PVC of the Helm split).
LEOFLOW_AUTH_JWT_SECRET="$(openssl rand -hex 32)"
export LEOFLOW_AUTH_JWT_SECRET
export LEOFLOW_BOOTSTRAP_PASSWORD="admin"
export LEOFLOW_SECRET_KEY="split-e2e-key-32-bytes-padding!!"
export LEOFLOW_AGENT_ALLOW_INSECURE_SECRETS=true
# Split REQUIRES a shared datastore. The Redis profile shares Redis; the
# Postgres profile (ADR 0117) keeps XCom, the live tail and the sign-in
# counters in the shared Postgres and sets no Redis at all.
if [ "$DATASTORE" = postgres ]; then
  unset LEOFLOW_REDIS_URL DEXAFLOW_REDIS_URL
  export LEOFLOW_DATASTORE=postgres
else
  export LEOFLOW_REDIS_URL="${LEOFLOW_E2E_REDIS_URL:-redis://localhost:6379/0}"
fi
log "datastore: ${DATASTORE}"
# Both processes write/read task logs from the same dir (the scheduler receives
# them over gRPC and writes; the api reads them for the UI) — the host-process
# analogue of the shared RWX logs PVC.
export LEOFLOW_LOGS_DIR="${WORKDIR}/logs"
mkdir -p "$LEOFLOW_LOGS_DIR"

log "Starting the SCHEDULER process (role=scheduler: gRPC + dispatch, no HTTP API)"
# Task pods dial THIS process's gRPC. It runs the scheduler loop + agent gRPC and
# serves /healthz on its metrics port, but binds no HTTP API (role gate).
LEOFLOW_SERVER_ROLE=scheduler \
LEOFLOW_SERVER_HTTP_ADDR="0.0.0.0:${SCHED_HTTP_PORT}" \
LEOFLOW_SERVER_METRICS_ADDR="0.0.0.0:${SCHED_METRICS_PORT}" \
LEOFLOW_SERVER_GRPC_ADDR="0.0.0.0:${GRPC_PORT}" \
LEOFLOW_EXECUTOR_AGENT_CONTROL_PLANE_ADDR="${HOST_ADDR}:${GRPC_PORT}" \
  "$ROOT/bin/leoflow-server" &
SCHED_PID=$!

log "Starting the API process (role=api: HTTP + UI, no scheduler, no agent gRPC)"
LEOFLOW_SERVER_ROLE=api \
LEOFLOW_SERVER_HTTP_ADDR="0.0.0.0:${API_HTTP_PORT}" \
LEOFLOW_SERVER_METRICS_ADDR="0.0.0.0:${API_METRICS_PORT}" \
  "$ROOT/bin/leoflow-server" &
API_PID=$!
if [ "$DATASTORE" = postgres ]; then
  log "Starting a SECOND api process (Postgres-only HA run, ADR 0117)"
  LEOFLOW_SERVER_ROLE=api \
  LEOFLOW_SERVER_HTTP_ADDR="0.0.0.0:${API2_HTTP_PORT}" \
  LEOFLOW_SERVER_METRICS_ADDR="0.0.0.0:${API2_METRICS_PORT}" \
    "$ROOT/bin/leoflow-server" &
  API2_PID=$!
fi
sleep 5

# ── Role isolation assertions ────────────────────────────────────────────────
log "Asserting role isolation at the socket level"
# api serves the HTTP API …
curl -fsS "${API}/healthz" >/dev/null || fail "api process /healthz (http :${API_HTTP_PORT}) not serving"
# … and /healthz on its metrics port (the every-role probe surface, ADR 0049).
curl -fsS "http://localhost:${API_METRICS_PORT}/healthz" >/dev/null \
  || fail "api process /healthz (metrics :${API_METRICS_PORT}) not serving"
# The scheduler serves /healthz on its metrics port (the kubelet probe target for
# a scheduler-only pod, since it has no HTTP API) …
curl -fsS "http://localhost:${SCHED_METRICS_PORT}/healthz" >/dev/null \
  || fail "scheduler process /healthz (metrics :${SCHED_METRICS_PORT}) not serving — the scheduler pod would have no probe target"
# … but binds NO HTTP API: a request to its http port must be refused.
if curl -fsS --max-time 3 "http://localhost:${SCHED_HTTP_PORT}/healthz" >/dev/null 2>&1; then
  fail "scheduler process is serving an HTTP API on :${SCHED_HTTP_PORT} — role=scheduler must not serve the API"
fi
log "isolation OK: api serves HTTP+metrics-health; scheduler serves metrics-health only (no HTTP API), gRPC on :${GRPC_PORT}"

log "Compiling, building, and importing the DAG image"
"$ROOT/bin/leoflow" compile "$WORKDIR/$DAG_ID" --image "$DAG_IMAGE" \
  --build --dockerfile Dockerfile -o "$WORKDIR/$DAG_ID/dag.json"
k3d_import "$CLUSTER" "$BASE_IMAGE" "$DAG_IMAGE"

log "Pushing + triggering the DAG against the API process (never the scheduler)"
TOKEN="$(admin_token "$ROOT/bin/leoflow" "$API" admin)"
"$ROOT/bin/leoflow" push "$WORKDIR/$DAG_ID/dag.json" --server "$API" --token "$TOKEN"
# New DAGs are paused at creation, and a manual run of a paused DAG waits
# until the DAG is unpaused.
unpause_dag "$API" "$DAG_ID" "$TOKEN" || fail "unpausing $DAG_ID failed"
RUN_ID="$(curl -fsS -X POST -H "Authorization: Bearer $TOKEN" -H "Content-Type: application/json" \
  -d '{}' "$API/api/v2/dags/$DAG_ID/dagRuns" | jq -r '.dag_run_id')"
[ -n "$RUN_ID" ] && [ "$RUN_ID" != "null" ] || fail "no dag_run_id returned from the api process"
log "run = $RUN_ID"

# wait_run_success RUN_ID: every task instance of the run ends success or skipped.
wait_run_success() {
  local run="$1" deadline states
  deadline=$(( $(date +%s) + 300 ))
  while :; do
    states="$(curl -fsS -H "Authorization: Bearer $TOKEN" \
      "$API/api/v2/dags/$DAG_ID/dagRuns/$run/taskInstances" | jq -r '.task_instances[].state')"
    log "task states: [$(echo "$states" | tr '\n' ' ')] pods: [$(kubectl get pods -n leoflow --no-headers 2>/dev/null | awk '{print $1"="$3}' | tr '\n' ' ')]"
    echo "$states" | grep -qE 'failed|upstream_failed' && fail "a task failed: $states"
    if [ -n "$states" ] && ! echo "$states" | grep -qvE 'success|skipped'; then
      log "all tasks terminal-success: $states"
      return 0
    fi
    [ "$(date +%s)" -gt "$deadline" ] && fail "timed out; last states: ${states:-<none>}"
    sleep 3
  done
}

# follow_slow_on API: follows the live log of the slow task on that api
# process while it runs, and requires the line it prints last. The follow
# starts before that line exists, so the line can only arrive through the live
# tail, from the scheduler process that received it.
follow_slow_on() {
  local api="$1" deadline state out ti try
  deadline=$(( $(date +%s) + 300 ))
  while :; do
    # The task instance may not exist yet, or one request may fail: keep
    # polling until the deadline instead of letting set -e end the script.
    ti="$(curl -fsS -H "Authorization: Bearer $TOKEN" \
      "$api/api/v2/dags/$DAG_ID/dagRuns/$RUN_ID/taskInstances/slow" 2>/dev/null || echo '{}')"
    state="$(echo "$ti" | jq -r '.state')"
    try="$(echo "$ti" | jq -r '.try_number')"
    [ "$state" = running ] && break
    case "$state" in success|failed|upstream_failed) fail "slow was ${state} before the follow started: the live tail cannot be checked" ;; esac
    [ "$(date +%s)" -gt "$deadline" ] && fail "slow never ran (state ${state})"
    sleep 1
  done
  # The server buffers a stored log until the attempt ends, so while slow runs
  # the stored read is empty and every line the follow shows came through the
  # live tail. A follow opened before the attempt's log stream exists answers
  # "No logs available" and does not tail: open it again until it tails.
  out="$WORKDIR/slow-follow.log"
  while :; do
    [ "$(date +%s)" -gt "$deadline" ] && fail "the follow on $api never tailed slow"
    # The last line must still be ahead, or the follow would prove nothing.
    if curl -fsS -H "Authorization: Bearer $TOKEN" \
      "$api/api/v2/dags/$DAG_ID/dagRuns/$RUN_ID/taskInstances/slow/logs/${try}" 2>/dev/null |
      grep -q "split e2e: slow done"; then
      fail "slow had finished before the follow opened: the live tail was not exercised"
    fi
    curl -sS -N --max-time 90 -H "Authorization: Bearer $TOKEN" \
      "$api/api/v2/dags/$DAG_ID/dagRuns/$RUN_ID/taskInstances/slow/logs/${try}?follow=true" >"$out" 2>&1 || true
    grep -q "No logs available" "$out" || break
    sleep 1
  done
  grep -q "split e2e: slow done" "$out" || { cat "$out" >&2; fail "following slow on $api never showed its last line: the live tail did not cross processes"; }
  log "live tail OK on $api: $(grep -c 'split e2e: slow tick' "$out") tick lines streamed while slow ran"
}

if [ "$DATASTORE" = postgres ]; then
  log "Following the slow task's log live on the SECOND api process"
  follow_slow_on "$API2"
fi

log "Waiting for all task instances to succeed (dispatched by the SEPARATE scheduler process, via the DB)"
wait_run_success "$RUN_ID"

if [ "$DATASTORE" = postgres ]; then
  log "Reading extract's XCom through the SECOND api process"
  xv="$(curl -fsS -H "Authorization: Bearer $TOKEN" \
    "$API2/api/v2/dags/$DAG_ID/dagRuns/$RUN_ID/taskInstances/extract/xcomEntries/return_value" | jq -r '.value')"
  echo "$xv" | grep -q "payload-split" || fail "the second api process read XCom ${xv}, want payload-split"
  log "XCom OK on the second api process: ${xv}"
fi

log "Asserting TaskFlow value passing across two pods (proves cross-pod XCom via the DB)"
tlog=""
for try in 0 1 2; do
  body="$(curl -fsS -H "Authorization: Bearer $TOKEN" \
    "$API/api/v2/dags/$DAG_ID/dagRuns/$RUN_ID/taskInstances/transform/logs/$try" 2>/dev/null || true)"
  if echo "$body" | grep -q "split e2e: transform received payload-split"; then tlog="$body"; break; fi
done
[ -n "$tlog" ] || fail "transform did not receive extract's output — the two processes did not cooperate through the DB"
log "value passing OK: transform received payload-split (API served logs the scheduler's pods produced)"

# ── ADR 0105: a standby scheduler takes over a killed leader ─────────────────
# loop_ticks PORT: scheduler ticks the process on that metrics port has run. Only
# the leader ticks, so a standby reads 0 until it takes the lock.
loop_ticks() {
  curl -fsS --max-time 3 "http://localhost:$1/metrics" 2>/dev/null \
    | awk '$1 == "dexaflow_scheduler_loop_duration_seconds_count" { print int($2); found=1 } END { if (!found) print 0 }'
}

log "Starting a STANDBY scheduler process (ADR 0105): same database, gRPC on :${GRPC2_PORT}"
LEOFLOW_SERVER_ROLE=scheduler \
LEOFLOW_SERVER_HTTP_ADDR="0.0.0.0:${SCHED2_HTTP_PORT}" \
LEOFLOW_SERVER_METRICS_ADDR="0.0.0.0:${SCHED2_METRICS_PORT}" \
LEOFLOW_SERVER_GRPC_ADDR="0.0.0.0:${GRPC2_PORT}" \
LEOFLOW_EXECUTOR_AGENT_CONTROL_PLANE_ADDR="${HOST_ADDR}:${GRPC2_PORT}" \
  "$ROOT/bin/leoflow-server" &
SCHED2_PID=$!
deadline=$(( $(date +%s) + 30 ))
until curl -fsS --max-time 3 "http://localhost:${SCHED2_METRICS_PORT}/healthz" >/dev/null 2>&1; do
  [ "$(date +%s)" -gt "$deadline" ] && fail "the standby scheduler never served /healthz on :${SCHED2_METRICS_PORT}"
  sleep 1
done
sleep 10
leader_ticks="$(loop_ticks "$SCHED_METRICS_PORT")"
standby_ticks="$(loop_ticks "$SCHED2_METRICS_PORT")"
[ "$leader_ticks" -gt 0 ] || fail "the first scheduler reports no tick: it should be the leader"
[ "$standby_ticks" -eq 0 ] || fail "the standby ticked ${standby_ticks} times while the leader holds the lock: two schedulers lead"
log "standby OK: leader ticked ${leader_ticks} times, the standby none"

log "Killing the leader scheduler with SIGKILL (no clean step-down)"
kill -9 "$SCHED_PID"
wait "$SCHED_PID" 2>/dev/null || true
SCHED_PID=""
deadline=$(( $(date +%s) + 60 ))
until [ "$(loop_ticks "$SCHED2_METRICS_PORT")" -gt 0 ]; do
  [ "$(date +%s)" -gt "$deadline" ] && fail "the standby did not take the leader lock within 60s of the leader's death"
  sleep 2
done
log "failover OK: the standby leads"

log "Triggering a second run; the new leader must dispatch it"
RUN2_ID="$(curl -fsS -X POST -H "Authorization: Bearer $TOKEN" -H "Content-Type: application/json" \
  -d '{}' "$API/api/v2/dags/$DAG_ID/dagRuns" | jq -r '.dag_run_id')"
[ -n "$RUN2_ID" ] && [ "$RUN2_ID" != "null" ] || fail "no dag_run_id for the second run"
wait_run_success "$RUN2_ID"
log "standby takeover OK: the run after the leader's death succeeded on the new leader"

[ "$DATASTORE" = postgres ] && log "POSTGRES-ONLY HA run passed: two api processes, a scheduler with standby, XCom and the live tail across processes, no Redis (ADR 0117)"
log "SPLIT E2E passed: api and scheduler ran as separate processes cooperating via the DB (ADR 0049), and a standby scheduler took over a killed leader (ADR 0105)"
