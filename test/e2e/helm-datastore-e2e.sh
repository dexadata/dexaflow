#!/usr/bin/env bash
# The Postgres datastore on a real cluster, reached by upgrade from the
# previous release (#2736, ADR 0117):
#
#   1. Install the previous release's published chart and images on Redis,
#      with two replicas, and run a DAG whose second task reads the XCom value
#      the first one pushed. The value is in Redis.
#   2. `helm upgrade` to this tree with `datastore: postgres` and Redis still
#      configured, the documented first step off Redis. Clear only the reading
#      task of the run from step 1: it must read the value from Redis through
#      the fallback. A new run must pass its value through Postgres.
#   3. `helm upgrade` again with every `redis.*` key unset and `datastore`
#      unset, the values of a new 0.6.3 install. The chart must pick the
#      Postgres datastore by itself. Redis is then deleted from the cluster:
#      a new run must still succeed, /readyz must answer 200, and a follow of a
#      running task's log opened on each replica must show the task's last
#      line through the live tail, whichever replica received the task's lines.
#
# Requirements: kind (a cluster named $CLUSTER already exists, as
# helm/kind-action creates it, or the script creates one), kubectl, helm,
# docker, go, git, jq, curl and python3. The previous release defaults to the
# newest GA tag (override with DEXAFLOW_E2E_PREVIOUS=v0.6.2); its chart and
# images are pulled from ghcr.io. DESTRUCTIVE to that cluster.
# Run from the repo root:  bash test/e2e/helm-datastore-e2e.sh
set -euo pipefail
# shellcheck source=test/e2e/lib.sh
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
CLUSTER="${DEXAFLOW_E2E_KIND_CLUSTER:-dexaflow-datastore}"
NS="dexaflow"
RELEASE="dexaflow"
PY_VERSION="3.11"
WORKDIR="$(mktemp -d)"
PF_PID=""
CREATED_CLUSTER=0
CHART_OCI="oci://ghcr.io/dexadata/charts/dexaflow"
log() { printf '\033[1;34m==>\033[0m %s\n' "$*"; }
pass() { printf '  \033[1;32mPASS\033[0m %s\n' "$*"; }
dump() {
  printf '\033[1;33m--- pods ---\033[0m\n' >&2
  kubectl -n "$NS" get pods -o wide >&2 2>&1 || true
  printf '\033[1;33m--- control plane logs ---\033[0m\n' >&2
  for p in $(kubectl -n "$NS" get pods -l "app.kubernetes.io/instance=$RELEASE,app.kubernetes.io/component!=migrate" -o name 2>/dev/null); do
    kubectl -n "$NS" logs "$p" --tail=40 >&2 2>&1 || true
  done
}
fail() { printf '\033[1;31mFAIL:\033[0m %s\n' "$*" >&2; dump; exit 1; }
stop_pf() {
  [ -n "$PF_PID" ] || return 0
  kill "$PF_PID" 2>/dev/null || true
  wait "$PF_PID" 2>/dev/null || true
  PF_PID=""
}
cleanup() {
  stop_pf
  git -C "$ROOT" worktree remove --force "$WORKDIR/prev" >/dev/null 2>&1 || true
  [ "$CREATED_CLUSTER" = 1 ] && kind delete cluster --name "$CLUSTER" >/dev/null 2>&1
  rm -rf "$WORKDIR"
}
trap cleanup EXIT

for tool in kind kubectl helm docker go git jq curl python3; do
  command -v "$tool" >/dev/null || fail "missing required tool: $tool"
done

PREV="${DEXAFLOW_E2E_PREVIOUS:-$(git -C "$ROOT" tag -l 'v[0-9]*.[0-9]*.[0-9]*' | grep -v -- '-' | sort -V | tail -1)}"
[ -n "$PREV" ] || fail "no GA tag found: fetch the tags, or set DEXAFLOW_E2E_PREVIOUS"
log "previous release: $PREV"

# forward points 127.0.0.1:18080 at the Service: the API is active-active, and
# a forward to one pod would end with that pod during a rollout.
forward() {
  stop_pf
  kubectl -n "$NS" port-forward "svc/$RELEASE" 18080:8080 >"$WORKDIR/pf.log" 2>&1 &
  PF_PID=$!
  for _ in $(seq 1 30); do
    curl -s -o /dev/null "http://127.0.0.1:18080/healthz" && return 0
    sleep 0.5
  done
  return 1
}
API="http://127.0.0.1:18080"

if ! kind get clusters 2>/dev/null | grep -qx "$CLUSTER"; then
  log "kind cluster $CLUSTER"
  kind create cluster --name "$CLUSTER" --wait 120s >/dev/null
  CREATED_CLUSTER=1
fi
kubectl config use-context "kind-$CLUSTER" >/dev/null

log "the previous release's runtime and CLI, from $PREV"
git -C "$ROOT" worktree add --detach "$WORKDIR/prev" "$PREV" >/dev/null 2>&1 || fail "checking out $PREV"
docker build -q --provenance=false -f "$WORKDIR/prev/runtime/Dockerfile" \
  --build-arg "PYTHON_VERSION=$PY_VERSION" -t "datastore-base:$PREV" "$WORKDIR/prev" >/dev/null
(cd "$WORKDIR/prev" && go build -o "$WORKDIR/dexaflow-prev" ./cmd/dexaflow)

log "the candidate server and migrate images, from this tree"
docker build -q -t dexaflow-server:e2e -f "$ROOT/deploy/Dockerfile.server" "$ROOT" >/dev/null
docker build -q -t dexaflow-migrate:e2e -f "$ROOT/deploy/Dockerfile.migrate" "$ROOT" >/dev/null

# dag_image NAME DAG_FILE builds a DAG image on the previous runtime and
# compiles its dag.json with the previous CLI, as an operator built it before
# the upgrade.
dag_image() {
  local name="$1" dir="$WORKDIR/$1"
  mkdir -p "$dir"
  cp "$2" "$dir/dag.py"
  cat > "$dir/dexaflow.yaml" <<YAML
schema_version: "1.0"
dag_id: $name
YAML
  cat > "$dir/Dockerfile" <<DOCKER
FROM datastore-base:$PREV
COPY dag.py /home/leoflow/dag.py
ENV PYTHONPATH=/home/leoflow
DOCKER
  docker build -q --provenance=false -t "datastore-$name:e2e" "$dir" >/dev/null
  PYTHONPATH="$WORKDIR/prev/parser" "$WORKDIR/dexaflow-prev" compile "$dir" --image "datastore-$name:e2e" --dag-version e2e-1 \
    -o "$dir/dag.json" >/dev/null || fail "compiling $name with the $PREV CLI"
}

# The reading task checks the exact value, so a read that finds nothing, or a
# value of another run, fails the task.
cat > "$WORKDIR/xcom.py" <<'PY'
from airflow.sdk import DAG, task

@task
def produce(**context):
    return {"run_id": context["run_id"], "rows": list(range(50))}

@task
def consume(value, **context):
    assert value["run_id"] == context["run_id"], value
    assert value["rows"] == list(range(50)), value
    print("read the value of", value["run_id"], flush=True)

with DAG("ds_xcom", schedule=None, catchup=False):
    consume(produce())
PY
# The slow task prints a line a second, so a follow opened while it runs gets
# its later lines only through the live tail.
cat > "$WORKDIR/slow.py" <<'PY'
from airflow.sdk import DAG, task

@task
def slow():
    import time
    print("slow started", flush=True)
    for i in range(45):
        print(f"slow tick {i}", flush=True)
        time.sleep(1)
    print("slow done", flush=True)

with DAG("ds_slow", schedule=None, catchup=False):
    slow()
PY
dag_image ds_xcom "$WORKDIR/xcom.py"
dag_image ds_slow "$WORKDIR/slow.py"
kind load docker-image dexaflow-server:e2e dexaflow-migrate:e2e \
  datastore-ds_xcom:e2e datastore-ds_slow:e2e --name "$CLUSTER" >/dev/null

log "Postgres and Redis in namespace $NS"
kubectl create namespace "$NS" >/dev/null
kubectl -n "$NS" apply -f "$ROOT/.github/ci/kind-datastores.yaml" >/dev/null
kubectl -n "$NS" rollout status deploy/postgres --timeout=150s >/dev/null
kubectl -n "$NS" rollout status deploy/redis --timeout=150s >/dev/null
kubectl -n "$NS" exec deploy/postgres -- pg_isready -U leoflow -d leoflow -t 60 >/dev/null

COMMON=(
  --set 'database.url=postgres://leoflow:leoflow@postgres:5432/leoflow?sslmode=disable'
  --set auth.jwtSecret="$(openssl rand -hex 32)"
  --set 'secretKey=dexaflow-e2e-secret-key-32bytes!'
  --set agentTLS.enabled=true
  --set bootstrap.password=e2e-admin
  --set replicaCount=2
  --set logs.persistence.enabled=false
)
CANDIDATE=(
  --set image.repository=dexaflow-server --set image.tag=e2e --set image.pullPolicy=IfNotPresent
  --set migrations.image.repository=dexaflow-migrate --set migrations.image.tag=e2e
  --set migrations.image.pullPolicy=IfNotPresent
)

log "helm install of the $PREV chart with its published images, on Redis"
helm install "$RELEASE" "$CHART_OCI" --version "${PREV#v}" -n "$NS" "${COMMON[@]}" \
  --set 'redis.url=redis://redis:6379/0' \
  --wait --timeout 600s >"$WORKDIR/install.log" 2>&1 || { cat "$WORKDIR/install.log" >&2; fail "helm install of $PREV"; }
pass "$PREV installed on Redis with two replicas"

forward || fail "no port-forward to the API"
TOKEN="$(admin_token "$WORKDIR/dexaflow-prev" "$API" e2e-admin)" || fail "the bootstrap admin cannot log in"

register() {
  local code
  code="$(curl -sS -o "$WORKDIR/register.body" -w '%{http_code}' -X POST \
    -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
    --data-binary @"$WORKDIR/$1/dag.json" "$API/api/v2/dags/$1/versions")"
  [ "$code" = 201 ] || fail "registering $1 answered $code: $(cat "$WORKDIR/register.body")"
  unpause_dag "$API" "$1" "$TOKEN" || fail "unpausing $1"
}
trigger() {
  curl -fsS -X POST -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
    -d '{}' "$API/api/v2/dags/$1/dagRuns" | jq -r '.dag_run_id'
}
# task_state DAG RUN TASK prints one task instance's state, or nothing while
# the request fails (a replica restarting).
task_state() {
  curl -fsS -H "Authorization: Bearer $TOKEN" \
    "$API/api/v2/dags/$1/dagRuns/$2/taskInstances/$3" 2>/dev/null | jq -r '.state' || true
}
# wait_success DAG RUN [TASK...] waits until each task ends success.
wait_success() {
  local dag="$1" run="$2" t s deadline
  shift 2
  deadline=$(( $(date +%s) + 420 ))
  for t in "$@"; do
    while :; do
      s="$(task_state "$dag" "$run" "$t")"
      case "$s" in
        success) break ;;
        failed|upstream_failed) fail "$dag run $run: $t ended $s" ;;
      esac
      [ "$(date +%s)" -gt "$deadline" ] && fail "$dag run $run: $t did not finish (state ${s:-unknown})"
      sleep 3
    done
  done
}
# datastore_env prints the DEXAFLOW_DATASTORE of the control plane Deployment,
# or nothing when it is not set.
datastore_env() {
  kubectl -n "$NS" get deploy "$RELEASE" -o json \
    | jq -r '.spec.template.spec.containers[0].env[]? | select(.name == "DEXAFLOW_DATASTORE") | .value'
}
redis_env() {
  kubectl -n "$NS" get deploy "$RELEASE" -o json \
    | jq -r '[.spec.template.spec.containers[0].env[]? | select(.name | test("REDIS")) | .name] | join(" ")'
}
upgrade() {
  stop_pf
  helm upgrade "$RELEASE" "$ROOT/helm/dexaflow" -n "$NS" --reset-then-reuse-values "${CANDIDATE[@]}" "$@" \
    --wait --timeout 600s >"$WORKDIR/upgrade.log" 2>&1 || { cat "$WORKDIR/upgrade.log" >&2; fail "helm upgrade $*"; }
  kubectl -n "$NS" rollout status deploy/"$RELEASE" --timeout=300s >/dev/null || fail "the rollout did not finish"
  forward || fail "no port-forward to the API after the upgrade"
  TOKEN="$(admin_token "$WORKDIR/dexaflow-prev" "$API" e2e-admin)" || fail "the bootstrap admin cannot log in after the upgrade"
}

log "a run on $PREV pushes its value to Redis"
register ds_xcom
register ds_slow
OLD_RUN="$(trigger ds_xcom)"
[ -n "$OLD_RUN" ] && [ "$OLD_RUN" != null ] || fail "the trigger returned no dag_run_id"
wait_success ds_xcom "$OLD_RUN" produce consume
keys="$(kubectl -n "$NS" exec deploy/redis -- redis-cli --scan --pattern '*' | grep -c . || true)"
[ "${keys:-0}" -gt 0 ] || fail "Redis holds no key after the $PREV run: the value went elsewhere"
pass "run $OLD_RUN passed its value through Redis ($keys keys)"

log "helm upgrade to this tree with datastore: postgres, Redis still configured"
upgrade --set datastore=postgres
[ "$(datastore_env)" = postgres ] || fail "DEXAFLOW_DATASTORE is '$(datastore_env)' with datastore: postgres"
[ -n "$(redis_env)" ] || fail "the Redis settings were dropped while redis.url is still set"
pass "the control plane runs datastore postgres and keeps Redis for the XCom read fallback"

log "clearing the reading task of the $PREV run reads its value from Redis"
code="$(curl -sS -o "$WORKDIR/clear.body" -w '%{http_code}' -X POST -H "Authorization: Bearer $TOKEN" \
  -H 'Content-Type: application/json' "$API/api/v2/dags/ds_xcom/clearTaskInstances" \
  -d "{\"dry_run\":false,\"dag_run_id\":\"$OLD_RUN\",\"task_ids\":[\"consume\"],\"only_failed\":false,\"include_downstream\":false,\"include_upstream\":false}")"
[ "$code" = 200 ] || fail "clearing consume answered $code: $(cat "$WORKDIR/clear.body")"
deadline=$(( $(date +%s) + 120 ))
until [ "$(task_state ds_xcom "$OLD_RUN" consume)" != success ]; do
  [ "$(date +%s)" -gt "$deadline" ] && break
  sleep 1
done
wait_success ds_xcom "$OLD_RUN" consume
[ "$(task_state ds_xcom "$OLD_RUN" produce)" = success ] || fail "the clear ran produce again"
pass "consume of run $OLD_RUN read the value $PREV pushed to Redis"

NEW_RUN="$(trigger ds_xcom)"
wait_success ds_xcom "$NEW_RUN" produce consume
pass "run $NEW_RUN passed its value through Postgres"

log "helm upgrade with every redis.* unset and datastore unset (the values of a new install)"
upgrade --set datastore= --set redis.url=
[ "$(datastore_env)" = postgres ] || fail "with no Redis and datastore unset the chart rendered DEXAFLOW_DATASTORE='$(datastore_env)', want postgres"
[ -z "$(redis_env)" ] || fail "the control plane still carries Redis settings: $(redis_env)"
kubectl -n "$NS" delete deploy/redis svc/redis --wait=true >/dev/null
pass "the chart picked the Postgres datastore by itself; Redis is deleted from the cluster"

code="$(curl -s -o "$WORKDIR/readyz.body" -w '%{http_code}' "$API/readyz")"
[ "$code" = 200 ] || fail "/readyz answers $code without Redis: $(cat "$WORKDIR/readyz.body")"
LAST_RUN="$(trigger ds_xcom)"
wait_success ds_xcom "$LAST_RUN" produce consume
pass "/readyz answers 200 and run $LAST_RUN passes its value with no Redis in the cluster"

# A follow reads the attempt's stored log before it tails, so each replica must
# see the same log volume. kind has no ReadWriteMany class: an NFS provisioner
# gives one, as in pro-netpol-rwx.sh. With a per-pod emptyDir the replica that
# did not receive the task's lines has no stored log and never starts a tail.
log "shared ReadWriteMany log volume for the two replicas"
helm repo add nfs-ganesha https://kubernetes-sigs.github.io/nfs-ganesha-server-and-external-provisioner/ >/dev/null 2>&1 || true
helm repo update nfs-ganesha >/dev/null 2>&1 || true
helm install nfs-prov nfs-ganesha/nfs-server-provisioner -n kube-system \
  --set 'storageClass.name=nfs-rwx' --set 'storageClass.defaultClass=false' --set 'persistence.enabled=false' \
  --wait --timeout 300s >"$WORKDIR/nfs.log" 2>&1 || { cat "$WORKDIR/nfs.log" >&2; fail "nfs-server-provisioner install failed"; }
upgrade --set logs.persistence.enabled=true --set logs.persistence.accessMode=ReadWriteMany \
  --set logs.persistence.storageClass=nfs-rwx --set logs.persistence.size=1Gi
[ "$(kubectl -n "$NS" get pvc "$RELEASE-logs" -o jsonpath='{.status.phase} {.spec.accessModes[*]}')" = "Bound ReadWriteMany" ] \
  || fail "the logs PVC is not a bound ReadWriteMany volume: $(kubectl -n "$NS" get pvc 2>&1)"
pass "both replicas mount one ReadWriteMany log volume"

log "following a running task's log on each replica shows its last line"
SLOW_RUN="$(trigger ds_slow)"
deadline=$(( $(date +%s) + 300 ))
until [ "$(task_state ds_slow "$SLOW_RUN" slow)" = running ]; do
  [ "$(date +%s)" -gt "$deadline" ] && fail "the slow task never reached running"
  sleep 1
done
# follow_on POD PORT follows the slow task's log on one replica. A follow
# opened before the attempt's log stream exists answers "No logs available"
# and does not tail, so it opens the follow again until it tails. The stored
# log is buffered until the attempt ends, so while slow runs every line a
# follow shows comes through the live tail; the replica that did not receive
# the task's lines can only show them through Postgres.
follow_on() {
  local pod="$1" port="$2" out="$WORKDIR/follow-$1.log" pf
  kubectl -n "$NS" port-forward "pod/$pod" "$port:8080" >"$WORKDIR/pf-$pod.log" 2>&1 &
  pf=$!
  for _ in $(seq 1 30); do
    curl -s -o /dev/null "http://127.0.0.1:$port/healthz" && break
    sleep 0.5
  done
  while :; do
    if [ "$(date +%s)" -gt "$deadline" ]; then
      echo "never tailed" >"$out"
      break
    fi
    if curl -fsS -H "Authorization: Bearer $TOKEN" \
      "http://127.0.0.1:$port/api/v2/dags/ds_slow/dagRuns/$SLOW_RUN/taskInstances/slow/logs/1" 2>/dev/null | grep -q "slow done"; then
      echo "slow finished before the follow opened" >"$out"
      break
    fi
    curl -sS -N --max-time 120 -H "Authorization: Bearer $TOKEN" \
      "http://127.0.0.1:$port/api/v2/dags/ds_slow/dagRuns/$SLOW_RUN/taskInstances/slow/logs/1?follow=true" >"$out" 2>&1 || true
    grep -q "No logs available" "$out" || break
    sleep 1
  done
  kill "$pf" 2>/dev/null || true
}
mapfile -t PODS < <(kubectl -n "$NS" get pods -l "app.kubernetes.io/instance=$RELEASE,app.kubernetes.io/component!=migrate" \
  --field-selector=status.phase=Running -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}')
[ "${#PODS[@]}" -ge 2 ] || fail "want two running control plane pods, have ${#PODS[@]}"
FOLLOWERS=()
port=18090
for pod in "${PODS[@]}"; do
  follow_on "$pod" "$port" &
  FOLLOWERS+=("$!")
  port=$((port + 1))
done
for f in "${FOLLOWERS[@]}"; do wait "$f" || true; done
for pod in "${PODS[@]}"; do
  out="$WORKDIR/follow-$pod.log"
  grep -q "slow done" "$out" || { cat "$out" >&2; fail "the follow on $pod never showed the slow task's last line"; }
  pass "the follow on $pod streamed $(grep -c 'slow tick' "$out") tick lines and the last line while the task ran"
done
wait_success ds_slow "$SLOW_RUN" slow

echo
echo "HELM DATASTORE E2E ($PREV on Redis to this tree on Postgres): all assertions held"
