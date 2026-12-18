#!/usr/bin/env bash
#
# soak-cluster.sh: the soak battery on a real Kubernetes cluster.
#
# test/soak/soak.sh runs the battery on Lite with the subprocess executor. This
# runs the same seven DAGs (four as they are, three adapted for pod-per-task,
# see test/soak/cluster/dags/README.md) on the Helm chart, in one namespace of
# its own, against a Postgres and a Redis of its own, for up to two weeks, and
# keeps the evidence outside the cluster.
#
#   bash test/soak/cluster/soak-cluster.sh up      --context k3d-soak --duration 2h
#   bash test/soak/cluster/soak-cluster.sh status  --context k3d-soak
#   bash test/soak/cluster/soak-cluster.sh collect --context k3d-soak
#   bash test/soak/cluster/soak-cluster.sh down    --context k3d-soak
#   bash test/soak/cluster/soak-cluster.sh self-test
#
# The run itself lives in the cluster. `up` installs everything and hands the
# run to a driver pod; the laptop that ran `up` can go to sleep. The driver
# starts the fixture server and the monitor, injects the planned faults at
# fixed points of the run, samples autovacuum, writes the punctuality and slot
# reports, and (with --bucket) copies the evidence to a bucket every 5 minutes.
# A driver pod that is rescheduled resumes the run where it stopped: the end
# of the run and each fault are absolute instants recorded in the evidence
# volume, never offsets from the pod's own start.
#
# What it refuses:
#   * a context whose name contains "showcase": the demo cluster is not a soak
#     target, whatever the namespace;
#   * a namespace that exists and was not created by this script;
#   * `down` before `collect` has copied the evidence (or --discard-evidence).
#
# Exit codes: 0 done; 1 the soak verdict is FAIL (status, collect); 2 the
# harness could not do what was asked.
set -uo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
HERE="$ROOT/test/soak/cluster"

# ── Defaults. Each is a budget decision; README.md says why. ──────────────────
CONTEXT=""
NAMESPACE="dexaflow-soak"
RELEASE="dexaflow"
CHART="oci://ghcr.io/dexadata/charts/dexaflow"
CHART_VERSION="0.6.0-rc.2"
RUNTIME_IMAGE="ghcr.io/dexadata/dexaflow-runtime:py3.11-data-v0.6.0-rc.2@sha256:e8ab7ca94ea2a868f00e8a1660d3e5d3c034c62b03db2cdcf90ff8559d9331bb"
PG_IMAGE="postgres:16-bookworm"
REDIS_IMAGE="redis:7-bookworm"
GCLOUD_IMAGE="gcr.io/google.com/cloudsdktool/google-cloud-cli:stable"
DURATION="2h"
FAULTS="standard"
SEED="full"
TASK_POOL=""
CONTROL_POOL=""
STORAGE_CLASS=""
PG_SIZE="60Gi"
EVIDENCE_SIZE="20Gi"
BUCKET=""
GSA=""
LOG_BUCKET=""
QUOTA_CPU="12"
QUOTA_MEMORY="40Gi"
QUOTA_PODS="80"
TASK_CPU="250m"
TASK_MEMORY="512Mi"
LABEL="cluster-soak"
REPLICAS=1
EXTERNAL_DB=""
ZONE_PIN=""
FAULT_POOL=""
WARM_POOLS=0
SERVICE_TOKEN=0
CLI_REF=""
COPY_TO=""
DISCARD=0
DRY_RUN=0
STATE_ROOT="${SOAK_CLUSTER_STATE:-$HOME/.dexaflow-soak-cluster}"

usage() {
  sed -n '2,33p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'
  cat <<'USAGE'

Flags (all subcommands):
  --context NAME        kubectl context (required; never the current one implicitly)
  --namespace NS        namespace of the run (default dexaflow-soak)
  --release NAME        Helm release name (default dexaflow)

up:
  --chart-version V     chart version (default 0.6.0-rc.2); the app version follows it
  --runtime-image REF   source-mode runtime image, pinned by digest (default: the
                        rc.2 data image)
  --duration D          Nm, Nh or Nd, at most 14d (default 2h)
  --faults PLAN         none | standard | resilience | "kind:seconds:when,..."
                        (default standard); when is a percentage of the run or
                        Nm (minutes after the start). Kinds: pgpause (freeze
                        every Postgres process), pgdown (Postgres scaled to 0),
                        restart (every control-plane pod deleted); and, with
                        --fault-pool: leaderkill (the leader pod killed with no
                        grace), standbytakeover (the same with the pool
                        cordoned, so the standby takes over), zoneloss (one
                        zone of the pool tainted
                        NoExecute), bucketdown (control-plane egress outside
                        the cluster black-holed), clockskew (the leader's node
                        clock 120 s ahead), drain (a task pod's node cordoned
                        and drained)
  --seed SIZE           none | small (10k runs) | full (1M runs) (default full)
  --task-pool NAME      run task pods only on nodes labelled soak.dexaflow.io/pool=NAME,
                        through a MutatingAdmissionPolicy scoped to the namespace
                        (removed by down), so the DAGs keep no node_selector
  --control-pool NAME   run the control plane, Postgres, Redis and the driver on
                        nodes labelled soak.dexaflow.io/pool=NAME
  --storage-class SC    StorageClass for every PVC (default: the cluster default)
  --pg-size Q           Postgres volume (default 60Gi)
  --bucket NAME         copy the evidence to gs://NAME/evidence/<namespace>/ every 5 min
  --gsa EMAIL           Google service account the evidence copier impersonates
                        through Workload Identity (required with --bucket)
  --log-bucket NAME     ship task logs to gs://NAME instead of a PVC (uses --gsa)
  --quota-cpu N         ResourceQuota limits.cpu of the namespace (default 12)
  --quota-memory Q      ResourceQuota limits.memory (default 40Gi)
  --quota-pods N        ResourceQuota pods (default 80)
  --task-cpu Q          CPU of a task pod (default 250m)
  --task-memory Q       memory of a task pod (default 512Mi)
  --label NAME          label in every monitor sample (default cluster-soak)
  --replicas N          control-plane replicas, 1 or 2 (default 1); 2 is the HA
                        shape of the production profile and needs --log-bucket
  --external-db SECRET  use the Postgres whose host, user and password are in
                        SECRET of the namespace (gke-val.sh sql-up writes one)
                        instead of a Postgres in the namespace
  --zone-pin ZONE       keep Redis, the in-namespace Postgres and the driver in
                        ZONE, so a zone loss elsewhere leaves them up
  --fault-pool NAME     the node pool the node-level faults may touch; grants
                        the driver a ClusterRole on nodes (removed by down)
  --warm-pools          warm pools on (ADR 0058), with the token exchange and
                        secret liveness they require and source-mode versions
                        served warm (ADR 0095); one idle worker per version,
                        kept 10 minutes
  --cli-ref REF         build the CLI that registers the DAGs from this git
                        ref (the release being upgraded from), not this tree
  --service-token       turn on the operator service API with a generated
                        token (secret soak-dexaflow, key serviceToken), for
                        noisy-tenant.sh to create tenants
  --dry-run             render every manifest and values file into the state
                        directory and stop before touching the cluster

collect:
  --copy-to DIR         also copy the collected evidence into DIR

down:
  --discard-evidence    tear down even though collect has not run

Fault plan "standard" scales with the run: pgpause 45s at 10%, 45% and 80%;
restart at 25%, 60% and 90%; pgdown 60s at 35%.

Fault plan "resilience" (a run of 6h or more, 2 replicas, --fault-pool and
--zone-pin): the leader killed every 10 minutes from minute 20 to minute 130
(12 kills; at minutes 90, 110 and 130 with the pool cordoned, so the standby
must take over instead of a replacement pod), the object store unreachable for 5 minutes at minute 150, one zone
lost for 10 minutes at minute 175, the leader's node clock 2 minutes ahead for
10 minutes at minute 210, and a task pod's node drained for 5 minutes at
minute 245. The Cloud SQL failover and point-in-time drill (cloudsql-drill.sh)
goes after minute 270.
USAGE
}

log()  { printf '\033[1;34m==>\033[0m %s\n' "$*"; }
ok()   { printf '\033[1;32m ok\033[0m %s\n' "$*"; }
warn() { printf '\033[1;33mwarn\033[0m %s\n' "$*" >&2; }
die()  { printf '\033[1;31merror\033[0m %s\n' "$*" >&2; exit 2; }

# ── Argument parsing ──────────────────────────────────────────────────────────
CMD="${1:-}"; [ $# -gt 0 ] && shift
case "$CMD" in
  up|status|collect|down|self-test) ;;
  --self-test) CMD=self-test ;;
  -h|--help|help|"") usage; exit 0 ;;
  *) usage; die "unknown subcommand: $CMD" ;;
esac
while [ $# -gt 0 ]; do
  case "$1" in
    --context) CONTEXT="${2:?}"; shift 2 ;;
    --namespace) NAMESPACE="${2:?}"; shift 2 ;;
    --release) RELEASE="${2:?}"; shift 2 ;;
    --chart-version) CHART_VERSION="${2:?}"; shift 2 ;;
    --runtime-image) RUNTIME_IMAGE="${2:?}"; shift 2 ;;
    --duration) DURATION="${2:?}"; shift 2 ;;
    --faults) FAULTS="${2:?}"; shift 2 ;;
    --seed) SEED="${2:?}"; shift 2 ;;
    --task-pool) TASK_POOL="${2:?}"; shift 2 ;;
    --control-pool) CONTROL_POOL="${2:?}"; shift 2 ;;
    --storage-class) STORAGE_CLASS="${2:?}"; shift 2 ;;
    --pg-size) PG_SIZE="${2:?}"; shift 2 ;;
    --bucket) BUCKET="${2:?}"; shift 2 ;;
    --gsa) GSA="${2:?}"; shift 2 ;;
    --log-bucket) LOG_BUCKET="${2:?}"; shift 2 ;;
    --quota-cpu) QUOTA_CPU="${2:?}"; shift 2 ;;
    --quota-memory) QUOTA_MEMORY="${2:?}"; shift 2 ;;
    --quota-pods) QUOTA_PODS="${2:?}"; shift 2 ;;
    --task-cpu) TASK_CPU="${2:?}"; shift 2 ;;
    --task-memory) TASK_MEMORY="${2:?}"; shift 2 ;;
    --label) LABEL="${2:?}"; shift 2 ;;
    --replicas) REPLICAS="${2:?}"; shift 2 ;;
    --external-db) EXTERNAL_DB="${2:?}"; shift 2 ;;
    --zone-pin) ZONE_PIN="${2:?}"; shift 2 ;;
    --fault-pool) FAULT_POOL="${2:?}"; shift 2 ;;
    --warm-pools) WARM_POOLS=1; shift ;;
    --service-token) SERVICE_TOKEN=1; shift ;;
    --cli-ref) CLI_REF="${2:?}"; shift 2 ;;
    --copy-to) COPY_TO="${2:?}"; shift 2 ;;
    --discard-evidence) DISCARD=1; shift ;;
    --dry-run) DRY_RUN=1; shift ;;
    -h|--help) usage; exit 0 ;;
    *) die "unknown flag: $1" ;;
  esac
done

# duration_seconds turns Nm/Nh/Nd into seconds, or prints nothing.
duration_seconds() {
  local v="$1" n unit
  n="${v%[smhd]}"; unit="${v#"$n"}"
  case "$n" in ''|*[!0-9]*) return 0 ;; esac
  case "$unit" in
    s) echo "$n" ;; m) echo $((n * 60)) ;; h) echo $((n * 3600)) ;; d) echo $((n * 86400)) ;;
    *) return 0 ;;
  esac
}

# fault_plan prints one "kind:seconds:when" per line, or fails on a bad plan.
# when is a percentage of the run (1..99) or Nm, minutes after the start.
fault_plan() {
  local plan m
  case "$1" in
    none) return 0 ;;
    standard) plan="pgpause:45:10,restart:0:25,pgdown:60:35,pgpause:45:45,restart:0:60,pgpause:45:80,restart:0:90" ;;
    resilience)
      plan=""
      for m in 20 30 40 50 60 70 80 90 100 110 120 130; do
        case "$m" in 90|110|130) plan="${plan}standbytakeover:0:${m}m," ;; *) plan="${plan}leaderkill:0:${m}m," ;; esac
      done
      plan="${plan}bucketdown:300:150m,zoneloss:600:175m,clockskew:600:210m,drain:300:245m"
      ;;
    *) plan="$1" ;;
  esac
  local spec kind secs when
  for spec in ${plan//,/ }; do
    IFS=: read -r kind secs when <<<"$spec"
    case "$kind" in
      pgpause|pgdown|restart|leaderkill|standbytakeover|zoneloss|bucketdown|clockskew|drain) ;;
      *) echo "bad fault kind: $kind" >&2; return 1 ;;
    esac
    case "$secs" in ''|*[!0-9]*) echo "bad fault spec: $spec" >&2; return 1 ;; esac
    case "$when" in
      *m)
        case "${when%m}" in ''|*[!0-9]*) echo "bad fault time: $spec" >&2; return 1 ;; esac
        [ "${when%m}" -ge 1 ] || { echo "a fault at minute 0: $spec" >&2; return 1; } ;;
      ''|*[!0-9]*) echo "bad fault spec: $spec" >&2; return 1 ;;
      *) [ "$when" -ge 1 ] && [ "$when" -le 99 ] || { echo "fault percent must be 1..99: $spec" >&2; return 1; } ;;
    esac
    echo "$kind:$secs:$when"
  done
}

# plan_needs PLAN prints what the plan's kinds require: "pool" for a node-level
# fault, "pg" for a fault on the in-namespace Postgres, "minutes" with the
# latest Nm offset.
plan_needs() {
  local spec kind secs when last=0
  while IFS=: read -r kind secs when; do
    case "$kind" in zoneloss|clockskew|drain) echo pool ;; pgpause|pgdown) echo pg ;; esac
    case "$kind" in zoneloss) echo zone ;; leaderkill|standbytakeover) echo leader ;; esac
    case "$kind" in standbytakeover) echo pool ;; esac
    case "$when" in *m) [ "${when%m}" -gt "$last" ] && last="${when%m}" ;; esac
  done <<<"$1"
  echo "minutes $last"
}

# refuse_context fails on a context that must never host a soak.
refuse_context() {
  case "$1" in
    "") echo "pass --context explicitly; the soak never runs on whatever context is current"; return 1 ;;
    *showcase*) echo "context '$1' is the demo cluster; the soak never runs there"; return 1 ;;
  esac
  return 0
}

# ── self-test: the parts that can be checked with no cluster ─────────────────
self_test() {
  local rc=0 got
  bash -n "${BASH_SOURCE[0]}" || { echo "FAIL syntax of soak-cluster.sh"; rc=1; }
  bash -n "$HERE/driver-entry.sh" || { echo "FAIL syntax of driver-entry.sh"; rc=1; }
  got="$(duration_seconds 7d)"; [ "$got" = 604800 ] || { echo "FAIL duration 7d -> $got"; rc=1; }
  got="$(duration_seconds 90m)"; [ "$got" = 5400 ] || { echo "FAIL duration 90m -> $got"; rc=1; }
  got="$(duration_seconds 7x)"; [ -z "$got" ] || { echo "FAIL duration 7x accepted"; rc=1; }
  got="$(fault_plan standard | wc -l | tr -d ' ')"; [ "$got" = 7 ] || { echo "FAIL standard plan has $got faults"; rc=1; }
  fault_plan "pgpause:45:0" >/dev/null 2>&1 && { echo "FAIL a fault at 0% was accepted"; rc=1; }
  fault_plan "reboot:45:10" >/dev/null 2>&1 && { echo "FAIL an unknown fault kind was accepted"; rc=1; }
  got="$(fault_plan resilience | grep -cE '^(leaderkill|standbytakeover):0:')"; [ "$got" = 12 ] || { echo "FAIL resilience plan has $got leader kills"; rc=1; }
  got="$(fault_plan resilience | grep -c '^standbytakeover:0:')"; [ "$got" = 3 ] || { echo "FAIL resilience plan has $got standby takeovers"; rc=1; }
  got="$(fault_plan resilience | wc -l | tr -d ' ')"; [ "$got" = 16 ] || { echo "FAIL resilience plan has $got faults"; rc=1; }
  fault_plan "leaderkill:0:0m" >/dev/null 2>&1 && { echo "FAIL a fault at minute 0 was accepted"; rc=1; }
  fault_plan "leaderkill:0:xm" >/dev/null 2>&1 && { echo "FAIL a bad minute was accepted"; rc=1; }
  got="$(plan_needs "$(fault_plan resilience)" | sort -u | tr '\n' ' ')"
  [ "$got" = "leader minutes 245 pool zone " ] || { echo "FAIL resilience needs: $got"; rc=1; }
  got="$(plan_needs "$(fault_plan standard)" | sort -u | tr '\n' ' ')"
  [ "$got" = "minutes 0 pg " ] || { echo "FAIL standard needs: $got"; rc=1; }
  refuse_context "gke_cp-leoflow-dev_us-central1-a_dexaflow-showcase" >/dev/null && { echo "FAIL the showcase context was accepted"; rc=1; }
  refuse_context "" >/dev/null && { echo "FAIL an empty context was accepted"; rc=1; }
  refuse_context "gke_cp-leoflow-dev_us-central1_dexaflow-val" >/dev/null || { echo "FAIL the validation context was refused"; rc=1; }
  # The overlay must leave no project that source mode refuses.
  local tmp; tmp="$(mktemp -d)"
  materialize_workspace "$tmp"
  if grep -REn '^dependencies:' "$tmp"/*/dexaflow.yaml; then
    echo "FAIL the cluster workspace still has a project source mode refuses"; rc=1
  fi
  got="$(find "$tmp" -name dexaflow.yaml | wc -l | tr -d ' ')"; [ "$got" = 7 ] || { echo "FAIL workspace has $got projects, want 7"; rc=1; }
  # Task placement is the cluster's job (task_pool_policy), never the
  # projects': a node_selector in dexaflow.yaml sends every task to a
  # dedicated pod, so a warm arm would keep no pool (#2065).
  if grep -REn 'node_selector' "$tmp"/*/dexaflow.yaml; then
    echo "FAIL the workspace sets node_selector, which turns warm pools off"; rc=1
  fi
  task_pool_policy dexaflow-x soak-tasks > "$tmp/policy.yaml"
  grep -q '"soak.dexaflow.io/pool": "soak-tasks"' "$tmp/policy.yaml" || { echo "FAIL the task pool policy does not set the pool"; rc=1; }
  grep -q 'kubernetes.io/metadata.name: dexaflow-x' "$tmp/policy.yaml" || { echo "FAIL the task pool policy is not scoped to its namespace"; rc=1; }
  rm -rf "$tmp"
  [ "$rc" = 0 ] && echo "ok soak-cluster self-test"
  return "$rc"
}

# materialize_workspace DIR copies the seven DAG projects into DIR with the
# cluster overlay: three replaced by their pod-per-task versions.
materialize_workspace() {
  local dir="$1" d
  rm -rf "$dir"; mkdir -p "$dir"
  cp -R "$ROOT/test/soak/dags/." "$dir/"
  for d in soak_ingest soak_fanout soak_flaky; do
    rm -rf "${dir:?}/$d"; cp -R "$HERE/dags/$d" "$dir/$d"
  done
}

# task_pool_policy NAMESPACE POOL prints a MutatingAdmissionPolicy and its
# binding that put every pod the server creates in NAMESPACE (task, warm
# worker and staging pods, which all carry leoflow.io/tenant-id or
# leoflow.io/warm-worker) on nodes labelled soak.dexaflow.io/pool=POOL. The
# cluster adds the selector, so the DAGs keep none and warm placement treats
# their tasks as eligible on both arms of the load window.
task_pool_policy() {
  local ns="$1" pool="$2" name="soak-task-pool-$1"
  cat <<EOF
apiVersion: admissionregistration.k8s.io/v1
kind: MutatingAdmissionPolicy
metadata: {name: $name, labels: {soak.dexaflow.io/owner: soak-cluster}}
spec:
  matchConstraints:
    resourceRules:
      - apiGroups: [""]
        apiVersions: [v1]
        operations: [CREATE]
        resources: [pods]
  matchConditions:
    - name: dexaflow-task-pod
      expression: >-
        has(object.metadata.labels) &&
        ('leoflow.io/tenant-id' in object.metadata.labels || 'leoflow.io/warm-worker' in object.metadata.labels)
  failurePolicy: Fail
  reinvocationPolicy: Never
  # PodSpec.nodeSelector is an atomic map, which ApplyConfiguration may not
  # mutate; a JSON patch adds the key and keeps any other selector.
  mutations:
    - patchType: JSONPatch
      jsonPatch:
        expression: >-
          has(object.spec.nodeSelector)
          ? [JSONPatch{op: "add", path: "/spec/nodeSelector/" + jsonpatch.escapeKey("soak.dexaflow.io/pool"), value: "$pool"}]
          : [JSONPatch{op: "add", path: "/spec/nodeSelector", value: {"soak.dexaflow.io/pool": "$pool"}}]
---
apiVersion: admissionregistration.k8s.io/v1
kind: MutatingAdmissionPolicyBinding
metadata: {name: $name, labels: {soak.dexaflow.io/owner: soak-cluster}}
spec:
  policyName: $name
  matchResources:
    namespaceSelector:
      matchLabels: {kubernetes.io/metadata.name: $ns}
EOF
}

if [ "$CMD" = self-test ]; then
  self_test; exit $?
fi

# ── Preflight ─────────────────────────────────────────────────────────────────
reason="$(refuse_context "$CONTEXT")" || die "$reason"
STATE="$STATE_ROOT/${CONTEXT//[^A-Za-z0-9_.-]/_}__$NAMESPACE"
mkdir -p "$STATE"; chmod 700 "$STATE"
K() { kubectl --context "$CONTEXT" "$@"; }
KN() { kubectl --context "$CONTEXT" -n "$NAMESPACE" "$@"; }
need() { command -v "$1" >/dev/null 2>&1 || die "$1 is required on PATH"; }

driver_pod() {
  KN get pods -l app.kubernetes.io/name=soak-driver --field-selector=status.phase=Running \
    -o jsonpath='{.items[0].metadata.name}' 2>/dev/null
}

# ── status ────────────────────────────────────────────────────────────────────
if [ "$CMD" = status ]; then
  need kubectl
  KN get pods -o wide || die "cannot read namespace $NAMESPACE on $CONTEXT"
  pod="$(driver_pod)"; [ -n "$pod" ] || die "no running driver pod"
  KN exec "$pod" -c driver -- sh -c 'cat /evidence/state/progress 2>/dev/null; echo; tail -n 40 /evidence/monitor/current/summary.md 2>/dev/null; echo; cat /evidence/segments.jsonl 2>/dev/null; true'
  v="$(KN exec "$pod" -c driver -- cat /evidence/verdict 2>/dev/null)"
  echo "verdict so far: ${v:-PENDING}"
  [ "$v" = FAIL ] && exit 1
  exit 0
fi

# ── collect ───────────────────────────────────────────────────────────────────
if [ "$CMD" = collect ]; then
  need kubectl
  OUT="$STATE/evidence-$(date -u +%Y%m%dT%H%M%SZ)"
  mkdir -p "$OUT/cluster"
  pod="$(driver_pod)"
  if [ -n "$pod" ]; then
    log "copying /evidence from $pod"
    # Refresh the reports first, so a collect mid-run has current numbers.
    KN exec "$pod" -c driver -- bash /soak/driver-entry.sh reports >/dev/null 2>&1 || warn "could not refresh the reports"
    KN exec "$pod" -c driver -- tar -C /evidence -czf - --exclude=./bin . > "$OUT/evidence.tgz" \
      || die "could not copy the evidence out of $pod"
    mkdir -p "$OUT/evidence" && tar -xzf "$OUT/evidence.tgz" -C "$OUT/evidence"
  else
    warn "no running driver pod; collecting the cluster side only"
  fi
  log "collecting pod logs, events and the Helm release"
  KN get pods -o wide > "$OUT/cluster/pods.txt" 2>&1
  KN get events --sort-by=.lastTimestamp > "$OUT/cluster/events.txt" 2>&1
  KN describe pods -l "app.kubernetes.io/instance=$RELEASE" > "$OUT/cluster/describe-control-plane.txt" 2>&1
  K get nodes -o wide > "$OUT/cluster/nodes.txt" 2>&1
  K top nodes > "$OUT/cluster/top-nodes.txt" 2>&1 || true
  KN top pods > "$OUT/cluster/top-pods.txt" 2>&1 || true
  helm --kube-context "$CONTEXT" -n "$NAMESPACE" get values "$RELEASE" > "$OUT/cluster/helm-values.yaml" 2>&1
  for p in $(KN get pods -o name 2>/dev/null); do
    n="${p#pod/}"
    KN logs "$p" --all-containers --timestamps > "$OUT/cluster/log-$n.txt" 2>&1
    KN logs "$p" --all-containers --timestamps --previous > "$OUT/cluster/log-$n.previous.txt" 2>/dev/null || rm -f "$OUT/cluster/log-$n.previous.txt"
  done
  if [ -n "$COPY_TO" ]; then
    mkdir -p "$COPY_TO" && cp -R "$OUT" "$COPY_TO/" && ok "copied to $COPY_TO/$(basename "$OUT")"
  fi
  date -u +%s > "$STATE/collected-at"
  ok "evidence in $OUT"
  v="$(cat "$OUT/evidence/verdict" 2>/dev/null)"
  echo "verdict: ${v:-PENDING}"
  [ "$v" = FAIL ] && exit 1
  exit 0
fi

# ── down ──────────────────────────────────────────────────────────────────────
if [ "$CMD" = down ]; then
  need kubectl; need helm
  owner="$(K get ns "$NAMESPACE" -o jsonpath='{.metadata.labels.soak\.dexaflow\.io/owner}' 2>/dev/null)"
  [ "$owner" = soak-cluster ] || die "namespace $NAMESPACE was not created by this script (or is gone); not touching it"
  collected="$(cat "$STATE/collected-at" 2>/dev/null || echo 0)"
  if [ "$DISCARD" != 1 ] && [ $(( $(date +%s) - collected )) -gt 3600 ]; then
    die "run 'collect' first (the last collect was not in the past hour), or pass --discard-evidence"
  fi
  log "uninstalling $RELEASE and deleting namespace $NAMESPACE (its PVCs go with it)"
  helm --kube-context "$CONTEXT" -n "$NAMESPACE" uninstall "$RELEASE" --wait --timeout 5m || warn "helm uninstall did not finish cleanly"
  K delete clusterrolebinding,clusterrole "soak-driver-$NAMESPACE" --ignore-not-found >/dev/null || warn "the fault ClusterRole is still there"
  K delete mutatingadmissionpolicybinding,mutatingadmissionpolicy "soak-task-pool-$NAMESPACE" --ignore-not-found >/dev/null 2>&1 || warn "the task pool policy is still there"
  K delete ns "$NAMESPACE" --wait=true --timeout=10m || die "namespace $NAMESPACE did not go away"
  left="$(K get pv -o jsonpath="{range .items[?(@.spec.claimRef.namespace=='$NAMESPACE')]}{.metadata.name}{'\n'}{end}" 2>/dev/null)"
  [ -z "$left" ] || warn "persistent volumes still bound to $NAMESPACE: $left"
  ok "torn down"
  exit 0
fi

# ── up ────────────────────────────────────────────────────────────────────────
for c in kubectl helm go openssl python3 curl; do need "$c"; done
DURATION_S="$(duration_seconds "$DURATION")"
[ -n "$DURATION_S" ] || die "--duration must be Nm, Nh or Nd, got '$DURATION'"
[ "$DURATION_S" -ge 1800 ] && [ "$DURATION_S" -le 1209600 ] || die "--duration must be between 30m and 14d"
fault_plan "$FAULTS" >/dev/null || die "bad --faults"
case "$SEED" in none|small|full) ;; *) die "--seed must be none, small or full" ;; esac
case "$RUNTIME_IMAGE" in *@sha256:????????????????????????????????????????????????????????????????) ;; *) die "--runtime-image must be pinned by a full digest" ;; esac
if [ -n "$BUCKET$LOG_BUCKET" ] && [ -z "$GSA" ]; then die "--bucket and --log-bucket need --gsa"; fi
case "$REPLICAS" in 1|2) ;; *) die "--replicas must be 1 or 2" ;; esac
[ "$REPLICAS" = 1 ] || [ -n "$LOG_BUCKET" ] || die "--replicas 2 needs --log-bucket (every replica writes task logs)"
NEEDS="$(plan_needs "$(fault_plan "$FAULTS")")"
if grep -qx pool <<<"$NEEDS" && [ -z "$FAULT_POOL" ]; then die "a node-level fault needs --fault-pool"; fi
if grep -qx zone <<<"$NEEDS" && [ -z "$ZONE_PIN" ]; then die "zoneloss needs --zone-pin, so the datastores and the driver stay up"; fi
if grep -qx leader <<<"$NEEDS" && [ "$REPLICAS" -lt 2 ]; then die "leaderkill and zoneloss need --replicas 2"; fi
if grep -qx pg <<<"$NEEDS" && [ -n "$EXTERNAL_DB" ]; then die "pgpause and pgdown act on the in-namespace Postgres; not with --external-db"; fi
last_min="$(sed -n 's/^minutes //p' <<<"$NEEDS")"
[ "$(( last_min * 60 + 600 ))" -le "$DURATION_S" ] || die "the plan's last fault, at minute $last_min, needs a run of at least $(( last_min + 10 ))m"

RENDER="$STATE/render"; rm -rf "$RENDER"; mkdir -p "$RENDER"

# node_selector_yaml INDENT POOL [ZONE] prints a nodeSelector block, or nothing.
node_selector_yaml() {
  [ -n "$2$3" ] || return 0
  printf '%*snodeSelector:\n' "$1" ''
  [ -n "$2" ] && printf '%*s  soak.dexaflow.io/pool: %s\n' "$1" '' "$2"
  [ -n "${3:-}" ] && printf '%*s  topology.kubernetes.io/zone: %s\n' "$1" '' "$3"
  return 0
}
SC_LINE=""; [ -n "$STORAGE_CLASS" ] && SC_LINE="storageClassName: $STORAGE_CLASS"
KSA_ANNOTATION=""; [ -n "$GSA" ] && KSA_ANNOTATION="iam.gke.io/gcp-service-account: $GSA"

# ── Manifests: quota, datastores, driver. Secrets are created separately and
#    never rendered to disk. ──────────────────────────────────────────────────
cat > "$RENDER/00-guardrails.yaml" <<EOF
apiVersion: v1
kind: ResourceQuota
metadata: {name: soak-ceiling}
spec:
  hard:
    limits.cpu: "$QUOTA_CPU"
    limits.memory: "$QUOTA_MEMORY"
    requests.cpu: "$QUOTA_CPU"
    requests.memory: "$QUOTA_MEMORY"
    pods: "$QUOTA_PODS"
    persistentvolumeclaims: "12"
    requests.storage: "200Gi"
    services.loadbalancers: "0"
    services.nodeports: "0"
---
apiVersion: v1
kind: LimitRange
metadata: {name: soak-defaults}
spec:
  limits:
    - type: Container
      default: {cpu: "500m", memory: "512Mi"}
      defaultRequest: {cpu: "100m", memory: "128Mi"}
EOF

cat > "$RENDER/10-postgres.yaml" <<EOF
apiVersion: v1
kind: Service
metadata: {name: soak-postgres, labels: {soak.dexaflow.io/target: "true"}}
spec:
  selector: {app.kubernetes.io/name: soak-postgres}
  ports: [{name: pg, port: 5432}]
---
apiVersion: apps/v1
kind: StatefulSet
metadata: {name: soak-postgres}
spec:
  serviceName: soak-postgres
  replicas: 1
  selector: {matchLabels: {app.kubernetes.io/name: soak-postgres}}
  template:
    metadata: {labels: {app.kubernetes.io/name: soak-postgres, soak.dexaflow.io/target: "true"}}
    spec:
      # Shared so the faultctl container can freeze every Postgres process at
      # once (pgpause), the way docker pause does on the Lite soak. From inside
      # the Postgres container the postmaster is PID 1 and cannot be stopped.
      shareProcessNamespace: true
$(node_selector_yaml 6 "$CONTROL_POOL" "$ZONE_PIN")
      containers:
        - name: postgres
          image: $PG_IMAGE
          args: ["-c", "max_connections=300", "-c", "shared_buffers=1GB", "-c", "log_autovacuum_min_duration=60s", "-c", "log_min_duration_statement=2000"]
          env:
            - {name: POSTGRES_USER, value: dexaflow}
            - {name: POSTGRES_DB, value: dexaflow}
            - {name: PGDATA, value: /var/lib/postgresql/data/pgdata}
            - name: POSTGRES_PASSWORD
              valueFrom: {secretKeyRef: {name: soak-datastores, key: pgPassword}}
          ports: [{containerPort: 5432}]
          readinessProbe:
            exec: {command: ["pg_isready", "-U", "dexaflow"]}
            periodSeconds: 5
          resources:
            requests: {cpu: "1", memory: 3Gi}
            limits: {cpu: "2", memory: 3Gi}
          volumeMounts:
            - {name: data, mountPath: /var/lib/postgresql/data}
            - {name: shm, mountPath: /dev/shm}
        - name: faultctl
          image: $PG_IMAGE
          command: ["sleep", "infinity"]
          securityContext: {capabilities: {add: ["KILL"]}}
          resources:
            requests: {cpu: 10m, memory: 16Mi}
            limits: {cpu: 100m, memory: 64Mi}
      # The container default /dev/shm is 64 MiB, too small for parallel
      # queries over a 1M-run history ("could not resize shared memory segment").
      volumes:
        - {name: shm, emptyDir: {medium: Memory, sizeLimit: 512Mi}}
  volumeClaimTemplates:
    - metadata: {name: data}
      spec:
        accessModes: [ReadWriteOnce]
        $SC_LINE
        resources: {requests: {storage: $PG_SIZE}}
EOF

cat > "$RENDER/10-datastores.yaml" <<EOF
apiVersion: v1
kind: Service
metadata: {name: soak-redis}
spec:
  selector: {app.kubernetes.io/name: soak-redis}
  ports: [{name: redis, port: 6379}]
---
apiVersion: apps/v1
kind: Deployment
metadata: {name: soak-redis}
spec:
  replicas: 1
  selector: {matchLabels: {app.kubernetes.io/name: soak-redis}}
  template:
    metadata: {labels: {app.kubernetes.io/name: soak-redis}}
    spec:
$(node_selector_yaml 6 "$CONTROL_POOL" "$ZONE_PIN")
      containers:
        - name: redis
          image: $REDIS_IMAGE
          args: ["--maxmemory", "400mb", "--maxmemory-policy", "noeviction", "--save", ""]
          ports: [{containerPort: 6379}]
          resources:
            requests: {cpu: 100m, memory: 512Mi}
            limits: {cpu: 500m, memory: 512Mi}
EOF

cat > "$RENDER/20-driver.yaml" <<EOF
apiVersion: v1
kind: ServiceAccount
metadata:
  name: soak-driver
  annotations: {$KSA_ANNOTATION}
---
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata: {name: soak-driver}
rules:
  - apiGroups: [""]
    resources: [pods]
    verbs: [get, list, delete]
  - apiGroups: [""]
    resources: [pods/exec]
    verbs: [create, get]
  - apiGroups: [apps]
    resources: [statefulsets, statefulsets/scale, deployments]
    verbs: [get, list, patch, update]
  # The resilience faults: the leader is found through the pod proxy, the
  # clock pod is created and deleted, pods are evicted on a drained node, and
  # the bucketdown policy comes and goes.
  - apiGroups: [""]
    resources: [pods/proxy, pods/log]
    verbs: [get]
  - apiGroups: [""]
    resources: [pods]
    verbs: [create, patch]
  - apiGroups: [""]
    resources: [pods/eviction]
    verbs: [create]
  - apiGroups: [networking.k8s.io]
    resources: [networkpolicies]
    verbs: [get, create, patch, delete]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata: {name: soak-driver}
roleRef: {apiGroup: rbac.authorization.k8s.io, kind: Role, name: soak-driver}
subjects: [{kind: ServiceAccount, name: soak-driver}]
---
apiVersion: v1
kind: PersistentVolumeClaim
metadata: {name: soak-evidence}
spec:
  accessModes: [ReadWriteOnce]
  $SC_LINE
  resources: {requests: {storage: $EVIDENCE_SIZE}}
---
apiVersion: v1
kind: Service
metadata: {name: soak-fixture, labels: {soak.dexaflow.io/target: "true"}}
spec:
  selector: {app.kubernetes.io/name: soak-driver}
  ports: [{name: http, port: 18701}]
---
apiVersion: apps/v1
kind: Deployment
metadata: {name: soak-driver}
spec:
  replicas: 1
  strategy: {type: Recreate}
  selector: {matchLabels: {app.kubernetes.io/name: soak-driver}}
  template:
    metadata: {labels: {app.kubernetes.io/name: soak-driver, soak.dexaflow.io/target: "true"}}
    spec:
      serviceAccountName: soak-driver
$(node_selector_yaml 6 "$CONTROL_POOL" "$ZONE_PIN")
      containers:
        - name: driver
          image: $PG_IMAGE
          command: ["bash", "/soak/driver-entry.sh", "run"]
          env:
            - {name: SOAK_NAMESPACE, value: $NAMESPACE}
            - {name: SOAK_RELEASE, value: $RELEASE}
            - name: SOAK_DATABASE_URL
              valueFrom: {secretKeyRef: {name: soak-dexaflow, key: databaseUrl}}
            - name: SOAK_WAREHOUSE_URL
              valueFrom: {secretKeyRef: {name: soak-datastores, key: warehouseUrl}}
            - name: SOAK_ADMIN_URL
              valueFrom: {secretKeyRef: {name: soak-datastores, key: adminUrl, optional: true}}
            - {name: SOAK_PG_IMAGE, value: "$PG_IMAGE"}
          ports: [{containerPort: 18701}]
          resources:
            requests: {cpu: 250m, memory: 512Mi}
            limits: {cpu: "1", memory: 1Gi}
          volumeMounts:
            - {name: evidence, mountPath: /evidence}
            - {name: script, mountPath: /soak}
            # Created after the pod starts (the token needs a running control
            # plane), so optional: the kubelet fills it in once it exists, and
            # the driver waits for it. It never lands in the evidence volume.
            - {name: monitor-token, mountPath: /run/soak-token, readOnly: true}
EOF
if [ -n "$BUCKET" ]; then
  cat >> "$RENDER/20-driver.yaml" <<EOF
        - name: copier
          image: $GCLOUD_IMAGE
          # Every 5 minutes, and once more on the way out, so the bucket never
          # lags the evidence volume by more than one interval.
          command: ["bash", "-c"]
          args:
            - |
              sync() { gcloud storage rsync -r /evidence "gs://$BUCKET/evidence/$NAMESPACE/" --exclude='^bin/' >/dev/null 2>>/evidence/state/copier.err && date -u +%FT%TZ > /evidence/state/copied-at; }
              trap 'sync; exit 0' TERM
              while true; do sync; sleep 300 & wait \$!; done
          resources:
            requests: {cpu: 50m, memory: 256Mi}
            limits: {cpu: 500m, memory: 512Mi}
          volumeMounts: [{name: evidence, mountPath: /evidence}]
EOF
fi
cat >> "$RENDER/20-driver.yaml" <<EOF
      terminationGracePeriodSeconds: 60
      volumes:
        - name: evidence
          persistentVolumeClaim: {claimName: soak-evidence}
        - name: script
          configMap: {name: soak-driver-script}
        - name: monitor-token
          secret: {secretName: soak-monitor-token, optional: true}
EOF

# Node-level faults need nodes, which no Role can grant. The ClusterRole is
# named after the namespace and removed by `down`; the driver itself refuses
# a node outside --fault-pool.
FAULT_RBAC="soak-driver-$NAMESPACE"
if [ -n "$FAULT_POOL" ]; then
  cat > "$RENDER/25-fault-rbac.yaml" <<EOF
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata: {name: $FAULT_RBAC, labels: {soak.dexaflow.io/owner: soak-cluster}}
rules:
  - apiGroups: [""]
    resources: [nodes]
    verbs: [get, list, patch]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRoleBinding
metadata: {name: $FAULT_RBAC, labels: {soak.dexaflow.io/owner: soak-cluster}}
roleRef: {apiGroup: rbac.authorization.k8s.io, kind: ClusterRole, name: $FAULT_RBAC}
subjects: [{kind: ServiceAccount, name: soak-driver, namespace: $NAMESPACE}]
EOF
fi

# ── Helm values ───────────────────────────────────────────────────────────────
{
  cat <<EOF
profile: cluster
taskNamespace: $NAMESPACE
database: {existingSecret: soak-dexaflow}
redis: {existingSecret: soak-dexaflow, requireNoEviction: true}
auth:
  existingSecret: soak-dexaflow
$( [ "$SERVICE_TOKEN" = 1 ] && echo "  serviceTokenExistingSecret: soak-dexaflow" )
$( [ "$WARM_POOLS" = 1 ] && printf '  agentTokenTransport: exchange\n  secretLivenessMode: enforce' )
$( [ "$SERVICE_TOKEN" = 1 ] && printf 'extraEnv:\n  - {name: DEXAFLOW_TENANCY_MODE, value: multi}' )
secretKeyExistingSecret: soak-dexaflow
bootstrap: {existingSecret: soak-dexaflow}
execution:
$( [ "$WARM_POOLS" = 1 ] && printf '  warmPoolsEnabled: true\n  minIdleWorkers: 1\n  workerIdleTtl: 10m' )
  sourceMode:
    enabled: true
    image: "$RUNTIME_IMAGE"
    warmPools: $( [ "$WARM_POOLS" = 1 ] && echo true || echo false )
deploy:
  defaults:
    sourceMode: true
    warmPools: $( [ "$WARM_POOLS" = 1 ] && echo true || echo false )
executor:
  defaults:
    resources: {cpu: "$TASK_CPU", memory: "$TASK_MEMORY"}
resources:
  requests: {cpu: "1", memory: 1Gi}
  limits: {cpu: "2", memory: 2Gi}
taskNetworkPolicy:
  enabled: true
  # The soak's own Postgres and fixture are private addresses; everything
  # else private stays blocked, the way the GKE guide recommends.
  blockPrivateNetworks: true
  extraEgress:
    - to:
        - podSelector: {matchLabels: {soak.dexaflow.io/target: "true"}}
EOF
  if [ -n "$CONTROL_POOL" ]; then
    printf 'nodeSelector:\n  soak.dexaflow.io/pool: %s\n' "$CONTROL_POOL"
  fi
  if [ "$REPLICAS" -gt 1 ]; then
    # The HA shape of examples/values-ha.yaml, with the replicas spread over
    # zones as well as nodes, so a zone loss leaves one up.
    cat <<EOF
replicaCount: $REPLICAS
topologySpreadConstraints:
  - {maxSkew: 1, topologyKey: topology.kubernetes.io/zone, whenUnsatisfiable: ScheduleAnyway}
  - {maxSkew: 1, topologyKey: kubernetes.io/hostname, whenUnsatisfiable: ScheduleAnyway}
podDisruptionBudget: {minAvailable: 1, unhealthyPodEvictionPolicy: AlwaysAllow}
terminationGracePeriodSeconds: 60
deployment: {preStopSleepSeconds: 5}
EOF
  fi
  if [ -n "$STORAGE_CLASS" ] && [ -z "$LOG_BUCKET" ]; then
    printf 'logs:\n  persistence:\n    storageClass: %s\n' "$STORAGE_CLASS"
  fi
  if [ -n "$LOG_BUCKET" ]; then
    printf 'logs:\n  persistence: {enabled: false}\n  sink: {provider: gcs, bucket: %s, prefix: tasklogs/%s}\n' "$LOG_BUCKET" "$NAMESPACE"
    printf 'serviceAccount:\n  annotations: {iam.gke.io/gcp-service-account: %s}\n' "$GSA"
  fi
} > "$RENDER/values.yaml"

materialize_workspace "$RENDER/workspace"
[ -z "$TASK_POOL" ] || task_pool_policy "$NAMESPACE" "$TASK_POOL" > "$RENDER/26-task-pool-policy.yaml"
fault_plan "$FAULTS" > "$RENDER/faults.plan"
ok "rendered manifests, values and workspace in $RENDER"
if [ "$DRY_RUN" = 1 ]; then
  ok "dry run: nothing applied"
  exit 0
fi

# ── Namespace ─────────────────────────────────────────────────────────────────
K version >/dev/null 2>&1 || die "cannot reach context $CONTEXT"
if K get ns "$NAMESPACE" >/dev/null 2>&1; then
  owner="$(K get ns "$NAMESPACE" -o jsonpath='{.metadata.labels.soak\.dexaflow\.io/owner}')"
  [ "$owner" = soak-cluster ] || die "namespace $NAMESPACE exists and was not created by this script"
  # gke-val.sh sql-up creates the drill namespace, with the label, to hold the
  # database secret; anything more in it is an earlier run.
  KN get deploy soak-driver >/dev/null 2>&1 && die "namespace $NAMESPACE already holds a soak; run 'down' first (after 'collect')"
  log "using namespace $NAMESPACE (created for this run by gke-val.sh)"
else
  log "creating namespace $NAMESPACE on $CONTEXT"
  K create ns "$NAMESPACE" >/dev/null || die "creating the namespace"
  K label ns "$NAMESPACE" soak.dexaflow.io/owner=soak-cluster >/dev/null
fi
if [ -n "$EXTERNAL_DB" ]; then
  KN get secret "$EXTERNAL_DB" >/dev/null 2>&1 || die "no secret $EXTERNAL_DB in $NAMESPACE (gke-val.sh sql-up writes it)"
fi

# ── Secrets: generated here, stored only in the cluster and, for the admin
#    password, in a 0600 file of the state directory. Never printed. ──────────
log "generating secrets"
ADMIN_PASS="$(openssl rand -hex 18)"
( umask 077; printf '%s' "$ADMIN_PASS" > "$STATE/admin-password" )
if [ -n "$EXTERNAL_DB" ]; then
  # Read into the shell only, never printed or written to disk.
  sec() { KN get secret "$EXTERNAL_DB" -o jsonpath="{.data.$1}" | base64 -d; }
  PG_HOST="$(sec host)"; PG_USER="$(sec user)"; PG_PASS="$(sec password)"
  [ -n "$PG_HOST" ] && [ -n "$PG_USER" ] && [ -n "$PG_PASS" ] || die "secret $EXTERNAL_DB needs host, user and password"
  PG_SSL="require"
else
  PG_HOST="soak-postgres"; PG_USER="dexaflow"; PG_PASS="$(openssl rand -hex 24)"; PG_SSL="disable"
fi
DB_URL="postgres://${PG_USER}:${PG_PASS}@${PG_HOST}:5432/dexaflow?sslmode=$PG_SSL"
WH_URL="postgres://${PG_USER}:${PG_PASS}@${PG_HOST}:5432/soak_warehouse?sslmode=$PG_SSL"
ADMIN_URL="postgres://${PG_USER}:${PG_PASS}@${PG_HOST}:5432/postgres?sslmode=$PG_SSL"
KN create secret generic soak-datastores \
  --from-literal=pgPassword="$PG_PASS" --from-literal=warehouseUrl="$WH_URL" \
  --from-literal=adminUrl="$ADMIN_URL" >/dev/null || die "secret soak-datastores"
KN create secret generic soak-dexaflow \
  --from-literal=databaseUrl="$DB_URL" \
  --from-literal=redisUrl="redis://soak-redis:6379/0" \
  --from-literal=jwtSecret="$(openssl rand -base64 64 | tr -d '\n')" \
  --from-literal=secretKey="$(openssl rand -hex 32)" \
  --from-literal=bootstrapPassword="$ADMIN_PASS" \
  --from-literal=serviceToken="$(openssl rand -hex 32)" >/dev/null || die "secret soak-dexaflow"
unset PG_PASS DB_URL WH_URL ADMIN_URL

log "applying the quota, the datastores and the driver"
KN apply -f "$RENDER/00-guardrails.yaml" >/dev/null || die "guardrails"
KN create configmap soak-driver-script --from-file=driver-entry.sh="$HERE/driver-entry.sh" \
  --from-file=reports.sql="$HERE/reports.sql" >/dev/null || die "driver script configmap"
[ -n "$EXTERNAL_DB" ] || { KN apply -f "$RENDER/10-postgres.yaml" >/dev/null || die "postgres"; }
KN apply -f "$RENDER/10-datastores.yaml" >/dev/null || die "datastores"
KN apply -f "$RENDER/20-driver.yaml" >/dev/null || die "driver"
if [ -n "$FAULT_POOL" ]; then K apply -f "$RENDER/25-fault-rbac.yaml" >/dev/null || die "fault RBAC"; fi
if [ -n "$TASK_POOL" ]; then
  K apply -f "$RENDER/26-task-pool-policy.yaml" >/dev/null || die "task pool policy (needs admissionregistration.k8s.io/v1 MutatingAdmissionPolicy)"
  # Prove it before any task runs: a server-side dry run of a labelled pod
  # must come back with the selector (the binding can take a few seconds).
  for _ in $(seq 1 12); do
    got="$(KN run soak-policy-probe --image=busybox --restart=Never --labels=leoflow.io/tenant-id=probe \
      --dry-run=server -o jsonpath='{.spec.nodeSelector.soak\.dexaflow\.io/pool}' 2>"$STATE/policy-probe.err")"
    [ "$got" = "$TASK_POOL" ] && break
    sleep 5
  done
  [ "$got" = "$TASK_POOL" ] || die "the task pool policy does not place pods on $TASK_POOL (got '$got'): $(tail -3 "$STATE/policy-probe.err")"
  ok "task pods go to pool $TASK_POOL (admission policy)"
fi
if [ -z "$EXTERNAL_DB" ]; then
  KN rollout status statefulset/soak-postgres --timeout=10m || die "Postgres did not become ready"
  KN exec soak-postgres-0 -c postgres -- psql -U dexaflow -d dexaflow -qc 'CREATE DATABASE soak_warehouse' >/dev/null \
    || die "creating soak_warehouse"
fi
KN rollout status deployment/soak-redis --timeout=5m || die "Redis did not become ready"
ok "datastores ready"

# ── Binaries for the driver, built for the node architecture ─────────────────
ARCH="$(K get nodes -o jsonpath='{.items[0].status.nodeInfo.architecture}')"
[ -n "$ARCH" ] || die "cannot read the node architecture"
BIN="$STATE/bin-linux-$ARCH"; mkdir -p "$BIN"
log "building the monitor, the fixture and the seeder for linux/$ARCH"
( cd "$ROOT" && CGO_ENABLED=0 GOOS=linux GOARCH="$ARCH" go build -o "$BIN/soak-monitor" ./test/soak/monitor \
  && CGO_ENABLED=0 GOOS=linux GOARCH="$ARCH" go build -o "$BIN/soak-fixture" ./test/soak/fixture \
  && CGO_ENABLED=0 GOOS=linux GOARCH="$ARCH" go build -o "$BIN/query-plans" ./test/load/query_plans ) \
  || die "building the driver binaries"
KVER="$(K version -o json 2>/dev/null | python3 -c 'import json,sys; v=json.load(sys.stdin)["serverVersion"]["gitVersion"]; print(v.split("+")[0].split("-")[0])')"
[ -n "$KVER" ] || die "cannot read the cluster version"
if [ ! -x "$BIN/kubectl-$KVER" ]; then
  log "fetching kubectl $KVER for linux/$ARCH (checksum verified)"
  curl -fsSL -o "$BIN/kubectl-$KVER" "https://dl.k8s.io/release/$KVER/bin/linux/$ARCH/kubectl" || die "downloading kubectl"
  want="$(curl -fsSL "https://dl.k8s.io/release/$KVER/bin/linux/$ARCH/kubectl.sha256")"
  got="$(openssl dgst -sha256 -r "$BIN/kubectl-$KVER" | cut -d' ' -f1)"
  [ -n "$want" ] && [ "$want" = "$got" ] || { rm -f "$BIN/kubectl-$KVER"; die "kubectl checksum mismatch"; }
  chmod +x "$BIN/kubectl-$KVER"
fi
cp "$BIN/kubectl-$KVER" "$BIN/kubectl"

KN rollout status deployment/soak-driver --timeout=10m || die "the driver pod did not start"
DRIVER="$(driver_pod)"; [ -n "$DRIVER" ] || die "no running driver pod"
# dbq SQL runs one statement on the metadatabase from the driver pod, which
# reaches it whether it is in the namespace or external.
dbq() { KN exec "$DRIVER" -c driver -- bash -c 'psql "$SOAK_DATABASE_URL" -v ON_ERROR_STOP=1 -qc "$1"' _ "$1"; }
if [ -n "$EXTERNAL_DB" ]; then
  for db in dexaflow soak_warehouse; do
    # shellcheck disable=SC2016
    KN exec "$DRIVER" -c driver -- bash -c '
      psql "$SOAK_ADMIN_URL" -qtAc "SELECT 1 FROM pg_database WHERE datname = '"'"'$1'"'"'" | grep -q 1 \
        || psql "$SOAK_ADMIN_URL" -v ON_ERROR_STOP=1 -qc "CREATE DATABASE $1"' _ "$db" >/dev/null \
      || die "creating database $db on the external Postgres"
  done
  ok "databases dexaflow and soak_warehouse on the external Postgres"
fi
log "copying binaries and queries into the evidence volume"
tar -C "$BIN" -cf - soak-monitor soak-fixture query-plans kubectl \
  | KN exec -i "$DRIVER" -c driver -- sh -c 'mkdir -p /evidence/bin && tar -C /evidence/bin -xf -' || die "copying binaries"
tar -C "$ROOT/internal/storage" -cf - queries \
  | KN exec -i "$DRIVER" -c driver -- sh -c 'tar -C /evidence/bin -xf -' || die "copying queries"
for _ in $(seq 1 60); do
  KN exec "$DRIVER" -c driver -- bash -c 'exec 3<>/dev/tcp/127.0.0.1/18701' >/dev/null 2>&1 && break
  sleep 2
done
KN exec "$DRIVER" -c driver -- bash -c 'exec 3<>/dev/tcp/127.0.0.1/18701' >/dev/null 2>&1 || die "the fixture did not start in the driver pod"
ok "fixture listening"

# ── Control plane ─────────────────────────────────────────────────────────────
log "installing the chart $CHART_VERSION"
helm --kube-context "$CONTEXT" -n "$NAMESPACE" upgrade --install "$RELEASE" "$CHART" \
  --version "$CHART_VERSION" -f "$RENDER/values.yaml" --wait --timeout 15m > "$STATE/helm-install.log" 2>&1 \
  || { tail -30 "$STATE/helm-install.log"; die "helm install failed"; }
DEPLOY="$(KN get deploy -l "app.kubernetes.io/instance=$RELEASE" -o jsonpath='{.items[0].metadata.name}')"
[ -n "$DEPLOY" ] || die "cannot find the control-plane Deployment"
ok "control plane $DEPLOY ready"

# ── History: 1M runs seeded with the control plane stopped, then paused, so
#    the scheduler never acts on synthetic DAGs. ─────────────────────────────
case "$SEED" in
  full)  SEED_FLAGS="--dags 1000 --runs-per-dag 1000 --tasks-per-run 5 --audit 1000000" ;;
  small) SEED_FLAGS="--dags 100 --runs-per-dag 100 --tasks-per-run 5 --audit 10000" ;;
  none)  SEED_FLAGS="" ;;
esac
if [ -n "$SEED_FLAGS" ]; then
  log "seeding history ($SEED) with the control plane scaled to 0; full takes 20 to 40 minutes"
  KN scale "deploy/$DEPLOY" --replicas=0 >/dev/null && KN rollout status "deploy/$DEPLOY" --timeout=5m >/dev/null
  # In the pod, detached, so a dropped exec does not kill the seed.
  KN exec "$DRIVER" -c driver -- bash -c "cd /evidence/bin && nohup ./query-plans --db \"\$SOAK_DATABASE_URL\" --queries /evidence/bin/queries --reseed $SEED_FLAGS --staging 0 --running-every 100000000 --repeat 3 > /evidence/query-plans.md 2> /evidence/query-plans.log; echo \$? > /evidence/query-plans.exit" >/dev/null 2>&1 &
  for _ in $(seq 1 360); do
    sleep 20
    st="$(KN exec "$DRIVER" -c driver -- cat /evidence/query-plans.exit 2>/dev/null)"
    [ -n "$st" ] && break
  done
  [ "${st:-}" = 0 ] || { KN exec "$DRIVER" -c driver -- tail -20 /evidence/query-plans.log; die "seeding did not finish (exit ${st:-timeout})"; }
  dbq "UPDATE dags SET is_paused = true WHERE tenant_id = (SELECT id FROM tenants WHERE name = 'load-query-plans')" >/dev/null \
    || die "pausing the seeded DAGs"
  dbq "VACUUM ANALYZE" >/dev/null || warn "VACUUM ANALYZE failed"
  KN scale "deploy/$DEPLOY" --replicas="$REPLICAS" >/dev/null
  KN rollout status "deploy/$DEPLOY" --timeout=10m || die "the control plane did not come back after seeding"
  ok "history seeded and paused; query plans at this scale in /evidence/query-plans.md"
fi

# ── Register: login, a read token for the monitor, connections, the DAGs ────
PF_PORT=$((20000 + RANDOM % 20000))
KN port-forward "svc/$DEPLOY" "$PF_PORT:8080" > "$STATE/port-forward.log" 2>&1 &
PF_PID=$!
trap 'kill $PF_PID 2>/dev/null' EXIT
API="http://127.0.0.1:$PF_PORT"
for _ in $(seq 1 30); do curl -fsS "$API/readyz" >/dev/null 2>&1 && break; sleep 1; done
curl -fsS "$API/readyz" >/dev/null 2>&1 || die "port-forward to $DEPLOY did not answer"

CLI="$STATE/bin-host/dexaflow"; mkdir -p "$(dirname "$CLI")"
if [ -n "$CLI_REF" ]; then
  # The DAGs of an upgrade test are registered as that release's users did,
  # with its own CLI.
  src="$STATE/cli-src"; rm -rf "$src"
  git -C "$ROOT" fetch -q origin "refs/tags/$CLI_REF:refs/tags/$CLI_REF" 2>/dev/null || true
  git -C "$ROOT" worktree add -q --detach "$src" "$CLI_REF" || die "checking out $CLI_REF"
  ( cd "$src" && go build -o "$CLI" ./cmd/dexaflow ) || die "building the CLI of $CLI_REF"
  git -C "$ROOT" worktree remove --force "$src" >/dev/null 2>&1
else
  ( cd "$ROOT" && go build -o "$CLI" ./cmd/dexaflow ) || die "building the CLI"
fi
export HOME_SOAK="$STATE/cli-home"; mkdir -p "$HOME_SOAK"
dx() { HOME="$HOME_SOAK" "$CLI" "$@"; }
dx auth login --server "$API" --username admin@dexaflow.local --password-stdin < "$STATE/admin-password" >/dev/null \
  || die "login as the bootstrap admin"
TOKEN="$(dx auth create-token --server "$API" --scope read --ttl 30d --name soak-monitor 2>/dev/null | tail -n 1)"
[ -n "$TOKEN" ] || die "creating the monitor's read token"
KN create secret generic soak-monitor-token --from-literal=token="$TOKEN" >/dev/null || die "secret soak-monitor-token"
unset TOKEN

WH_PASS="$(KN get secret soak-datastores -o jsonpath='{.data.pgPassword}' | base64 -d)"
WH_HOST="soak-postgres.$NAMESPACE.svc.cluster.local"; WH_USER=dexaflow
if [ -n "$EXTERNAL_DB" ]; then
  WH_HOST="$(KN get secret "$EXTERNAL_DB" -o jsonpath='{.data.host}' | base64 -d)"
  WH_USER="$(KN get secret "$EXTERNAL_DB" -o jsonpath='{.data.user}' | base64 -d)"
fi
dx connections set soak_http --server "$API" --conn-type http --host "soak-fixture.$NAMESPACE.svc.cluster.local" \
  --port 18701 --schema http >/dev/null || die "connection soak_http"
printf '%s' "$WH_PASS" | dx connections set soak_pg --server "$API" --conn-type postgres \
  --host "$WH_HOST" --port 5432 --login "$WH_USER" --password-stdin \
  --schema soak_warehouse >/dev/null || die "connection soak_pg"
unset WH_PASS
ok "soak_http and soak_pg registered"

# A project with `connectors` (the airflow_operator DAGs) cannot go through
# `dexaflow deploy` in source mode: deploy refuses `connectors` as a build
# input, and without them compile refuses the operators as uninstalled
# providers, although the data runtime image carries them. Those go through
# the documented by-hand route instead: compile against the runtime image,
# push, unpause. The route each DAG took is recorded with the evidence.
# soak_token is hourly with a 40 minute body and max_active_runs=1, and a
# fresh deploy creates the slot just due at once. Deployed after :48, that
# first run is still active at the next hour and pushes it more than the
# monitor's half-period budget late: a start-up artefact, not a scheduler
# fault. Waiting for the hour avoids it.
min="$(date -u +%M)"; min="${min#0}"
if [ "$min" -ge 48 ]; then
  wait_s=$(( (61 - min) * 60 ))
  log "waiting ${wait_s}s for the hour, so soak_token's first run does not delay its second"
  sleep "$wait_s"
fi

log "deploying the seven DAGs in source mode"
: > "$STATE/deploy-routes.txt"
for d in "$RENDER/workspace"/*/; do
  name="$(basename "$d")"
  if grep -q '^connectors:' "$d/dexaflow.yaml"; then
    ( cd "$d" && dx compile --image "$RUNTIME_IMAGE" --output dag.json \
      && dx push dag.json --server "$API" && dx admin dags unpause "$name" --server "$API" ) > "$STATE/deploy-$name.log" 2>&1 \
      || { tail -20 "$STATE/deploy-$name.log"; die "registering $name"; }
    echo "$name compile+push (connectors)" >> "$STATE/deploy-routes.txt"
  else
    ( cd "$d" && dx deploy --server "$API" --yes --active > "$STATE/deploy-$name.log" 2>&1 ) \
      || { tail -20 "$STATE/deploy-$name.log"; die "deploying $name"; }
    grep -q "source mode" "$STATE/deploy-$name.log" || die "$name did not deploy in source mode; see $STATE/deploy-$name.log"
    echo "$name deploy" >> "$STATE/deploy-routes.txt"
  fi
  ok "$name"
done
KN exec -i "$DRIVER" -c driver -- sh -c 'cat > /evidence/deploy-routes.txt' < "$STATE/deploy-routes.txt" || true

# ── Hand the run to the driver ────────────────────────────────────────────────
# The addresses the control plane keeps during a bucketdown fault besides the
# private ranges: the API server's endpoints and an external database.
EGRESS_KEEP="$(K -n default get endpoints kubernetes -o jsonpath='{range .subsets[*].addresses[*]}{.ip}/32,{end}' 2>/dev/null)"
if [ -n "$EXTERNAL_DB" ]; then
  EGRESS_KEEP="${EGRESS_KEEP}$(KN get secret "$EXTERNAL_DB" -o jsonpath='{.data.host}' | base64 -d)/32,"
fi
EGRESS_KEEP="${EGRESS_KEEP%,}"
START="$(date -u +%s)"
{
  echo "SOAK_START=$START"
  echo "SOAK_END=$((START + DURATION_S))"
  echo "SOAK_LABEL=$LABEL"
  echo "SOAK_DEPLOY=$DEPLOY"
  echo "SOAK_FAULTS='$(tr '\n' ' ' < "$RENDER/faults.plan")'"
  echo "SOAK_CHART_VERSION=$CHART_VERSION"
  echo "SOAK_RUNTIME_IMAGE=$RUNTIME_IMAGE"
  echo "SOAK_REPLICAS=$REPLICAS"
  echo "SOAK_FAULT_POOL=$FAULT_POOL"
  echo "SOAK_ZONE_PIN=$ZONE_PIN"
  echo "SOAK_EGRESS_KEEP=$EGRESS_KEEP"
  echo "SOAK_WARM_POOLS=$WARM_POOLS"
} > "$STATE/run.env"
KN exec -i "$DRIVER" -c driver -- sh -c 'cat > /evidence/run.env.tmp && mv /evidence/run.env.tmp /evidence/run.env' < "$STATE/run.env" \
  || die "handing the run to the driver"
ok "soak started: $DURATION, ends $(date -u -r "$((START + DURATION_S))" +%FT%TZ 2>/dev/null || date -u -d "@$((START + DURATION_S))" +%FT%TZ)"
echo
echo "  status:  bash test/soak/cluster/soak-cluster.sh status  --context $CONTEXT --namespace $NAMESPACE"
echo "  collect: bash test/soak/cluster/soak-cluster.sh collect --context $CONTEXT --namespace $NAMESPACE"
echo "  down:    bash test/soak/cluster/soak-cluster.sh down    --context $CONTEXT --namespace $NAMESPACE"
echo "  admin password (UI): $STATE/admin-password"
exit 0
