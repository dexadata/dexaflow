#!/usr/bin/env bash
#
# noisy-tenant.sh: Load Experiment 10 (#2313) on a cluster-soak install.
#
#   bash test/soak/cluster/noisy-tenant.sh --context C --namespace dexaflow-load-cold \
#     [--noisy-slots 32] [--fanout 5000] [--baseline 10m] [--noise 30m] [--max-shift 2s]
#
# Against a namespace that soak-cluster.sh `up --service-token` installed, while
# its soak DAGs run in the default tenant:
#   1. creates the tenants `quiet` and `noisy` through the operator service API,
#      the noisy one with --noisy-slots pool slots;
#   2. gives each an admin with the bootstrap admin's password (the service API
#      links only issuer users; a password admin of a new tenant is written
#      to the database, the one step here that is not the product's own path);
#   3. signs in to each tenant and deploys quiet_cron five times
#      (quiet_cron_1 to quiet_cron_5, every minute) to quiet and noisy_fanout
#      to noisy, in source mode;
#   4. after 5 minutes of quiet runs, runs test/load/noisy_tenant in the driver
#      pod: a baseline window, then --fanout sleepers in the noisy tenant and a
#      noise window, comparing the quiet tenant's creation and start delays.
# The result and the tool's own output land in /evidence/noisy/ of the driver
# pod, and so in the bucket with the rest of the run.
#
# The session tokens last an hour, so baseline plus noise plus 2 minutes must
# stay under 55 minutes. Nothing secret is printed or written to the evidence.
#
# Exit codes: 0 the quiet tenant's p99 did not move by more than --max-shift;
# 1 it did, or a quiet run never started; 2 the experiment could not run.
set -uo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
CONTEXT=""
NAMESPACE=""
RELEASE="dexaflow"
NOISY_SLOTS=32
FANOUT=5000
BASELINE="10m"
NOISE="30m"
MAX_SHIFT="2s"
STATE_ROOT="${SOAK_CLUSTER_STATE:-$HOME/.dexaflow-soak-cluster}"

log()  { printf '\033[1;34m==>\033[0m %s\n' "$*"; }
ok()   { printf '\033[1;32m ok\033[0m %s\n' "$*"; }
die()  { printf '\033[1;31merror\033[0m %s\n' "$*" >&2; exit 2; }

while [ $# -gt 0 ]; do
  case "$1" in
    --context) CONTEXT="${2:?}"; shift 2 ;;
    --namespace) NAMESPACE="${2:?}"; shift 2 ;;
    --release) RELEASE="${2:?}"; shift 2 ;;
    --noisy-slots) NOISY_SLOTS="${2:?}"; shift 2 ;;
    --fanout) FANOUT="${2:?}"; shift 2 ;;
    --baseline) BASELINE="${2:?}"; shift 2 ;;
    --noise) NOISE="${2:?}"; shift 2 ;;
    --max-shift) MAX_SHIFT="${2:?}"; shift 2 ;;
    -h|--help) sed -n '2,/^set -uo/p' "$0" | sed '$d; s/^# \{0,1\}//'; exit 0 ;;
    *) die "unknown flag: $1" ;;
  esac
done
case "$CONTEXT" in ""|*showcase*) die "pass --context of the validation cluster (never the showcase)" ;; esac
[ -n "$NAMESPACE" ] || die "--namespace is required"
for n in "$NOISY_SLOTS" "$FANOUT"; do case "$n" in ''|*[!0-9]*) die "--noisy-slots and --fanout are numbers" ;; esac; done
mins() { case "$1" in *m) echo "${1%m}" ;; *h) echo $(( ${1%h} * 60 )) ;; *) echo 999 ;; esac; }
[ $(( $(mins "$BASELINE") + $(mins "$NOISE") + 2 )) -le 55 ] || die "baseline + noise + 2m must fit in the 55 minutes a session token lasts"
for c in kubectl curl go python3; do command -v "$c" >/dev/null || die "$c is required"; done

STATE="$STATE_ROOT/${CONTEXT//[^A-Za-z0-9_.-]/_}__$NAMESPACE"
[ -s "$STATE/admin-password" ] || die "no admin password in $STATE (was the namespace made by soak-cluster.sh up?)"
KN() { kubectl --context "$CONTEXT" -n "$NAMESPACE" "$@"; }
DRIVER="$(KN get pods -l app.kubernetes.io/name=soak-driver --field-selector=status.phase=Running -o jsonpath='{.items[0].metadata.name}')"
[ -n "$DRIVER" ] || die "no running driver pod in $NAMESPACE"
DEPLOY="$(KN get deploy -l "app.kubernetes.io/instance=$RELEASE" -o jsonpath='{.items[0].metadata.name}')"
[ -n "$DEPLOY" ] || die "no control-plane Deployment"
KN get secret soak-dexaflow -o jsonpath='{.data.serviceToken}' | grep -q . || die "no serviceToken in soak-dexaflow"
sql() { KN exec "$DRIVER" -c driver -- bash -c 'psql "$SOAK_DATABASE_URL" -qtAX -v ON_ERROR_STOP=1 -c "$1"' _ "$1"; }

PF_PORT=$((20000 + RANDOM % 20000))
KN port-forward "svc/$DEPLOY" "$PF_PORT:8080" >/dev/null 2>&1 &
PF=$!
trap 'kill $PF 2>/dev/null' EXIT
API="http://127.0.0.1:$PF_PORT"
for _ in $(seq 1 20); do curl -fsS "$API/readyz" >/dev/null 2>&1 && break; sleep 1; done
curl -fsS "$API/readyz" >/dev/null 2>&1 || die "port-forward to $DEPLOY did not answer"

log "tenants quiet and noisy (noisy with $NOISY_SLOTS pool slots)"
for t in quiet noisy; do
  slots=16; [ "$t" = noisy ] && slots="$NOISY_SLOTS"
  # The token goes to curl as a config line on stdin, never on a command line.
  code="$(KN get secret soak-dexaflow -o jsonpath='{.data.serviceToken}' | base64 -d \
    | sed 's/.*/header = "Authorization: Bearer &"/' \
    | curl -s --config - -o /dev/null -w '%{http_code}' -X PUT "$API/api/v2/service/tenants/$t" \
      -H 'Content-Type: application/json' -d "{\"display_name\": \"load $t\", \"default_pool_slots\": $slots}")"
  case "$code" in 200|201) ok "tenant $t ($code)" ;; *) die "PUT tenant $t answered $code" ;; esac
done

log "an admin in each tenant, with the bootstrap admin's password"
for t in quiet noisy; do
  sql "INSERT INTO users (tenant_id, email, password_hash)
       SELECT nt.id, 'admin@$t.local', u.password_hash FROM users u
       JOIN tenants dt ON dt.id = u.tenant_id AND dt.name = 'default'
       CROSS JOIN tenants nt WHERE nt.name = '$t' AND u.email = 'admin@dexaflow.local'
       ON CONFLICT (tenant_id, email) DO NOTHING;
       INSERT INTO user_roles (user_id, role_id)
       SELECT u.id, r.id FROM users u JOIN tenants nt ON nt.id = u.tenant_id AND nt.name = '$t'
       JOIN roles r ON r.tenant_id = nt.id AND r.name = 'admin' WHERE u.email = 'admin@$t.local'
       ON CONFLICT DO NOTHING" >/dev/null || die "creating the admin of $t"
done

# session TENANT prints a session token for that tenant's admin.
session() {
  python3 -c 'import json,sys; print(json.dumps({"username": sys.argv[1], "password": open(sys.argv[2]).read(), "tenant": sys.argv[3]}))' \
    "admin@$1.local" "$STATE/admin-password" "$1" \
    | curl -fsS -X POST "$API/auth/token" -H 'Content-Type: application/json' -d @- \
    | python3 -c 'import json,sys; print(json.load(sys.stdin)["access_token"])'
}
QUIET_JWT="$(session quiet)" && [ -n "$QUIET_JWT" ] || die "signing in to quiet"
NOISY_JWT="$(session noisy)" && [ -n "$NOISY_JWT" ] || die "signing in to noisy"
ok "signed in to both tenants"

CLI="$STATE/bin-host/dexaflow"
[ -x "$CLI" ] || ( cd "$ROOT" && go build -o "$CLI" ./cmd/dexaflow ) || die "building the CLI"
WS="$STATE/noisy-workspace"; rm -rf "$WS"; mkdir -p "$WS"
QUIET_DAGS=""
for i in 1 2 3 4 5; do
  d="$WS/quiet_cron_$i"; cp -R "$ROOT/test/load/noisy_tenant/dags/quiet_cron" "$d"
  sed -i.bak "s/quiet_cron/quiet_cron_$i/g" "$d/dag.py" "$d/dexaflow.yaml" && rm -f "$d"/*.bak
  QUIET_DAGS="${QUIET_DAGS:+$QUIET_DAGS,}quiet_cron_$i"
done
cp -R "$ROOT/test/load/noisy_tenant/dags/noisy_fanout" "$WS/noisy_fanout"
deploy() { # dir token
  ( cd "$1" && LEOFLOW_TOKEN="$2" HOME="$STATE/cli-home" "$CLI" deploy --server "$API" --yes --active ) > "$1.deploy.log" 2>&1 \
    || { tail -20 "$1.deploy.log"; die "deploying $(basename "$1")"; }
}
log "deploying quiet_cron_1..5 to quiet and noisy_fanout to noisy"
for i in 1 2 3 4 5; do deploy "$WS/quiet_cron_$i" "$QUIET_JWT"; done
deploy "$WS/noisy_fanout" "$NOISY_JWT"
ok "deployed"

ARCH="$(kubectl --context "$CONTEXT" get nodes -o jsonpath='{.items[0].status.nodeInfo.architecture}')"
( cd "$ROOT" && CGO_ENABLED=0 GOOS=linux GOARCH="$ARCH" go build -o "$STATE/noisy_tenant" ./test/load/noisy_tenant ) || die "building noisy_tenant"
KN exec -i "$DRIVER" -c driver -- sh -c 'cat > /evidence/bin/noisy_tenant && chmod +x /evidence/bin/noisy_tenant' < "$STATE/noisy_tenant" || die "copying noisy_tenant"
# The tokens reach the pod on stdin into a 0600 file outside the evidence.
printf 'QUIET_TOKEN=%s\nNOISY_TOKEN=%s\nNOISY_FANOUT=%s\n' "$QUIET_JWT" "$NOISY_JWT" "$FANOUT" \
  | KN exec -i "$DRIVER" -c driver -- sh -c 'umask 077; cat > /tmp/noisy.env' || die "handing the tokens over"
unset QUIET_JWT NOISY_JWT

log "letting the quiet DAGs run 5 minutes before the baseline"
sleep 300
log "running the experiment in the driver pod: baseline $BASELINE, noise $NOISE"
# shellcheck disable=SC2016
KN exec "$DRIVER" -c driver -- bash -c '
  mkdir -p /evidence/noisy; set -a; . /tmp/noisy.env; set +a
  nohup /evidence/bin/noisy_tenant --url "http://'"$DEPLOY"':8080" --quiet-dags '"$QUIET_DAGS"' \
    --noisy-dag noisy_fanout --noisy-runs 1 --baseline '"$BASELINE"' --noise '"$NOISE"' --max-shift '"$MAX_SHIFT"' \
    > /evidence/noisy/result.txt 2> /evidence/noisy/noisy_tenant.log; echo $? > /evidence/noisy/exit; rm -f /tmp/noisy.env' >/dev/null 2>&1 &
total=$(( ($(mins "$BASELINE") + $(mins "$NOISE") + 4) * 60 ))
log "waiting about $((total / 60)) minutes"
sleep "$total"
for _ in $(seq 1 60); do
  st="$(KN exec "$DRIVER" -c driver -- cat /evidence/noisy/exit 2>/dev/null)"
  [ -n "$st" ] && break
  sleep 30
done
KN exec "$DRIVER" -c driver -- cat /evidence/noisy/result.txt
case "${st:-}" in
  0) ok "the quiet tenant's schedule did not move"; exit 0 ;;
  1) echo "FAIL: see /evidence/noisy/result.txt"; exit 1 ;;
  *) die "the experiment did not finish (exit ${st:-none}); see /evidence/noisy/noisy_tenant.log" ;;
esac
