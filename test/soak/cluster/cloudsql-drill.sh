#!/usr/bin/env bash
#
# cloudsql-drill.sh: the managed Postgres failover and point-in-time restore
# drill (#2310), against a soak-cluster.sh run whose metadatabase is the Cloud
# SQL instance of gke-val.sh (`up --external-db cloudsql`).
#
#   bash test/soak/cluster/cloudsql-drill.sh failover --project P --context C [--namespace dexaflow-drill]
#   bash test/soak/cluster/cloudsql-drill.sh pitr     --project P --context C [--namespace dexaflow-drill] [--lead 10]
#
# failover: declares a window in the run's evidence, forces the failover with
# gke-val.sh sql-failover while a probe in the driver pod connects every
# second, and records how long the database refused connections and how long
# until a scheduler led again. Run it inside the soak run, so the monitor
# judges the minutes around it.
#
# pitr: after the run has ended. Records the state, waits --lead minutes,
# makes a deliberate bad change (deletes every run of soak_chain and the
# soak_http connection), stops the control plane, clones the instance to the
# point --lead minutes before the change (gke-val.sh sql-pitr), repoints the
# release at the clone, starts it again and checks:
#   * the schema is the one the control plane had, not dirty, and it serves;
#   * the API answers for the tenant with the restored rows (the tenant id
#     cache is rebuilt, not stale);
#   * soak_chain's history and soak_http are back;
#   * after 15 minutes, no scheduled slot has two runs (no run replayed; the
#     seeded history is left out).
# The recovery time is from the bad change to a ticking leader on the clone.
# Everything lands in /evidence/drill/ of the driver pod, and in the bucket
# with the rest of the run.
#
# Exit codes: 0 every check passed; 1 a check failed; 2 the drill could not run.
set -uo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
HERE="$ROOT/test/soak/cluster"
PROJECT=""
CONTEXT=""
NAMESPACE="dexaflow-drill"
RELEASE="dexaflow"
LEAD=10
REPLICAS=2

log()  { printf '\033[1;34m==>\033[0m %s\n' "$*"; }
ok()   { printf '\033[1;32m ok\033[0m %s\n' "$*"; }
bad()  { printf '\033[1;31mFAIL\033[0m %s\n' "$*"; FAILED=1; }
die()  { printf '\033[1;31merror\033[0m %s\n' "$*" >&2; exit 2; }
FAILED=0

CMD="${1:-}"; [ $# -gt 0 ] && shift
while [ $# -gt 0 ]; do
  case "$1" in
    --project) PROJECT="${2:?}"; shift 2 ;;
    --context) CONTEXT="${2:?}"; shift 2 ;;
    --namespace) NAMESPACE="${2:?}"; shift 2 ;;
    --release) RELEASE="${2:?}"; shift 2 ;;
    --lead) LEAD="${2:?}"; shift 2 ;;
    -h|--help) sed -n '2,/^set -uo/p' "$0" | sed '$d; s/^# \{0,1\}//'; exit 0 ;;
    *) die "unknown flag: $1" ;;
  esac
done
case "$CMD" in failover|pitr) ;; *) die "usage: cloudsql-drill.sh failover|pitr --project P --context C" ;; esac
[ -n "$PROJECT" ] || die "--project is required"
case "$CONTEXT" in ""|*showcase*) die "pass --context of the validation cluster (never the showcase)" ;; esac
case "$LEAD" in ''|*[!0-9]*) die "--lead is minutes" ;; esac
for c in kubectl gcloud curl python3; do command -v "$c" >/dev/null || die "$c is required"; done

KN() { kubectl --context "$CONTEXT" -n "$NAMESPACE" "$@"; }
GV() { bash "$HERE/gke-val.sh" "$@" --project "$PROJECT" --namespace "$NAMESPACE"; }
driver() { KN get pods -l app.kubernetes.io/name=soak-driver --field-selector=status.phase=Running -o jsonpath='{.items[0].metadata.name}'; }
DRIVER="$(driver)"; [ -n "$DRIVER" ] || die "no running driver pod in $NAMESPACE"
dx() { KN exec "$DRIVER" -c driver -- "$@"; }
# sql QUERY prints the unaligned result of one query on the metadatabase.
sql() { dx bash -c 'psql "$SOAK_DATABASE_URL" -qtAX -v ON_ERROR_STOP=1 -c "$1"' _ "$1"; }
iso() { date -u -d "@$1" +%FT%TZ 2>/dev/null || date -u -r "$1" +%FT%TZ; }
now() { date -u +%s; }
DEPLOY="$(KN get deploy -l "app.kubernetes.io/instance=$RELEASE" -o jsonpath='{.items[0].metadata.name}')"
[ -n "$DEPLOY" ] || die "no control-plane Deployment for release $RELEASE"
dx mkdir -p /evidence/drill
# -i: without it kubectl exec gives the pod no stdin and the record stays empty.
record() { KN exec -i "$DRIVER" -c driver -- sh -c 'cat >> /evidence/drill/'"$1"; }

# wait_leader SECONDS prints the seconds until a leader ticks, or -1.
wait_leader() {
  local t0; t0="$(now)"
  while [ $(( $(now) - t0 )) -lt "$1" ]; do
    [ -n "$(dx bash /soak/driver-entry.sh leader 2>/dev/null)" ] && { echo $(( $(now) - t0 )); return 0; }
    sleep 2
  done
  echo -1; return 1
}

# ── failover ──────────────────────────────────────────────────────────────────
if [ "$CMD" = failover ]; then
  t0="$(now)"
  dx bash /soak/driver-entry.sh declare sqlfailover "$t0" "$((t0 + 600))" "Cloud SQL failover forced (gke-val.sh sql-failover)"
  # In the pod and detached, so a dropped exec does not end the probe.
  dx bash -c 'nohup bash /soak/driver-entry.sh probe 600 /evidence/drill/failover-probe.log >/dev/null 2>&1 &'
  sleep 5
  log "forcing the failover"
  GV sql-failover 2>&1 | tee -a /dev/stderr | record failover-operation.log
  took="$(wait_leader 600)"
  log "waiting for the probe to finish its 10 minutes"
  until dx grep -q "done" /evidence/drill/failover-probe.log 2>/dev/null; do sleep 15; done
  probe="$(dx cat /evidence/drill/failover-probe.log)"
  down_at="$(awk '$2 == "down" { print $1; exit }' <<<"$probe")"
  up_at="$(awk -v d="${down_at:-0}" '$2 == "up" && $1 > d { print $1; exit }' <<<"$probe")"
  if [ -n "$down_at" ] && [ -n "$up_at" ]; then outage=$((up_at - down_at)); else outage=0; fi
  t1="$(now)"
  detail="database refused connections for ${outage}s (probe every 1 s); a leader ticked ${took}s after the failover returned"
  dx bash /soak/driver-entry.sh recovered sqlfailover "$t0" "$t1" "$detail"
  printf 'failover at %s: %s\n' "$(iso "$t0")" "$detail" | record summary.txt
  ok "$detail"
  [ "$took" -ge 0 ] || bad "no leader within 10 minutes of the failover"
  exit "$FAILED"
fi

# ── pitr ──────────────────────────────────────────────────────────────────────
dx test -f /evidence/state/done || die "the soak run is still going; the PITR drill runs after its end"
log "recording the state before the drill"
schema_before="$(sql "SELECT version || ' ' || dirty FROM schema_migrations")"
chain_t0="$(sql "SELECT count(*) FROM dag_runs r JOIN dags d ON d.id = r.dag_id WHERE d.dag_id = 'soak_chain'")"
conn_t0="$(sql "SELECT count(*) FROM connections WHERE conn_id = 'soak_http'")"
t0="$(now)"
printf 'start %s: schema %s, soak_chain runs %s, soak_http rows %s\n' "$(iso "$t0")" "$schema_before" "$chain_t0" "$conn_t0" | record pitr.txt
[ "$chain_t0" -gt 0 ] && [ "$conn_t0" = 1 ] || die "nothing to lose: soak_chain has $chain_t0 runs, soak_http $conn_t0 rows"

log "waiting $LEAD minutes, so the restore point is $LEAD minutes before the bad change"
sleep $(( LEAD * 60 ))
t_bad="$(now)"
point="$(iso $(( t_bad - LEAD * 60 )))"
dx bash /soak/driver-entry.sh declare pitr "$t_bad" "$((t_bad + 3600))" "bad change, then restore to $point"
sql "DELETE FROM dag_runs WHERE dag_id = (SELECT id FROM dags WHERE dag_id = 'soak_chain')" >/dev/null || die "the bad change failed"
sql "DELETE FROM connections WHERE conn_id = 'soak_http'" >/dev/null || die "the bad change failed"
printf 'bad change %s: soak_chain runs deleted, soak_http deleted; restore point %s\n' "$(iso "$t_bad")" "$point" | record pitr.txt
ok "bad change made at $(iso "$t_bad")"

log "stopping the control plane (no writes on the damaged database)"
KN scale "deploy/$DEPLOY" --replicas=0 >/dev/null && KN rollout status "deploy/$DEPLOY" --timeout=5m >/dev/null
t_clone="$(now)"
GV sql-pitr --at "$point" --hours 4 2>&1 | tee -a /dev/stderr | record pitr-operation.log
KN get secret cloudsql-pitr >/dev/null 2>&1 || die "the clone did not leave secret cloudsql-pitr"
clone_s=$(( $(now) - t_clone ))

log "repointing the release at the clone"
# Host swapped inside the secrets without the values ever reaching the screen.
newhost="$(KN get secret cloudsql-pitr -o jsonpath='{.data.host}' | base64 -d)"
oldhost="$(KN get secret cloudsql -o jsonpath='{.data.host}' | base64 -d)"
for s in soak-dexaflow soak-datastores; do
  KN get secret "$s" -o json | python3 -c '
import base64, json, sys
d = json.load(sys.stdin); old, new = sys.argv[1], sys.argv[2]
for k, v in d["data"].items():
    t = base64.b64decode(v).decode()
    if "@" + old + ":" in t:
        d["data"][k] = base64.b64encode(t.replace("@" + old + ":", "@" + new + ":").encode()).decode()
for k in ("resourceVersion", "uid", "creationTimestamp", "managedFields"):
    d["metadata"].pop(k, None)
print(json.dumps(d))' "$oldhost" "$newhost" | KN apply -f - >/dev/null || die "repointing secret $s"
done
unset newhost oldhost
KN rollout restart deploy/soak-driver >/dev/null && KN rollout status deploy/soak-driver --timeout=5m >/dev/null
DRIVER="$(driver)"; [ -n "$DRIVER" ] || die "the driver did not come back"
KN scale "deploy/$DEPLOY" --replicas="$REPLICAS" >/dev/null
KN rollout status "deploy/$DEPLOY" --timeout=10m >/dev/null || bad "the control plane did not become ready on the clone"
lead_s="$(wait_leader 600)"
t_ready="$(now)"
rto=$(( t_ready - t_bad ))
printf 'clone %ss; control plane ready and leading at %s; recovery time %ss from the bad change\n' "$clone_s" "$(iso "$t_ready")" "$rto" | record pitr.txt
ok "recovery time ${rto}s (clone ${clone_s}s)"

log "checks"
schema_after="$(sql "SELECT version || ' ' || dirty FROM schema_migrations")"
[ "$schema_after" = "$schema_before" ] && ok "schema $schema_after" || bad "schema $schema_after, was $schema_before"
chain_after="$(sql "SELECT count(*) FROM dag_runs r JOIN dags d ON d.id = r.dag_id WHERE d.dag_id = 'soak_chain'")"
conn_after="$(sql "SELECT count(*) FROM connections WHERE conn_id = 'soak_http'")"
[ "$chain_after" -gt 0 ] && ok "soak_chain history back: $chain_after runs (was $chain_t0 at the start)" || bad "soak_chain has $chain_after runs"
[ "$conn_after" = 1 ] && ok "soak_http back" || bad "soak_http has $conn_after rows"
PF_PORT=$((20000 + RANDOM % 20000))
KN port-forward "svc/$DEPLOY" "$PF_PORT:8080" >/dev/null 2>&1 &
PF=$!; trap 'kill $PF 2>/dev/null' EXIT
sleep 3
TOKEN="$(KN get secret soak-monitor-token -o jsonpath='{.data.token}' | base64 -d)"
code="$(curl -s -o /tmp/drill-dags.$$ -w '%{http_code}' -H "Authorization: Bearer $TOKEN" "http://127.0.0.1:$PF_PORT/api/v2/dags?limit=100")"
unset TOKEN
if [ "$code" = 200 ] && grep -q soak_chain /tmp/drill-dags.$$; then ok "the API serves the tenant's DAGs on the clone"; else bad "GET /api/v2/dags answered $code"; fi
rm -f /tmp/drill-dags.$$
log "watching 15 minutes of scheduling on the clone"
sleep 900
# The seeded qp_dag_* history has several runs per slot by construction.
dups="$(sql "SELECT count(*) FROM (SELECT r.dag_id, r.logical_date FROM dag_runs r JOIN dags d ON d.id = r.dag_id
  WHERE r.trigger = 'scheduled' AND left(d.dag_id, 7) <> 'qp_dag_' GROUP BY 1, 2 HAVING count(*) > 1) x")"
newruns="$(sql "SELECT count(*) FROM dag_runs WHERE trigger = 'scheduled' AND queued_at > to_timestamp($t_ready)")"
[ "$dups" = 0 ] && ok "no scheduled slot has two runs" || bad "$dups scheduled slots have more than one run"
[ "$newruns" -gt 0 ] && ok "$newruns scheduled runs created on the clone" || bad "no scheduled run created on the clone in 15 minutes"
printf 'after 15 min: schema %s; soak_chain %s runs; soak_http %s; duplicate slots %s; new runs %s; api %s; leader after %ss; verdict %s\n' \
  "$schema_after" "$chain_after" "$conn_after" "$dups" "$newruns" "$code" "$lead_s" "$([ "$FAILED" = 0 ] && echo PASS || echo FAIL)" | record pitr.txt
dx bash /soak/driver-entry.sh recovered pitr "$t_bad" "$t_ready" "restore to $point; clone ${clone_s}s; recovery ${rto}s"
exit "$FAILED"
