#!/usr/bin/env bash
#
# upgrade.sh: a Helm rolling upgrade with runs in flight, on a real cluster
# (checklist E10 on GKE instead of kind).
#
#   bash test/soak/cluster/upgrade.sh --context C --namespace dexaflow-upgrade \
#     --to-chart 0.6.0-rc.2 --to-runtime ghcr.io/dexadata/dexaflow-runtime:py3.11-data-v0.6.0-rc.2@sha256:...
#
# Against a namespace that soak-cluster.sh `up` installed with the release
# being upgraded from (`--chart-version 0.5.12 --runtime-image <its image>
# --cli-ref v0.5.12 --replicas 2`), while its soak DAGs run:
#   1. waits until a soak_long run (15 minute tasks) and a soak_token run (40
#      minutes) are running, so the upgrade lands on work in flight;
#   2. declares an `upgrade` window, starts a watcher that counts the ready
#      endpoints of the control-plane Service every second, and runs
#      `helm upgrade` to --to-chart with the same values and the new runtime;
#   3. checks, then again once the runs in flight have ended (at least 20
#      minutes later, at most --settle, default 60: soak_token alone takes 40):
#      - the Service never had zero ready endpoints;
#      - every run that was in flight ended success (soak_flaky excepted, it
#        fails by design), and no task of them failed as a user failure;
#      - no scheduled slot has two runs;
#      - every control-plane pod runs the new chart's image, the schema is
#        at the new version and not dirty, and a run created after the
#        upgrade succeeded;
#      - no task of a run created after the upgrade failed (soak_flaky
#        excepted): the DAGs are still the ones registered on the old runtime.
#
# --previous-runtime REF (repeatable) lists a runtime image in
# execution.sourceMode.previousImages, as an operator does when an upgrade
# moves sourceMode.image. Pass the image the namespace was installed with.
# The record lands in /evidence/upgrade/ of the driver pod.
#
# Exit codes: 0 every check passed; 1 a check failed; 2 the upgrade could not run.
set -uo pipefail

CONTEXT=""
NAMESPACE="dexaflow-upgrade"
RELEASE="dexaflow"
CHART="oci://ghcr.io/dexadata/charts/dexaflow"
TO_CHART=""
TO_RUNTIME=""
PREVIOUS=()
SETTLE=60
STATE_ROOT="${SOAK_CLUSTER_STATE:-$HOME/.dexaflow-soak-cluster}"
FAILED=0

log()  { printf '\033[1;34m==>\033[0m %s\n' "$*"; }
ok()   { printf '\033[1;32m ok\033[0m %s\n' "$*"; }
bad()  { printf '\033[1;31mFAIL\033[0m %s\n' "$*"; FAILED=1; }
die()  { printf '\033[1;31merror\033[0m %s\n' "$*" >&2; exit 2; }

while [ $# -gt 0 ]; do
  case "$1" in
    --context) CONTEXT="${2:?}"; shift 2 ;;
    --namespace) NAMESPACE="${2:?}"; shift 2 ;;
    --release) RELEASE="${2:?}"; shift 2 ;;
    --to-chart) TO_CHART="${2:?}"; shift 2 ;;
    --to-runtime) TO_RUNTIME="${2:?}"; shift 2 ;;
    --previous-runtime) PREVIOUS+=("${2:?}"); shift 2 ;;
    --settle) SETTLE="${2:?}"; shift 2 ;;
    -h|--help) sed -n '2,/^set -uo/p' "$0" | sed '$d; s/^# \{0,1\}//'; exit 0 ;;
    *) die "unknown flag: $1" ;;
  esac
done
case "$CONTEXT" in ""|*showcase*) die "pass --context of the validation cluster (never the showcase)" ;; esac
[ -n "$TO_CHART" ] || die "--to-chart is required"
pinned() { case "$1" in *@sha256:????????????????????????????????????????????????????????????????) ;; *) return 1 ;; esac; }
pinned "$TO_RUNTIME" || die "--to-runtime must be pinned by a full digest"
case "$SETTLE" in ''|*[!0-9]*) die "--settle is minutes" ;; esac
[ "$SETTLE" -ge 20 ] || die "--settle must be 20 or more"
SET_RUNTIME=(--set-string "execution.sourceMode.image=$TO_RUNTIME")
for i in "${!PREVIOUS[@]}"; do
  pinned "${PREVIOUS[$i]}" || die "--previous-runtime must be pinned by a full digest"
  SET_RUNTIME+=(--set-string "execution.sourceMode.previousImages[$i]=${PREVIOUS[$i]}")
done
for c in kubectl helm; do command -v "$c" >/dev/null || die "$c is required"; done

STATE="$STATE_ROOT/${CONTEXT//[^A-Za-z0-9_.-]/_}__$NAMESPACE"
VALUES="$STATE/render/values.yaml"
[ -s "$VALUES" ] || die "no rendered values in $STATE (was the namespace made by soak-cluster.sh up?)"
KN() { kubectl --context "$CONTEXT" -n "$NAMESPACE" "$@"; }
DRIVER="$(KN get pods -l app.kubernetes.io/name=soak-driver --field-selector=status.phase=Running -o jsonpath='{.items[0].metadata.name}')"
[ -n "$DRIVER" ] || die "no running driver pod in $NAMESPACE"
DEPLOY="$(KN get deploy -l "app.kubernetes.io/instance=$RELEASE" -o jsonpath='{.items[0].metadata.name}')"
[ -n "$DEPLOY" ] || die "no control-plane Deployment"
sql() { KN exec "$DRIVER" -c driver -- bash -c 'psql "$SOAK_DATABASE_URL" -qtAX -v ON_ERROR_STOP=1 -c "$1"' _ "$1"; }
record() { KN exec -i "$DRIVER" -c driver -- sh -c 'mkdir -p /evidence/upgrade && cat >> /evidence/upgrade/'"$1"; }
now() { date -u +%s; }
iso() { date -u -d "@$1" +%FT%TZ 2>/dev/null || date -u -r "$1" +%FT%TZ; }
running_of() {
  sql "SELECT count(*) FROM dag_runs r JOIN dags d ON d.id = r.dag_id WHERE d.dag_id = '$1' AND r.state = 'running'"
}

from_chart="$(helm --kube-context "$CONTEXT" -n "$NAMESPACE" list -o json | python3 -c 'import json,sys; print([r["chart"] for r in json.load(sys.stdin) if r["name"]==sys.argv[1]][0])' "$RELEASE")"
log "upgrading $from_chart to $TO_CHART"

log "waiting for soak_long and soak_token runs in flight"
for _ in $(seq 1 90); do
  [ "$(running_of soak_long)" -gt 0 ] && [ "$(running_of soak_token)" -gt 0 ] && break
  sleep 20
done
[ "$(running_of soak_long)" -gt 0 ] || die "no soak_long run in flight after 30 minutes"
sql "SELECT r.id FROM dag_runs r WHERE r.state = 'running'" > "$STATE/upgrade-inflight.txt"
inflight="$(wc -l < "$STATE/upgrade-inflight.txt" | tr -d ' ')"
schema_before="$(sql "SELECT version || ' ' || dirty FROM schema_migrations")"
ok "$inflight runs in flight; schema $schema_before"

t0="$(now)"
KN exec "$DRIVER" -c driver -- bash /soak/driver-entry.sh declare upgrade "$t0" "$((t0 + 1200))" "helm upgrade $from_chart -> $TO_CHART with $inflight runs in flight"
# The watcher: ready endpoints of the Service once a second, until told to stop.
: > "$STATE/upgrade-endpoints.log"
rm -f "$STATE/upgrade-stop"
( while [ ! -f "$STATE/upgrade-stop" ]; do
    n="$(KN get endpointslices -l "kubernetes.io/service-name=$DEPLOY" \
      -o jsonpath='{range .items[*].endpoints[?(@.conditions.ready==true)]}x{end}' 2>/dev/null | wc -c | tr -d ' ')"
    echo "$(now) $n" >> "$STATE/upgrade-endpoints.log"
    sleep 1
  done ) &
WATCH=$!
trap 'touch "$STATE/upgrade-stop"; wait $WATCH 2>/dev/null' EXIT
sleep 5

log "helm upgrade"
helm --kube-context "$CONTEXT" -n "$NAMESPACE" upgrade "$RELEASE" "$CHART" --version "$TO_CHART" \
  -f "$VALUES" "${SET_RUNTIME[@]}" --wait --timeout 15m > "$STATE/upgrade-helm.log" 2>&1 \
  || { tail -30 "$STATE/upgrade-helm.log"; bad "helm upgrade failed"; }
t1="$(now)"
sleep 10
touch "$STATE/upgrade-stop"; wait "$WATCH" 2>/dev/null
min_ready="$(awk 'NR == 1 || $2 < m { m = $2 } END { print m + 0 }' "$STATE/upgrade-endpoints.log")"
samples="$(wc -l < "$STATE/upgrade-endpoints.log" | tr -d ' ')"
record endpoints.log < "$STATE/upgrade-endpoints.log"
if [ "$min_ready" -gt 0 ]; then ok "ready endpoints never below $min_ready ($samples samples)"; else bad "the Service had $min_ready ready endpoints during the upgrade"; fi
printf 'upgrade %s -> %s from %s to %s (%ss); %s runs in flight; min ready endpoints %s over %s samples\n' \
  "$from_chart" "$TO_CHART" "$(iso "$t0")" "$(iso "$t1")" "$((t1 - t0))" "$inflight" "$min_ready" "$samples" | record upgrade.txt

UNFINISHED=""; AFTER_OK=""
ids="$(sed "s/.*/'&'/" "$STATE/upgrade-inflight.txt" | paste -sd, -)"
unfinished() { sql "SELECT count(*) FROM dag_runs WHERE id IN ($ids) AND state NOT IN ('success', 'failed')"; }
check() { # label; sets UNFINISHED and AFTER_OK
  local images schema dups failed_ti after_failed
  images="$(KN get pods -l "$(KN get deploy "$DEPLOY" -o go-template='{{range $k, $v := .spec.selector.matchLabels}}{{$k}}={{$v}},{{end}}' | sed 's/,$//')" \
    -o jsonpath='{range .items[*]}{.spec.containers[0].image}{"\n"}{end}' | sort -u)"
  if grep -qv -- "$TO_CHART" <<<"$images"; then bad "[$1] a control-plane pod runs another image: $images"; else ok "[$1] every control-plane pod runs $TO_CHART"; fi
  schema="$(sql "SELECT version || ' ' || dirty FROM schema_migrations")"
  case "$schema" in *" false") ok "[$1] schema $schema (was $schema_before)" ;; *) bad "[$1] schema $schema" ;; esac
  # The seeded qp_dag_* history has several runs per slot by construction.
  dups="$(sql "SELECT count(*) FROM (SELECT r.dag_id, r.logical_date FROM dag_runs r JOIN dags d ON d.id = r.dag_id
    WHERE r.trigger = 'scheduled' AND left(d.dag_id, 7) <> 'qp_dag_' GROUP BY 1, 2 HAVING count(*) > 1) x")"
  if [ "$dups" = 0 ]; then ok "[$1] no scheduled slot has two runs"; else bad "[$1] $dups scheduled slots have two runs"; fi
  UNFINISHED="$(unfinished)"
  failed_ti="$(sql "SELECT count(*) FROM task_instances ti JOIN dag_runs r ON r.id = ti.dag_run_id JOIN dags d ON d.id = r.dag_id
    WHERE r.id IN ($ids) AND d.dag_id <> 'soak_flaky' AND ti.state IN ('failed', 'upstream_failed')")"
  AFTER_OK="$(sql "SELECT count(*) FROM dag_runs WHERE queued_at > to_timestamp($t1) AND state = 'success'")"
  after_failed="$(sql "SELECT count(*) FROM task_instances ti JOIN dag_runs r ON r.id = ti.dag_run_id JOIN dags d ON d.id = r.dag_id
    WHERE r.queued_at > to_timestamp($t1) AND d.dag_id <> 'soak_flaky' AND ti.state IN ('failed', 'upstream_failed')")"
  printf '[%s] %s: images %s; schema %s; duplicate slots %s; in-flight runs not ended %s; failed tasks in them (soak_flaky excepted) %s; runs created after and succeeded %s; failed tasks in runs created after (soak_flaky excepted) %s\n' \
    "$1" "$(iso "$(now)")" "$(echo "$images" | tr '\n' ' ')" "$schema" "$dups" "$UNFINISHED" "$failed_ti" "$AFTER_OK" "$after_failed" | record upgrade.txt
  if [ "$failed_ti" = 0 ]; then ok "[$1] no task of the in-flight runs failed"; else bad "[$1] $failed_ti tasks of the in-flight runs failed"; fi
  if [ "$after_failed" = 0 ]; then ok "[$1] no task of a run created after the upgrade failed"; else bad "[$1] $after_failed tasks of runs created after the upgrade failed"; fi
}
log "checks right after the upgrade"
check now
log "waiting for the in-flight runs to end (at least 20 minutes, at most $SETTLE)"
t_wait="$(now)"
sleep 1200
while [ $(( $(now) - t_wait )) -lt $(( SETTLE * 60 )) ]; do
  [ "$(unfinished)" = 0 ] && break
  sleep 30
done
waited=$(( ($(now) - t_wait) / 60 ))
check later
if [ "$UNFINISHED" = 0 ]; then ok "every in-flight run ended"; else bad "$UNFINISHED in-flight runs have not ended $waited minutes later"; fi
if [ "$AFTER_OK" -gt 0 ]; then ok "$AFTER_OK runs created after the upgrade succeeded"; else bad "no run created after the upgrade succeeded"; fi
printf 'verdict %s\n' "$([ "$FAILED" = 0 ] && echo PASS || echo FAIL)" | record upgrade.txt
exit "$FAILED"
