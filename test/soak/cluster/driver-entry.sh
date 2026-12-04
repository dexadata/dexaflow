#!/usr/bin/env bash
#
# driver-entry.sh: the in-cluster half of the cluster soak.
#
# Runs in the soak-driver pod (image postgres:16, so psql is at hand), with the
# evidence volume at /evidence. soak-cluster.sh `up` copies the binaries into
# /evidence/bin and, once everything is deployed, writes /evidence/run.env;
# until then this waits.
#
#   driver-entry.sh run       the run: fixture, monitor segments, faults,
#                             autovacuum samples, reports, verdict
#   driver-entry.sh reports   refresh the whole-run reports now
#   driver-entry.sh leader    print the control-plane pod that leads now
#   driver-entry.sh probe S F connect to the database every second for S
#                             seconds, logging each change of state to F
#   driver-entry.sh declare | recovered ...
#                             record a fault injected from outside the pod
#                             (cloudsql-drill.sh)
#
# Every instant is absolute (run.env carries the start and the end, each fault
# is a percentage of that span), and every finished step leaves a marker in
# /evidence/state, so a rescheduled pod picks the run up where it stopped
# instead of starting it again.
set -uo pipefail

EV=/evidence
BIN=$EV/bin
STATE=$EV/state
mkdir -p "$STATE" "$EV/monitor" "$EV/reports"
export PATH="$BIN:$PATH"

note() { printf '%s %s\n' "$(date -u +%FT%TZ)" "$*" | tee -a "$EV/driver.log"; }
iso() { date -u -d "@$1" +%FT%TZ; }

load_env() {
  # shellcheck disable=SC1091
  . "$EV/run.env"
  API="http://${SOAK_DEPLOY}:8080"
  METRICS="http://${SOAK_DEPLOY}:9090"
}

reports() {
  load_env
  local out="$EV/reports"
  psql "$SOAK_DATABASE_URL" -q -v start="$SOAK_START" -v end="$SOAK_END" -v outdir="$out" \
    -f /soak/reports.sql > "$out/psql.log" 2>&1 || { note "reports: psql failed, see reports/psql.log"; return 1; }
  date -u +%FT%TZ > "$out/generated-at"
}

# verdict: FAIL beats ABORTED beats PASS. FAIL when any monitor segment found a
# violation or the whole-run reconciliation found a missed slot; ABORTED when a
# segment ended because the harness lost its subject; PENDING while running.
verdict() {
  local v=PASS missed
  grep -q '"exit":1' "$EV/segments.jsonl" 2>/dev/null && v=FAIL
  # The running segment's own verdict, so a violation shows before it ends.
  grep -qsE '"verdict": *"FAIL"' "$EV"/monitor/seg-*/verdict.json && v=FAIL
  # slots-missed.csv is a header plus one line per missed slot.
  missed="$(($(wc -l < "$EV/reports/slots-missed.csv" 2>/dev/null || echo 1) - 1))"
  [ "$missed" -gt 0 ] && v=FAIL
  if [ "$v" = PASS ] && grep -q '"exit":2' "$EV/segments.jsonl" 2>/dev/null; then v=ABORTED; fi
  [ -f "$STATE/done" ] || [ "$v" = FAIL ] || v=PENDING
  echo "$v" > "$EV/verdict"
}

# ── Faults ────────────────────────────────────────────────────────────────────
declare_window() { # kind start end note
  printf '{"kind":"%s","start":"%s","end":"%s","note":"%s"}\n' "$1" "$(iso "$2")" "$(iso "$3")" "$4" >> "$EV/faults.jsonl"
}

pg_signal() { # STOP or CONT, to every Postgres process, from the faultctl container
  kubectl -n "$SOAK_NAMESPACE" exec soak-postgres-0 -c faultctl -- sh -c '
    for d in /proc/[0-9]*; do
      [ "$(stat -c %u "$d" 2>/dev/null)" = 999 ] && kill -'"$1"' "${d#/proc/}" 2>/dev/null
    done; true'
}

control_plane_selector() {
  kubectl -n "$SOAK_NAMESPACE" get deploy "$SOAK_DEPLOY" \
    -o go-template='{{range $k, $v := .spec.selector.matchLabels}}{{$k}}={{$v}},{{end}}' | sed 's/,$//'
}

control_plane_pods() {
  kubectl -n "$SOAK_NAMESPACE" get pods -l "$(control_plane_selector)" --field-selector=status.phase=Running \
    -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}'
}

# loop_ticks POD prints the scheduler loop counter of one pod, read through
# the API server's pod proxy (the driver image has no HTTP client), or -1.
# The port is the number the pod declares for "metrics": the API server's pod
# proxy fails on a port name (a stream INTERNAL_ERROR on GKE).
loop_ticks() {
  local port
  port="$(kubectl -n "$SOAK_NAMESPACE" get pod "$1" -o jsonpath='{.spec.containers[0].ports[?(@.name=="metrics")].containerPort}' 2>/dev/null)"
  kubectl get --raw "/api/v1/namespaces/$SOAK_NAMESPACE/pods/$1:${port:-9090}/proxy/metrics" 2>/dev/null \
    | awk '$1 == "dexaflow_scheduler_loop_duration_seconds_count" { print int($2); f=1 } END { if (!f) print -1 }'
}

# leader_pod prints the control-plane pod whose scheduler loop is turning: the
# leader ticks, a standby waiting on the advisory lock does not (ADR 0009).
leader_pod() {
  local p a b pods
  local -A first=()
  pods="$(control_plane_pods)"
  for p in $pods; do first[$p]="$(loop_ticks "$p")"; done
  sleep 6
  for p in $pods; do
    a="${first[$p]}"; b="$(loop_ticks "$p")"
    if [ "$a" -ge 0 ] && [ "$b" -gt "$a" ]; then echo "$p"; return 0; fi
  done
  return 1
}

node_of() { kubectl -n "$SOAK_NAMESPACE" get pod "$1" -o jsonpath='{.spec.nodeName}' 2>/dev/null; }
zone_of() { kubectl get node "$1" -o jsonpath='{.metadata.labels.topology\.kubernetes\.io/zone}' 2>/dev/null; }

# fault_node_ok NODE fails unless NODE belongs to the pool this run may fault:
# the node-level faults never touch a node of another pool (the week-long soak
# shares the cluster).
fault_node_ok() {
  [ -n "${SOAK_FAULT_POOL:-}" ] && [ -n "$1" ] || return 1
  [ "$(kubectl get node "$1" -o jsonpath='{.metadata.labels.soak\.dexaflow\.io/pool}')" = "$SOAK_FAULT_POOL" ]
}

# move_lead_off SELECTOR LEADER kills LEADER with the nodes matching SELECTOR
# cordoned, so the replacement starts elsewhere, then waits for the rollout.
move_lead_off() {
  kubectl cordon -l "$1" >/dev/null
  kubectl -n "$SOAK_NAMESPACE" delete pod "$2" --grace-period=0 --force >/dev/null 2>&1
  wait_leader 300 >/dev/null
  kubectl uncordon -l "$1" >/dev/null
  kubectl -n "$SOAK_NAMESPACE" rollout status deploy "$SOAK_DEPLOY" --timeout=10m >/dev/null
}

# wait_leader SECONDS waits until some pod leads again and prints how long that
# took, or -1 when none did in time.
wait_leader() {
  local t0; t0="$(date +%s)"
  while [ $(( $(date +%s) - t0 )) -lt "$1" ]; do
    leader_pod >/dev/null && { echo $(( $(date +%s) - t0 )); return 0; }
  done
  echo -1
  return 1
}

# The egress the control plane keeps while the object store is "down": private
# ranges (pods, services, DNS, Redis), the link-local metadata server, and the
# API server and external database addresses up recorded. Everything else, the
# object store among it, is black-holed: connections hang rather than being
# refused, which is how an unreachable bucket looks from a pod. The chart's
# control-plane policy is off in this run, so this policy is the only one that
# selects those pods and its allow list is the whole of their egress.
bucketdown_policy() {
  local cidr
  printf 'apiVersion: networking.k8s.io/v1\nkind: NetworkPolicy\nmetadata: {name: soak-fault-bucketdown}\nspec:\n  podSelector:\n    matchLabels:\n'
  kubectl -n "$SOAK_NAMESPACE" get deploy "$SOAK_DEPLOY" \
    -o go-template='{{range $k, $v := .spec.selector.matchLabels}}      {{$k}}: "{{$v}}"{{"\n"}}{{end}}'
  # Pods in the cluster (Redis, Postgres, kube-dns) are kept with a
  # namespaceSelector: under GKE Dataplane V2 an ipBlock does not match pod
  # traffic, so the ranges below alone also cut Redis and DNS.
  printf '  policyTypes: [Egress]\n  egress:\n    - to:\n        - namespaceSelector: {}\n'
  for cidr in 10.0.0.0/8 172.16.0.0/12 192.168.0.0/16 100.64.0.0/10 169.254.0.0/16 ${SOAK_EGRESS_KEEP//,/ }; do
    printf '        - ipBlock: {cidr: %s}\n' "$cidr"
  done
}

# clock_pod NODE SKEW TAG runs a privileged pod pinned to NODE that moves the
# node clock by SKEW seconds (CLOCK_REALTIME belongs to the host, not to the
# container). A positive SKEW first stops the node's time sync; a negative one
# restarts it afterwards. Prints the pod's one line of output.
clock_pod() {
  local node="$1" skew="$2" name="soak-fault-clock-$3" sync="chronyd chrony systemd-timesyncd ntpd"
  kubectl -n "$SOAK_NAMESPACE" apply -f - >/dev/null <<EOF
apiVersion: v1
kind: Pod
metadata: {name: $name, labels: {app.kubernetes.io/name: soak-fault-clock}}
spec:
  nodeName: $node
  hostPID: true
  restartPolicy: Never
  tolerations: [{operator: Exists}]
  containers:
    - name: clock
      image: ${SOAK_PG_IMAGE:-postgres:16-bookworm}
      securityContext: {privileged: true}
      resources:
        requests: {cpu: 10m, memory: 16Mi}
        limits: {cpu: 100m, memory: 64Mi}
      command: ["bash", "-c"]
      args:
        - |
          if [ $skew -gt 0 ]; then
            for s in $sync; do nsenter -t 1 -a -- systemctl stop "\$s" 2>/dev/null; done
          fi
          before="\$(date -u +%FT%TZ)"
          date -u -s "@\$(( \$(date +%s) + ($skew) ))" >/dev/null
          echo "clock \$before -> \$(date -u +%FT%TZ)"
          if [ $skew -lt 0 ]; then
            for s in $sync; do nsenter -t 1 -a -- systemctl start "\$s" 2>/dev/null; done
          fi
          true
EOF
  kubectl -n "$SOAK_NAMESPACE" wait --for=jsonpath='{.status.phase}'=Succeeded "pod/$name" --timeout=180s >/dev/null 2>&1
  kubectl -n "$SOAK_NAMESPACE" logs "$name" 2>&1 | tail -1
  kubectl -n "$SOAK_NAMESPACE" delete pod "$name" --wait=false >/dev/null 2>&1
}

# evict_ns_pods_on NODE evicts this namespace's pods on NODE through the
# Eviction API, so PodDisruptionBudgets hold as they do in `kubectl drain`.
evict_ns_pods_on() {
  local p
  for p in $(kubectl -n "$SOAK_NAMESPACE" get pods --field-selector "spec.nodeName=$1,status.phase=Running" -o jsonpath='{.items[*].metadata.name}'); do
    case "$p" in soak-driver-*|soak-redis-*|soak-postgres-*) continue ;; esac
    if printf '{"apiVersion":"policy/v1","kind":"Eviction","metadata":{"name":"%s","namespace":"%s"}}' "$p" "$SOAK_NAMESPACE" \
      | kubectl create --raw "/api/v1/namespaces/$SOAK_NAMESPACE/pods/$p/eviction" -f - >/dev/null 2>&1; then
      note "  evicted $p"
    else
      note "  eviction of $p refused (a PodDisruptionBudget, or already gone)"
    fi
  done
}

inject() { # kind seconds index
  local kind="$1" secs="$2" idx="${3:-0}" t0 t1 leader="" node="" pgnode="" zone took detail=""
  t0="$(date +%s)"
  case "$kind" in
    pgpause)
      # Declared for exactly the freeze: the monitor's recovery budget covers
      # what comes after, and an outage longer than the declaration is a finding.
      declare_window pgpause "$t0" "$((t0 + secs))" "every Postgres process stopped for ${secs}s"
      pg_signal STOP
      sleep "$secs"
      pg_signal CONT
      ;;
    pgdown)
      # Postgres is gone for secs plus its own restart; the window says so up
      # front, and the restart time actually taken is logged next to it.
      declare_window pgdown "$t0" "$((t0 + secs + 90))" "Postgres scaled to 0 for ${secs}s, then back"
      kubectl -n "$SOAK_NAMESPACE" scale statefulset soak-postgres --replicas=0 >/dev/null
      sleep "$secs"
      kubectl -n "$SOAK_NAMESPACE" scale statefulset soak-postgres --replicas=1 >/dev/null
      kubectl -n "$SOAK_NAMESPACE" rollout status statefulset soak-postgres --timeout=10m >/dev/null
      ;;
    restart)
      declare_window restart "$t0" "$((t0 + 120))" "control-plane pod deleted"
      kubectl -n "$SOAK_NAMESPACE" delete pod -l "$(control_plane_selector)" --wait=false >/dev/null
      sleep 5
      kubectl -n "$SOAK_NAMESPACE" rollout status deploy "$SOAK_DEPLOY" --timeout=10m >/dev/null
      ;;
    leaderkill|standbytakeover)
      # The leader only, with no grace: a crash, not a rollout. A few random
      # seconds first, so the kill does not keep one phase against the
      # standby's 5 s lock retry. With leaderkill the replacement pod often
      # starts and takes the lock before the standby retries; standbytakeover
      # cordons every node of the fault pool for 60 s around the kill, so no
      # replacement can start and the standby must take over.
      leader="$(leader_pod)" || { note "$kind: no leader found; skipped"; return 0; }
      sleep $(( RANDOM % 5 ))
      if [ "$kind" = standbytakeover ]; then
        [ -n "${SOAK_FAULT_POOL:-}" ] || { note "standbytakeover needs a fault pool; skipped"; return 0; }
        kubectl cordon -l "soak.dexaflow.io/pool=$SOAK_FAULT_POOL" >/dev/null
      fi
      t0="$(date +%s)"
      declare_window "$kind" "$t0" "$((t0 + 90))" "leader pod $leader killed with no grace$( [ "$kind" = standbytakeover ] && echo ", pool $SOAK_FAULT_POOL cordoned 60 s")"
      kubectl -n "$SOAK_NAMESPACE" delete pod "$leader" --grace-period=0 --force >/dev/null 2>&1
      took="$(wait_leader 300)"
      detail="killed $leader; a leader ticked again after ${took}s (an upper bound: the probe samples 6 s apart): $(leader_pod)"
      if [ "$kind" = standbytakeover ]; then
        sleep $(( t0 + 60 - $(date +%s) > 0 ? t0 + 60 - $(date +%s) : 0 ))
        kubectl uncordon -l "soak.dexaflow.io/pool=$SOAK_FAULT_POOL" >/dev/null
      fi
      kubectl -n "$SOAK_NAMESPACE" rollout status deploy "$SOAK_DEPLOY" --timeout=10m >/dev/null
      ;;
    zoneloss)
      # Every node of the faulted pool in one zone gets a NoExecute taint: its
      # pods go at once and nothing schedules there until the taint lifts. The
      # zone is the one the datastores and the driver are not pinned to.
      zone="$(kubectl get nodes -l "soak.dexaflow.io/pool=$SOAK_FAULT_POOL" \
        -o jsonpath='{range .items[*]}{.metadata.labels.topology\.kubernetes\.io/zone}{"\n"}{end}' \
        | sort -u | grep -vx "${SOAK_ZONE_PIN:-none}" | head -1)"
      [ -n "$zone" ] || { note "zoneloss: pool ${SOAK_FAULT_POOL:-?} has no zone besides the pinned one; skipped"; return 0; }
      leader="$(leader_pod)"; [ -n "$leader" ] && node="$(node_of "$leader")"
      # The zone lost should hold the leader. When it leads from the pinned
      # zone, the pinned zone's nodes of the pool are cordoned while the leader
      # is killed, so the lock moves to the other zone first.
      if [ -n "$node" ] && [ "$(zone_of "$node")" = "${SOAK_ZONE_PIN:-none}" ]; then
        move_lead_off "soak.dexaflow.io/pool=$SOAK_FAULT_POOL,topology.kubernetes.io/zone=$SOAK_ZONE_PIN" "$leader"
        note "zoneloss: moved the lead out of the pinned zone first (killed $leader)"
        t0="$(date +%s)"; leader="$(leader_pod)"; node="$( [ -n "$leader" ] && node_of "$leader")"
      fi
      declare_window zoneloss "$t0" "$((t0 + secs + 180))" "zone $zone of pool $SOAK_FAULT_POOL tainted NoExecute for ${secs}s"
      kubectl taint nodes -l "soak.dexaflow.io/pool=$SOAK_FAULT_POOL,topology.kubernetes.io/zone=$zone" \
        soak.dexaflow.io/zone-down=true:NoExecute --overwrite >/dev/null
      took="$(wait_leader 300)"
      detail="zone $zone down; leader before: $leader on $node in $( [ -n "$node" ] && zone_of "$node"); a leader ticked ${took}s after the taint: $(leader_pod)"
      sleep "$secs"
      kubectl taint nodes -l "soak.dexaflow.io/pool=$SOAK_FAULT_POOL,topology.kubernetes.io/zone=$zone" \
        soak.dexaflow.io/zone-down:NoExecute- >/dev/null 2>&1
      kubectl -n "$SOAK_NAMESPACE" rollout status deploy "$SOAK_DEPLOY" --timeout=10m >/dev/null
      ;;
    bucketdown)
      declare_window bucketdown "$t0" "$((t0 + secs + 60))" "control-plane egress outside the cluster black-holed for ${secs}s (object store unreachable)"
      bucketdown_policy | kubectl -n "$SOAK_NAMESPACE" apply -f - >/dev/null
      sleep "$secs"
      kubectl -n "$SOAK_NAMESPACE" delete networkpolicy soak-fault-bucketdown >/dev/null 2>&1
      ;;
    clockskew)
      # The leader's node runs 120 s ahead for secs, then is put back and its
      # time sync restarted. The fault is a leader whose clock differs from the
      # database's, so the leader must not share a node with the in-namespace
      # Postgres (there, both clocks move together and nothing is tested). Up to
      # 3 kills move the lead off; then the fault is skipped, not faked.
      leader="$(leader_pod)" || { note "clockskew: no leader found; skipped"; return 0; }
      node="$(node_of "$leader")"
      pgnode="$(node_of soak-postgres-0)"
      for _ in 1 2 3; do
        [ -n "$pgnode" ] && [ "$node" = "$pgnode" ] || break
        fault_node_ok "$node" || break
        declare_window leadmove "$(date +%s)" "$(( $(date +%s) + 120 ))" "leader pod $leader killed to move the lead off the Postgres node $pgnode"
        move_lead_off "kubernetes.io/hostname=$pgnode" "$leader"
        note "clockskew: moved the lead off the Postgres node (killed $leader)"
        leader="$(leader_pod)" || { note "clockskew: no leader after the move; skipped"; return 0; }
        node="$(node_of "$leader")"
      done
      [ -z "$pgnode" ] || [ "$node" != "$pgnode" ] || { note "clockskew: the leader stays on the Postgres node $pgnode; skipped"; return 0; }
      t0="$(date +%s)"
      fault_node_ok "$node" || { note "clockskew: leader node $node is not in pool ${SOAK_FAULT_POOL:-?}; skipped"; return 0; }
      declare_window clockskew "$t0" "$((t0 + secs + 120))" "node $node (leader $leader) clock +120s for ${secs}s"
      detail="$(clock_pod "$node" 120 "fwd-$idx")"
      sleep "$secs"
      detail="node $node, leader $leader, Postgres on ${pgnode:-no node of the cluster}; $detail; back: $(clock_pod "$node" -120 "back-$idx")"
      ;;
    drain)
      # E6: the node of a running task pod is cordoned and this namespace's
      # pods on it are evicted; it is uncordoned after secs. Task pods come
      # and go with the schedule, so it looks for one for up to 10 minutes.
      node=""
      for _ in $(seq 1 60); do
        for leader in $(kubectl -n "$SOAK_NAMESPACE" get pods -l leoflow.io/run-id --field-selector=status.phase=Running -o jsonpath='{.items[*].metadata.name}'); do
          node="$(node_of "$leader")"
          fault_node_ok "$node" && break
          node=""
        done
        [ -n "$node" ] && break
        sleep 10
      done
      [ -n "$node" ] || { note "drain: no running task pod on pool ${SOAK_FAULT_POOL:-?} in 10 minutes; skipped"; return 0; }
      t0="$(date +%s)"
      declare_window drain "$t0" "$((t0 + secs + 120))" "node $node cordoned and this namespace's pods evicted (task pod $leader) for ${secs}s"
      kubectl cordon "$node" >/dev/null
      evict_ns_pods_on "$node"
      detail="node $node, task pod $leader"
      sleep "$secs"
      kubectl uncordon "$node" >/dev/null
      ;;
  esac
  t1="$(date +%s)"
  note "fault $kind: declared ${secs}s, took $((t1 - t0))s until recovered${detail:+; $detail}"
  printf '{"kind":"%s","start":"%s","recovered":"%s","seconds":%d,"detail":"%s"}\n' \
    "$kind" "$(iso "$t0")" "$(iso "$t1")" "$((t1 - t0))" "${detail//\"/\'}" >> "$EV/faults-recovery.jsonl"
}

# fault_at WHEN prints the epoch of a fault: WHEN is a percentage of the run,
# or Nm for N minutes after its start.
fault_at() {
  case "$1" in
    *m) echo $(( SOAK_START + ${1%m} * 60 )) ;;
    *)  echo $(( SOAK_START + (SOAK_END - SOAK_START) * $1 / 100 )) ;;
  esac
}

fault_loop() {
  local i=0 spec kind secs when at now
  for spec in $SOAK_FAULTS; do
    i=$((i + 1))
    IFS=: read -r kind secs when <<<"$spec"
    at="$(fault_at "$when")"
    [ -f "$STATE/fault-$i.done" ] && continue
    now="$(date +%s)"
    if [ "$now" -gt $((at + 600)) ]; then
      # The driver was down when this was due. Injecting it late would put it
      # somewhere the plan did not, so it is skipped and recorded.
      note "fault $i ($kind at $when) was due at $(iso "$at") while the driver was down; skipped"
      echo "skipped" > "$STATE/fault-$i.done"
      continue
    fi
    [ "$now" -lt "$at" ] && sleep $((at - now))
    [ -f "$STATE/done" ] && return 0
    note "fault $i: $kind ${secs}s at $when"
    inject "$kind" "$secs" "$i"
    echo "done" > "$STATE/fault-$i.done"
  done
}

# ── Autovacuum and size, every 30 minutes ─────────────────────────────────────
vacuum_loop() {
  while [ ! -f "$STATE/done" ]; do
    psql "$SOAK_DATABASE_URL" -AtF $'\t' -c "
      SELECT now(), relname, n_live_tup, n_dead_tup,
             round(n_dead_tup::numeric / greatest(n_live_tup, 1), 4),
             last_autovacuum, autovacuum_count, pg_total_relation_size(relid)
      FROM pg_stat_user_tables
      WHERE relname IN ('dag_runs','task_instances','task_instance_history','audit_log','xcom','jobs','dags','dag_versions')
      UNION ALL
      SELECT now(), '_database', NULL, NULL, NULL, NULL, NULL, pg_database_size(current_database())" \
      >> "$EV/autovacuum.tsv" 2>> "$EV/autovacuum.err"
    progress
    sleep 1800
  done
}

report_loop() {
  while [ ! -f "$STATE/done" ]; do
    sleep 21600
    reports || true
    verdict
  done
}

fixture_loop() {
  while true; do
    soak-fixture --addr 0.0.0.0:18701 >> "$EV/fixture.log" 2>&1
    note "fixture exited ($?); restarting in 5s"
    sleep 5
  done
}

# count GLOB prints how many paths match it.
count() { local n=0 f; for f in "$@"; do [ -e "$f" ] && n=$((n + 1)); done; echo "$n"; }

progress() {
  local now seg done_faults total_faults
  now="$(date +%s)"
  seg="$(count "$EV"/monitor/seg-*)"
  done_faults="$(count "$STATE"/fault-*.done)"
  total_faults="$(echo "$SOAK_FAULTS" | wc -w | tr -d ' ')"
  printf 'run %s to %s; %sh of %sh elapsed; monitor segment %s; faults %s of %s\n' \
    "$(iso "$SOAK_START")" "$(iso "$SOAK_END")" \
    "$(( (now - SOAK_START) / 3600 ))" "$(( (SOAK_END - SOAK_START) / 3600 ))" \
    "$seg" "$done_faults" "$total_faults" > "$STATE/progress"
}

run() {
  note "driver started; waiting for the binaries"
  until [ -x "$BIN/soak-fixture" ] && [ -x "$BIN/soak-monitor" ]; do sleep 5; done
  # The fixture starts before the DAGs are deployed (up waits for it), so the
  # first operator run does not meet a connection refused.
  fixture_loop &
  note "fixture started; waiting for run.env and the monitor token"
  until [ -s "$EV/run.env" ] && [ -s /run/soak-token/token ]; do sleep 5; done
  load_env
  export SOAK_API_TOKEN; SOAK_API_TOKEN="$(cat /run/soak-token/token)"
  note "run $(iso "$SOAK_START") to $(iso "$SOAK_END"), faults: ${SOAK_FAULTS:-none}"

  if [ ! -f "$STATE/done" ]; then
    fault_loop &
    vacuum_loop &
    report_loop &
  fi

  while [ ! -f "$STATE/done" ]; do
    local now remaining n out rc
    now="$(date +%s)"
    remaining=$((SOAK_END - now))
    if [ "$remaining" -lt 120 ]; then break; fi
    n="$(count "$EV"/monitor/seg-*)"
    out="$EV/monitor/seg-$(printf '%03d' "$n")"
    mkdir -p "$out"; ln -sfn "$out" "$EV/monitor/current"
    progress
    note "monitor segment $n for ${remaining}s"
    soak-monitor --db "$SOAK_DATABASE_URL" --api "$API" --metrics "$METRICS" --out "$out" \
      --duration "${remaining}s" --max-duration 336h --interval 15s \
      --faults "$EV/faults.jsonl" --data-dir "$EV" --label "$SOAK_LABEL" \
      --max-db-bytes $((40 << 30)) --max-data-bytes $((15 << 30)) --min-free-bytes $((2 << 30)) \
      > "$out/monitor.log" 2>&1
    rc=$?
    printf '{"segment":%d,"start":"%s","end":"%s","exit":%d,"stop":"%s"}\n' "$n" "$(iso "$now")" "$(date -u +%FT%TZ)" "$rc" \
      "$(sed -n 's/.*stop_reason=\([a-z_]*\).*/\1/p' "$out/monitor.log" | tail -1)" >> "$EV/segments.jsonl"
    note "monitor segment $n exited $rc"
    verdict
    if [ "$rc" = 2 ]; then
      # The harness lost its subject (control plane or database gone past the
      # monitor's patience). The abort is on record; the run goes on.
      sleep 60
      continue
    fi
    # 0 or 1 before the end means a stop condition (a disk or size budget):
    # sampling on would only repeat it.
    break
  done
  touch "$STATE/done"
  progress
  note "run over; writing the final reports"
  reports || true
  verdict
  note "verdict $(cat "$EV/verdict")"
  # Stay up so the evidence can be collected and the copier keeps syncing.
  while true; do sleep 3600; done
}

case "${1:-run}" in
  run) run ;;
  reports) reports && verdict ;;
  # For cloudsql-drill.sh, which runs on a workstation and declares its
  # windows in the same evidence as the driver's own faults.
  leader) load_env; leader_pod ;;
  probe)
    # probe SECONDS FILE: a connection to the metadatabase every second, each
    # bounded at 2 s; FILE gets one line per change of state, then "done".
    last=""; stop=$(( $(date +%s) + $2 ))
    while [ "$(date +%s)" -lt "$stop" ]; do
      if PGCONNECT_TIMEOUT=2 psql "$SOAK_DATABASE_URL" -qtAc 'SELECT 1' >/dev/null 2>&1; then st=up; else st=down; fi
      [ "$st" != "$last" ] && echo "$(date +%s) $st" >> "$3"
      last="$st"; sleep 1
    done
    echo "done" >> "$3"
    ;;
  declare) load_env; declare_window "$2" "$3" "$4" "$5" ;;
  recovered)
    printf '{"kind":"%s","start":"%s","recovered":"%s","seconds":%d,"detail":"%s"}\n' \
      "$2" "$(iso "$3")" "$(iso "$4")" "$(($4 - $3))" "${5//\"/\'}" >> "$EV/faults-recovery.jsonl"
    note "fault $2 (from the workstation): took $(($4 - $3))s until recovered; $5"
    ;;
  *) echo "usage: driver-entry.sh run|reports|leader|declare KIND START END NOTE|recovered KIND START END DETAIL" >&2; exit 2 ;;
esac
