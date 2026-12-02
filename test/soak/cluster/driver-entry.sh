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

inject() { # kind seconds
  local kind="$1" secs="$2" t0 t1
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
  esac
  t1="$(date +%s)"
  note "fault $kind: declared ${secs}s, took $((t1 - t0))s until recovered"
  printf '{"kind":"%s","start":"%s","recovered":"%s","seconds":%d}\n' "$kind" "$(iso "$t0")" "$(iso "$t1")" "$((t1 - t0))" >> "$EV/faults-recovery.jsonl"
}

fault_loop() {
  local i=0 spec kind secs pct at now
  for spec in $SOAK_FAULTS; do
    i=$((i + 1))
    IFS=: read -r kind secs pct <<<"$spec"
    at=$(( SOAK_START + (SOAK_END - SOAK_START) * pct / 100 ))
    [ -f "$STATE/fault-$i.done" ] && continue
    now="$(date +%s)"
    if [ "$now" -gt $((at + 600)) ]; then
      # The driver was down when this was due. Injecting it late would put it
      # somewhere the plan did not, so it is skipped and recorded.
      note "fault $i ($kind at ${pct}%) was due at $(iso "$at") while the driver was down; skipped"
      echo "skipped" > "$STATE/fault-$i.done"
      continue
    fi
    [ "$now" -lt "$at" ] && sleep $((at - now))
    [ -f "$STATE/done" ] && return 0
    note "fault $i: $kind ${secs}s at ${pct}%"
    inject "$kind" "$secs"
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
  *) echo "usage: driver-entry.sh run|reports" >&2; exit 2 ;;
esac
