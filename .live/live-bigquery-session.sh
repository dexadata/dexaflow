#!/usr/bin/env bash
# One live BigQuery session: the BigQuery sink on engine-next, the change
# sinks (G1 + G2, branch live/bigquery-merge) and the BigQuery source
# (PR 3276), against project cp-leoflow-dev.
#
# Run it after `gcloud auth login` and `gcloud auth application-default login`:
#   bash live-bigquery-session.sh
#
# It creates a dataset and a bucket with names unique to this run, refuses to
# start if either already exists, and on exit (also on failure or Ctrl+C)
# deletes only what it created. It never changes the gcloud configuration.
set -uo pipefail

PROJECT=${PROJECT:-cp-leoflow-dev}
SUITES=${SUITES:-next merge source}
NEXT_REF=${NEXT_REF:-origin/engine-next}
REPO=${REPO:-$HOME/dev/dexaflow}
RUN=$(date -u +%Y%m%d%H%M%S)
DATASET=dexaflow_live_$RUN
BUCKET=cp-leoflow-dev-dexaflow-live-$RUN
WORK=$(mktemp -d "${TMPDIR:-/tmp}/bqlive.XXXXXX")
LOG=$WORK/live.log
SUMMARY=${SUMMARY:-$HOME/bq-live-$RUN.txt}

# With USE_ADC=1, gcloud and bq run on a fresh access token from the
# application default login, taken for each call and never logged or passed
# where `setup` records the command.
if [ "${USE_ADC:-0}" = 1 ]; then
  adc_token() { command gcloud auth application-default print-access-token 2>/dev/null; }
  gcloud() { CLOUDSDK_AUTH_ACCESS_TOKEN=$(adc_token) command gcloud "$@"; }
  bq() { command bq --oauth_access_token="$(adc_token)" "$@"; }
fi

made_dataset=0
made_bucket=0
worktrees=()

say() { printf '%s\n' "$*" | tee -a "$LOG" >&2; }

cleanup() {
  local code=$?
  trap - EXIT INT TERM
  say "--- cleanup"
  if [ "$made_dataset" = 1 ]; then
    bq --project_id="$PROJECT" rm -r -f -d "$PROJECT:$DATASET" && say "deleted dataset $DATASET" || say "FAILED to delete dataset $PROJECT:$DATASET (delete it by hand)"
  fi
  if [ "$made_bucket" = 1 ]; then
    gcloud storage rm -r "gs://$BUCKET" --project="$PROJECT" --quiet && say "deleted bucket $BUCKET" || say "FAILED to delete bucket gs://$BUCKET (objects expire in 1 day; delete it by hand)"
  fi
  for w in ${worktrees[@]+"${worktrees[@]}"}; do
    git -C "$REPO" worktree remove -f "$w" >/dev/null 2>&1 && say "removed worktree $w"
  done
  cp "$LOG" "$SUMMARY.log" 2>/dev/null
  say "full log: $SUMMARY.log"
  rm -rf "$WORK"
  exit "$code"
}
trap cleanup EXIT
trap 'say "interrupted"; exit 130' INT TERM

setup() { say "+ $*"; "$@" >>"$LOG" 2>&1 || { say "SETUP FAILED: $* (see $LOG)"; exit 1; }; }

say "=== live BigQuery session $RUN in project $PROJECT"
setup git -C "$REPO" fetch origin engine-next live/bigquery-merge feat/engine-bigquery-source ${NEXT_REF#origin/}
setup gcloud services enable bigquery.googleapis.com bigquerystorage.googleapis.com storage.googleapis.com --project="$PROJECT"

if bq --project_id="$PROJECT" show "$PROJECT:$DATASET" >/dev/null 2>&1; then
  say "dataset $DATASET already exists: stopping"; exit 1
fi
setup bq --project_id="$PROJECT" --location=US mk -d "$PROJECT:$DATASET"
made_dataset=1

if gcloud storage buckets describe "gs://$BUCKET" --project="$PROJECT" >/dev/null 2>&1; then
  say "bucket $BUCKET already exists: stopping"; exit 1
fi
setup gcloud storage buckets create "gs://$BUCKET" --project="$PROJECT" --location=US --uniform-bucket-level-access
made_bucket=1
printf '{"rule":[{"action":{"type":"Delete"},"condition":{"age":1}}]}' >"$WORK/lifecycle.json"
setup gcloud storage buckets update "gs://$BUCKET" --project="$PROJECT" --lifecycle-file="$WORK/lifecycle.json"

for pair in next:$NEXT_REF merge:origin/live/bigquery-merge source:origin/feat/engine-bigquery-source; do
  case " $SUITES " in *" ${pair%%:*} "*) ;; *) continue;; esac
  name=${pair%%:*}; ref=${pair#*:}
  setup git -C "$REPO" worktree add -f --detach "$WORK/$name" "$ref"
  worktrees+=("$WORK/$name")
done

export CARGO_TARGET_DIR=${CARGO_TARGET_DIR:-$WORK/target}
export DEXAFLOW_ENGINE_TEST_BIGQUERY="project=$PROJECT dataset=$DATASET bucket=$BUCKET location=US"
export DEXAFLOW_ENGINE_TEST_BIGQUERY_SOURCE="project=$PROJECT"

results=()
costs=()
failed=0
suite() {
  local label=$1 dir=$2; shift 2
  say "=== $label"
  local out=$WORK/suite.out start
  start=$(date -u +%Y-%m-%dT%H:%M:%SZ)
  if (cd "$dir/engine" && "$@") >"$out" 2>&1 && ! grep -q 'is not set: skipping' "$out"; then
    results+=("PASS  $label")
  else
    results+=("FAIL  $label"); failed=1
  fi
  cat "$out" >>"$LOG"
  billing "$label" "$start"
}

# Bytes billed by the query and load jobs of this account in the suite's
# time window, and their price at list rates without the free tier
# (US$ 6.25 per TiB on demand; load jobs are free). A Storage Read API read
# is no job: its bytes are the "read" line the source suite prints, priced at
# US$ 1.10 per TiB.
billing() {
  local label=$1 start=$2 row
  sleep 5
  row=$(bq --project_id="$PROJECT" --location=US query --nouse_legacy_sql --format=csv --quiet \
    "SELECT COUNT(*) AS jobs, COUNTIF(job_type = 'LOAD') AS loads, IFNULL(SUM(total_bytes_billed), 0) AS billed, IFNULL(SUM(total_bytes_processed), 0) AS processed FROM \`region-us\`.INFORMATION_SCHEMA.JOBS_BY_USER WHERE creation_time >= TIMESTAMP('$start') AND NOT STARTS_WITH(IFNULL(query, ''), 'SELECT COUNT(*) AS jobs')" 2>>"$LOG" | tail -n 1)
  billed=$(printf '%s' "$row" | cut -d, -f3)
  case "$billed" in ''|*[!0-9]*) costs+=("$label: job statistics not read ($row)"); return;; esac
  costs+=("$label: jobs,loads,billed_bytes,processed_bytes = $row; list price US\$ $(awk -v b="$billed" 'BEGIN { printf "%.6f", b / 1099511627776 * 6.25 }')")
}
on() { case " $SUITES " in *" $1 "*) return 0;; esac; return 1; }
on next && suite "BigQuery sink on $NEXT_REF" "$WORK/next" cargo test -p dexaflow-sink-bigquery --test live -- --test-threads 1 --nocapture
on merge && suite "BigQuery change sinks G1 + G2" "$WORK/merge" cargo test -p dexaflow-sink-bigquery --test live -- --test-threads 1 --nocapture
on source && suite "BigQuery source (PR 3276)" "$WORK/source" cargo test -p dexaflow-source-bigquery --test live -- --nocapture

{
  echo "=== result of live BigQuery session $RUN"
  printf '%s\n' "${results[@]}"
  echo "--- billing (without free tier; expected cost with it: US\$ 0)"
  printf '%s\n' ${costs[@]+"${costs[@]}"}
  grep -E '^test .* \.\.\. (ok|FAILED|ignored)$|^test result:|is not set: skipping|^read ' "$LOG"
} | tee "$SUMMARY" >&2
say "summary: $SUMMARY"
exit "$failed"
