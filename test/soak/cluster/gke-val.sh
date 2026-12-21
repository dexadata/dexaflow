#!/usr/bin/env bash
#
# gke-val.sh: a short-lived GKE cluster for release validation, with every
# paid resource capped, labelled and scheduled for deletion.
#
#   bash test/soak/cluster/gke-val.sh create   --project P [--until 2026-12-13T12:00:00Z] [--spot]
#   bash test/soak/cluster/gke-val.sh pool-up  --project P --pool load --nodes 3 --hours 6 [--zones both] [--spot]
#   bash test/soak/cluster/gke-val.sh pool-down --project P --pool load
#   bash test/soak/cluster/gke-val.sh sql-up   --project P --hours 4
#   bash test/soak/cluster/gke-val.sh sql-failover --project P
#   bash test/soak/cluster/gke-val.sh sql-pitr --project P --at 2026-12-04T15:00:00Z --hours 3
#   bash test/soak/cluster/gke-val.sh sql-down --project P
#   bash test/soak/cluster/gke-val.sh bind     --project P --namespace NS
#   bash test/soak/cluster/gke-val.sh status   --project P
#   bash test/soak/cluster/gke-val.sh teardown --project P
#
# What `create` makes, and the cap on each:
#   * a regional cluster (control plane in three zones, the zone-loss test
#     needs that) with one node pool "soak" of fixed size: --nodes per zone in
#     two zones, no autoscaling, no node auto-provisioning, Dataplane V2 (so
#     NetworkPolicy is enforced), Workload Identity, system logs only (task
#     logs never reach Cloud Logging, which bills by volume), and a maintenance
#     exclusion until --until so no upgrade lands mid-soak;
#   * a StorageClass "val-balanced" that labels every disk it creates with
#     purpose=dexaflow-val, so teardown finds each one;
#   * an evidence bucket (us-central1, uniform access, objects deleted after
#     120 days) and a service account that may write only to it, bound to
#     the soak namespaces through Workload Identity;
#   * a Cloud Scheduler job that deletes the cluster at --until, whatever
#     happens to this laptop, and a reaper service account that runs it;
#   * a budget on the billing account, filtered to purpose=dexaflow-val, that
#     alerts at 50%, 90% and 100% of the spend before credits (alerts only:
#     a budget never stops spend, and credits would hide it).
#
# `pool-up` adds a fixed-size pool for a test window (at most 4 nodes in all
# and 72 hours, in the first zone, or --zones both for the zone-loss test) with its own
# deletion job, after checking the region's CPU quota; `sql-up` the smallest
# regional Cloud SQL for the failover and PITR drill, no storage
# auto-increase, with its own deletion job (create the pool first: the
# instance admits the nodes' addresses only). `sql-failover` forces its
# failover; `sql-pitr` clones it to a point in time as <cluster>-sql-pitr,
# with its own deletion job, and writes that instance's host to the secret
# cloudsql-pitr. `bind` lets one more namespace's driver and control plane
# act as the evidence account (create binds the usual ones). `teardown`
# deletes the namespaces first (so their disks are released), then the
# jobs, Cloud SQL, the cluster and the labelled disks, and lists anything
# left. It refuses while the evidence in the bucket is older
# than an hour, unless --force-no-evidence.
#
# --spot makes the nodes of `create` or `pool-up` Spot VMs, at roughly a
# third of the on-demand price. GKE may reclaim one at any time, which the
# soak sees as a node loss: use it for the 24 hour run of a minor (level 2 of
# ADR 0118), where that is one more fault, and leave it off for a 7 day soak
# whose missed-slot count should only reflect the planned faults.
#
# It never touches a resource it did not name: every name below starts with
# the cluster name, and every delete is by that name or by the label.
set -euo pipefail

PROJECT=""
REGION="us-central1"
SOAK_ZONES="us-central1-a,us-central1-b"
CLUSTER="dexaflow-val"
MACHINE="e2-standard-4"
NODES=1
POOL=""
HOURS=""
UNTIL=""
BUDGET=""
FORCE=0
ZONES="one"
AT=""
SQL_NS="dexaflow-drill"
LABELS="purpose=dexaflow-val"
NAMESPACES="dexaflow-soak dexaflow-load dexaflow-resilience dexaflow-upgrade dexaflow-drill"
MAX_POOL_NODES=4
SPOT=""   # set to 1 by --spot
MAX_POOL_HOURS=72   # a 48 h soak plus its setup and collection

usage() { sed -n '2,/^set -euo/p' "$0" | sed '$d; s/^# \{0,1\}//'; }
log()  { printf '\033[1;34m==>\033[0m %s\n' "$*"; }
ok()   { printf '\033[1;32m ok\033[0m %s\n' "$*"; }
warn() { printf '\033[1;33mwarn\033[0m %s\n' "$*" >&2; }
die()  { printf '\033[1;31merror\033[0m %s\n' "$*" >&2; exit 2; }

CMD="${1:-}"; [ $# -gt 0 ] && shift
while [ $# -gt 0 ]; do
  case "$1" in
    --project) PROJECT="${2:?}"; shift 2 ;;
    --cluster) CLUSTER="${2:?}"; shift 2 ;;
    --machine) MACHINE="${2:?}"; shift 2 ;;
    --nodes) NODES="${2:?}"; shift 2 ;;
    --pool) POOL="${2:?}"; shift 2 ;;
    --hours) HOURS="${2:?}"; shift 2 ;;
    --until) UNTIL="${2:?}"; shift 2 ;;
    --budget) BUDGET="${2:?}"; shift 2 ;;
    --zones) ZONES="${2:?}"; shift 2 ;;
    --at) AT="${2:?}"; shift 2 ;;
    --namespace) SQL_NS="${2:?}"; shift 2 ;;
    --force-no-evidence) FORCE=1; shift ;;
    --spot) SPOT=1; shift ;;
    -h|--help) usage; exit 0 ;;
    *) die "unknown flag: $1" ;;
  esac
done
case "$CMD" in create|pool-up|pool-down|sql-up|sql-failover|sql-pitr|sql-down|bind|status|teardown) ;; *) usage; exit 2 ;; esac
[ -n "$PROJECT" ] || die "--project is required"
case "$CLUSTER" in *showcase*) die "refusing a cluster name that contains 'showcase'" ;; esac
command -v gcloud >/dev/null || die "gcloud is required"
command -v kubectl >/dev/null || die "kubectl is required"

G() { gcloud --project "$PROJECT" --quiet "$@"; }
BUCKET="$PROJECT-$CLUSTER-evidence"
EVIDENCE_SA="$CLUSTER-evidence@$PROJECT.iam.gserviceaccount.com"
REAPER_SA="$CLUSTER-reaper@$PROJECT.iam.gserviceaccount.com"
CTX="gke_${PROJECT}_${REGION}_${CLUSTER}"
SQL="$CLUSTER-sql"
SQL_PITR="$CLUSTER-sql-pitr"

# epoch_of ISO prints seconds since the epoch (GNU or BSD date).
epoch_of() { date -u -d "$1" +%s 2>/dev/null || date -u -j -f '%Y-%m-%dT%H:%M:%SZ' "$1" +%s; }
iso_in_hours() { local t=$(( $(date -u +%s) + $1 * 3600 )); date -u -d "@$t" +%Y-%m-%dT%H:%M:%SZ 2>/dev/null || date -u -r "$t" +%Y-%m-%dT%H:%M:%SZ; }
# cron_at ISO prints a cron line that fires at that minute (yearly; teardown
# deletes the job long before it could fire again).
cron_at() {
  local e; e="$(epoch_of "$1")"
  date -u -d "@$e" '+%M %H %d %m *' 2>/dev/null || date -u -r "$e" '+%M %H %d %m *'
}

# reaper_job NAME ISO URI: a one-shot DELETE of URI at ISO, as the reaper.
reaper_job() {
  local name="$1" at="$2" uri="$3"
  G scheduler jobs delete "$name" --location "$REGION" >/dev/null 2>&1 || true
  G scheduler jobs create http "$name" --location "$REGION" \
    --schedule "$(cron_at "$at")" --time-zone UTC --http-method DELETE --uri "$uri" \
    --oauth-service-account-email "$REAPER_SA" \
    --oauth-token-scope https://www.googleapis.com/auth/cloud-platform \
    --max-retry-attempts 3 --attempt-deadline 300s >/dev/null
  ok "scheduled deletion $name at $at"
}

cluster_exists() { G container clusters describe "$CLUSTER" --region "$REGION" --format='value(name)' >/dev/null 2>&1; }

# ── create ────────────────────────────────────────────────────────────────────
if [ "$CMD" = create ]; then
  [ -n "$UNTIL" ] || UNTIL="$(iso_in_hours 264)"
  until_e="$(epoch_of "$UNTIL")" || die "--until must be like 2026-12-13T12:00:00Z"
  [ "$until_e" -gt "$(date -u +%s)" ] || die "--until is in the past"
  [ $(( until_e - $(date -u +%s) )) -le $(( 21 * 86400 )) ] || die "--until must be within 21 days"
  [ "$NODES" -ge 1 ] && [ "$NODES" -le 2 ] || die "--nodes for the soak pool is 1 or 2 per zone"
  expires="$(echo "$UNTIL" | cut -c1-10)"

  log "enabling the APIs this needs"
  G services enable container.googleapis.com storage.googleapis.com cloudscheduler.googleapis.com \
    sqladmin.googleapis.com iam.googleapis.com billingbudgets.googleapis.com >/dev/null

  log "service accounts"
  G iam service-accounts describe "$EVIDENCE_SA" >/dev/null 2>&1 \
    || G iam service-accounts create "$CLUSTER-evidence" --display-name "$CLUSTER evidence writer" >/dev/null
  G iam service-accounts describe "$REAPER_SA" >/dev/null 2>&1 \
    || G iam service-accounts create "$CLUSTER-reaper" --display-name "$CLUSTER scheduled deletion" >/dev/null
  G projects add-iam-policy-binding "$PROJECT" --member "serviceAccount:$REAPER_SA" \
    --role roles/container.clusterAdmin --condition=None >/dev/null
  G projects add-iam-policy-binding "$PROJECT" --member "serviceAccount:$REAPER_SA" \
    --role roles/cloudsql.admin --condition=None >/dev/null
  ok "$EVIDENCE_SA, $REAPER_SA"

  log "evidence bucket gs://$BUCKET"
  if ! G storage buckets describe "gs://$BUCKET" >/dev/null 2>&1; then
    lc="$(mktemp)"; echo '{"rule":[{"action":{"type":"Delete"},"condition":{"age":120}}]}' > "$lc"
    G storage buckets create "gs://$BUCKET" --location "$REGION" --uniform-bucket-level-access \
      --public-access-prevention --default-storage-class STANDARD --lifecycle-file "$lc" >/dev/null
    rm -f "$lc"
    G storage buckets update "gs://$BUCKET" --update-labels "$LABELS" >/dev/null
  fi
  G storage buckets add-iam-policy-binding "gs://$BUCKET" --member "serviceAccount:$EVIDENCE_SA" \
    --role roles/storage.objectAdmin >/dev/null
  ok "bucket ready; objects expire after 120 days"

  if cluster_exists; then
    warn "cluster $CLUSTER already exists; keeping it"
  else
    log "creating regional cluster $CLUSTER (a few minutes)"
    G container clusters create "$CLUSTER" --region "$REGION" --node-locations "$SOAK_ZONES" \
      --release-channel regular \
      --num-nodes "$NODES" --machine-type "$MACHINE" --disk-type pd-balanced --disk-size 100 \
      --node-labels soak.dexaflow.io/pool=soak --labels "$LABELS,expires=$expires" \
      --enable-dataplane-v2 --workload-pool "$PROJECT.svc.id.goog" --workload-metadata GKE_METADATA \
      --logging SYSTEM --monitoring SYSTEM --no-enable-managed-prometheus \
      --enable-shielded-nodes --enable-autorepair ${SPOT:+--spot} \
      >/dev/null
    # Its own node pool is created with the cluster, so it is fixed-size from
    # the start: no --enable-autoscaling, and auto-provisioning stays off.
  fi
  G container clusters update "$CLUSTER" --region "$REGION" \
    --add-maintenance-exclusion-name soak-window \
    --add-maintenance-exclusion-start "$(date -u +%Y-%m-%dT%H:%M:%SZ)" \
    --add-maintenance-exclusion-end "$UNTIL" \
    --add-maintenance-exclusion-scope no_upgrades >/dev/null 2>&1 \
    || warn "maintenance exclusion not set (it may already exist)"
  ok "cluster up, no upgrades until $UNTIL"

  G container clusters get-credentials "$CLUSTER" --region "$REGION" >/dev/null
  log "StorageClass val-balanced (labels every disk purpose=dexaflow-val)"
  kubectl --context "$CTX" apply -f - >/dev/null <<EOF
apiVersion: storage.k8s.io/v1
kind: StorageClass
metadata: {name: val-balanced}
provisioner: pd.csi.storage.gke.io
parameters:
  type: pd-balanced
  labels: purpose=dexaflow-val,expires=$expires
reclaimPolicy: Delete
volumeBindingMode: WaitForFirstConsumer
allowVolumeExpansion: false
EOF
  log "Workload Identity: the soak namespaces may act as $EVIDENCE_SA"
  for ns in $NAMESPACES; do
    for ksa in soak-driver dexaflow; do
      G iam service-accounts add-iam-policy-binding "$EVIDENCE_SA" --role roles/iam.workloadIdentityUser \
        --member "serviceAccount:$PROJECT.svc.id.goog[$ns/$ksa]" >/dev/null
    done
  done
  ok "bindings for: $NAMESPACES"

  reaper_job "$CLUSTER-expire" "$UNTIL" \
    "https://container.googleapis.com/v1/projects/$PROJECT/locations/$REGION/clusters/$CLUSTER"

  if [ -n "$BUDGET" ]; then
    acct="$(G billing projects describe "$PROJECT" --format='value(billingAccountName)' | sed 's|billingAccounts/||')"
    if [ -n "$acct" ]; then
      G billing budgets create --billing-project "$PROJECT" --billing-account "$acct" --display-name "$CLUSTER" \
        --budget-amount "$BUDGET" --filter-projects "projects/$PROJECT" --filter-labels "purpose=dexaflow-val" \
        --credit-types-treatment exclude-all-credits \
        --threshold-rule percent=0.5 --threshold-rule percent=0.9 --threshold-rule percent=1.0 >/dev/null \
        && ok "budget $BUDGET on purpose=dexaflow-val (alerts only)" || warn "budget not created"
    fi
  fi

  echo
  ok "done. kubectl context: $CTX"
  echo "  evidence bucket:   gs://$BUCKET"
  echo "  evidence account:  $EVIDENCE_SA"
  echo "  storage class:     val-balanced"
  echo "  deleted at:        $UNTIL (job $CLUSTER-expire), or earlier with: gke-val.sh teardown --project $PROJECT"
  exit 0
fi

# ── pool-up / pool-down ───────────────────────────────────────────────────────
if [ "$CMD" = pool-up ]; then
  [ -n "$POOL" ] && [ -n "$HOURS" ] || die "pool-up needs --pool and --hours"
  case "$POOL" in soak|default-pool) die "the soak pool is not managed here" ;; esac
  case "$ZONES" in
    one) locs="${SOAK_ZONES%%,*}"; nzones=1 ;;
    both) locs="$SOAK_ZONES"; nzones=2 ;;
    *) die "--zones must be one or both" ;;
  esac
  [ "$NODES" -ge 1 ] && [ $(( NODES * nzones )) -le "$MAX_POOL_NODES" ] || die "--nodes per zone times zones must be 1..$MAX_POOL_NODES"
  [ "$HOURS" -ge 1 ] && [ "$HOURS" -le "$MAX_POOL_HOURS" ] || die "--hours must be 1..$MAX_POOL_HOURS"
  # A pool the quota cannot hold fails half-made; check first.
  want=$(( NODES * nzones * $(G compute machine-types describe "$MACHINE" --zone "${SOAK_ZONES%%,*}" --format='value(guestCpus)') ))
  read -r qlimit qusage <<<"$(G compute regions describe "$REGION" --format=json \
    | python3 -c 'import json,sys; q=[x for x in json.load(sys.stdin)["quotas"] if x["metric"]=="CPUS"][0]; print(int(q["limit"]), int(q["usage"]))')"
  [ $(( qusage + want )) -le "$qlimit" ] || die "the pool needs $want vCPUs; $REGION has $qusage of $qlimit in use"
  at="$(iso_in_hours "$HOURS")"
  log "pool $POOL: $NODES x $MACHINE in each of $locs ($want vCPUs, quota $qusage of $qlimit used), fixed size, deleted at $at"
  G container node-pools create "$POOL" --cluster "$CLUSTER" --region "$REGION" \
    --node-locations "$locs" --num-nodes "$NODES" --machine-type "$MACHINE" \
    --disk-type pd-balanced --disk-size 100 --node-labels "soak.dexaflow.io/pool=$POOL" \
    --labels "$LABELS,expires=$(echo "$at" | cut -c1-10)" --workload-metadata GKE_METADATA \
    --enable-autorepair ${SPOT:+--spot} >/dev/null
  reaper_job "$CLUSTER-pool-$POOL-expire" "$at" \
    "https://container.googleapis.com/v1/projects/$PROJECT/locations/$REGION/clusters/$CLUSTER/nodePools/$POOL"
  exit 0
fi
if [ "$CMD" = pool-down ]; then
  [ -n "$POOL" ] || die "pool-down needs --pool"
  case "$POOL" in soak|default-pool) die "the soak pool goes with teardown, not here" ;; esac
  G container node-pools delete "$POOL" --cluster "$CLUSTER" --region "$REGION" >/dev/null || warn "pool $POOL not deleted"
  G scheduler jobs delete "$CLUSTER-pool-$POOL-expire" --location "$REGION" >/dev/null 2>&1 || true
  ok "pool $POOL gone"
  exit 0
fi

# ── sql-up / sql-down ─────────────────────────────────────────────────────────
if [ "$CMD" = sql-up ]; then
  [ -n "$HOURS" ] || die "sql-up needs --hours"
  [ "$HOURS" -ge 1 ] && [ "$HOURS" -le 8 ] || die "--hours must be 1..8"
  command -v openssl >/dev/null || die "openssl is required"
  at="$(iso_in_hours "$HOURS")"
  # Pods leave through their node's address, so the authorized networks are
  # the nodes' external IPs and nothing else; TLS is required.
  nets="$(G compute instances list --filter="labels.goog-k8s-cluster-name=$CLUSTER" \
    --format='value(networkInterfaces[0].accessConfigs[0].natIP)' | sed '/^$/d; s|$|/32|' | paste -sd, -)"
  [ -n "$nets" ] || die "no node external IPs found for $CLUSTER"
  log "Cloud SQL $SQL: smallest regional Enterprise, PITR on, 10 GB fixed, deleted at $at"
  pass="$(openssl rand -hex 24)"
  G sql instances create "$SQL" --region "$REGION" --database-version POSTGRES_18 --edition enterprise \
    --tier db-custom-1-3840 --availability-type REGIONAL --storage-type SSD --storage-size 10 \
    --no-storage-auto-increase --backup-start-time 03:00 --enable-point-in-time-recovery \
    --ssl-mode ENCRYPTED_ONLY --authorized-networks "$nets" --no-deletion-protection \
    --root-password "$pass" >/dev/null
  # Labelled so the budget's purpose filter sees the spend; the GA track of
  # `sql instances patch` refuses --update-labels.
  G beta sql instances patch "$SQL" --update-labels "$LABELS" >/dev/null || warn "labels not set on $SQL"
  ip="$(G sql instances describe "$SQL" --format='value(ipAddresses[0].ipAddress)')"
  kubectl --context "$CTX" create ns "$SQL_NS" --dry-run=client -o yaml | kubectl --context "$CTX" apply -f - >/dev/null
  kubectl --context "$CTX" label ns "$SQL_NS" soak.dexaflow.io/owner=soak-cluster --overwrite >/dev/null
  kubectl --context "$CTX" -n "$SQL_NS" create secret generic cloudsql \
    --from-literal=host="$ip" --from-literal=user=postgres --from-literal=password="$pass" \
    --dry-run=client -o yaml | kubectl --context "$CTX" apply -f - >/dev/null
  unset pass
  ok "$SQL at $ip; credentials in secret $SQL_NS/cloudsql (never printed)"
  reaper_job "$CLUSTER-sql-expire" "$at" \
    "https://sqladmin.googleapis.com/v1/projects/$PROJECT/instances/$SQL"
  exit 0
fi
if [ "$CMD" = sql-failover ]; then
  G sql instances describe "$SQL" >/dev/null 2>&1 || die "no instance $SQL"
  t0="$(date -u +%s)"
  log "forcing the failover of $SQL"
  G sql instances failover "$SQL" >/dev/null || die "failover of $SQL failed"
  ok "failover of $SQL done in $(( $(date -u +%s) - t0 ))s (operation time)"
  exit 0
fi
if [ "$CMD" = sql-pitr ]; then
  [ -n "$AT" ] && [ -n "$HOURS" ] || die "sql-pitr needs --at and --hours"
  [ "$HOURS" -ge 1 ] && [ "$HOURS" -le 8 ] || die "--hours must be 1..8"
  epoch_of "$AT" >/dev/null || die "--at must be like 2026-12-04T15:00:00Z"
  G sql instances describe "$SQL_PITR" >/dev/null 2>&1 && die "$SQL_PITR exists; sql-down removes it"
  at="$(iso_in_hours "$HOURS")"
  t0="$(date -u +%s)"
  log "cloning $SQL to $SQL_PITR at the point $AT"
  # The deletion job first: a clone that outlives this script still goes away.
  reaper_job "$CLUSTER-sql-pitr-expire" "$at" \
    "https://sqladmin.googleapis.com/v1/projects/$PROJECT/instances/$SQL_PITR"
  # gcloud stops waiting before a slow clone ends, so start it and wait for the
  # operation itself.
  G sql instances clone "$SQL" "$SQL_PITR" --point-in-time "$AT" --async >/dev/null || die "clone of $SQL failed"
  op=""
  for _ in $(seq 1 12); do
    op="$(G sql operations list --instance "$SQL_PITR" --filter='operationType=CLONE' --limit 1 --format='value(name)' 2>/dev/null || true)"
    [ -n "$op" ] && break
    sleep 5
  done
  [ -n "$op" ] || die "no clone operation found on $SQL_PITR"
  G sql operations wait "$op" --timeout=3600 >/dev/null || die "clone operation $op failed or passed an hour"
  state="$(G sql instances describe "$SQL_PITR" --format='value(state)')"
  [ "$state" = RUNNABLE ] || die "$SQL_PITR is $state after its clone operation"
  G beta sql instances patch "$SQL_PITR" --update-labels "$LABELS" >/dev/null || warn "labels not set on $SQL_PITR"
  ip="$(G sql instances describe "$SQL_PITR" --format='value(ipAddresses[0].ipAddress)')"
  # The clone keeps the users and passwords of the source; only the host moves.
  kubectl --context "$CTX" -n "$SQL_NS" get secret cloudsql -o json \
    | python3 -c 'import json,sys,base64; d=json.load(sys.stdin); d["metadata"]={"name":"cloudsql-pitr"}; d["data"]["host"]=base64.b64encode(sys.argv[1].encode()).decode(); print(json.dumps(d))' "$ip" \
    | kubectl --context "$CTX" -n "$SQL_NS" apply -f - >/dev/null || die "writing secret cloudsql-pitr"
  ok "$SQL_PITR at $ip, restored to $AT in $(( $(date -u +%s) - t0 ))s; host in secret $SQL_NS/cloudsql-pitr"
  exit 0
fi
if [ "$CMD" = sql-down ]; then
  for i in "$SQL_PITR" "$SQL"; do
    G sql instances describe "$i" >/dev/null 2>&1 || continue
    G sql instances delete "$i" >/dev/null || warn "$i not deleted"
  done
  G scheduler jobs delete "$CLUSTER-sql-expire" --location "$REGION" >/dev/null 2>&1 || true
  G scheduler jobs delete "$CLUSTER-sql-pitr-expire" --location "$REGION" >/dev/null 2>&1 || true
  ok "$SQL and $SQL_PITR gone"
  exit 0
fi

# ── bind ──────────────────────────────────────────────────────────────────────
if [ "$CMD" = bind ]; then
  case "$SQL_NS" in dexaflow-*) ;; *) die "--namespace must start with dexaflow-" ;; esac
  for ksa in soak-driver dexaflow; do
    G iam service-accounts add-iam-policy-binding "$EVIDENCE_SA" --role roles/iam.workloadIdentityUser \
      --member "serviceAccount:$PROJECT.svc.id.goog[$SQL_NS/$ksa]" >/dev/null
  done
  ok "namespace $SQL_NS may act as $EVIDENCE_SA"
  exit 0
fi

# ── status ────────────────────────────────────────────────────────────────────
leftovers() {
  echo "-- cluster";      G container clusters list --filter="name=$CLUSTER" --format='table(name,location,status,currentNodeCount)' 2>/dev/null
  echo "-- node pools";   cluster_exists && G container node-pools list --cluster "$CLUSTER" --region "$REGION" --format='table(name,config.machineType,initialNodeCount,locations.list())' 2>/dev/null
  echo "-- cloud sql";    G sql instances list --filter="name:$SQL" --format='table(name,state,settings.tier)' 2>/dev/null
  echo "-- jobs";         G scheduler jobs list --location "$REGION" --filter="name~$CLUSTER" --format='table(name.basename(),schedule,state)' 2>/dev/null
  echo "-- disks";        G compute disks list --filter="labels.purpose=dexaflow-val" --format='table(name,zone.basename(),sizeGb,users.len())' 2>/dev/null
  echo "-- addresses";    G compute addresses list --filter="name~$CLUSTER OR description~$CLUSTER" --format='table(name,region.basename(),status)' 2>/dev/null
  echo "-- bucket";       G storage du -s "gs://$BUCKET" 2>/dev/null || echo "(none)"
}
if [ "$CMD" = status ]; then
  leftovers
  exit 0
fi

# ── teardown ──────────────────────────────────────────────────────────────────
if [ "$FORCE" != 1 ]; then
  log "checking that the evidence in gs://$BUCKET is current"
  fresh=0
  for f in $(G storage ls "gs://$BUCKET/evidence/*/state/copied-at" 2>/dev/null); do
    t="$(G storage cat "$f" 2>/dev/null | tr -d '\n')"
    [ -n "$t" ] && [ $(( $(date -u +%s) - $(epoch_of "$t") )) -le 3600 ] && fresh=1
  done
  [ "$fresh" = 1 ] || die "no evidence copied to the bucket in the past hour; collect first, or pass --force-no-evidence"
  ok "evidence is current"
fi

if cluster_exists; then
  G container clusters get-credentials "$CLUSTER" --region "$REGION" >/dev/null
  for ns in $(kubectl --context "$CTX" get ns -l soak.dexaflow.io/owner=soak-cluster -o jsonpath='{.items[*].metadata.name}'); do
    log "deleting namespace $ns (its disks are released with it)"
    if command -v helm >/dev/null; then
      for rel in $(helm --kube-context "$CTX" -n "$ns" list -q 2>/dev/null); do
        helm --kube-context "$CTX" -n "$ns" uninstall "$rel" --wait --timeout 5m >/dev/null 2>&1 || true
      done
    fi
    kubectl --context "$CTX" delete ns "$ns" --wait=true --timeout=10m >/dev/null || warn "namespace $ns did not finish deleting"
  done
fi

log "deleting the scheduled jobs"
for j in $(G scheduler jobs list --location "$REGION" --filter="name~$CLUSTER" --format='value(name.basename())' 2>/dev/null); do
  G scheduler jobs delete "$j" --location "$REGION" >/dev/null && ok "job $j"
done
for i in "$SQL_PITR" "$SQL"; do
  if G sql instances describe "$i" >/dev/null 2>&1; then
    log "deleting Cloud SQL $i"; G sql instances delete "$i" >/dev/null && ok "$i"
  fi
done
if cluster_exists; then
  log "deleting cluster $CLUSTER (a few minutes)"
  G container clusters delete "$CLUSTER" --region "$REGION" >/dev/null && ok "$CLUSTER"
fi
log "deleting disks labelled purpose=dexaflow-val that nothing uses"
for d in $(G compute disks list --filter="labels.purpose=dexaflow-val AND -users:*" --format='value(name,zone.basename())' | tr '\t' '@'); do
  G compute disks delete "${d%@*}" --zone "${d#*@}" >/dev/null && ok "disk ${d%@*}"
done
echo
log "what is left (the bucket stays on purpose; its objects expire after 120 days):"
leftovers
