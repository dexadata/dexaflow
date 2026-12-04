# Cluster soak

The soak battery of `test/soak` on a real Kubernetes cluster: the Helm chart,
pod-per-task, source mode, one namespace with its own Postgres and Redis, for
up to 14 days, with the evidence kept outside the cluster. It covers the
cluster rows of the release soak gate (#2309): a week of scheduled load over a
history of 1M runs, with planned faults, and a scheduler that may be late but
may never skip a run without saying so.

| File | What it is |
|---|---|
| `soak-cluster.sh` | `up`, `status`, `collect`, `down`, `self-test`, run from a workstation with `kubectl` and `helm` |
| `driver-entry.sh` | the in-cluster half: fixture, monitor segments, faults, autovacuum samples, reports, verdict |
| `reports.sql` | whole-run reports: every due slot reconciled, punctuality per DAG and hour, dispatch per execution path |
| `gke-val.sh` | a capped, labelled, self-deleting GKE cluster for release validation |
| `cloudsql-drill.sh` | the Cloud SQL failover and point-in-time restore drill against a run on Cloud SQL |
| `upgrade.sh` | a Helm rolling upgrade with runs in flight (E10) on a run installed with the previous release |
| `noisy-tenant.sh` | Load Experiment 10 (noisy tenant) against a run installed with `--service-token` |
| `dags/` | the three soak DAGs adapted for pod-per-task ([why](dags/README.md)) |

## Running it

```bash
# A local rehearsal (k3d or kind): 2 hours, small history.
bash test/soak/cluster/soak-cluster.sh up --context k3d-soak --duration 2h --seed small

# The release soak on the validation cluster.
bash test/soak/cluster/soak-cluster.sh up --context gke_<project>_us-central1_dexaflow-val \
  --duration 7d --storage-class val-balanced --task-pool soak --control-pool soak \
  --bucket <project>-dexaflow-val-evidence --gsa dexaflow-val-evidence@<project>.iam.gserviceaccount.com

bash test/soak/cluster/soak-cluster.sh status  --context <ctx>
bash test/soak/cluster/soak-cluster.sh collect --context <ctx> --copy-to <dir>
bash test/soak/cluster/soak-cluster.sh down    --context <ctx>
```

`up` refuses a context whose name contains `showcase`, and a namespace it did
not create. `down` refuses until `collect` has run in the past hour.

## What `up` does

1. Namespace with a `ResourceQuota` (CPU, memory, pods, storage, no load
   balancers, no node ports) and a `LimitRange`.
2. Secrets generated with `openssl` and stored only in the cluster. The
   bootstrap admin password is also written, mode 0600, to the state directory
   (`~/.dexaflow-soak-cluster/<context>__<namespace>/admin-password`), for the
   UI. Nothing secret is printed or written to the evidence volume.
3. Postgres 16 (StatefulSet, with a `faultctl` container sharing its process
   namespace) and Redis 7 (`noeviction`).
4. The monitor, the fixture and the seeder, built for the nodes' architecture,
   and a checksum-verified `kubectl`, copied into the evidence volume. The
   driver starts the fixture as soon as its binary lands, and `up` waits for it,
   so the first operator run never meets a connection refused.
5. The chart with `profile: cluster`, source mode on the pinned runtime image,
   the task NetworkPolicy with private ranges blocked except the soak's own
   Postgres and fixture.
6. History: with the control plane scaled to 0, `test/load/query_plans` seeds
   1,000 DAGs, 1M runs, 5M task instances and 1M audit rows in a tenant of its
   own, pauses those DAGs and writes the query plans at that scale to
   `query-plans.md`.
7. A read-scoped API token for the monitor, the `soak_http` and `soak_pg`
   connections, and the seven DAGs. The two with `connectors` are registered by
   compile and push (#2628); the route each took is in `deploy-routes.txt`.
8. `run.env` with the absolute start and end, which starts the run.

## Faults

`--faults resilience` is the plan of the resilience window below. Each fault
time is a percentage of the run or `Nm`, minutes after its start.
`--faults standard` scales with the run: `pgpause` (every Postgres process
stopped, the cluster version of `docker pause`) for 45 s at 10%, 45% and 80%;
`restart` (the control-plane pod deleted) at 25%, 60% and 90%; `pgdown`
(Postgres scaled to 0) for 60 s at 35%. Each fault is declared in
`faults.jsonl` before it starts, and the time it actually took to recover is in
`faults-recovery.jsonl`. A fault that came due while the driver pod was down is
skipped and logged, not injected late.

## Evidence

All under `/evidence` in the driver pod, copied to
`gs://<bucket>/evidence/<namespace>/` every 5 minutes with `--bucket`, and
copied out by `collect`:

| Path | Content |
|---|---|
| `monitor/seg-NNN/` | the monitor's samples, violations, summary and verdict, one directory per segment |
| `segments.jsonl` | each monitor segment, its exit code and stop reason |
| `reports/slots-*.{txt,csv}` | every due slot of the run: ran, skipped because the previous run was still active, or missed |
| `reports/punctuality-*.csv` | due to queued and due to started, p50, p95, p99 and max, per DAG and per hour |
| `reports/dispatch-by-path.csv` | scheduled to queued and queued to running per hour, native against `airflow_operator` |
| `reports/outcomes.csv`, `task-outcomes.csv` | how runs and tasks ended |
| `autovacuum.tsv` | dead tuples, autovacuum runs and sizes of the hot tables, every 30 minutes |
| `faults.jsonl`, `faults-recovery.jsonl` | declared fault windows and measured recovery |
| `query-plans.md` | EXPLAIN ANALYZE of the hot queries over the seeded history |
| `verdict` | `PENDING`, `PASS`, `ABORTED` or `FAIL` |

The verdict is `FAIL` when any monitor segment found a violation or when the
whole-run reconciliation finds a missed slot: a due instant with no run and no
earlier run still active to explain it. Lateness is reported, not failed on,
beyond the monitor's own per-sample budget.

## The resilience window

The production profile under faults that take leadership away (#2309, #2310):
two control-plane replicas spread over two zones, Cloud SQL as the
metadatabase, task logs in a bucket, on a pool of its own so the week-long
soak never sees a node-level fault.

```bash
P=<project>; CTX=gke_${P}_us-central1_dexaflow-val
bash test/soak/cluster/gke-val.sh pool-up --project $P --pool resil --zones both --nodes 2 --hours 10
bash test/soak/cluster/gke-val.sh sql-up  --project $P --hours 8          # writes dexaflow-drill/cloudsql
bash test/soak/cluster/soak-cluster.sh up --context $CTX --namespace dexaflow-drill \
  --duration 6h --faults resilience --seed small --replicas 2 --external-db cloudsql \
  --control-pool resil --task-pool resil --fault-pool resil --zone-pin us-central1-b \
  --storage-class val-balanced --bucket $P-dexaflow-val-evidence --log-bucket $P-dexaflow-val-evidence \
  --gsa dexaflow-val-evidence@$P.iam.gserviceaccount.com --label resilience
# at minute 270, inside the run:
bash test/soak/cluster/cloudsql-drill.sh failover --project $P --context $CTX
# after the run ends:
bash test/soak/cluster/cloudsql-drill.sh pitr --project $P --context $CTX
```

| Fault | What the driver does | Judged by |
|---|---|---|
| `leaderkill` | finds the leader (the pod whose scheduler loop counter moves, read through the pod proxy) and deletes it with no grace, every 10 minutes for 2 hours | seconds until a leader ticks again; no missed slot |
| `standbytakeover` | the same kill with every node of the pool cordoned for 60 s, so no replacement pod can start and the standby must take the lock (minutes 90, 110 and 130). A plain kill is usually won by the replacement pod, which starts within the standby's 5 s retry | seconds from the kill to the standby's "became scheduler leader" in its log |
| `bucketdown` | a NetworkPolicy leaves the control plane only the pods of the cluster (through a namespaceSelector, since an ipBlock does not match pods under Dataplane V2), private ranges, the API server and the database for 5 minutes, so the object store hangs | tasks still end as they should; no restart |
| `zoneloss` | taints every node of the pool in the zone not pinned with `NoExecute` for 10 minutes; when the leader runs in the pinned zone, it is first killed with that zone cordoned, so the zone lost holds the leader | a replica in the other zone leads; tasks are re-placed as infra |
| `clockskew` | a privileged pod stops time sync on the leader's node and moves its clock 120 s ahead for 10 minutes, then back; when the leader shares a node with the in-namespace Postgres, it is killed first with that node cordoned, so the two clocks differ | leadership and leases hold or move cleanly; no task fails as a user failure |
| `drain` | cordons the node of a running task pod and evicts this namespace's pods on it through the Eviction API | the task is re-placed as infra and no user retry is consumed (E6) |
| `sqlfailover` | `cloudsql-drill.sh failover`: Cloud SQL failover while a probe connects every second | seconds the database refused connections, seconds until a leader ticks |
| `pitr` | `cloudsql-drill.sh pitr`: a bad change, then a clone to 10 minutes before it, the release repointed | recovery time; schema, API, restored rows, no slot with two runs |

The zone loss is a taint, not a lost zone: the regional GKE control plane, the
zonal disks and the network of that zone stay up. It shows what Dexaflow does
when every node it runs on in a zone goes; a real zone outage adds the rest.

## The load window

Warm pools against pod-per-task (checklist F1), on both execution paths, and a
noisy tenant (#2313). Two installs side by side on one pool, the same seven
DAGs on the same schedules, so both arms see the same contention; the only
difference is `--warm-pools` and the security posture it requires (ADR 0058
D2). Compare `reports/dispatch-by-path.csv` of the two namespaces: queued to
running per hour, native and `airflow_operator` apart.

`--task-pool` keeps task pods on the pool through a MutatingAdmissionPolicy
scoped to the namespace, not through `node_selector` in the projects: a task
with a node selector always gets a dedicated pod, so a warm arm whose DAGs
carried one would keep no warm pool at all. Check that the warm arm places
work on warm workers (`task_instances.warm_worker_id` set) within its first
minutes before reading its numbers.

```bash
bash test/soak/cluster/gke-val.sh pool-up --project $P --pool load --nodes 3 --hours 8
for arm in cold warm; do bash test/soak/cluster/gke-val.sh bind --project $P --namespace dexaflow-load-$arm; done
common="--duration 4h --faults none --seed none --control-pool load --task-pool load --storage-class val-balanced \
  --bucket $P-dexaflow-val-evidence --gsa dexaflow-val-evidence@$P.iam.gserviceaccount.com"
bash test/soak/cluster/soak-cluster.sh up --context $CTX --namespace dexaflow-load-cold $common --label warm-off --service-token
bash test/soak/cluster/soak-cluster.sh up --context $CTX --namespace dexaflow-load-warm $common --label warm-on --warm-pools
# after an hour, on the cold arm:
bash test/soak/cluster/noisy-tenant.sh --context $CTX --namespace dexaflow-load-cold
```

`noisy-tenant.sh` creates the tenants `quiet` and `noisy` through the operator
service API, deploys five every-minute `quiet_cron` copies to one and the
5,000 task `noisy_fanout` to the other, and runs `test/load/noisy_tenant` in
the driver pod. Both tenants share the namespace's task quota with the soak
DAGs of `default`, as tenants of one install share its task namespace.

## The upgrade window

E10 on a real cluster: the previous release, two replicas, the soak DAGs
registered with that release's CLI, then `helm upgrade` to the candidate while
a 15 minute and a 40 minute run are in flight.

```bash
bash test/soak/cluster/gke-val.sh bind --project $P --namespace dexaflow-upgrade   # once; create binds it already
bash test/soak/cluster/soak-cluster.sh up --context $CTX --namespace dexaflow-upgrade \
  --chart-version 0.5.12 --runtime-image ghcr.io/dexadata/dexaflow-runtime:py3.11-data-v0.5.12@sha256:<digest> \
  --cli-ref v0.5.12 --replicas 2 --duration 3h --faults none --seed none --label upgrade \
  --control-pool load --task-pool load --storage-class val-balanced \
  --bucket $P-dexaflow-val-evidence --log-bucket $P-dexaflow-val-evidence --gsa dexaflow-val-evidence@$P.iam.gserviceaccount.com
bash test/soak/cluster/upgrade.sh --context $CTX --namespace dexaflow-upgrade --to-chart 0.6.0-rc.2 \
  --to-runtime ghcr.io/dexadata/dexaflow-runtime:py3.11-data-v0.6.0-rc.2@sha256:<digest> \
  --previous-runtime ghcr.io/dexadata/dexaflow-runtime:py3.11-data-v0.5.12@sha256:<digest>   # 0.6.0-rc.3 and later
```

It checks that the Service never had zero ready endpoints (one sample a
second), that every run in flight ended and none of its tasks failed
(soak_flaky aside), that no scheduled slot has two runs, that every pod runs
the candidate with the schema at its version, and that runs created after the
upgrade succeed with no failed task. It waits for the runs in flight, at most
`--settle` minutes (60). `--previous-runtime` lists the old runtime in
`execution.sourceMode.previousImages`, which keeps the DAGs registered on it
running. The monitor and the slot reports keep judging the rest of the
run, with the upgrade declared as a window.

## Monitor segments

The monitor runs for the time left in the run. If it stops because the control
plane or the database stayed away past its patience (exit 2), the driver
records the abort and starts a new segment a minute later, so one bad hour does
not end a week. The whole-run reports in `reports/` read the database
directly and do not depend on segment boundaries.
