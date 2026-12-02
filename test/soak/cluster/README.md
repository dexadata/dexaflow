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

## Monitor segments

The monitor runs for the time left in the run. If it stops because the control
plane or the database stayed away past its patience (exit 2), the driver
records the abort and starts a new segment a minute later, so one bad hour does
not end a week. The whole-run reports in `reports/` read the database
directly and do not depend on segment boundaries.
