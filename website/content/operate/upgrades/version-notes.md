---
title: "Version notes"
linkTitle: "Version notes"
weight: 10
description: "What changes when a Cluster control plane upgrades to each 0.5.x and 0.6.x release, and what to do about it."
---

One section per release: what changes when a Cluster control plane [upgrades](/operate/upgrades/) to it, and what to do. Read the sections between your version and the target before a `helm upgrade`.

## Upgrading to 0.5.4: the task namespace default

Charts before 0.5.4 defaulted `taskNamespace` to the literal `leoflow`, whatever
namespace the release was installed in. A `helm install -n dexaflow` without
`--set taskNamespace=...` sent task pods, their staging PVCs, the executor Role
and RoleBinding and the agent CA ConfigMap to a `leoflow` namespace the operator
never chose (#1682).

From 0.5.4 an unset `taskNamespace` means the release namespace on a fresh
install. On `helm upgrade` an unset value keeps the namespace the release's
running control plane already uses: the chart reads it from the
`LEOFLOW_EXECUTOR_TASK_NAMESPACE` env of the live Deployment, so the upgrade
does not move task pods or their RBAC under running tasks. The chart's NOTES
print a line when this happens.

| Your install | What the upgrade does |
|---|---|
| Release namespace is `leoflow` | Nothing changes. |
| `taskNamespace` set explicitly (any value, `leoflow` included) | Nothing changes. |
| Another release namespace, `taskNamespace` unset | Keeps `leoflow`. Set `taskNamespace: leoflow` to pin it. |
| Rendered by `helm template`, ArgoCD or Flux, `taskNamespace` unset | The renderer cannot read the live release, so it renders the **release namespace**. Set `taskNamespace: leoflow` in your values **before** syncing 0.5.4 if your task pods run there today. |

To move task pods to the release namespace on purpose:

1. Let running tasks finish, or pause the DAGs that would start new ones.
2. `helm upgrade ... --set taskNamespace=<release namespace>`. Helm deletes the
   Role, RoleBinding and CA ConfigMap it had created in `leoflow` and creates
   them in the new namespace, and the control plane switches to it.
3. The control plane no longer watches `leoflow`, so it does not clean it up.
   List what is left with
   `kubectl -n leoflow get pods,pvc,configmaps -l leoflow.io/run-id` (warm-pool
   anchors carry `leoflow.io/warm-anchor=true`) and delete it once it has
   finished.

Installs that do not use the chart are unaffected: the server's own default for
`executor.task_namespace` (`DEXAFLOW_EXECUTOR_TASK_NAMESPACE` or
`LEOFLOW_EXECUTOR_TASK_NAMESPACE`) is still `leoflow`.

## Upgrading to 0.5.1: finish the rollout promptly

0.5.1 fences each task execution by an attempt epoch carried in the agent's
token ([ADR 0051](/project/adrs/0051-separate-orchestration-and-execution-state-machines/),
amendment). Tasks that are already running when you upgrade keep their old
tokens and are not affected. While old and new control-plane replicas serve
side by side during a rolling upgrade, three cases cost one redundant
re-placement of a task, never a wrong result:

- an old replica renews a new task's token and drops the epoch it does not
  know. The task keeps heartbeating and resolving its secrets, but when it
  finishes its final state report is rejected, and it is re-placed and runs
  again;
- an old replica performs a new task pod's projected ServiceAccount token
  exchange, which also drops the epoch. The pod exchanges before it reports
  `running`, so it is told to stop on that first report, before your code
  starts, and is re-placed once the dispatch-lost reaper sees it;
- leadership moves back to an old replica, which dispatches a task a new
  replica already advanced. That task is told to stop on its first report and
  is re-placed.

All three last only as long as old replicas serve agent traffic. On an HA install,
let the rollout finish without pausing it, or scale the control plane to one
replica for the upgrade. `dexaflow_agent_legacy_attempt_token_total` counts agent
calls that still use a token without the epoch; it falls to zero once every
task started before the upgrade has finished. A later minor release will refuse
such tokens.

If you roll back to 0.5.0 and later upgrade again, a task that 0.5.0 started
on a task instance that 0.5.1 had already dispatched before the rollback is
not covered by "keep their old tokens": the rollback keeps the attempt epoch
column, so its token without the epoch no longer matches, its final state
report is rejected, and it is re-placed and runs again. Let such tasks finish
before upgrading again, or accept the one re-run.

0.5.1 also stores each execution's log under its own name,
`{try}.e{epoch}.log` instead of `{try}.log`, so a re-placed execution no longer
overwrites the one before it. 0.5.0 reads only `{try}.log`. While old replicas
serve the API during the rollout, and after a rollback to 0.5.0, the log view
shows "No logs available" for tasks that 0.5.1 ran. Those logs are not deleted:
they show again once 0.5.1 serves the API. Logs written before the upgrade keep
`{try}.log` and stay readable by both versions. If you read log objects or files
directly, expect both names.

## What the 0.5.1 migrations do

0.5.0 left the schema at migration 026. 0.5.1 applies 027 to 040. Nine of
them change indexes or the page layout of `task_instances`, which is what makes
this upgrade different from the column additions earlier releases shipped:
eight are `CREATE INDEX CONCURRENTLY` or `DROP INDEX CONCURRENTLY` statements
and one changes the table's `fillfactor`.

| Migration | What it does | Shape |
|---|---|---|
| `027_dag_runs_version_index` | Adds `idx_dag_runs_version` on `dag_runs (dag_version_id)`, the foreign key a DAG deletion checks once per deleted version; without it each check scanned `dag_runs` (#1319). | `CREATE INDEX CONCURRENTLY` |
| `028_drop_ti_run_index` | Drops `idx_ti_run` on `task_instances (dag_run_id)`: the leading column of the `task_instances_unique` constraint already serves every lookup by run (#1319). | `DROP INDEX CONCURRENTLY` |
| `029_drop_ti_task_index` | Drops `idx_ti_task` on `task_instances (dag_run_id, task_id)`, the same constraint's leading columns (#1319). | `DROP INDEX CONCURRENTLY` |
| `030_drop_ti_running_heartbeat_index` | Drops `idx_ti_running_heartbeat`, the one index on `last_heartbeat_at`, so a heartbeat update writes no index entry; the agent-lost reaper reads running rows through `idx_ti_state` instead (#1319). | `DROP INDEX CONCURRENTLY` |
| `031_task_instances_fillfactor` | Sets `fillfactor = 85` on `task_instances`, leaving 15% of every page written from then on free for HOT updates. Existing pages are not rewritten (#1319). | `ALTER TABLE` in a transaction, `lock_timeout` 5 s |
| `032_dag_versions_dag_hash_index` | Adds `idx_dag_versions_dag_hash` on `dag_versions (dag_id, spec_hash)`, the exact lookup registration runs on every bundle push (#1324). | `CREATE INDEX CONCURRENTLY` |
| `033_drop_dag_versions_hash_index` | Drops `idx_dag_versions_hash` on `dag_versions (spec_hash)`, replaced by 032 (#1324). | `DROP INDEX CONCURRENTLY` |
| `034_drop_dag_versions_spec_gin_index` | Drops the GIN index `idx_dag_versions_spec` on `dag_versions.spec`: no query filters a spec by containment, and the index made every version insert decompose the whole DAG document (#1324). | `DROP INDEX CONCURRENTLY` |
| `035_ti_active_tenant_index` | Adds the partial index `idx_ti_active_tenant` on `task_instances (tenant_id, state) INCLUDE (pool)` over the scheduled, queued, running and deferred rows, for pool occupancy (#1332). | `CREATE INDEX CONCURRENTLY` |
| `036_task_instance_released_at` | Adds `task_instances.released_at`, the stamp the orphan-run reaper counts as activity (#1390). | `ALTER TABLE ADD COLUMN IF NOT EXISTS` |
| `037_reconcile_tenant_system_roles` | A data migration: makes every tenant's built-in roles and their grants equal to the `default` tenant's (#1371; the changelog entry says what it overwrites). Idempotent, and its down is a no-op. | DML, one transaction |
| `038_attempt_epoch` | Adds `attempt_epoch` to `task_instances` and `task_instance_history`, default 0 (#1392). | `ALTER TABLE` in a transaction, `lock_timeout` 5 s |
| `039_infra_confirmed_at` | Adds `task_instances.infra_confirmed_at` and then, in a second transaction, stamps the infra failures that already exist as confirmed (#1406). | `ALTER TABLE` with `lock_timeout` 5 s, then an `UPDATE` |
| `040_tenant_limits` | Adds the per-tenant limit columns and the daily run counter to `tenants`; every default means unlimited. | `ALTER TABLE` in a transaction |

**Where they run.** On Cluster, the chart's pre-install/pre-upgrade hook Job
(named `<release>-migrate`, or `<release>-dexaflow-migrate` when the release
name does not contain the chart name; its pod carries
`app.kubernetes.io/component: migrate`) runs
`dexaflow-migrate -path /migrations -database $(LEOFLOW_DATABASE_URL) up` with the
release's `ghcr.io/dexadata/dexaflow-migrate` image, which bundles the SQL
files with Dexaflow's wrapper over the golang-migrate library, before the new
control plane rolls out and while the old replicas keep serving (their
readiness check tolerates a migration in flight above their own schema
version). The Job has `backoffLimit: 3`, so a failed pod is retried three
times, except for a failure a retry cannot fix: a missing database, a refused
password, an unusable `database.url`, a missing `sslrootcert` file or a dirty
version exits with a code of its own, and on Kubernetes 1.31 or newer the
Job's `podFailurePolicy` fails it on that first pod. A failed Job is kept for
inspection, and its log names the cause and the value to change
([troubleshooting](/operate/troubleshooting/#the-migration-job) lists each
message):

```sh
kubectl -n <namespace> logs -l app.kubernetes.io/component=migrate --tail=50
```

A control plane that starts on a schema that is absent or behind, because the
Job failed, did not run (`migrations.enabled: false`) or the database lost its
schema later, does not crash-loop: it stays up and not ready, says why on
`/readyz` and in its log, and starts serving on its own once the migrations
have run, so a failed upgrade stalls on unready new pods while the old ones
keep serving
([a control plane that is up but not ready](/operate/troubleshooting/#a-control-plane-that-is-up-but-not-ready)).

On Lite, the new binary applies the same files from its embedded copy when
`dexaflow lite` starts (or when you run `dexaflow db migrate`), one file at a
time in the same way, so everything below applies to both editions unless it
names Helm.

**Why the hook can take longer than usual.** `CONCURRENTLY` is what keeps the
index work from blocking reads and writes on `task_instances` and
`dag_versions` during the upgrade, but each such statement waits for every
transaction that was open in the database when it started, whatever table
that transaction touches: a session a client left idle in a transaction, a
long report query, a backup holding a snapshot. The 0.5.1 audit measured 027
at 0.1 s on a quiet database and at 14 s behind an unrelated
`BEGIN; SELECT count(*) FROM tenants; SELECT pg_sleep(15)`. A build also
scans its table twice, so 035 grows with `task_instances`, and so do the
three index rebuilds a rollback runs on that table (below). Upgrade in a
window without long-running transactions, and look for them first:

```sql
SELECT pid, usename, application_name, state,
       now() - xact_start AS transaction_age, left(query, 60) AS query
FROM pg_stat_activity
WHERE datname = current_database()
  AND xact_start IS NOT NULL
  AND (state = 'idle in transaction' OR xact_start < now() - interval '1 minute')
ORDER BY xact_start;
```

While a build waits, `pg_stat_progress_create_index` shows its phase and the
session it is waiting for (`current_locker_pid`). End a session you have
identified with `SELECT pg_terminate_backend(<pid>)`; an
`idle_in_transaction_session_timeout` on the roles that connect to the
database keeps the case from recurring. Helm's `--timeout` (5 minutes by
default) bounds how long `helm upgrade` waits for the hook: when it expires
the upgrade fails but the Job keeps running, so check the Job before you
retry. A retried `helm upgrade` deletes the previous Job and its pod before it
creates a new one (`before-hook-creation`), and killing a build in progress
is exactly the interrupted case below.

## An interrupted migration

A hook pod evicted or drained mid-statement, a database connection cut, a
retried `helm upgrade` that deleted a running Job, a `dexaflow lite` process
killed while it migrates: all of them leave the same two things behind.

- **A dirty version.** golang-migrate writes the version a file moves to with
  `dirty = true` before it runs the file and clears the flag after it, so an
  interrupted file leaves `schema_migrations` at that version, dirty. Every
  later run stops at it: the hook Job says `schema_migrations is dirty at
  version N: a migration was interrupted` and quotes golang-migrate's
  `Dirty database version N. Fix and force version.` on its second line, and
  fails without retrying on Kubernetes 1.31 or newer; `dexaflow lite` refuses
  to start with `database schema is marked dirty at version N`; a Cluster control
  plane refuses to boot against a version dirty at the one it requires, and
  waits, not ready, on one dirty at any other version, since a migration may
  be in flight there, while the replicas that were already serving keep
  serving.
- **An INVALID index, sometimes.** An interrupted `CREATE INDEX CONCURRENTLY`
  (027, 032, 035) leaves an index with the final name that Postgres marks
  INVALID and never uses, but the name is taken. Those three files
  deliberately have no `IF NOT EXISTS`: it would skip the rebuild on a retry
  and keep the invalid index, so a retry fails with `already exists` instead.
  An interrupted `DROP INDEX CONCURRENTLY` (028, 029, 030, 033, 034) can leave
  the index it was dropping marked INVALID as well.

Find out where you are, with any SQL client as the Dexaflow role:

```sql
SELECT version, dirty FROM schema_migrations;
SELECT indexrelid::regclass AS invalid_index FROM pg_index WHERE NOT indisvalid;
```

The second query finds every invalid index, whatever the migration.

**Recovery for the three index builds** (027 `idx_dag_runs_version`, 032
`idx_dag_versions_dag_hash`, 035 `idx_ti_active_tenant`), as each file's own
comment spells it out:

1. Drop the invalid index: `DROP INDEX CONCURRENTLY IF EXISTS <name>;`
2. `migrate force N-1` (26, 31 or 34): it writes version N-1 with
   `dirty = false` and runs no SQL, so `schema_migrations` is back where it
   was before the interrupted file.
3. Re-run the upgrade (`helm upgrade` again, or start `dexaflow lite`); the
   hook applies N and whatever follows it.

For the other files the first step and the version to force change. The rule
is the one the files follow: force the version whose schema the database now
holds, then re-run.

| Interrupted file | Version shown dirty | Before `force` | `force` to |
|---|---|---|---|
| 027, 032, 035 (index build) | 27, 32, 35 | drop the INVALID index named above | 26, 31, 34 |
| 028, 029, 030, 033, 034 (index drop) | 28, 29, 30, 33, 34 | run the file's `DROP INDEX CONCURRENTLY IF EXISTS` by hand (`idx_ti_run`, `idx_ti_task`, `idx_ti_running_heartbeat`, `idx_dag_versions_hash`, `idx_dag_versions_spec`); it is safe to repeat | the same number: the drop is now done |
| 031 (`fillfactor`), 038 (`attempt_epoch`) | 31, 38 | nothing: each runs in a transaction with a 5 s `lock_timeout`, so nothing changed | 30, 37; retry when the table is quiet |
| 036, 039, 040, 041 (columns) | 36, 39, 40, 41 | nothing: `ADD COLUMN IF NOT EXISTS`, and 039's backfill, can be repeated | 35, 38, 39, 40 |
| 037 (role reconcile) | 37 | nothing: one transaction, rolled back, and the file is idempotent | 36 |
| 042 (`pool_slots`) | 42 | nothing: the column and its `NOT VALID` check are added in one transaction with a 5 s `lock_timeout`, which rolled back if it was interrupted; if the closing `VALIDATE CONSTRAINT` was, both are there, and every statement of the file can be repeated | 41; retry when the table is quiet |
| 043 (index build) | 43 | `DROP INDEX CONCURRENTLY IF EXISTS idx_dag_runs_tenant_settled_ended;` | 42 |
| 044 (deployer role, API tokens) | 44 | nothing: one transaction, rolled back, and the file is idempotent | 43 |
| 045 (device sign-ins) | 45 | nothing: one transaction with a 5 s `lock_timeout`, rolled back, and the file is idempotent | 44 |
| 046 (`build_info`) | 46 | nothing: one transaction with a 5 s `lock_timeout`, rolled back, so the column is not there yet | 45; retry when the table is quiet |
| 047 (`removed` task state) | 47 | nothing: one transaction, rolled back, so the value is not there yet, and `ADD VALUE IF NOT EXISTS` can be repeated | 46 |
| 048 (`dispatch_unavailable_since`) | 48 | nothing: one transaction with a 5 s `lock_timeout`, rolled back, so the column is not there yet | 47; retry when the table is quiet |
| 049 (`installation`) | 49 | nothing: one transaction, rolled back, so the table is not there yet, and the file is idempotent | 48 |
| 050 (index build) | 50 | `DROP INDEX CONCURRENTLY IF EXISTS idx_audit_resource;` | 49 |
| 051 (unwritten tables) | 51 | nothing: one transaction with a 5 s `lock_timeout`, rolled back, so the tables are still there | 50; retry when `task_instances` is quiet |
| 052 (tenant suspension) | 52 | nothing: one transaction with a 5 s `lock_timeout`, rolled back, and every statement can be repeated | 51 |
| 053 (`next_run_at`) | 53 | nothing: one transaction with a 5 s `lock_timeout`, rolled back, so the columns are not there yet | 52; retry when `dags` is quiet |
| 054 (index build) | 54 | `DROP INDEX CONCURRENTLY IF EXISTS idx_dags_next_run;` | 53 |
| 055 (usage events) | 55 | nothing: one transaction with a 5 s `lock_timeout`, rolled back, and every statement can be repeated | 54; retry when `task_instances` is quiet |
| 056 (usage events pruned mark) | 56 | nothing: one transaction, rolled back, and every statement can be repeated | 55 |
| 057 (UUIDv7 keys) | 57 | nothing: one transaction with a 5 s `lock_timeout`, rolled back, and every statement can be repeated | 56; retry when `dag_runs` and `task_instances` are quiet |
| 058 (user session cutoff) | 58 | nothing: one transaction with a 5 s `lock_timeout`, rolled back, and every statement can be repeated | 57; retry when `users` is quiet |
| 059 (tenant row security policies) | 59 | nothing: one transaction with a 5 s `lock_timeout`, rolled back, and every statement can be repeated | 58; retry when the tenant tables are quiet |
| 060 (scheduler lease term) | 60 | nothing: one transaction with a 5 s `lock_timeout`, rolled back, and every statement can be repeated | 59; retry when `dag_runs` and `task_instances` are quiet |
| 061 (`branch_decision`) | 61 | nothing: one transaction with a 5 s `lock_timeout`, rolled back, and every statement can be repeated | 60; retry when `task_instances` is quiet |
| 062 (dbt manifests) | 62 | nothing: one transaction, rolled back, so neither table is there yet | 61 |
| 063 (`schedule_tracked_since`) | 63 | nothing: one transaction with a 5 s `lock_timeout`, rolled back, and every statement can be repeated | 62; retry when `dags` is quiet |
| 064 (index build) | 64 | `DROP INDEX CONCURRENTLY IF EXISTS idx_dag_runs_dag_logical_run;` | 63 |
| 065 (DAG callbacks) | 65 | nothing: one transaction with a 5 s `lock_timeout`, rolled back, and every statement can be repeated | 64; retry when `dag_runs` and `task_instances` are quiet |
| 066 (`idx_ti_dag_callback_waiting`) | 66 | an INVALID `idx_ti_dag_callback_waiting`: run `DROP INDEX CONCURRENTLY IF EXISTS idx_ti_dag_callback_waiting;` | 65 |
| 067 (`warm_worker_identity`) | 67 | nothing: one transaction with a 5 s `lock_timeout`, rolled back, and every statement can be repeated | 66; retry when `task_instances` is quiet |
| 068 (`plan_changes` feed) | 68 | nothing: one transaction with a 5 s `lock_timeout`, rolled back, so neither table nor trigger is there yet | 67; retry when `task_instances`, `dag_runs`, `dags`, `pools` and `tenants` are quiet, with the scheduler scaled down or idle |
| 069 (secret use grants) | 69 | nothing: one transaction with a 5 s `lock_timeout`, rolled back, and every statement can be repeated | 68 |
| 070 (`rate_limit_counters`) | 70 | nothing: one implicit transaction, rolled back, so the table is not there yet | 69 |
| 071 (`xcom_values`) | 71 | nothing: one transaction with a 5 s `lock_timeout`, rolled back, so no table or partition is there yet | 70 |
| 072 (`log_tail_followers`) | 72 | nothing: one statement, rolled back, so the table is not there yet | 71 |
| 073 (`triggered_by`) | 73 | nothing: one transaction with a 5 s `lock_timeout`, rolled back, and every statement can be repeated | 72; retry when `dag_runs` is quiet |
| 074 (`task_state_store`) | 74 | nothing: one transaction with a 5 s `lock_timeout`, rolled back, and every statement can be repeated | 73; retry when `task_instances` is quiet |
| 075 (`api_token_dag_ids`) | 75 | nothing: one transaction with a 5 s `lock_timeout`, rolled back, and every statement can be repeated | 74; retry when `api_tokens` is quiet |
| 076 (`dag_schedule_watermark`) | 76 | nothing: one transaction with a 5 s `lock_timeout`, rolled back, and every statement can be repeated | 75; retry when `dags` is quiet |
| 077 (index build) | 77 | `DROP INDEX CONCURRENTLY IF EXISTS idx_dag_runs_dag_state;` | 76 |

**How to run `migrate force`.** The hook image is the `dexaflow-migrate`
wrapper plus the SQL files at `/migrations`; it takes the golang-migrate CLI's
`version`, `force`, `goto` and `up` with the same flags, so the commands this
page and the migration files name all run in it. From a
workstation that can reach the database, with the CLI (`go install -tags 'postgres'
github.com/golang-migrate/migrate/v4/cmd/migrate@v4.20.1`, the version the
image builds) and the repository checked out at the release tag:

```sh
migrate -path migrations -database "$DATABASE_URL" version    # prints e.g. "27 (dirty)"
migrate -path migrations -database "$DATABASE_URL" force 26
```

In the cluster, run the release's migrate image as a one-off pod that reads
the DSN from the Secret the hook uses (`<release>-secrets`, key `databaseUrl`,
or the Secret you named in `database.existingSecret`):

```yaml
# migrate-force.yaml
apiVersion: v1
kind: Pod
metadata:
  name: migrate-force
spec:
  restartPolicy: Never
  automountServiceAccountToken: false
  securityContext:
    runAsNonRoot: true
    runAsUser: 65532
    runAsGroup: 65532
    seccompProfile:
      type: RuntimeDefault
  containers:
    - name: migrate
      image: ghcr.io/dexadata/dexaflow-migrate:<VERSION>   # the 0.5.1 tag you are upgrading to
      args: ["-path=/migrations", "-database=$(LEOFLOW_DATABASE_URL)", "force", "26"]
      env:
        - name: LEOFLOW_DATABASE_URL
          valueFrom:
            secretKeyRef:
              name: <release>-secrets
              key: databaseUrl
      securityContext:
        allowPrivilegeEscalation: false
        readOnlyRootFilesystem: true
        capabilities:
          drop: ["ALL"]
```

```sh
kubectl -n <namespace> apply -f migrate-force.yaml
kubectl -n <namespace> logs -f pod/migrate-force
kubectl -n <namespace> delete pod migrate-force
```

If `database.caConfigMap` is set, give the pod the same `db-ca` volume and
mount the hook Job has (`kubectl -n <namespace> get job <release>-migrate -o yaml`
shows them). On Lite the same CLI commands work against the Lite database
(`leoflow_dev`) with `dexaflow lite` stopped, since it migrates on start; the
snapshot you took before upgrading is usually the quicker way back.

**The same on the way down.** The down files of 028, 029, 030, 033 and 034
rebuild the indexes they dropped, `CONCURRENTLY` and, deliberately, without
`IF NOT EXISTS`, for the reason given above. A down interrupted mid-build
shows the version below it dirty (golang-migrate writes the version a file
moves to) and leaves an INVALID index. Drop it with
`DROP INDEX CONCURRENTLY IF EXISTS <name>`, run `migrate force N` with N the
number of the interrupted down file (the state the database is in: the index
absent), and run the down again. A retried down without that cleanup fails
the same way a retried up does.

## Rolling back 0.5.1 to 0.5.0

**Cluster.** `helm rollback <release> <revision>` rolls the chart and the images
back and leaves the schema where 0.5.1 left it. That is supported: the 0.5.0
control plane boots against a schema ahead of its own with a warning
(`database schema is ahead of this binary; proceeding`), because every 0.5.1
migration is expand-only from its point of view. The new columns default to
values it never reads, the new indexes only help it, and the dropped ones
were redundant with indexes that remain (the agent-lost reaper reads running
rows through `idx_ti_state` instead of `idx_ti_running_heartbeat`: 3.5 ms
instead of 1.3 ms for 710 running task instances among 5 million rows, in
the audit's measurement). Prefer `helm rollback` to a `helm upgrade` that
points at chart 0.5.0: a rollback runs no pre-upgrade hook, while that
upgrade runs 0.5.0's migration Job, whose image carries files up to 026 only
and fails on a database at 040 with `no migration found for version 40`. If
you must use `helm upgrade`, pass `--set migrations.enabled=false` or run the
down migration first. What the section above says about a rollback (the logs
0.5.1 wrote, the tasks 0.5.1 dispatched) applies either way.

**Lite.** `dexaflow lite` 0.5.0 refuses to start against a database above 026
(`database is at schema version 40 but this binary only knows up to 26`), and
no `dexaflow` command runs a down migration. The supported path is the
snapshot from [How to test an upgrade safely](/operate/upgrades/#how-to-test-an-upgrade-safely-recommended):
`dexaflow uninstall --purge`, reinstall 0.5.0, `dexaflow lite restore`. The
backup page has the
[worked example](/operate/backup-restore/#worked-example-roll-back-a-botched-upgrade).

**Restoring the 0.5.0 schema.** Where you need the exact 0.5.0 schema back
(Lite without a snapshot, or Cluster before a `helm upgrade` to 0.5.0 with the
hook on), run the down migrations from the highest migration your 0.5.1 build
carries (040) to 026, with the CLI or
the 0.5.1 migrate image, which carry the down files; the 0.5.0 image does not:

```sh
migrate -path migrations -database "$DATABASE_URL" goto 26
```

The down rebuilds five indexes `CONCURRENTLY`, three of them on
`task_instances` (`idx_ti_run`, `idx_ti_task`, `idx_ti_running_heartbeat`)
and two on `dag_versions` (`idx_dag_versions_hash` and the GIN
`idx_dag_versions_spec`), so it waits for open transactions and scans the
tables the way the upgrade did, and it can be interrupted the same way (see
the end of the previous section). It drops the three indexes 0.5.1 added,
resets the `fillfactor` (pages already written keep their free space), and
drops `released_at`, `attempt_epoch` on both tables, `infra_confirmed_at`
and the tenant limit columns of 040, so limits an operator set are lost
and tenants are unlimited again. 037's down is a no-op: the reconciled role
grants stay. The rows in every table are preserved: the 0.5.1 audit ran 027
to 035 up, down to 026 and up again on a seeded database with both Postgres
drivers and found the index set and the `pg_dump -s` schema identical before
and after, with 036 checked separately.

**What a rollback to 0.5.0 loses, with or without the down migration:**

- **Logs written by 0.5.1.** 0.5.0 reads only `{try}.log`; 0.5.1 writes
  `{try}.e{epoch}.log` and, with `logs.sink.layout: segmented`, numbered
  segments under `{try}.e{epoch}.log.d/`. Neither is deleted, and both show
  again once 0.5.1 serves the API, but a 0.5.0 control plane shows "No logs
  available" for every task 0.5.1 ran, whatever the layout. The layout
  setting itself is unknown to 0.5.0 and ignored.
- **Attempt epochs.** With the down migration the `attempt_epoch` columns are
  dropped, and a later upgrade starts every row at epoch 0 again, the same
  state as the first upgrade. Without it the column stays, and the note above
  about a task 0.5.0 started on a row 0.5.1 had dispatched applies.
- **The other 0.5.1 columns.** The down migration drops `released_at` and
  `infra_confirmed_at`; a later upgrade recreates them, and 039 stamps the
  infra failures that exist at that time as confirmed again. The per-tenant
  limits of 040 are lost with it.

## What changes in 0.5.1 without a flag

The performance work in 0.5.1 is gated where it changes behaviour (next
section). These changes are not, and an operator sees them on upgrade:

- **Four metric families are gone** (#1323): `dexaflow_pods_running`,
  `dexaflow_scheduler_leader`, `dexaflow_active_dag_runs`,
  `dexaflow_queued_tasks` and their `leoflow_` twins. Only `pods_running` ever
  produced a series, a constant 0 that nothing set; a panel or alert on it now
  shows no data, so count task pods with kube-state-metrics instead. The other
  three were declared and never written, so nothing that reads them sees a
  change.
- **Long ids in pod and staging labels are hashed** (#1320): a DAG, task, run
  or tenant id longer than 63 characters is cut to a prefix plus a hash of the
  full id in task pod and staging volume labels, so those tasks dispatch
  instead of failing as `dispatch_failed`. Values that fit are unchanged, so
  your own selectors keep matching and pods created before the upgrade are
  still found by the reapers and the GC.
- **UI assets are gzipped once** (#1309): each static file is compressed once
  and served from memory with a strong `ETag` per encoding and
  `Vary: Accept-Encoding`; conditional requests get `304 Not Modified` and
  `Range` requests `206 Partial Content`. About 3 MB more memory per API
  replica, and a cache in front of the UI must honour `Vary`.
- **Warm workers sweep processes between attempts and are not dumpable**
  (#1316): after every attempt the warm worker kills every process descended
  from it, and exits (the pool replaces the pod) if one cannot be killed; the
  warm agent is no longer dumpable, so a crashing warm agent leaves no core
  dump. Warm pools are opt-in, so an install without them is unaffected.
- **The scheduler tick reads and plans differently** (#1330, #1334): a tick
  loads the task instances of every active run in one query instead of one
  per run, and plans each run on an index of its DAG version's tasks built
  once. Scheduling decisions are unchanged; the tick is cheaper and no longer
  grows with the number of runs in flight or with the square of a fan-out.
- **The index changes** (#1319, #1324, #1332): the migrations in the table
  above. A larger `task_instances` table means a longer first upgrade, since
  035 scans it twice, and a longer rollback, since 028 to 030 rebuild three
  indexes on it.
- **Scheduled DAGs outside the default tenant start firing** (#1361): they
  never ran before, so one with `catchup: true` and a `start_date` backfills
  its missed slots after the upgrade, bounded per tick and by
  `max_active_runs`; pause it or set `catchup: false` first if you do not want
  that.
- **A token that names no tenant is refused** (#1363): the authenticator
  answers `401` at login, on every request and on renewal when a token
  trusted from its signed claims (the local dev token, or a server with no
  user store) carries no tenant, instead of serving the `default` tenant's
  data. Users loaded from the database always carry their tenant and are not
  affected. If you mint tokens yourself, include the `tenant_id`
  claim.
- **DAG JSON Schemas resolve only their own references** (#1385): a param
  schema and a task's `xcom_schema` may `$ref` into themselves
  (`#/$defs/...`) and the standard JSON Schema meta-schemas, nothing else. A
  `file://` reference, or a relative one, now fails the registration, the
  trigger or the XCom push with a schema error instead of reading a file on
  the control plane. See
  [Run parameters](/author-dags/dag-authoring/#run-parameters-and-their-schemas).
- **Clearing a task restores its retries** (#1412): a clear sets the task's
  retry budget from the `retries` of the version the re-run executes, resets
  its infra re-placements, and deletes the XCom of the attempts it clears, all
  in one transaction. A cleared task with `retries: 3` gets three retries
  again instead of none, and `on_failure_callback` fires only on its final
  attempt. See [Clearing a task](/author-dags/dag-authoring/#clearing-a-task).
- **A very long log line is split instead of ending the log** (#1338): a line
  longer than just under 4 MiB (progress bars, binary dumps) is sent in pieces
  cut on a UTF-8 boundary, with a warning naming the number of extra lines.
  Before, it ended the attempt's log stream and every later line was lost.
- **The chart opens fewer idle Postgres connections** (#1426): the chart's
  `database.maxIdleConns` default drops from 5 to 2, which is what each pod
  opens at boot, so two replicas fit a small managed Postgres; the
  `database.maxOpenConns` ceiling stays at 20. When the estimated boot or peak
  connection demand passes 20, `helm install` and `helm upgrade` print it in
  their notes; a default single replica install prints nothing.
  If you pinned `database.maxIdleConns` yourself, your value is kept. See
  [Troubleshooting](/operate/troubleshooting/) for SQLSTATE 53300.
- **Python 3.10 and 3.11 task images ship a newer setuptools** (#1410): 80.10.2
  instead of 79.0.1, to clear two HIGH image findings. A task whose
  dependencies import `pkg_resources` now logs one `UserWarning` line, and a
  warnings filter that turns `UserWarning` into an error fails on it.
- **Offset pages of DAG runs are stable** (#1352): runs that share a logical
  date are now ordered by run id as well, so paging with `offset` no longer
  repeats or skips one of them. The response body is unchanged.

## New opt-in settings in 0.5.1

Every setting below defaults to the 0.5.0 behaviour; the
[configuration reference](/reference/configuration/) has the full entry for
each, and the Helm value where one exists.

| Setting | Default | What it does when set | PR |
|---|---|---|---|
| `scheduler.dispatch.buffer_size` and `scheduler.dispatch.workers` (Helm `config.scheduler.dispatch.bufferSize` / `workers`) | `0` / `0` | Buffered dispatch: the tick enqueues task pods and a worker pool creates them, so a large fan-out no longer stretches the tick by every Kubernetes API call. A full buffer is backpressure, not a failed dispatch, and a pod create that fails in a worker is re-offered like a synchronous failure: a quota 403 or a 429 without spending the dispatch budget, any other error with a counted attempt and a growing backoff, and the task fails as `dispatch_failed` only once that budget is spent. | #1318, #1310, #1347 |
| `database.scheduler_max_conns` (Helm `database.schedulerMaxConns`) | `0` | A pool of its own for the scheduler loop, its reapers and its janitors, opened in addition to the main pool, so API traffic cannot stall a tick. | #1339 |
| `database.statement_timeout_ms` (Helm `database.statementTimeoutMs`) | `0` | `statement_timeout` on the main pool, which serves the API; about `30000` bounds a runaway query. Set it together with the scheduler pool, or the scheduler shares the timeout. | #1339 |
| `database.conn_max_lifetime_jitter_ms` (Helm `database.connMaxLifetimeJitterMs`) | `0` | Random extra lifetime per pooled connection, so replicas started together do not reconnect at once. | #1339 |
| `executor.collect_settled_run_pods` (Helm `executor.collectSettledRunPods`) | `false` | Deletes a settled run's finished pods in one `DeleteCollection` instead of one delete per pod after the grace period; the chart grants `deletecollection` only when it is on. | #1353 |
| `executor.kube_client.qps`, `burst`, `maintenance_qps`, `maintenance_burst` (Helm `executor.kubeClient.*`) | `0` (client-go's 5 and 10, one shared client) | Rate limits of the dispatch client, and a separate client and token bucket for the informer, reconciler, reapers and GC, so maintenance cannot starve pod creation. | #1315 |
| `observability.metrics.drop_legacy_names` (`extraEnv`) | `false` | Serves each `dexaflow_*` family once, without its `leoflow_*` twin; halves the scrape. | #1321 |
| `ui.etag_revalidation` (`extraEnv`) | `false` | Lets the browser revalidate the grid's task summaries with `304 Not Modified`; every revalidation is still authenticated. | #1314 |
| `logs.sink.layout: segmented` (Helm `logs.sink.layout`) | `single` | The s3 and gcs sinks write each attempt as numbered segments, so a flush uploads only the open segment and the control plane holds one segment per attempt. See the requirement below. | #1336, #1443 |
| `logs.tail.publish: on_demand` (Helm `logs.tail.publish`) | `always` | Publishes live-tail lines only while someone follows the attempt, instead of one Redis round trip per line for every attempt. A follower that subscribes between two checks still receives every line that arrived after it subscribed, whatever the task's output rate, and can see its first live lines up to about a second late. | #1343, #1442 |
| `execution.warm_read_only_root_filesystem` (Helm `execution.warmReadOnlyRootFilesystem`) | `false` | A read-only root filesystem and a per-attempt `HOME` for warm workers, so nothing one attempt writes reaches the next; a task that writes outside `$HOME`, `$TMPDIR`, `/tmp` and `/dev/shm` fails with it on. See [Isolation between attempts](/operate/warm-pools/#isolation-between-attempts). | #1313 |
| Helm `goMemLimit.enabled` (`goMemLimit.percent`) | `false` (`80`) | Renders `GOMEMLIMIT` as a share of `resources.limits.memory`, so the GC works harder near the container limit instead of the pod being OOM-killed. See [Memory limit for the Go runtime](/operate/helm-chart/#memory-limit-for-the-go-runtime). | #1340 |

0.5.1 also adds features that change nothing until you use them:

| Feature | How to use it | PR |
|---|---|---|
| Keyset paging for DAG runs and the event log | Pass the opaque `cursor` query parameter instead of `offset`; each page with a successor names the next cursor in the `Dexaflow-Next-Cursor` response header. See [Paging](/reference/api/#paging). | #1352 |
| Read-only pools for tenants | `server.pools_read_only` (Helm `config.poolsReadOnly`): tenant roles can no longer write pools, and a task that names a pool its tenant has not defined is confined to the tenant's `default_pool`. | #1383 |
| A tenant's default pool size | `default_pool_slots` on `PUT /api/v2/service/tenants/{tenant}` sizes a new tenant's `default_pool` and re-sizes it on a later call. | #1364 |
| Per-tenant limits | `max_dags` and the other limit fields on `PUT /api/v2/service/tenants/{tenant}` cap what a tenant registers and schedules; existing tenants stay unlimited (migration 040). See [Operator service API](/reference/configuration/#operator-service-api). | #1421 |
| A guard against private alert destinations | `scheduler.alerts.block_private_destinations`, with `scheduler.alerts.allowed_cidrs` for ranges you trust. See [Alert destinations](/reference/configuration/#alert-destinations). | #1362 |

The segmented layout has one requirement. The sink finds where an
attempt's log ends by asking the store for a segment that should not exist,
so the store must answer a missing key with not-found; on S3 that takes
`s3:ListBucket` on the bucket, without which S3 answers `AccessDenied`. The
server checks this at startup and refuses to start with
`logs.sink.layout: segmented` when a missing key is not answered with
not-found, naming the permission to grant (#1443). Grant it before you turn
the layout on, and turn it on only once every replica runs 0.5.1, since an
older server reads only `{try}.log`. The on-demand tail keeps every line a
follower is entitled to: it checks for followers at most once a second, or
sooner when the lines held since the last check reach half of its 1024-line
or 1 MiB bound, so a follower of a chatty task receives every line that
arrived after it subscribed (#1442). Both settings are new in 0.5.1 and off
by default; an install that does not set them sees no change.

## Upgrading to 0.5.2

0.5.2 applies one migration, `041_tenant_max_task_pool_slots`. It adds
`tenants.max_task_pool_slots` (`INTEGER NOT NULL DEFAULT 0`, with a `>= 0`
check). The default is a constant, so Postgres records it without rewriting the
table, and existing tenants get `0`, which is unlimited. On a database with
about one million task instances the migration took under 100 ms in the
release review, and its down about 20 ms.

**Rolling back 0.5.2 to 0.5.1.** On Cluster, `helm rollback <release> <revision>`
is supported and leaves the schema at 041: the 0.5.1 control plane boots
against it with the warning `database schema is ahead of this binary;
proceeding` and never reads the new column. As with 0.5.1, prefer it to a
`helm upgrade` that points at chart 0.5.1, whose migration Job fails with
`no migration found for version 41`; if you must use that upgrade, pass
`--set migrations.enabled=false` or run the down migration first. On Lite,
`dexaflow lite` 0.5.1 refuses a database above 040, so the way back is the
snapshot from [How to test an upgrade safely](/operate/upgrades/#how-to-test-an-upgrade-safely-recommended),
or the down migration with the 0.5.2 CLI or migrate image:

```sh
migrate -path migrations -database "$DATABASE_URL" goto 40
```

The down drops the column, so any `max_task_pool_slots` an operator set is lost
and every tenant is unlimited again. Rows in every table are preserved.

## What changes in 0.5.2 without a flag

- **A DAG can no longer set `leoflow.io/` labels or annotations on its pods**
  (#1376). `dexaflow.yaml` validation, `dexaflow compile` and registration
  reject such a key, and the executor drops and logs any that reach it from a
  DAG registered earlier. Move a custom key to a prefix of your own before you
  upgrade.
- **An attempt that outlives `auth.max_attempt_credential_lifetime` fails
  instead of re-running** (#1461). Before, it was failed as `agent_lost` and
  re-placed with a fresh credential without using a retry; now it fails with
  `credential_ceiling: ...` as a task failure and its retry policy applies.
  Only tasks that run past the ceiling plus the 10 minute token TTL see this.
- **Migrated Airflow DAGs with `pool_slots` above 1 become weighted** (#1467).
  The next push of such a DAG makes each of those tasks take that many slots
  of its pool, so a pool sized for task count admits fewer of them at once.
  DAGs that do not set `pool_slots` plan exactly as before. Cluster only.
- **Error messages no longer leak local detail.** A failed alert names its
  endpoint by scheme and host only, without the webhook URL (#1370), and a
  tenant schema error no longer names the server's working directory (#1402).

## New opt-in settings in 0.5.2

Every setting below is off or neutral by default; the
[configuration reference](/reference/configuration/) has the full entry for
each. Together they implement
[ADR 0066](/project/adrs/0066-weighted-pool-slots-and-resource-unit/), weighted
pool slots and a resource unit (#1466).

| Setting | Default | What it does when set | PR |
|---|---|---|---|
| `size` in `dexaflow.yaml` (`tasks.<id>.size`, `defaults.size`), or `pool_slots` in `dag.py` | `1` | How many slots of its pool a task takes while queued or running. A task that does not fit waits for enough free slots and never fails for it. | #1467 |
| `executor.unit.cpu` and `executor.unit.memory` (Helm `executor.unit`), with `executor.unit.enforce` and `executor.unit.max_size` | unset, `refuse`, `64` | Sizes a task pod as `pool_slots x unit` and refuses a task that declares more. Roll it out with `enforce: warn` first and watch `dexaflow_unit_misfit_total`. | #1481 |
| `scheduler.pool_starvation_threshold` (Helm `config.scheduler.poolStarvationThreshold`) | `60s` | Reserves a pool for a task of more than one slot that has waited longer than this, so smaller tasks cannot keep it out. Pools without sized tasks are never reserved. `0s` disables it. | #1482 |
| `max_task_pool_slots` on `PUT /api/v2/service/tenants/{tenant}` | `0` (unlimited) | Refuses at registration, with a 403, a task whose size is above the tenant's limit. Uses migration 041. | #1483 |

## Upgrading to 0.5.3

0.5.3 applies one migration, `042_task_instance_pool_slots`. It adds
`task_instances.pool_slots` (`INTEGER NOT NULL DEFAULT 1`) so the Pools screen
and `/api/v2/pools` count the slots a sized task takes, the same weight the
admission gate charges (#1499). The default is a constant, so Postgres records
it without rewriting the table. The `>= 1` check is added `NOT VALID` and then
validated in its own transaction under a lock that blocks neither readers nor
writers. Every task instance created before the upgrade reads as one slot, so
the sized tasks of a run that started before the upgrade are under-reported on
the Pools screen until they settle or are cleared. Scheduling is not affected.

The migration waits at most 5 seconds for its lock. If a long transaction holds
`task_instances` longer than that, the migration rolls back, golang-migrate marks
version 42 dirty and nothing changed: run `migrate force 41` and retry. Every
statement can be repeated.

**Rolling back 0.5.3 to 0.5.2.** On Cluster, `helm rollback <release> <revision>`
is supported and leaves the schema at 042: the 0.5.2 control plane boots
against it with the warning `database schema is ahead of this binary;
proceeding`, never reads the new column, and its inserts get the default. As
with earlier patches, prefer it to a `helm upgrade` that points at chart 0.5.2,
whose migration Job fails with `no migration found for version 42`; if you must
use that upgrade, pass `--set migrations.enabled=false` or run the down
migration first. On Lite, `dexaflow lite` 0.5.2 refuses a database above 041,
so the way back is the snapshot from
[How to test an upgrade safely](/operate/upgrades/#how-to-test-an-upgrade-safely-recommended),
or the down migration with the 0.5.3 CLI or migrate image:

```sh
migrate -path migrations -database "$DATABASE_URL" goto 41
```

The down drops the column and its check. No other data changes.

## Upgrading to 0.5.4

0.5.4 applies four migrations, 043 to 046.

- **`043_dag_runs_settled_ended_index`** builds the index the retention janitor
  reads, on `dag_runs (tenant_id, ended_at)` for runs in `success` or
  `failed`. It is built `CONCURRENTLY`: reads and writes on `dag_runs` keep
  going during the build, which took about 0.2 s on 100,000 runs. The build
  first waits for every transaction already open in the database to finish,
  whatever table it touches, with no time limit, and the hook waits with it
  (see "Why the hook can take longer than usual" under
  [What the 0.5.1 migrations do](#what-the-051-migrations-do), including
  Helm's `--timeout`). During the build, autovacuum skips `dag_runs`, and a
  manual `VACUUM`, `ANALYZE` or schema change on it waits. Upgrade when no long
  transaction is open in the database. If the build is interrupted, recover it
  as the table in [An interrupted migration](#an-interrupted-migration) says.
- **`044_deployer_role_and_api_tokens`** runs in one transaction, which took
  about 40 ms. It adds the `deploy:dag` permission, the built-in `deployer`
  role in every tenant, and the `api_tokens` table. The role has no holders,
  so no account gains anything on upgrade. A tenant that already has a custom
  role named `deployer` keeps it as it is. Creating `api_tokens` briefly takes
  a lock on `tenants` and `users` that blocks writes to them (not reads), with
  no `lock_timeout`. Every statement can be repeated.
- **`045_cli_device_authorizations`** runs in one transaction, which took
  about 20 ms. It creates the `cli_device_authorizations` table, where the
  device sign-ins of `dexaflow auth login --device` wait for approval
  ([From a machine with no browser](/operate/sso-google-workspace/#from-a-machine-with-no-browser)).
  The table is new, so no existing row changes. Its foreign keys briefly take
  a lock on `tenants` and `users` that blocks writes to them (not reads); the
  migration waits at most 5 seconds for it. If it waits longer, the
  transaction rolls back, golang-migrate marks version 45 dirty and nothing
  changed: run `migrate force 44` and retry. Every statement can be repeated.
- **`046_dag_versions_build_info`** runs in one transaction, which took about
  10 ms. It adds the nullable `dag_versions.build_info` column, where the
  register records where a version was built
  ([Where a version was built](/operate/cicd-deploy/workflows/#where-a-version-was-built)).
  The column has no default, so Postgres adds it to the catalog without
  rewriting or scanning `dag_versions`, and every version registered before
  the upgrade reads as having no build info. Adding it takes an `ACCESS
  EXCLUSIVE` lock on `dag_versions`, which waits for every open transaction
  that touched the table, and queries on the table queue behind it while it
  waits. The migration waits at most 5 seconds for it. If it waits longer,
  the transaction rolls back, golang-migrate marks version 46 dirty and
  nothing changed: run `migrate force 45` and retry when the table is quiet.
  The statement can be repeated.

**Rolling back 0.5.4 to 0.5.3.** On Cluster, `helm rollback <release> <revision>`
is supported and leaves the schema at 046: the 0.5.3 control plane boots
against it with the warning `database schema is ahead of this binary;
proceeding`. It ignores the new index, the `deployer` role, the API tokens,
the device sign-ins and the `build_info` column, so tokens created on 0.5.4
stop authenticating until you move forward again, a device sign-in in
progress cannot finish, and the versions it registers record no build info
(its inserts leave the column out and get `NULL`).
As with earlier patches, prefer it to a `helm upgrade` that points at chart
0.5.3, whose migration Job fails with `no migration found for version 46`; if
you must use that upgrade, pass `--set migrations.enabled=false` or run the
down migrations first. On Lite, `dexaflow lite` 0.5.3 refuses a database above
042, so the way back is the snapshot from
[How to test an upgrade safely](/operate/upgrades/#how-to-test-an-upgrade-safely-recommended),
or the down migrations with the 0.5.4 CLI or migrate image:

```sh
migrate -path migrations -database "$DATABASE_URL" goto 42
```

The downs run from 046 to 043. The down of 046 drops `dag_versions.build_info`,
so the build info recorded for every version is lost; the register audit
entries keep a copy. The down of 045 drops `cli_device_authorizations`, so
every device sign-in in progress is lost and has to be started again with
`dexaflow auth login --device`; no token is kept there. The down of 044 drops
`api_tokens`, which revokes every API token, deletes the built-in `deployer`
roles with their user assignments, and deletes the `deploy:dag` permission, so
a custom role granted it loses that grant. The down of 043 drops the index. No
other data changes.

**Encrypting Variables is opt-in** (#507). With the default
`variable_encryption: off`, 0.5.4 stores Variables exactly as 0.5.3 does, so a
rolling upgrade and a rollback need nothing for them. Encryption needs no
migration:
an encrypted value lives in the same `value` column, marked by the
`dexaflow:enc:v1:` prefix, and every 0.5.4 mode reads both forms.

To encrypt them, once every control plane replica runs 0.5.4 (an older replica
would hand the ciphertext to a task):

1. Make sure `DEXAFLOW_SECRET_KEY` is set. Without it the server refuses to
   start with `variable_encryption` set to `on` or `decrypt`.
2. Set `DEXAFLOW_VARIABLE_ENCRYPTION=on` (Helm: `extraEnv`) and restart. Each
   replica encrypts the plaintext rows it finds at startup and logs
   `stored variables encrypted with the secret key` with the count. Replicas
   that start together are safe: each rewrite is guarded on the value it read.

**Rolling back to 0.5.3 after turning it on.** 0.5.3 cannot read an encrypted
Variable: it delivers the ciphertext to tasks as the value. Before you roll
back:

1. Set `DEXAFLOW_VARIABLE_ENCRYPTION=decrypt` on 0.5.4 and restart every
   replica. Startup turns every encrypted Variable back into plaintext and logs
   `stored variables restored to plaintext`; new writes are plaintext.
2. Check that nothing is left: this returns `0`.

   ```sql
   SELECT count(*) FROM variables WHERE starts_with(value, 'dexaflow:enc:v1:');
   ```

   A row no configured key opens is left encrypted and logged at `ERROR`;
   add the missing key to `DEXAFLOW_SECRET_KEY` and restart, or set that
   Variable again.
3. Roll back as usual. A value 0.5.3 writes is plaintext, which 0.5.4 reads as
   is, so moving forward again needs nothing either.

Setting `variable_encryption` back to `off` stops encrypting new writes but
leaves encrypted rows encrypted and readable by 0.5.4; only `decrypt` makes
them readable by 0.5.3. A backup taken while it is on holds ciphertext: restore
it with the same key, as for connections.

## What changes in 0.5.4 without a flag

**New DAGs start paused** (#1705). 0.5.4 follows Airflow: a DAG registered for
the first time starts paused, so its schedule creates no run, catchup
included, until someone unpauses it. A manual trigger on a paused DAG is
accepted and its run waits in `queued` until the unpause (see the next item).
Changing a
default in a patch is a deliberate exception to the patch rule
([ADR 0068](/project/adrs/0068-patch-content-gated-by-safety/),
`helm/AGENTS.md`), decided in #1705.

DAGs that already exist keep their state, and a redeploy never pauses or
unpauses a DAG, so the upgrade itself changes nothing that is running. Three
cases do change:

- **A DAG deleted and deployed again comes back paused**, because it is
  registered for the first time again.
- **During a rolling upgrade**, a replica still on 0.5.3 registers new DAGs
  active until every replica runs 0.5.4.
- **A DAG that already passes `is_paused_upon_creation`** compiles into a
  `dag.json` that now carries it, so its spec hash changes. Redeploying it
  under the same `--dag-version` is refused with 409; deploy it under a new
  `--dag-version` (a new commit does this on its own).

A pipeline that deploys a new DAG and expects its schedule to start has three
ways back to the 0.5.3 behavior:

- unpause the DAG after its first deploy (UI switch, or
  `dexaflow admin dags unpause <dag_id>`);
- set `is_paused_upon_creation=False` on that DAG;
- set `DEXAFLOW_DAGS_ARE_PAUSED_AT_CREATION=false` on the server to register
  every new DAG active. On Helm, set the chart value
  `config.dagsArePausedAtCreation: false` rather than `extraEnv`: the chart
  already renders this variable from that value.

`dexaflow lite` keeps registering new DAGs active. Rolling back to 0.5.3 needs
nothing: 0.5.3 ignores the setting and the spec field.

**Runs of a paused DAG wait in `queued`** (#1705). As in Airflow 3, the
scheduler no longer starts a queued run while its DAG is paused, whoever
created it: a manual trigger (UI, `POST /api/v2/dags/{id}/dagRuns`,
`dexaflow deploy --trigger`, `dexaflow runs trigger`) or a clear that
re-queues the run. The API is unchanged and still answers with the queued
run. Unpausing the DAG (UI switch or `dexaflow admin dags unpause <dag_id>`)
starts the waiting runs from the next scheduler tick, as `max_active_runs`
allows (see the next item). Runs in `running` keep going when
the DAG is paused. A run that a clear put back in `queued` waits like any
queued run, even while some of its tasks run: those tasks finish, and nothing
downstream or retried starts until the unpause. In 0.5.3 a manual trigger on a
paused DAG started at once, so a pipeline that deploys a new DAG and triggers
it now has to unpause it too (or register it active, as above). Runs queued
on a paused DAG at the moment of the upgrade wait from then on. Rolling back
to 0.5.3 starts them.

**Queued runs start under `max_active_runs`** (#1766). As in Airflow, the
scheduler moves a queued run to `running` only while fewer than
`max_active_runs` runs of its DAG are running, oldest logical date first
(close to Airflow's `run_after` order); the rest stay `queued` with nothing
dispatched until a slot frees. In 0.5.3 the cap applied only when the schedule
or a trigger created a run, so every run re-queued by a clear ran at once,
past the cap. A run that a clear re-queued now shows `running` again once it
starts, with a new `start_date`; in 0.5.3 it stayed `queued`, with no start
date, while its tasks ran.
`PATCH /api/v2/dags/{dag_id}/dagRuns/{run_id}` with `"state": "running"` is
still accepted but now stores `queued` (the response shows it, and the audit
entry records `requested_state: running`), so the scheduler starts the run
under the pause and the cap; on a run already `running` it still changes
nothing. A PATCH to `queued` also clears the run's start date. Airflow 3.2 accepts only `queued`,
`success` and `failed`; a script that sets `running` should send `queued`,
since a later minor release may refuse `running`. Rolling back to 0.5.3 needs
no migration, but 0.5.3 has no start cap and no paused hold: every queued run,
the backlog the cap held included, starts on its first tick.

**A new install's bootstrap admin is `admin@dexaflow.local`** (#1709). A first
`dexaflow setup` records `admin_email: "admin@dexaflow.local"`, and a server
started with a bootstrap password (`bootstrap.password` on Helm,
`DEXAFLOW_BOOTSTRAP_PASSWORD` or `DEXAFLOW_BOOTSTRAP_PASSWORD_HASH`) and no
`DEXAFLOW_BOOTSTRAP_EMAIL` creates `admin@dexaflow.local` on an empty database.
An install created before keeps `admin@leoflow.local` and logs in as before. The
user is never renamed and no second admin is created:

- Lite keeps the `admin_email` its `config.yaml` records.
- At every start, the server resolves the default address to
  `admin@leoflow.local` when that user exists and `admin@dexaflow.local` does
  not, or when only `admin@leoflow.local` holds the admin role, reconciles
  that account's password as before, and logs `bootstrap admin kept its
  pre-rename address`. When both addresses have a user it also logs a warning
  naming both. This covers Helm and
  docker-compose installs, which never set the email, and a Lite reinstall over
  a kept datastore: `dexaflow setup` then prints `admin@dexaflow.local`, but
  the account that logs in with the new password is `admin@leoflow.local`, and
  the `dexaflow lite` ready banner names it. `dexaflow lite reset-password`
  resets that account and records it in `config.yaml`.
- Any other `DEXAFLOW_BOOTSTRAP_EMAIL` (or `LEOFLOW_BOOTSTRAP_EMAIL`) is used as
  given.
- `auth.oidc.breakGlassEmails` must keep naming the address your admin has. The
  chart's [Google SSO example](https://github.com/dexadata/dexaflow/blob/main/helm/dexaflow/examples/values-oidc-google.yaml)
  now lists `admin@dexaflow.local`, which has no password login on an older
  database: list `admin@leoflow.local` there instead.

To move an existing install to the new address, create `admin@dexaflow.local`
with the admin role (`dexaflow auth create-user --role admin`); from the next
start the bootstrap reconciles that account, and `admin@leoflow.local` stays as
an ordinary account. On Lite, also set `admin_email` in `config.yaml`. Rolling
back to 0.5.3 needs nothing on an existing install or on Lite, whose
`config.yaml` names the address. A server install created by 0.5.4 that sets no
bootstrap email gets a second admin, `admin@leoflow.local`, from the same
bootstrap password when it starts on 0.5.3.

## Upgrading to 0.5.5: three unused tables are no longer touched

`scheduler_loops`, `replicas` and `task_state_history` (migrations 003 and
004) were never written by any release (#1186). 0.5.5 stops touching them:
the retention janitor no longer deletes from `task_state_history`, so
`dexaflow_retention_rows_deleted_total` and `dexaflow_retention_rows_eligible`
no longer have a `table="task_state_history"` series. The tables stay in the
schema, and 0.5.6 drops them in a migration. A 0.5.5 control plane runs
against either schema, so it keeps working through that migration and after a
rollback from 0.5.6. Upgrading to 0.5.5 and rolling back to 0.5.4 need nothing
for this change.

0.5.5 also applies one migration, 047.

- **`047_removed_task_state`** adds the `removed` task state of
  [ADR 0086](/project/adrs/0086-clear-rebinds-a-finished-run-with-its-task-set/)
  (`ALTER TYPE ... ADD VALUE`, catalog only). Its down migration is a no-op:
  the value stays. On Lite, the previous `dexaflow lite` refuses a database
  above its own schema, so before rolling back to 0.5.4 run
  `migrate -path migrations -database "$DATABASE_URL" goto 46` with the 0.5.5
  CLI or migrate image; the file says what the previous release does with a
  `removed` task instance.

## Upgrading to 0.5.6

0.5.6 applies two migrations, 048 and 049.

- **`048_task_instance_dispatch_unavailable_since`** runs in one transaction,
  which took about 7 ms on a `task_instances` table of 1,000,000 rows. It adds
  the nullable `task_instances.dispatch_unavailable_since` column, where the
  scheduler keeps when the Kubernetes API became unavailable to a task it is
  dispatching
  ([A pod create that fails](/operate/scheduler-resilience/#a-pod-create-that-fails)).
  The column has no default, so Postgres adds it to the catalog without
  rewriting or scanning `task_instances`, and every existing row reads as not
  waiting on an outage. Adding it takes an `ACCESS EXCLUSIVE` lock on
  `task_instances`, which waits for every open transaction that touched the
  table, and queries on the table queue behind it while it waits. The
  migration waits at most 5 seconds for it. If it waits longer, the
  transaction rolls back, golang-migrate marks version 48 dirty and nothing
  changed: run `migrate force 47` and retry when the table is quiet. The
  statement can be repeated.
- **`049_installation`** creates the one-row `installation` table of
  [ADR 0090](/project/adrs/0090-database-replaced-under-a-running-release/),
  a new table that locks nothing else. The SQL leaves it empty: on Cluster the
  migration Job writes the release's installation id into it after the
  migrations, and into a ConfigMap, `<release>-installation`, that it creates
  in the release namespace. On the upgrade to 0.5.6 the Job records an id for
  the existing installation once; from then on a database that carries
  another id, none, or no schema is refused as replaced instead of migrated
  ([a replaced database](/operate/troubleshooting/#a-replaced-database)). The
  Job now runs as its own ServiceAccount, `<release>-migrate`, with a Role on
  that ConfigMap (rendered with `rbac.create`); with your own RBAC, grant it
  before upgrading. On Lite the table stays empty and nothing is compared.

**Rolling back 0.5.6.** On Cluster, `helm rollback <release> <revision>` leaves
the schema at 049, and the previous control plane boots against it with the
warning `database schema is ahead of this binary; proceeding`: it never reads
or writes the column or the `installation` table. The installation ConfigMap
stays, so upgrading again finds the same id in the database and the
ConfigMap. On Lite, the previous `dexaflow lite` refuses a database
above its own schema, so run the down migration first, with the 0.5.6 CLI or
migrate image (it took about 8 ms on the same table):

```sh
migrate -path migrations -database "$DATABASE_URL" goto 47
```

That rolls back 049 and 048. A task that was
waiting on an unavailable Kubernetes API at that moment falls back onto the
dispatch-attempt budget of the previous release. No other data changes.

## Upgrading to 0.5.7: platform resource defaults fill per dimension

`executor.defaults.resources.cpu` and `executor.defaults.resources.memory` used
to apply only to a task that declared no `resources` at all. A task that
declared any part, for example only an `ephemeral_storage` limit or only a cpu
request, got neither default and ran with no request or limit on the
dimensions it left out. From 0.5.7 the control plane fills each of cpu, memory
and ephemeral storage that a task leaves empty (neither request nor limit) with
the platform default; a dimension the task sets at all is still entirely the
task's ([#802](https://github.com/dexadata/dexaflow/issues/802)).

Only clusters that set these defaults are affected, and only tasks that
declare part of their resources. Those tasks now request more than before when
they are next dispatched, which can leave them `Pending` on a cluster with no
headroom. Before upgrading, find them: a task whose `resources` in `dag.json`
names cpu but not memory, or the other way round, or only
`ephemeral_storage`. Give the dimensions they leave out an explicit value if
the platform default is too large for them. Nothing changes for a task with a
resource unit (`executor.unit`), which sizes every task as before. Rolling
back to 0.5.6 restores the old behavior with no other step.

## Upgrading to 0.5.7: malformed placement fields are refused

A task's `tolerations`, `affinity`, `topology_spread_constraints`,
`resource_claims` and `resources.claims` used to be accepted as written and
decoded only when the pod was built, where an entry with a misspelled key or a
value of the wrong type was dropped and the task ran without it. From 0.5.7
registration checks them against the Kubernetes types and refuses the DAG with
`400`, naming the task and the field
([#628](https://github.com/dexadata/dexaflow/issues/628),
[placement allowlist](/operate/placement-allowlist/)).

Versions registered before the upgrade keep running as they are. The next push
of a DAG with such an entry, `dexaflow deploy` or a reload in `dexaflow dev`,
is refused until it is fixed. Keys use the Kubernetes spelling, so
`toleration_seconds` or `max_skew` written in `dexaflow.yaml` or `dag.py` are
now errors: write `tolerationSeconds` and `maxSkew`. Before upgrading, look
through the placement fields of your DAGs for keys that do not use the
Kubernetes spelling. Rolling back to 0.5.6 restores the old behavior with no
other step.

## Upgrading to 0.5.8

0.5.8 applies seven migrations, 050 to 056.

- **`050_audit_log_resource_index`** builds `idx_audit_resource` on
  `audit_log (tenant_id, resource_id, occurred_at DESC, id DESC)`, the index the
  event log filtered to one DAG reads; without it each page, and the count
  beside it, read every audit entry of the tenant
  ([#1612](https://github.com/dexadata/dexaflow/issues/1612)). It is built
  `CONCURRENTLY`: reads and writes on `audit_log` keep going during the build,
  which took about 0.15 s on 200,000 entries. Like 043, the build first waits
  for every transaction already open in the database to finish, with no time
  limit, and the hook waits with it (see "Why the hook can take longer than
  usual" under [What the 0.5.1 migrations do](#what-the-051-migrations-do)).
  If the build is interrupted, recover it as the table in
  [An interrupted migration](#an-interrupted-migration) says.
- **`051_drop_unwritten_tables`** drops `scheduler_loops`, `replicas` and
  `task_state_history`, described below.
- **`052_tenant_suspension`** adds `suspended_at`, `suspension_mode` and
  `suspension_reason` to `tenants`, for the service API's tenant suspension
  ([#2181](https://github.com/dexadata/dexaflow/issues/2181)). The columns are
  empty or have a constant default, so nothing is rewritten; the transaction
  waits at most 5 seconds for its lock on `tenants`. Previous releases never
  read the columns and keep running against the schema, but they do not
  honor a suspension: suspend a tenant only once every replica runs 0.5.8.
- **`053_dag_next_run_at`** adds `next_run_at` and `schedule_epoch` to `dags`,
  and **`054_dag_next_run_at_index`** builds `idx_dags_next_run` on it
  `CONCURRENTLY` ([#2175](https://github.com/dexadata/dexaflow/issues/2175)).
  The scheduler stores when each scheduled DAG is next due, at most an hour
  ahead, and each tick lists only the DAGs that may be due instead of every
  scheduled DAG. Nothing is backfilled: the first tick of a 0.5.8 leader
  lists every scheduled DAG once, as before, and stores their times. 053
  waits at most 5 seconds for its lock on `dags`; 054, like 050, first waits
  for every open transaction to finish. Previous releases never read the
  columns. During a rolling upgrade, a version registered or a run deleted
  through a 0.5.7 replica does not clear the stored time, so the change
  reaches the scheduler within the hour instead of on the next tick.
- **`055_usage_events`** creates `usage_events`, the switch row
  `usage_events_switch`, `usage_event_revisions` (the last revision of each
  attempt, deleted with its task instance) and a trigger on `task_instances`
  that writes one event per finished task attempt
  ([ADR 0096](/project/adrs/0096-task-attempt-usage-events/),
  [#2174](https://github.com/dexadata/dexaflow/issues/2174)). The switch
  starts off and stays off until `usage.events.enabled` is on, so the
  trigger writes nothing for an install that does not use it. Creating the
  trigger takes a lock on `task_instances` that blocks writes to it (not
  reads). The lock waits up to 5 seconds for the transactions already open
  on the table, and writes queue behind it while it waits; once granted it
  is held for an instant. Previous releases never read the
  tables and keep running against the schema; with the switch on, their
  writes are recorded too, because the database writes the events.
- **`056_usage_events_pruned`** creates `usage_events_pruned`, one row
  that marks the newest usage event the retention janitor deleted, so the
  service API can tell a consumer that it lost events. While recording is on,
  the janitor deletes events older than `retention.usage_events_days`
  (default 30). A new table that nothing else reads: no lock on a table in
  use.

### Three unused tables are dropped

Migration **`051_drop_unwritten_tables`** drops `scheduler_loops`, `replicas`
and `task_state_history`, with their indexes, sequences and the
`trim_scheduler_loops()` function (#1186). They were created by migrations 003
and 004 for observability and audit, and no Dexaflow release ever wrote a row
to them: leader election uses an advisory lock, the scheduler tick is measured
by `dexaflow_scheduler_loop_duration_seconds`, and a task instance's attempts
are in `task_instance_history`. Since 0.5.5 no release reads them either. On
an install nobody touched by hand the three tables are empty and nothing is
lost. **Any row someone inserted into them by hand is deleted by the
upgrade**; to keep it, copy it out first. This shows whether there is
anything to copy:

```sql
SELECT (SELECT count(*) FROM task_state_history) AS task_state_history,
       (SELECT count(*) FROM scheduler_loops)    AS scheduler_loops,
       (SELECT count(*) FROM replicas)           AS replicas;
```

The migration runs in one transaction, which took about 5 ms of SQL (40 ms
with the CLI) on a database with 200,000 task instances: the tables are empty,
so the drop does not depend on the size of the database. Dropping
`task_state_history` removes its foreign key from `task_instances`, which
takes an `ACCESS EXCLUSIVE` lock on `task_instances` until the transaction
commits. The lock waits for every open transaction that touched the table,
and reads and writes of task instances queue behind it while it waits. The
migration waits at most 5 seconds for it. If it waits longer, the transaction
rolls back, golang-migrate marks version 51 dirty and nothing changed: run
`migrate force 50` and retry when the table is quiet. Every statement can be
repeated.

**While old replicas still run.** 0.5.5 and later never read or write the
three tables, so their replicas keep working during the rollout. Upgrading
straight from 0.5.4 is different: the 0.5.4 retention janitor deletes from
`task_state_history`, so with `retention.dag_runs_days` set, a 0.5.4 leader
running against the migrated schema fails every retention cycle that finds an
expired run. It logs `retention cycle` at `ERROR` with
`relation "task_state_history" does not exist`, deletes no run, and stops
that cycle before the audit log too. Nothing is lost, and the cycle succeeds
once a 0.5.8 replica leads. With retention off (the default) 0.5.4 never reads
the three tables.

**Rolling back 0.5.8.** On Cluster, `helm rollback <release> <revision>` leaves the
schema at 056, and the previous control plane boots against it with the
warning `database schema is ahead of this binary; proceeding`; it reads the
event log through the new index without knowing it, never touches the three
tables, and ignores tenant suspensions: a suspended tenant gets runs again
until 0.5.8 is back. If usage events were on, the trigger keeps recording,
and nothing turns the switch off or prunes the events until 0.5.8 leads
again. On Lite, run the down migrations first, with the 0.5.8 CLI or
migrate image:

```sh
migrate -path migrations -database "$DATABASE_URL" goto 49
```

That drops the usage events, their pruned mark and their trigger, the next due times and their
index, drops the suspension columns
(every suspended tenant runs again),
recreates the three tables, empty, exactly as before, and drops the index
`CONCURRENTLY`. Recreating the tables takes a lock on `task_instances`
that blocks writes to it (not reads) for its few milliseconds, waiting at most
5 seconds as the up does; it took about 15 ms of SQL (50 ms with the CLI) on
the same database. Rows deleted by the upgrade do not come back. Rolling back
further, to 0.5.4 with `retention.dag_runs_days` set, needs that down
migration too, so its retention finds `task_state_history` again.

## Upgrading to 0.5.9

0.5.9 applies one migration, 057.

- **`057_uuidv7_run_and_task_ids`** makes new runs and task instances get a
  time-ordered UUIDv7 key instead of a random UUIDv4
  ([ADR 0098](/project/adrs/0098-uuidv7-run-and-task-ids/),
  [#525](https://github.com/dexadata/dexaflow/issues/525)). It creates the
  function `dexaflow_uuidv7()` and makes it the default of `dag_runs.id` and
  `task_instances.id`. Only the defaults change: existing ids keep their
  value, the column type and the foreign keys are untouched, and nothing is
  rewritten. Each table is locked only for the change of its default; the
  transaction waits at most 5 seconds for those locks. Previous releases
  never name these ids on insert, so their replicas keep running during the
  rollout and their new rows get UUIDv7 keys too.

**Rolling back 0.5.9.** On Cluster, `helm rollback` leaves the schema at 057
and the previous control plane boots against it with the warning
`database schema is ahead of this binary; proceeding`. On Lite, run the down
migration first, with the 0.5.9 CLI or migrate image:

```sh
migrate -path migrations -database "$DATABASE_URL" goto 56
```

That restores `gen_random_uuid()` as the default and drops the function. Ids
already made as UUIDv7 stay as they are and keep working.

## Upgrading to 0.5.9: the UI refreshes every 5 seconds

The bundled UI now polls DAG, run and task-instance state every 5 seconds
instead of 30 when `ui.autoRefreshIntervalSeconds` is unset
([#1196](https://github.com/dexadata/dexaflow/issues/1196),
[#2245](https://github.com/dexadata/dexaflow/pull/2245)). An open DAG or run
page with a run in progress costs about 27 database transactions per refresh,
so the same number of open tabs puts about six times the UI load on the
metadata database; one api process serves about 1,400 such tabs at 5 seconds
([Experiment 4](https://github.com/dexadata/dexaflow/blob/main/test/load/BASELINE.md#ui-refresh-cycle)).
An install that already sets the value keeps it. To keep the old cadence, set
it before upgrading:

```yaml
ui:
  autoRefreshIntervalSeconds: 30
```

Rolling back to 0.5.8 or earlier restores 30 seconds unless the value is set.

## Upgrading to 0.5.10: the install profile

0.5.10 adds a chart value, `profile`
([#2323](https://github.com/dexadata/dexaflow/issues/2323)). Under `cluster`,
the values below that you leave unset render the defaults the scheduler design
assumes ([ADR 0031](/project/adrs/0031-scheduler-architecture/)); under `legacy` they
render nothing, as in earlier charts.

| Value | `cluster` | `legacy` |
|---|---|---|
| `config.scheduler.dispatch.bufferSize` / `workers` | `512` / `16` (buffered dispatch) | not rendered (synchronous dispatch in the tick) |
| `executor.kubeClient.qps` / `burst` | `50` / `100` | not rendered (client-go's 5 / 10) |
| `executor.kubeClient.maintenanceQps` / `maintenanceBurst` | `20` / `40` (a client of its own) | not rendered (shares the dispatch client) |
| `goMemLimit.enabled` | on, at `goMemLimit.percent` of `resources.limits.memory`, when a limit is set | off |
| `config.maxPageLimit` / `config.maxRequestBodyBytes` (0.6.5) | `1000` / `33554432` (32 MiB) | not rendered (no cap) |

A fresh install gets `cluster`. An upgrade keeps the profile of the live
release, read from the `dexaflow.dexadata.ai/profile` annotation on its
Deployment, so a release installed before 0.5.10 stays `legacy` and renders
exactly what it rendered before. Any of these values that you set wins over
the profile, `0` and `false` included.

| Your install | What the upgrade does |
|---|---|
| `helm upgrade` of a release from before 0.5.10 | Stays `legacy`; nothing changes. |
| You want the new defaults on an existing release | `helm upgrade ... --set profile=cluster`. Task pods keep running; the control plane restarts with buffered dispatch. |
| Rendered by `helm template`, ArgoCD or Flux | The renderer cannot read the live release and renders `cluster`. Set `profile: legacy` in your values **before** syncing 0.5.10 to keep the earlier behavior. |

The dedicated database pools (`database.schedulerMaxConns` and
`database.agentMaxConns`) are not part of the profile: they add connections on
every pod, so size them against the Postgres connection budget and set them
together. With only the scheduler pool set and the API pool saturated, agent
heartbeats could stall while the reapers kept running on their own pool; the
agent pool and the heartbeat reaper's mass-silence hold close that
([#1624](https://github.com/dexadata/dexaflow/issues/1624)).

## Upgrading to 0.5.10: row level security policies

0.5.10 applies one migration, 059.

- **`059_tenant_row_security`** creates the function `dexaflow_bound_tenant()`
  and a policy `dexaflow_tenant_barrier` on each of the sixteen tables with a
  `tenant_id` column ([ADR 0104](/project/adrs/0104-row-level-security/),
  [#2180](https://github.com/dexadata/dexaflow/issues/2180)). It turns row
  level security on for none of them, so nothing reads or writes differently
  until you choose to ([Row level security](/operate/multitenancy/#row-level-security)).
  Creating a policy locks its table for an instant; the transaction waits at
  most 5 seconds for each lock.

**Rolling back 0.5.10.** The previous control plane boots against schema 059
with the warning `database schema is ahead of this binary; proceeding`. It
never binds a connection, so it passes every policy even with row level
security on. The down migration turns row level security off on every tenant
table before dropping the policies, so a table is never left enforcing with no
policy:

```sh
migrate -path migrations -database "$DATABASE_URL" goto 58
```

## Upgrading to 0.5.10: a trigger at max_active_runs is queued

A manual trigger of a DAG that already has `max_active_runs` runs queued or
running is now accepted with the run in `queued`, as Airflow does
([#2426](https://github.com/dexadata/dexaflow/issues/2426)); the scheduler
starts it when a slot frees, oldest logical date first. Until 0.5.10 it
answered 409 (`dag "x" is at max_active_runs cap of N`). The same holds for
`dexaflow runs trigger`, `dexaflow deploy --trigger` and any script that calls
`POST /api/v2/dags/{dag_id}/dagRuns`.

A caller that relied on the 409 to drop a trigger while the DAG was busy now
queues every one of them. To keep dropping them, check the DAG's active runs
before triggering (`GET /api/v2/dags/{dag_id}/dagRuns?state=queued&state=running`).
Scheduled runs are unchanged: the schedule still creates none while the DAG is
at the cap. The tenant's `max_runs_per_day` still refuses a trigger with 403.

## Upgrading to 0.5.10: max_active_tasks is compiled, per DAG run

`max_active_tasks` on `DAG(...)` or `@dag(...)` now reaches the scheduler
([#2427](https://github.com/dexadata/dexaflow/issues/2427)). Until 0.5.10 the
compiler dropped it, so a DAG that set it ran without a cap. It is a cap per
DAG run, as in Airflow 3: each run may have that many task instances queued or
running at once.

| Your DAG | What the upgrade does |
|---|---|
| Sets `max_active_tasks` in `dag.py` | After its next compile and deploy, each run is capped. A wide fan-out runs in waves where it ran all at once before. |
| Sets `concurrency` (the Airflow 2 name) | `dexaflow compile` refuses it. Rename it to `max_active_tasks`. The version already deployed keeps running, uncapped. |
| Sets `max_active_tasks` with a value that is not a positive integer | `dexaflow compile` refuses it. Remove it for no cap. |
| A hand-written `dag.json` with `max_active_tasks` | The cap now applies to each run instead of to all runs of the DAG together, so the DAG can have up to `max_active_runs` times as many tasks active. Use a [pool](/operate/pools/) to keep a cap across runs. |
| Sets neither | Nothing changes. |

The UI and `GET /api/v2/dags/{dag_id}/details` show the DAG's own value, or
nothing when it sets none, instead of a constant 16.

## Upgrading to 0.5.10: the live log tail is published on demand

Under the `cluster` profile, `logs.tail.publish` now renders `on_demand` when
it is unset ([#2356](https://github.com/dexadata/dexaflow/issues/2356)): a
received log line is published for the live tail only while someone follows
the attempt, instead of one Redis `PUBLISH` per line whether anyone follows or
not. A follower still receives every line after it subscribed: the lines held
since the last check are replayed when it is noticed, at most a second later.
`legacy` keeps `always`, as before.

| Your install | What the upgrade does |
|---|---|
| A fresh install, or a release you move to `profile=cluster` | Publishes `on_demand`. Safe during the rolling upgrade: every version since 0.5.1 skips the replayed lines it already served. |
| A release from before 0.5.10 (`legacy`) | Nothing changes. |
| You want to keep publishing every line | Set `logs.tail.publish: always`. |

Every log stream also publishes from its own queue now, in batches of up to
256 lines per Redis round trip, so a follower costs a chatty task far less
receive rate than before, under either mode.

## Upgrading to 0.6.0: cron schedules run in the DAG's time zone

A cron schedule is now read in the time zone of the DAG's `start_date`, as
Airflow does ([#2453](https://github.com/dexadata/dexaflow/issues/2453)).
`start_date=pendulum.datetime(2026, 1, 1, tz="America/Sao_Paulo")` with
`schedule="0 6 * * *"` runs at 06:00 in Sao Paulo (09:00 UTC). Until 0.6.0
every schedule was read in UTC, so the same DAG ran at 06:00 UTC, 03:00 in
Sao Paulo. `dexaflow compile` writes the zone to `dag.json` as
`schedule_timezone`; the UI shows it on the DAG's details.

| Your DAG | What the upgrade does |
|---|---|
| `start_date` in UTC, naive (no tzinfo), or not set | Nothing changes. |
| `start_date` with another zone | After its next compile and deploy, runs move to that zone's wall clock, daylight saving time included. The version already deployed keeps its UTC times until then. |
| `start_date` with a fixed offset (`timezone(timedelta(hours=-3))`) | Runs move to that offset, with no daylight saving time. |
| A `CRON_TZ=` prefix in the schedule | Nothing changes: the prefix wins over the `start_date` zone. |
| `@every` | Nothing changes: it has no wall clock. |

The deploy that moves a DAG to its zone does not skip a slot: the next run is
the first local slot after the last run, so the gap between those two runs is
shorter or longer than usual once. With `catchup=True` the slots of that gap
are created as usual.

To keep a DAG at the UTC time it ran at before, give it a UTC `start_date`,
or move the hour in the cron expression to its local equivalent.

On the two days a year the clocks change, a daily time is read on the wall
clock, as Airflow does: a time in the hour that repeats runs once, in its
first pass, and a time in the hour that is skipped runs one hour later
(02:30 becomes 03:30). A schedule that fires in every hour, such as
`0 * * * *`, keeps its steady cadence instead: it runs in both passes of the
repeated hour and not in the skipped one.

An unknown zone is refused when the version is registered.

## Upgrading to 0.6.0: trigger rules follow Airflow 3

The scheduler now evaluates trigger rules as Airflow 3 does
([#2346](https://github.com/dexadata/dexaflow/issues/2346),
[ADR 0064](/project/adrs/0064-branching-and-skip/)), and `dexaflow compile`
accepts four more: `none_failed`, `none_failed_min_one_success`,
`none_skipped` and `always`. A DAG that uses only `all_success` (the default)
or `all_done` does not change. The others change for DAGs already deployed,
with no recompile:

| Rule | Before 0.6.0 | From 0.6.0 |
|---|---|---|
| `one_success` | Waited for every upstream, then ran if one succeeded | Runs as soon as one upstream succeeds, while its siblings still run |
| `one_success`, every upstream finished without a success | `skipped` | `upstream_failed`, or `skipped` when every upstream was skipped |
| `one_success`, an upstream is `upstream_failed` | The task became `upstream_failed` at once | The `upstream_failed` upstream counts as a finished one without a success |
| `one_failed` | Waited for every upstream, then ran if one failed | Runs as soon as one upstream fails or is `upstream_failed` |
| `all_failed` | Became `upstream_failed` when an upstream was `upstream_failed` | Runs when every upstream is `failed` or `upstream_failed` |
| `all_failed`, an upstream succeeds or is skipped | Skipped once every upstream finished | Skipped at once |

The visible effect: a cleanup or alert task on `one_failed` or `all_failed`
now runs after a failure deeper in the graph, where it was marked
`upstream_failed` before, and a `one_success` task starts while its siblings
are still running.

The four new rules work as in Airflow: `none_failed` runs once no upstream
failed, all skipped included; `none_failed_min_one_success` is the same but is
skipped when every upstream was skipped (the usual join after a branch);
`none_skipped` runs once every upstream finished and none was skipped, failed
ones included; `always` runs at once, whatever its upstreams do. A DAG that
uses one of them needs 0.6.0 on the control plane: rolling the control plane
back below 0.6.0 leaves its tasks waiting. `one_done`, `all_skipped` and the
`all_done_*` rules are still refused at compile.

## Upgrading to 0.6.0: the chart refuses unknown values

The chart now validates your values against its `values.schema.json`
([#2320](https://github.com/dexadata/dexaflow/issues/2320)) and refuses a key
it does not have, or a value of the wrong shape, instead of ignoring it. See
[Values are checked before anything renders](/operate/helm-chart/#values-are-checked-before-anything-renders).

| Your install | What the upgrade does |
|---|---|
| Every value you set is one the chart reads | Nothing changes. |
| A values file or `--set` carries a key the chart never had (a typo, a value from another chart, a value removed in an earlier release) | `helm upgrade` fails before anything changes in the cluster and names the key. Remove it or fix its spelling. It had no effect before. |
| `helm upgrade --reuse-values` of a release whose stored values carry such a key | Same refusal. Run `helm get values <release>` to see them, then upgrade with `--reset-then-reuse-values` and the corrected values. |

Check a values file before the upgrade with
`helm template <release> oci://ghcr.io/dexadata/charts/dexaflow --version 0.6.0 -f <your values>`. <!-- stale-version-ok: the 0.6.0 upgrade note names the release it is about -->

## Upgrading to 0.6.0: server defaults use the dexaflow names

Six server settings had defaults that still carried the old name. They now use
`dexaflow` ([#2155](https://github.com/dexadata/dexaflow/issues/2155)). A
setting you set yourself, through the chart, a config file or a
`DEXAFLOW_*` or `LEOFLOW_*` variable, is not affected.

| Setting | Before | 0.6.0 | If you relied on the old default |
|---|---|---|---|
| `executor.task_namespace` | `leoflow` | `dexaflow` | **Pin it before upgrading**: `DEXAFLOW_EXECUTOR_TASK_NAMESPACE=leoflow`. Task pods would otherwise go to a namespace the executor has no Role in. The chart always sets it, so a chart install is unaffected. |
| `database.url` | `postgres://leoflow:leoflow@localhost:5432/leoflow` | `postgres://dexaflow:dexaflow@localhost:5432/dexaflow` | **Pin it before upgrading**: `DEXAFLOW_DATABASE_URL=<your URL>`. The server cannot tell which database you meant. The chart always sets it. |
| `logs.dir` | `/var/log/leoflow` | `/var/log/dexaflow` | Nothing to do: on a host where only `/var/log/leoflow` exists, the server keeps writing there and logs a warning naming `DEXAFLOW_LOGS_DIR`. |
| `executor.task_secret_mount_path` | `/etc/leoflow/secrets` | `/etc/dexaflow/secrets` | Nothing to do: at the default, the Secret is mounted at both paths, so a DAG that reads the old one keeps working. Move DAGs to the new path when convenient. |
| `executor.agent_path` (subprocess executor) | `leoflow-agent` | `dexaflow-agent` | Nothing to do: on a host with only `leoflow-agent` on `PATH`, the server runs it and logs a warning. |
| `executor.http.user_agent` | `leoflow/0.1` | `dexaflow/<server version>` | Pin it if a service you call matches on the old header. |

## Upgrading to 0.6.0: the task-pod network policy is on

`taskNetworkPolicy.enabled` now defaults to `true`
([#539](https://github.com/dexadata/dexaflow/issues/539)). A release that left it
unset gets the policy on upgrade: task pods lose all ingress and their egress to
the cloud metadata range `169.254.0.0/16`, and keep DNS, the control-plane gRPC
and every other destination. See
[Task-pod network policy](/operate/task-pod-hardening/#task-pod-network-policy).

| Your install | What the upgrade does |
|---|---|
| Sets `taskNetworkPolicy.enabled` either way | Nothing changes. |
| Leaves it unset, and no task reads the metadata endpoint or accepts connections | The policy is created. Tasks run as before. |
| Leaves it unset, and tasks get keyless credentials from GKE Workload Identity or EKS Pod Identity (external secrets, cloud SDKs with no key) | Those tasks fail to authenticate. Before upgrading, re-allow the metadata host with `taskNetworkPolicy.allowMetadataEgress` (a `/32` each; see [External secrets](/operate/external-secrets/)), or set `taskNetworkPolicy.enabled: false` to keep the old behavior. AWS IRSA needs nothing. |
| Leaves it unset, and something connects into a running task pod | Those connections are refused. Set `taskNetworkPolicy.enabled: false`, or add the ingress your cluster needs with a NetworkPolicy of your own. |

The policy only takes effect on a CNI that enforces NetworkPolicy. On Cilium,
GKE Dataplane V2 included, also set `taskNetworkPolicy.blockPrivateNetworks: true`,
as the task pod hardening page explains.

## Upgrading to 0.6.0: SSO sign-out ends the identity provider session

Under `auth.provider: oidc`, sign-out now also ends the session at the identity
provider ([#1165](https://github.com/dexadata/dexaflow/issues/1165),
[ADR 0110](/project/adrs/0110-sso-sign-out-ends-the-idp-session/)), so the
sign-in button no longer signs the user straight back in.

| Your install | What the upgrade does |
|---|---|
| SSO with Entra, Okta, Keycloak or another issuer that publishes `end_session_endpoint` | Sign-out goes through the IdP, which shows its own signed-out page. Set `auth.oidc.postLogoutRedirectUrl` (and register it with the IdP) to come back to Dexaflow instead. Sessions opened before the upgrade sign out locally once. |
| SSO with Google or Cognito (no `end_session_endpoint`) | Nothing changes. The server logs a warning at boot; set `auth.oidc.logout: local` to acknowledge it. |
| Several applications share the IdP session and sign-out must not end it | Set `auth.oidc.logout: local`. |
| `auth.externalSignoutUrl` is set | Nothing changes: it still decides where sign-out goes. |
| No SSO | Nothing changes. |

## Upgrading to 0.6.0: the chart renders DEXAFLOW_* variables

The chart renders every control-plane variable under its `DEXAFLOW_*` name
instead of `LEOFLOW_*`
([#2156](https://github.com/dexadata/dexaflow/issues/2156)), so
`kubectl describe` and the pod spec show the new name. The server reads both
names, so nothing changes in what it runs with.

| Your install | What the upgrade does |
|---|---|
| No `extraEnv` | The Deployments roll once with the new names. Nothing else changes. |
| `extraEnv` entries under `LEOFLOW_*` names | They are rendered under their `DEXAFLOW_*` names and still win over the chart's own entries. Move them to the new names when convenient. |
| `extraEnv` sets the same setting under both names | Only the `DEXAFLOW_*` entry is rendered, the one the server would read. |
| Tooling that reads the pod spec for a `LEOFLOW_*` name (a policy, a script, a dashboard) | It no longer finds it. Read the `DEXAFLOW_*` name. |

Task pods are not affected: the variables the server sets on them keep their
names.

## Upgrading to 0.6.0: chart defaults use the dexaflow paths

The chart's defaults name dexaflow instead of leoflow
([#1580](https://github.com/dexadata/dexaflow/issues/1580)): `config.logsDir`
is `/var/log/dexaflow`, `taskSecret.mountPath` is `/etc/dexaflow/secrets`, the
example ingress host is `dexaflow.local`, and the files the chart mounts into
the control plane live under `/etc/dexaflow/`. Paths a user can name keep
working at their old place.

| Your install | What the upgrade does |
|---|---|
| Default `config.logsDir` | The logs volume is mounted at `/var/log/dexaflow`. Its content moves with it, so earlier logs stay readable. |
| `config.logsDir` set | Nothing changes. |
| A DSN with `sslrootcert=/etc/leoflow/db-ca/ca.crt` | Nothing changes: the CA bundle is mounted at `/etc/dexaflow/db-ca` and also at `/etc/leoflow/db-ca`, in the control plane and the migration Job. Move the DSN to the new path when convenient. |
| A connection with `key_path` under `/etc/leoflow/secrets` and the default `taskSecret.mountPath` | Nothing changes: task pods get the Secret at `/etc/dexaflow/secrets` and also at `/etc/leoflow/secrets`. |
| `taskSecret.mountPath` set | Nothing changes: the Secret is mounted once, where you set it. |
| `extraEnv` pointing at a file under `/etc/leoflow/` that the chart mounts (OIDC, Redis CA, TLS, admission webhook) | Point it at `/etc/dexaflow/`. Only the database CA bundle is mounted at both paths. |

`taskServiceAccount.name` keeps its default, `leoflow-task`: DAGs name it in
`execution.service_account` and cloud IAM bindings name it too, so renaming it
would cut task pods off from both.

## Upgrading to 0.6.0: pending task pods are bounded

Two changes to task pods that never start
([#1609](https://github.com/dexadata/dexaflow/issues/1609)):

- **A failing image pull no longer spends a retry at once.** `ErrImagePull`
  and `ImagePullBackOff` used to fail the task on the first sweep that saw
  them. The kubelet's back-off now gets 5 minutes from the pod's placement;
  a pull still failing then fails the attempt as `image_pull_failed` on the
  infra rail, which re-places the task without spending a retry, and deletes
  the pod. A missing tag or pull secret therefore shows up as a task that
  stays `queued` for 5 minutes per attempt and ends on the infra budget, with
  the kubelet's message in its `error_message`. `InvalidImageName` still
  fails the task at once.
- **`executor.pending_timeout_seconds`** (Helm `executor.pendingTimeoutSeconds`)
  fails a task whose pod no node can take, with `unschedulable:` and the
  scheduler's message, once the pod has been unschedulable that long, and
  deletes the pod. The server default is `0` (off). The chart's `cluster`
  profile sets `900`, so a release on that profile, every fresh install
  since 0.5.10, gets the bound on upgrade. Set
  `executor.pendingTimeoutSeconds: 0` to keep waiting for a node, or a larger
  value when a cluster autoscaler or a reservation takes longer than 15
  minutes to add one: size it above the slowest node your autoscaler adds
  (a GPU node from zero, a Karpenter node class with a slow image), since a
  task bounded this way spends a retry and its next attempt starts the clock
  again. The clock starts no earlier than when the leader first saw the pod
  unschedulable, so time behind scheduling gates (Kueue) is not counted and
  a leader change or restart may start it over. The bound only matters under the `exchange` agent credential
  transport: under `envvar`, the default, the `start_expired` bound already
  re-places a Pending pod after 8 minutes.

## Upgrading to 0.6.0: keep the old source mode runtime image listed

If source mode is on and the upgrade moves `execution.sourceMode.image` to the
0.6.0 runtime, list the 0.5.x digest in `execution.sourceMode.previousImages`
for the upgrade. Without it, every DAG deployed on the old digest loses its
source mode at once: its Python tasks, including those of runs in flight, start
without `dag.py` and fail with `No module named 'dag'` until the DAG is
deployed again. Then deploy your source-mode DAGs again and remove the old
digest. See [Moving the runtime image](/operate/source-mode/#moving-the-runtime-image).
Keeping `image` at the 0.5.x digest through the upgrade also works.

## Upgrading to 0.6.0: leader writes fenced by a lease term

0.6.0 applies one migration, 060.

- **`060_scheduler_lease`** creates the one-row table `scheduler_lease`, the
  function `dexaflow_fence_leader_term()` and a statement trigger
  `dexaflow_fence_leader_term` on `dag_runs`, `task_instances`,
  `task_instance_history` and `staging_volumes`
  ([ADR 0106](/project/adrs/0106-leader-writes-fenced-by-a-lease-term/),
  [#2329](https://github.com/dexadata/dexaflow/issues/2329)). The trigger does
  nothing for a session that carries no leader term, which is every session of
  0.5.x and of a 0.6.0 server with `scheduler.lease_fencing` off. Creating a
  trigger waits for the writes in flight on its table and holds new writes,
  not reads, until the migration commits; the transaction waits at most
  5 seconds for each lock, so run it when `dag_runs` and `task_instances` are
  quiet.

Every 0.6.0 scheduler takes a new lease term each time it becomes leader and
steps down when another replica holds a newer one (`term_superseded` in
`dexaflow_scheduler_step_downs_total`). During a rolling upgrade a 0.5.x
replica still leads by the advisory lock alone and never moves the term, so
the overlap is as safe as it was.

| Your release | What changes |
|---|---|
| `cluster` profile (every fresh install since 0.5.10), `config.scheduler.leaseFencing` unset | Fencing turns on: the scheduler writes through a dedicated pool of `database.schedulerMaxConns` connections, or 8 when unset, on every pod that runs the scheduler, and a deposed leader's writes are refused. The pool opens connections on demand, so in steady state only the leader holds them, but count all 8 per pod against your Postgres budget for a failover ([connection budget](/operate/control-plane-ha/#postgres-connection-budget)). Set `config.scheduler.leaseFencing: false` to keep the old pools. |
| `legacy` profile | Nothing, unless you set `config.scheduler.leaseFencing: true`. |
| Behind PgBouncer in transaction mode | Set `config.scheduler.leaseFencing: false`: the term is a session setting. |

**Rolling back 0.6.0.** The 0.5.x control plane boots against schema 060 with
the warning `database schema is ahead of this binary; proceeding`; it never
tags a session, so the trigger lets it through. To drop the table and the
triggers as well, turn `config.scheduler.leaseFencing` off first (a 0.6.0
server with fencing on needs the lease to lead; one with fencing off leads on
the advisory lock alone without it), then:

```sh
migrate -path migrations -database "$DATABASE_URL" goto 59
```

## Upgrading to 0.6.1: the live log tail is published on demand by default

A server with Redis now defaults `logs.tail.publish` to `on_demand`, as the
chart's `cluster` profile has since 0.5.10
([#2356](https://github.com/dexadata/dexaflow/issues/2356)): a received log line
is published for the live tail only while someone follows the attempt, instead
of one Redis `PUBLISH` per line whether anyone follows or not. A follower that
subscribes between two checks still receives the lines held since the last
check, replayed when the task next logs, at most a second after that. Lite,
which has no Redis and publishes in process for next to nothing, keeps
`always`.

`logs.tail.replay_budget_bytes` now defaults to 64 MiB per control-plane
process, so the lines held for a follower who may subscribe stay bounded. Over
it, the stream silent the longest drops its held lines first: a follower that
subscribes later reads them from the stored log, and one already waiting for
the replay sees them only when it reloads the log.
`dexaflow_log_tail_replay_evictions_total` counts the drops.

| Your install | What the upgrade does |
|---|---|
| The chart under the `cluster` profile | Already publishes `on_demand`. The 64 MiB replay budget now applies. |
| The chart under `legacy` | Nothing changes: the chart still renders `always`. |
| A server with Redis configured outside the chart, that leaves the setting unset | Publishes `on_demand` with the 64 MiB budget. Safe during the rolling upgrade: every version since 0.5.1 skips the replayed lines it already served. |
| Lite | Nothing changes: it keeps `always`. |
| You want to keep publishing every line | Set `logs.tail.publish: always`. |
| You want the held lines unbounded, as before | Set `logs.tail.replay_budget_bytes: 0` (Helm: `extraEnv` `DEXAFLOW_LOGS_TAIL_REPLAY_BUDGET_BYTES=0`). |

## Upgrading to 0.6.1: branching is accepted

`dexaflow compile` and DAG registration accept `@task.branch`,
`BranchPythonOperator`, `@task.short_circuit` and `ShortCircuitOperator`
([#2347](https://github.com/dexadata/dexaflow/issues/2347),
[ADR 0064](/project/adrs/0064-branching-and-skip/)). A `dag.json` task carries
them as a `branch` property; DAGs that do not use them compile to the same
`dag.json` and keep their DAG version.

0.6.0 already applies a stored branch decision and its agent already reports
one, so nothing needs to happen before the upgrade, with two limits that keep
a branch DAG from running every branch:

- **Upgrade from 0.6.0.** A single rolling upgrade from 0.5.x straight to
  0.6.1 is not supported: a 0.5.x replica still serving during the rollout
  would store a branch task's success without its decision. Upgrade to 0.6.0
  first and let that rollout finish.
- **Roll back to 0.6.0 at most.** 0.6.0 runs registered branch DAGs correctly,
  so rolling 0.6.1 back to it is safe. Rolling back below 0.6.0 after a branch
  DAG was registered is not supported: 0.5.x ignores the `branch` property and
  runs every branch.

A branch task needs the agent of 0.6.0 or later in the DAG's image. On an
image built by an older CLI, the task fails with `branch_decision_missing`;
rebuild the image with `dexaflow deploy`.

### LatestOnlyOperator is a new task type

`LatestOnlyOperator` compiles to the new `latest_only` task type, which the
scheduler answers without a pod
([#2348](https://github.com/dexadata/dexaflow/issues/2348)). Releases before
0.6.1 do not know the type: their registration refuses it, and a scheduler
of an older release that finds one already registered dispatches it as a task,
which fails. So register a DAG that uses it only once every replica runs
0.6.1, and roll back below 0.6.1 only after such DAGs are removed or
redeployed without the operator.

## Upgrading to 0.6.1: PostgreSQL 18 is the tested version

From 0.6.1, CI tests every change on PostgreSQL 18, and still runs the
integration tests on 16 (supported upstream until November 2028), so a
database on 16 needs no change. 17 is supported between the two. Dexaflow's
schema and queries are the same on every supported major; nothing in the
upgrade depends on the database version
([#2572](https://github.com/dexadata/dexaflow/issues/2572)).

To move the database itself to 18, upgrade it in place with your provider's
major version upgrade (Cloud SQL, RDS and Azure Database for PostgreSQL each
have one), or with `pg_upgrade` on your own server. Take a backup first, and
stop the control plane for the upgrade window, as for any major version
upgrade. Two changes in PostgreSQL 18 can matter to the database you run:

- **MD5 passwords are deprecated.** Use SCRAM (`password_encryption =
  scram-sha-256`, the default since 14) for the Dexaflow role; a role whose
  password was set under MD5 keeps working but logs a warning at each login.
- **Data checksums are on by default** for a cluster created by `initdb` on
  18. `pg_upgrade` needs the old and new clusters to match, so pass
  `--no-data-checksums` to the new `initdb` when the old cluster has none.
  Managed services handle this for you.

New Lite installs start on PostgreSQL 18. An existing Lite install keeps its
PostgreSQL 16 datastore until you run `dexaflow lite postgres upgrade`; see
[moving the Lite datastore from PostgreSQL 16 to 18](/operate/upgrades/#local-moving-the-datastore-from-postgresql-16-to-18).

## Upgrading to 0.6.1: a skipped schedule slot is a failed run

A DAG with `catchup=False` that falls behind its schedule still runs only its
latest due slot, but each older slot it skipped now shows as a failed run with
a note, and the DAG's on-failure alerts fire once for the gap
([#2631](https://github.com/dexadata/dexaflow/issues/2631)). Until 0.6.1 such a
slot left a hole in the grid and nothing else. See
[missed schedule slots](/concepts/core-concepts/#late-runs-and-missed-schedule-slots)
for which slots count.

Migration `063_dags_schedule_tracked_since` adds `schedule_tracked_since` to
`dags`, the time since which the scheduler answers for the DAG's slots. The
upgrade sets it to the time of the migration for every DAG, so no slot before
the upgrade is ever recorded as missed. The column is additive: 0.6.0 neither
reads nor writes it, so a rollback keeps working, and a DAG unpaused by 0.6.0
during the rollout keeps the time it had (a slot of that pause can then be
recorded once the upgrade completes).

## Upgrading to 0.6.1: API tokens live 90 days at most

A signed-in user could create an [API token](/operate/users-roles-tokens/#api-tokens)
that lived up to 365 days, so a session of one hour could turn into access for
a year. From 0.6.1 the longest lifetime a new token may ask for is
`auth.api_tokens.max_ttl`, 90 days unless you change it (#2683). A create above
it answers `400` and names the limit. A create that asks for no lifetime still
gets 90 days, or the limit when that is shorter.

Tokens created before the upgrade keep their expiry. A CI job or script that
asks for more than 90 days (`dexaflow auth create-token --ttl 180d`, or
`expires_in_seconds` above `7776000`) is refused after the upgrade: ask for 90
days or less, or raise the limit with Helm `auth.apiTokens.maxTtl` (a duration
from `1h` to `8760h`, such as `4320h` for 180 days).

## Upgrading to 0.6.1: stricter authentication defaults

0.6.1 tightens defaults that let a careless install accept forged or
over-broad credentials. Check these before the upgrade:

| Your install | What the upgrade does |
|---|---|
| `auth.jwt.secret` (Helm `auth.jwtSecret`, or the `jwtSecret` key of `auth.existingSecret`) is 32 bytes or longer | Nothing changes. |
| The secret is shorter than 32 bytes, on any server that is not Lite | The server refuses to start and names the setting. Set a random one, `openssl rand -hex 32`. Every user signs in again once. A short secret cannot be kept in `auth.jwt.previous_secrets`, which is held to the same minimum. |
| The secret is `dev-secret-change-me` or `dev-insecure-jwt-secret-change-me` | Refused on every server except a Lite that listens on loopback only. The compose demo now needs `DEXAFLOW_AUTH_JWT_SECRET` exported. |
| Lite without an admin login (`auth.dev_no_auth`) | Answers only requests addressed to localhost or a loopback address, and refuses a state-changing request from another site. Lite with no secret configured makes a random one per run. |
| A DAG declares some Variables or Connections (default `auth.secret_scoping: permissive`) | Its tasks receive only the names they declared of that kind; a name of that kind they did not declare reads as missing. A DAG that declares nothing of a kind still receives every secret of that kind, and the `secret.scope_warning` audit event names it. |
| `auth.secret_liveness_mode` was left at its default | The default is now `enforce`: a task reads secrets only while its attempt is running. Set `observe` only for a task that must read them after its attempt ended. `helm upgrade --reuse-values` keeps the previous release's `observe` until you set `auth.secretLivenessMode`. |

All of these are configuration checks: no migration is involved, and rolling
back to 0.6.0 restores the old defaults.

## Upgrading to 0.6.2: DAG-level callbacks

A DAG's own `on_failure_callback` and `on_success_callback`, refused at compile
before, now run once per settled run as the run's callback attempt (#2568; see
[DAG-level callbacks](/author-dags/alerting/#dag-level-on_failure_callback-and-on_success_callback)).
Migrations 065 and 066 add what it needs: `callback_claimed_at` on
`dag_runs`, a `type` column on `task_instances` (every existing row is a
`task`), the `control_plane_replicas` table and a partial index that holds only
callback attempts, so it is empty on upgrade.

**Callbacks start once the rollout is over.** The leader runs a callback only
while the whole control plane handles them, and it checks two things before
each claim:

- every scheduler and API replica records its release in
  `control_plane_replicas`, and every replica seen in the last minute must
  report the `dag_callbacks` capability;
- every connection of 0.6.2 names its session
  `dexaflow/<release>;caps=dag_callbacks` (a fenced leader's,
  `dexaflow-leader/<term>;caps=dag_callbacks`; an `application_name` set in
  the database URL is kept after it as `;app=<name>`), and no other session of
  the same database and database role may be connected. Replicas of 0.6.1 and
  earlier never write the registry, so their sessions, which carry no such
  name, are what keep the gate closed while they run.

Runs that settle while a replica of the previous release is still connected
get no callback, and none is run later for them. Sessions named by `psql`,
`pg_dump`, `pg_restore`, `pg_basebackup`, `pgcli`, pgAdmin, DBeaver, DataGrip,
TablePlus or Navicat are not counted, so an operator's session does not hold
callbacks back; any other client that connects as the control plane's role (a
script, a migration run, a connection pooler's server connection) does, for as
long as it stays connected. To see what holds the gate closed, run, as that
role:

```sql
SELECT pid, application_name, backend_start FROM pg_stat_activity
WHERE datname = current_database() AND usename = current_user
  AND application_name NOT LIKE '%;caps=%dag_callbacks%';
```

A role reads the `application_name` of its own sessions in `pg_stat_activity`
on every Postgres, managed ones (RDS, Cloud SQL, Azure) included, with no
grant. Behind PgBouncer in transaction mode, a server connection keeps the
name of the last client that used it, so the check is only as precise as the
pooler's tracking of `application_name`; the replica registry still applies.
A 0.6.1 leader that takes the lease back during a rollback does not end the
sessions of an older term that 0.6.2 named, since it does not recognise the
new name; the lease fence (ADR 0106) still refuses their writes.

**Rebuild the DAG's image.** The callback attempt runs the agent and runtime
of the DAG's image. An image built on an earlier base image fails it with
`unsupported operator "dag_callback"`, and only the callback attempt fails:
the run keeps its state.

**Rolling back to 0.6.1 needs the down migrations first.** 0.6.1 does not know
callback attempts: its clear would reset one like a task, and its task lists
would show it. Before rolling the binaries back, run the down migrations with
the 0.6.2 migrate image or CLI:

```sh
migrate -path migrations -database "$DATABASE_URL" goto 63
```

066's down deletes every callback attempt (with its history rows), resets
the runs' callback claims and drops the partial index, in one transaction, so
a callback that was pending or running does not run: its pod is told to stop
at its next heartbeat. It reads `task_instances` once, as there is no index on
`type` alone. 065's down drops `control_plane_replicas`. The `type` and
`callback_claimed_at` columns stay: 0.6.1 never reads them, and every row it
inserts is a `task` by the column's default. The rows of every task instance
are kept.

## Upgrading to 0.6.2: a Lite others can reach needs a 32-byte JWT secret

A Lite server that listens beyond loopback (`dexaflow lite --host 0.0.0.0`,
or any address other machines reach) now holds `auth.jwt.secret` and every
`auth.jwt.previous_secrets` entry to the 32-byte minimum a server that is not
Lite already had ([#2723](https://github.com/dexadata/dexaflow/issues/2723)).
Lite makes its own 64-character secret, so only a secret you set by hand is
affected.

| Your Lite | What happens on 0.6.2 |
|---|---|
| Listens on loopback only (the default) | Nothing changes. |
| Listens beyond loopback, secret of 32 bytes or more | Nothing changes. |
| Listens beyond loopback, secret under 32 bytes | Lite refuses to start and names the setting. Set a random one, `openssl rand -hex 32`, and sign in again. |

## Upgrading to 0.6.2: a new index on dag_runs

Migration `064_dag_runs_dag_logical_run_index` builds
`idx_dag_runs_dag_logical_run` on `dag_runs (dag_id, logical_date DESC,
run_id DESC)` with `CREATE INDEX CONCURRENTLY`, so runs keep being written
while it builds; on a large `dag_runs` table the hook Job takes longer than
usual. Every lookup of a DAG's newest run now breaks a tie between two runs
with the same logical date by `run_id`, the order the runs list already
used, so the DAG list, its last-run filter and the dashboard counts always
name the same run
([#1620](https://github.com/dexadata/dexaflow/issues/1620)). The index is
additive: 0.6.1 reads through `idx_dag_runs_dag_logical`, which stays, so a
rollback keeps working. If the build is interrupted, follow the 064 row of
[An interrupted migration](#an-interrupted-migration).

## Upgrading to 0.6.2: a warm attempt's outcome survives a lost report

A warm worker whose terminal report could not reach the control plane now
keeps the attempt's outcome and re-sends it on its control stream, so the
attempt is settled with its real result instead of running again
([#1610](https://github.com/dexadata/dexaflow/issues/1610), see
[warm pools](/operate/warm-pools/#a-report-that-does-not-land)). The worker
side comes with the agent in the task image: a warm pool takes it once its
image is rebuilt on this runtime, and a worker from an older image behaves as
before.

Migration `067_task_instance_warm_worker_identity` adds
`warm_worker_identity` to `task_instances`, the worker identity a warm attempt
was bound under. It is additive: 0.6.1 neither reads nor writes it, so a
rollback keeps working. An attempt bound before the upgrade has no identity,
so its outcome is never applied from the stream and its infra mark is
confirmed as before.

Run the migration before the new control plane rolls out, as the chart's
migration Job does: 0.6.2 writes the column every time it binds a warm
attempt, so a 0.6.2 replica on a schema without it fails each binding and
runs those attempts unbound. The migration takes its lock with a 5 s
`lock_timeout`; if it gives up on a busy `task_instances`, it leaves version
67 dirty and nothing changed: run `migrate force 66` (or the last version
your database had) and retry when the table is quiet. Every statement can be
repeated.

Under the token exchange transport, a warm worker whose registration names a
pod other than its exchanged identity is now refused.

## Upgrading to 0.6.2: the pod sweep collects on its own client

The leader's pod sweep changes three defaults
([ADR 0115](/project/adrs/0115-control-plane-loops-cost-what-changed/),
[#1610](https://github.com/dexadata/dexaflow/issues/1610)):

| Setting | Before | Now |
|---|---|---|
| `executor.kube_client.maintenance_qps` / `maintenance_burst` (Helm `executor.kubeClient.maintenanceQps` / `maintenanceBurst`) | `0` (maintenance shares the dispatch client) under `legacy`, 20 / 40 under the `cluster` profile | 100 / 200, a separate client under both profiles |
| `executor.collect_settled_run_pods` (Helm `executor.collectSettledRunPods`) | `false` | `true`, and the chart's executor Role grants `deletecollection` on pods |
| `executor.pod_gc_share`, `executor.pod_gc_workers` | (new) | `0.6`, `4` |

The apiserver can see up to 100 requests per second more from the control
plane during a busy sweep; pod creation keeps its own token bucket. A failed
pod of a settled run is deleted at the next sweep instead of after ten
minutes, so `kubectl` no longer shows it; its logs and outcome stay in
Dexaflow. To keep the previous behavior set `maintenanceQps: 0` (the server
then warns that the sweep's deletes spend the dispatch budget) and
`collectSettledRunPods: false`. A Role managed by hand without
`deletecollection` keeps working: the server falls back to deleting pod by
pod. `scheduler.incremental_tick` stays `off` by default and needs
`scheduler.lease_fencing` for any other value; see
[The incremental tick](/operate/scheduler-resilience/#the-incremental-tick)
for running it in `shadow` before turning it `on`.

Migration 068 adds the `plan_changes` feed the incremental tick will read:
a switch table, the feed table, and row triggers on `task_instances`,
`dag_runs`, `dags`, `pools` and `tenants` that fire only when a column the
planner reads changes. While the switch is off, which it stays under the
default `off`, a trigger reads one row and writes nothing. Under `off` the
leader clears the switch and empties the feed once per leadership; under
`shadow` and `on` the leader sets it and prunes the feed every tick. The migration
takes a short lock on those five tables; run it when they are quiet (see the
recovery table above if it times out).

## Upgrading to 0.6.2: one tenant by default

`tenancy.mode` (Helm `tenancy.mode`) is new and defaults to `single`: the
operator service API refuses to create a tenant besides `default`
([#2762](https://github.com/dexadata/dexaflow/issues/2762),
[ADR 0119](/project/adrs/0119-one-tenant-by-default/)).

| Your install | What to do |
|---|---|
| Only the tenant `default`, and you do not plan another | nothing |
| Already has other tenants | nothing: they keep working and you can create more. The API logs at boot that `tenancy.mode: multi` makes it explicit |
| Only `default` today, and your automation will create the first other tenant | set `tenancy.mode: multi` with the upgrade; until then that call answers `403` |

To see the tenants you have: `SELECT name FROM tenants;`. No migration is
involved, and rolling back needs no step: an earlier release ignores
`DEXAFLOW_TENANCY_MODE`. Use `helm rollback`, which restores the values of the
earlier release. An `upgrade` to an earlier chart refuses the `tenancy` value
as unknown, so take it out of your values file first.

## Upgrading to 0.6.2: deploying keeps the secrets a DAG receives

Migration 069 adds the `use:variable` and `use:connection` permissions and
grants them to the built-in `editor` and `operator` roles; `admin` holds every
permission. A register or rollback by a principal without them, such as the
`deployer` role, may give a DAG's tasks only the secrets its current version
already receives
([deploying and secrets](/operate/users-roles-tokens/#deploying-and-secrets)).

- A CI job on the `deployer` role, or on a custom role, that adds a secret to
  a DAG now gets `403` naming it. Deploy that version once as a user who holds
  the permission, or grant `use:variable` / `use:connection` to the custom
  role.
- A new DAG that declares nothing, pushed without the permission, is stored
  declared-only: its tasks receive no secret until a version that declares
  them is deployed by someone who holds the permission. The register answers
  with a warning saying so. An existing DAG that already receives the whole
  vault keeps it on every redeploy, so this limit does not protect an install
  that stays on `permissive`: turn on `enforce` for that.
- `auth.secret_scoping` is no longer set by the chart. Unset, the server takes
  the install default migration 069 records: `permissive` on an install that
  had registered a DAG before the upgrade, `enforce` on one that had not. Set
  `auth.secretScoping` to pin a policy. Lite stays `permissive`.
- The cluster install profile now turns on `config.alerts.blockPrivateDestinations`:
  an alert endpoint on a private address, or reached through
  `HTTP_PROXY`/`HTTPS_PROXY`, needs `config.alerts.allowedCIDRs` or
  `blockPrivateDestinations: false`.

Rolling back to 0.6.1 keeps the `use` grants but drops the recorded install
default, and going up again records it afresh: `permissive` once DAGs exist,
so set `auth.secretScoping: enforce` first on an install that ran `enforce` by
default. A 0.6.1 server ignores the declared-only mark, so under `permissive`
a marked version receives the whole vault again: pause the DAGs a deploy-only
principal created since the upgrade, or set `enforce`, before rolling back.

## Upgrading to 0.6.3: TriggerDagRunOperator runs in the scheduler

Migration `073_dag_runs_triggered_by` adds three nullable columns to
`dag_runs` (`triggered_by_run_id`, `triggered_by_task_id`,
`triggered_by_epoch`) in one short transaction; nothing is rewritten. They
record which `TriggerDagRunOperator` task created a run
([#2343](https://github.com/dexadata/dexaflow/issues/2343)). 0.6.2 neither
reads nor writes them, so a rollback keeps working; the runs a trigger task
created stay. Upgrade every replica before deploying a DAG that uses the
operator: an older version does not know the `trigger_dag_run` task type. If
the migration is interrupted, follow the 073 row of
[An interrupted migration](#an-interrupted-migration).

## Upgrading to 0.6.3: the task state store

Migration `074_task_state_store` creates the `task_state_store` table in one
short transaction; nothing is rewritten. It holds what a running task keeps
across its retries through `context["task_state_store"]`, which resumable
operators such as `BigQueryInsertJobOperator` use to reattach to their job
instead of submitting it again
([ADR 0124](/project/adrs/0124-task-state-store/),
[#2854](https://github.com/dexadata/dexaflow/issues/2854)). 0.6.2 never reads
it, so a rollback keeps working; the down migration drops the table, and the
next retry of a task that had state there submits its job again. Upgrade
every replica before relying on it: a task served by an older agent or
server sees no state store, as before. If the migration is interrupted,
follow the 074 row of [An interrupted migration](#an-interrupted-migration).

## Upgrading to 0.6.3: warm pods carry the executor policy

Nothing to change on upgrade
([#1479](https://github.com/dexadata/dexaflow/issues/1479)). A server with
`executor.policy` used to refuse to boot with warm pools on; it now starts, and
every warm pod carries what the policy forces. If you kept warm pools off for
that reason, or sandboxed warm workers with a mutating admission policy, you
can move the fields into `executor.policy` (chart value `executor.policy`) and
turn warm pools on. The policy may also force `labels` and `annotations`.

## Upgrading to 0.6.3: break-glass entries by tenant and one handoff per token

Nothing to change on upgrade
([#2690](https://github.com/dexadata/dexaflow/issues/2690)):

- A break-glass entry may now be written `tenant/address`, which admits that
  address's password login in that tenant only. A bare address keeps admitting
  it in every tenant that holds it. On a `tenancy.mode: multi` install the
  server warns at boot about each bare entry; scope them when you can.
- With several API replicas, a trusted issuer handoff token is accepted once
  across all of them, through the counter the sign-in rate limits already
  share (Redis, or Postgres without it). If that counter cannot be reached, the
  handoff answers `503` and the issuer's page should mint a new token, where it
  used to be accepted by the replica alone.
- An agent started without `LEOFLOW_AGENT_INSECURE` logs a warning that it
  dials in plaintext. The Kubernetes executor and Lite set the value, so only
  an agent you start yourself is affected; set `false` (TLS) or `true`. The
  unset default becomes TLS in v1.0.0.

## Upgrading to 0.6.3: connection URIs are written as Airflow writes them

Nothing to change on upgrade
([#2860](https://github.com/dexadata/dexaflow/issues/2860)). The `AIRFLOW_CONN_<ID>` value a task receives
is now written byte for byte as Airflow's own `Connection.get_uri` writes it,
so the Task SDK reads back every field. Before, a connection whose host is a
whole URL (a Google Chat, Slack or Teams webhook, a Databricks
`https://adb-...` host) or an IPv6 host was misread,
and a task that looked up a webhook connection got "conn_id isn't defined".
The value comes from the server, so the fix holds once the server runs 0.6.3,
with no rebuild and no new compile.

The URIs of connections Airflow already read correctly (a host name, a port,
credentials, a schema, an extra) are unchanged. The ones that change:

- a host that carries its own protocol keeps it in front, with the rest of the
  host percent-encoded: `http://https://chat.googleapis.com%2Fv1%2F...`;
- a connection with an extra and no schema gets a `/` before the query, and
  one with only a type is `fs://`.

A bash task that reads `$AIRFLOW_CONN_<ID>` raw and splits it by hand sees the
new form for those hosts, the same one a real Airflow hands it; read the
connection through a hook or `Connection.from_uri` instead. A schema keeps its
`/` as written (`sqlite:///tmp/db.sqlite`), unlike Airflow, so the
`urlparse(uri).path` reading of the [sqlite guide](/connections/sqlite/) is
unchanged.

`dexaflow lite` now also seeds a connection from an `AIRFLOW_CONN_<ID>` in
Airflow's JSON form, and reads the URIs Airflow and Cloud Composer export
for webhook hosts and flat extras (`postgres://db/?sslmode=require`) the way
Airflow does. The `alerts:` block accepts a webhook connection whose URL is in
its host and whose password is empty
([alerting](/author-dags/alerting/#setting-up-the-connection)).

The alert URL is now checked before a run needs it: a deploy whose `alerts:`
rule names an existing connection without an `http://` or `https://` URL is
refused, and so is a connection write that would leave an active DAG's alert
channel without one. Before upgrading, check that every alert connection
holds such a URL in its password; one that does not never delivered an alert.

## Upgrading to 0.6.3: new branch operators need every replica on 0.6.3

`BranchDateTimeOperator` and `BranchDayOfWeekOperator` compile to the new
`time_branch` task type, which the scheduler decides without a pod
([#2349](https://github.com/dexadata/dexaflow/issues/2349)). Releases before
0.6.3 do not know the type: their registration refuses it, and a scheduler of
an older release that finds one already registered dispatches it as a task,
which fails. So register a DAG that uses either operator only once every
replica runs 0.6.3, and roll back below 0.6.3 only after such DAGs are removed
or redeployed without them.

The same holds for `BranchSQLOperator`, whose task carries a branch that a
registration before 0.6.3 refuses, and for a branch that returns a task group
id: a control plane before 0.6.3 does not send the agent the group's root
tasks, so the branch fails as if the id were unknown. A `BaseBranchOperator`
subclass and `BranchSQLOperator` also need the agent and runtime of 0.6.3 in
the DAG's image; rebuild it before deploying such a DAG.

## Upgrading to 0.6.3: task groups record their neighbors

A 0.6.3 CLI writes, on each task group of `dag.json`, the groups and tasks
wired straight to it (`upstream_group_ids`, `downstream_group_ids`,
`upstream_task_ids`, `downstream_task_ids`), so the graph can draw those
edges through the group's join nodes as Airflow does
([#2848](https://github.com/dexadata/dexaflow/issues/2848)). The fields are
display only, and a group nobody wires to carries none. A registration before
0.6.3 refuses the unknown fields, so deploy a DAG compiled with a 0.6.3 CLI
only once every replica runs 0.6.3, and before a rollback below 0.6.3
redeploy such DAGs with the older CLI. A DAG registered before the upgrade
keeps its task to task edges until it is redeployed.

Task instances created from 0.6.3 on store the operator class in
`operator` (`BigQueryInsertJobOperator`) instead of the task type
([#2847](https://github.com/dexadata/dexaflow/issues/2847)). Nothing reads the
column to decide anything, so a rollback keeps working; an older release shows
the class for those rows too.

## Upgrading to 0.6.3: PostgreSQL 18 is the one tested version

0.6.3 tests only on PostgreSQL 18. Up to 0.6.2 the integration tests also ran
on 16 and the [compatibility page](/reference/compatibility/) listed 15 to 17
as supported; from 0.6.3 every major other than 18 is best effort: nothing
stops Dexaflow from starting on it, and no CI job checks that it works. Nothing
in the binary changes, so an upgrade does not need a database move to start.
Plan one anyway:

- **Cluster**: move the external Postgres to 18 with your provider's major
  version upgrade (Cloud SQL, RDS and Azure Database each have one) or with
  `pg_dump` and restore, during a window with the control plane scaled to
  zero. Take a [backup](/operate/backup-restore/#cluster-helm) first.
- **Lite**: an install from before 0.6.1 still runs 16; move it with
  [`dexaflow lite postgres upgrade`](/operate/upgrades/#local-moving-the-datastore-from-postgresql-16-to-18).
- **`make dev-up`** (contributors): `docker-compose.yml` moves its Postgres
  from 17 to 18, on a new volume; its comment says how to carry the old data
  over.

## Upgrading to 0.6.3: the default version label names the content only

Without `--dag-version`, `dexaflow deploy` labeled a version
`<git describe>-<hash>`; from 0.6.3 it is `c-<hash>`, a hash of what the DAG
is built from alone
([ADR 0122](/project/adrs/0122-content-only-default-label/)). The hash covers
the CLI version as before, so the first deploy of each DAG with the 0.6.3 CLI
gets a new label: one code layer push and one new version per DAG, even where
nothing changed. Until that deploy, `dexaflow status` and `dexaflow sync` show
every DAG as drift. After it, a commit that does not touch a DAG leaves its
label alone, so `deploy --all` and `sync` stop registering a version of every
DAG on every commit.

Two behaviors follow:

- **A revert is deployed without a build.** Content that equals an older
  registered version makes that version current again, once its image is
  found in the registry, when the current version is the newest one and the
  checkout contains the commit of every version above the older one, none of
  them built with uncommitted changes. A version made current by
  `dexaflow rollback` stays current: a deploy does not undo a rollback. The
  pipeline needs the history for the check (`fetch-depth: 0`, or
  `GIT_DEPTH: "0"`); a shallow clone that lacks a commit or the history to it
  is refused with a message saying to fetch it.
- **Unpinned dependencies are not refreshed by unrelated commits.** Each
  commit used to rebuild every image, which picked up new upstream releases of
  a dependency written without a version. Pin dependencies, or deploy with
  `--rebuild` to pick up a new release.

A DAG deployed with an explicit `--dag-version` is not affected. Rolling the
CLI back to 0.6.2 labels DAGs the old way again, which registers one new
version per DAG once more.

## Upgrading to 0.6.3: run_id in the task context is the Airflow run_id

`context["run_id"]`, `ti.run_id`, `dag_run.run_id` and `{{ run_id }}` in a
task, a task callback and a DAG callback now hold the run's Airflow `run_id`
(`manual__2026-12-21T15:17:29+00:00`, `scheduled__...`), the value
`/api/v2/` returns as `dag_run_id` and the UI shows, as on Airflow. They used
to hold the run's internal id, a UUID that the API and the UI do not know.

A DAG that stored a value built from `run_id` (an object key, a path, a
table partition) gets the new form from the first run on 0.6.3. Values written
before keep the old form: a job that reads them back by `run_id` needs to read
both, or to backfill once.

The agent stamps the value, so when the change applies depends on where the
agent comes from. On Kubernetes, warm pools included, it is the agent in the
DAG image: a DAG image built before 0.6.3 keeps the internal id until it is
built again on the 0.6.3 runtime base, and a project that pins `base_image`
keeps it until that base carries the 0.6.3 agent. With the subprocess
executor (Lite), the agent is the host's `dexaflow-agent`, so the change
applies on upgrade. During a rolling upgrade, a new agent served by a replica
still on 0.6.2 gets the internal id.

The Airflow `run_id` is unique within a DAG, not across DAGs or tenants, and
a deleted run can come back under the same `scheduled__<date>`. The internal
id was unique everywhere, so a key built from `run_id` alone (an object key,
a path) should add the `dag_id`.

## Upgrading to 0.6.3: a new install runs without Redis

With `datastore` unset, the chart now picks the datastore the way the server
always has: `redis` when any of `redis.url`, `redis.existingSecret`,
`redis.sentinel.master` or `redis.cluster.addrs` is set, `postgres`
otherwise ([ADR 0117](/project/adrs/0117-redis-optional-in-the-cluster-edition/),
[#2736](https://github.com/dexadata/dexaflow/issues/2736)). Before 0.6.3 a
values file with no Redis failed to render unless it set `datastore: postgres`.

- **An install that runs on Redis today** keeps it: its values set one of the
  `redis.*` keys, so the upgrade renders the same datastore and the same env.
  Nothing to do.
- **A new install** with no `redis.*` runs XCom, the live tail and the sign-in
  counters on Postgres, and the chart sets `DEXAFLOW_DATASTORE=postgres`. Size
  Postgres for XCom as described in
  [Datastore profiles](/operate/datastore/#sizing-xcom-in-postgres), or set
  `redis.*` to keep the Redis profile.
- `logs.tail.publish: always` is refused on the Postgres datastore, now also
  when it comes from an unset `datastore` with no Redis: leave it unset or set
  `on_demand`.

To move an existing install off Redis, follow
[Moving an install off Redis](/operate/datastore/#moving-an-install-off-redis); removing `redis.*` alone, without
`datastore: postgres` first, drops the XCom read fallback for values pushed
before the move.

## Upgrading to 0.6.3: provider operators get the DAG's default_args

A provider operator (any `airflow_operator` task) now runs inside its DAG and
gets the DAG's and its task group's `default_args`, as on Airflow. Before,
it ran with its own defaults: a `default_args={"gcp_conn_id": "warehouse",
"location": "EU"}` reached `@task` code that read it, but every
`BigQueryInsertJobOperator` of the DAG used `google_cloud_default` and its
default location. Check the `default_args` of DAGs with provider operators
before upgrading: a connection, project or location named there now applies
to them. BigQuery jobs and other provider jobs also carry the real DAG id in
their labels and ids instead of `adhoc_airflow`, so cost reports grouped by
the `airflow-dag` label see the DAG from the first run on 0.6.3.

Two bash changes come with it. A `bash_command` ending in `.sh` or `.bash`
runs the script's contents, rendered, instead of the path, as on Airflow, and
every `.sh` and `.bash` file of the project is an input of the version label.
A command such as `bash scripts/run.sh` or `/opt/tools/run.sh`, which ends in
`.sh` but names no script next to `dag.py`, now fails the compile, as it fails
the render on Airflow: add a space after it (`"bash scripts/run.sh "`) to keep
running it as a plain command.

## Upgrading to 0.6.3: deleting a DAG refuses running work and says what it does

Nothing to change on upgrade, but a script that deletes DAGs or runs may now
get a refusal it did not get before:

- `DELETE /api/v2/dags/{dag_id}` (the UI's trash action and
  `dexaflow dags delete`, with or without `deregister`) and
  `DELETE /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}` answer **409** while a
  task instance of the DAG, or of the run, is running, as Airflow does. They
  used to delete the rows anyway: the task was stopped at its next heartbeat
  and its pool slot freed while it still ran. Wait for the task, or mark its
  run failed, then retry.
- `deregister` is read as a boolean (`true`, `1`, `True`, `false`, ...). Any
  other value, a bare `?deregister` included, is a **400**; it used to clear
  the history silently. The `Dexaflow-Dag-Delete` response header says which
  of the two ran (`history-cleared` or `deregistered`).
- Clearing a DAG's history or deregistering it also deletes the stored XCom
  values of its runs, which used to stay until their TTL.
- The UI's DAG trash action is labeled **Clear Dag history**, and its warning
  says the DAG stays registered, that its schedule starts over (the latest slot
  runs again, or with catchup the whole history) and how to remove a DAG
  ([Removing a DAG](/author-dags/examples/#removing-a-dag-clear-vs-deregister)).

## Upgrading to 0.6.4: deploy credentials limited to some DAGs

Nothing to change on upgrade: migration 075 adds `api_tokens.dag_ids`, empty
for every existing token, so no token gets a limit it did not have. Create a
token with `--dag-ids` only once every server replica runs 0.6.4: a replica
still on 0.6.3 does not read the column, and a limited token used against it
deploys every DAG of the tenant. A CI rule with `dag_ids` is safe during the
upgrade, since a 0.6.3 replica refuses the sessions that rule mints.

**Rolling back below 0.6.4.** Migration 075's down migration revokes every
token that carries a DAG limit before it drops the column, since an older
release would treat it as unlimited; create those tokens again after the
rollback, without the limit or with a narrower scope.

## Upgrading to 0.6.4: secrets are bound to their row

Nothing to change on upgrade. 0.6.4 writes encrypted connection secrets and
Variable values in the `v2` format, bound to their table, column, tenant and
row ([Secrets bound to their row](/reference/configuration/#secrets-bound-to-their-row)),
and reads both `v2` and the `v1` values earlier releases wrote. On its first
start the startup sweep rewrites every stored `v1` value as `v2`, unless
`secret_key_reencrypt_on_boot` is off (Lite), where each value is rewritten
the next time it is saved.

A replica still on 0.6.3 reads no `v2` value: from the moment the first
0.6.4 replica starts, the tasks that replica dispatches get no connections or
encrypted Variables, until it is upgraded too. With more than one server
replica, upgrade with `DEXAFLOW_SECRET_CIPHERTEXT_FORMAT=v1` set, so 0.6.4
keeps writing `v1` and its sweep converts nothing, then remove the setting
once every replica runs 0.6.4: the next start converts the values to `v2`
and logs how many it converted.

**Rolling back below 0.6.4.** 0.6.3 cannot read `v2` values. Set
`DEXAFLOW_SECRET_CIPHERTEXT_FORMAT=v1` and start every replica on 0.6.4 once:
the sweep rewrites the stored values as `v1` and logs how many it converted. Then
roll the binary back. Lite, which runs no sweep, rewrites a value as `v1` only
when it is saved, so save each connection and encrypted Variable again before
rolling back.

## Upgrading to 0.6.4: source mode can carry the files beside dag.py

Nothing changes until you turn it on. `execution.source_mode.packages` (Helm
`execution.sourceMode.packages`, default off) lets a source-mode version
carry a source package: `dag.py` with the `include_paths` entries a build
would copy, such as local modules and SQL files
([Source mode](/operate/source-mode/#projects-of-several-files),
[ADR 0125](/project/adrs/0125-source-mode-packages/)).

- Turn it on only once `execution.source_mode.image` carries a 0.6.4 runtime
  or later; an older agent starts the task without the package's files.
- Exclude the new `leoflow.io/dag-source-package` pod annotation in your log
  shipper, as you did `leoflow.io/dag-source`.
- `GET /api/v2/deployDefaults` gains `source_mode_packages`. A `dexaflow`
  CLI from 0.6.4 sends packages only when it is true; an older CLI keeps
  refusing `include_paths` and local modules in source mode.
- Rolling back below 0.6.4 with package versions registered leaves them in
  the database, but their tasks no longer get their files and fail on
  import. Deploy those DAGs again with a build first.

## Upgrading to 0.6.4: XCom is written once on Postgres

Nothing to change on upgrade. Since 0.6.3 every XCom value on the Postgres
datastore (Lite, and a Cluster install without Redis) was written twice: to
`xcom_values` and to the older `xcom_store`, so a rollback to 0.6.2 still found
it. 0.6.4 writes it to `xcom_values` only and removes the copy an earlier
release left in `xcom_store` for the same key
([#3011](https://github.com/dexadata/dexaflow/issues/3011)). Reads still look
in both tables, and the sweep still empties `xcom_store` as its values
expire, so a value pushed by 0.6.3 or earlier, during the rollout or before
it, is found until its TTL ends. The table is dropped in a later release.

**Rolling back.** Rolling back to 0.6.3 loses nothing: 0.6.3 reads both
tables. Rolling back straight to 0.6.2 or earlier, skipping 0.6.3, loses the
XCom values 0.6.4 pushed, since those releases read `xcom_store` only: a task
whose upstream ran on 0.6.4 fails its XCom read until that upstream is cleared
and runs again.
## Upgrading to 0.6.5: the Lite edition is called Local

Nothing to change on upgrade. The installable edition is called **Dexaflow
Local** and its command is `dexaflow local`
([ADR 0132](/project/adrs/0132-the-lite-edition-is-called-local/), #2870).
Every Lite name keeps working with no warning: `dexaflow lite` and
`dexaflow dev` run the same command, the `lite_executor` and `lite_port` keys
of `~/.dexaflow/config.yaml` are read (`local_executor` and `local_port` win
when both are set, and `dexaflow setup` writes the new keys only into a fresh
file), `ui.edition: lite` means `local`, and `DEXAFLOW_LITE_VENVS_ROOT` is
read after `DEXAFLOW_LOCAL_VENVS_ROOT`. The UI pill reads LOCAL and the page
title Dexaflow Local. The database, the k3d cluster and the directories under
`~/.dexaflow` keep their names, so an existing install starts on its data as
before. A Cluster control plane is not affected.

## Upgrading to 0.6.5: files that still said Leoflow

A few files and names that users see were still written under the old name.
0.6.5 writes the Dexaflow name and keeps reading the old one, so nothing needs
to move:

- `dexaflow local backup` writes `dexaflow-backup-<time>.tar.gz` with the
  version under `dexaflow_version` in `MANIFEST.json`. `dexaflow local restore`
  reads archives of earlier releases, which carry `leoflow_version`.
- The zero-config dbt warehouse of a Local project is `dexaflow_local.duckdb`. A
  project that already has `leoflow_local.duckdb` keeps using it.
- The Local banner offers `dexaflow.local`, or `leoflow.local` when only that
  name resolves on the machine.
- The authoring schema is published as `docs/api/dexaflow-yaml-schema.json`,
  and `docs/api/leoflow-yaml-schema.json` stays as an identical copy. Both
  schemas now carry a `$id` under `https://dexaflow.dexadata.ai/schemas/`.
- `dexaflow local restore` of an archive whose `config.yaml` names no workspace
  restores the projects into the workspace Dexaflow Local reads (`~/dexaflow`, or
  `~/leoflow` when only that exists), not into `~/leoflow-projects`.

The names that keep the old spelling on purpose are listed in
[Names from before the rename](/reference/configuration/#names-from-before-the-rename).

## Upgrading to 0.6.5: an absolute sqlite or duckdb path reads back whole

Nothing to change on upgrade. A connection whose schema is an absolute file
path (a sqlite or duckdb connection with `/var/lib/app/warehouse.db` in its
Schema) is now delivered as `sqlite:////var/lib/app/warehouse.db`, with four
slashes. With three, Airflow's `Connection.from_uri` read the schema back as
the relative `var/lib/app/warehouse.db`, so a task that read `conn.schema`
through a hook opened, or created, a file under its working directory. The
value comes from the server, so the fix holds once the server runs 0.6.5.

`urlparse(uri).path`, the reading of the [sqlite guide](/connections/sqlite/),
now returns `//var/lib/app/warehouse.db`, which `sqlite3.connect` and
`duckdb.connect` open as the same file. A bash task that strips `sqlite://`
by hand gets the same path with a leading `//`. The dbt profile mapper and
the dbt lineage reader already read every form. A schema without a leading
slash is delivered as before.

## Upgrading to 0.6.5: the cluster profile caps list pages and request bodies

A fresh install, and an upgrade of a release on the `cluster` profile, now
serve at most 1000 rows per list request (`config.maxPageLimit`,
`server.max_page_limit`, Airflow's `[api] maximum_page_limit`) and answer 413
to a JSON request body over 32 MiB (`config.maxRequestBodyBytes`,
`server.max_request_body_bytes`). Before, one request could ask for a whole
table and hold it in the API's memory. A larger `limit` is served as 1000
rows; the response's `total_entries` and links page through the rest, as on
Airflow, whose default cap is 100. The UI asks for at most 100.

A script that reads a list in one request with `limit` above 1000 now gets
the first 1000 rows: page with `offset`, or set `config.maxPageLimit` to the
size it needs. `0` keeps the server default, no cap. A release on the `legacy`
profile renders neither cap, as before; boot now names the legacy defaults it
runs with (see "boot names the legacy defaults" below).

The chart also has `retention.dagRunsDays`, `retention.auditLogDays` and
`retention.dryRun` for the retention janitor, which needed `extraEnv` before.
They render nothing unless set, so nothing is deleted on upgrade. See
[Data retention](/operate/data-retention/).

## Upgrading to 0.6.5: boot warns about a timeout the scheduler shares

Nothing changes in behavior. A server with `database.statement_timeout_ms` set
whose scheduler shares the main pool (no `scheduler.lease_fencing`, no
`database.scheduler_max_conns`) now logs a warning at boot: the scheduler's
tick and reaper queries are canceled at the same bound as the API's. Set
`database.schedulerMaxConns` or turn lease fencing on.

## Upgrading to 0.6.5: task XCom moves to the agent pool

Nothing changes unless `database.agentMaxConns` is set. Then the agent
handlers' XCom pushes and reads run on that pool, next to heartbeats and
state reports, instead of on the main pool, so API traffic that holds every
main pool connection cannot block a task's XCom. The UI and the API still
read XCom on the main pool. Size the agent pool for the pushes at the same
time: `8` serves a few hundred running tasks that push XCom on the Postgres
datastore. See [Sizing the database](/operate/datastore/#sizing-the-database-for-the-postgres-profile).

## Upgrading to 0.6.5: a late dispatch failure spares a cleared task

Nothing to do. With buffered dispatch, a worker reports a failed pod create
after the tick moved on. A clear in that window starts a new attempt, and the
late report used to fail it as `dispatch_failed`, spending its retries. The
report now names the attempt it belongs to, so it leaves the new one alone.

## Upgrading to 0.6.5: TaskFlow tasks and EmptyOperator keep their Airflow name

A 0.6.5 CLI writes `operator_name` on a task compiled from a TaskFlow
decorator (`@task`, `@task.branch`, `@task.short_circuit`, `@task.bash`,
`@task.sensor`) or from `EmptyOperator`, so the graph, the task list and
`GET /api/v2/dags/{dag_id}/tasks` show `@task` and `EmptyOperator`, with the
`class_ref` Airflow serves for them, instead of `PythonOperator` and
`BashOperator` ([#2912](https://github.com/dexadata/dexaflow/issues/2912)).
The field is display only: the task runs as before. Task instances created
from then on store the same name in `operator`.

A registration before 0.6.5 refuses the unknown field, so deploy a DAG
compiled with a 0.6.5 CLI only once every replica runs 0.6.5, and before a
rollback below 0.6.5 redeploy such DAGs with the older CLI. The field is part
of the spec, so the first deploy of each DAG with such a task from the 0.6.5
CLI registers a new version. A DAG registered before keeps the old names
until it is redeployed.

## Upgrading to 0.6.5: an image prefix stops at the next path segment

An `executor.defaults.execution_allowlist.images` entry that ends in `*` in
the middle of a path component, such as `ghcr.io/acme*`, no longer admits an
image under another repository whose name starts the same:
`ghcr.io/acme-evil/x` is refused, while `ghcr.io/acme/app` and
`ghcr.io/acme-tools:v1` still pass. The same holds for the per tenant lists.
An entry that ends in `/*`, `:*` or `@*`, an exact reference and the lone `*`
match as before.

Boot has warned about such an entry since 0.6.4. If it is in your list, check
that every image you run is still admitted before you upgrade: a DAG version
whose image the list now refuses fails at register, and its tasks are refused
at dispatch. The fix is to list the repository it lives in, such as
`ghcr.io/acme-tools/*`.

## Upgrading to 0.6.5: boot names the legacy defaults

Nothing changes in behavior. A Kubernetes server now logs one warning per
value it runs with that the chart's `cluster` profile replaces:
`scheduler.lease_fencing` off, `scheduler.dispatch.buffer_size` 0
(synchronous dispatch), `executor.pending_timeout_seconds` 0 and, in a
multi-tenant install, `scheduler.alerts.block_private_destinations` off. A
release installed before 0.5.10 keeps the `legacy` profile on every upgrade,
so it gets these warnings until its values name `profile: cluster`, or set
each value on its own. Read [the 0.5.10 profile notes](#upgrading-to-0510-the-install-profile)
before switching: the switch changes dispatch, the Kubernetes client limits
and GOMEMLIMIT together.

An install whose `auth.secret_scoping` is unset and resolves to `permissive`
(it had DAGs when it reached 0.6.2) now logs a warning instead of an info
line: a DAG that declares no variables or connections receives every secret
of its tenant. Declare what each DAG uses, then set `auth.secretScoping:
enforce`.

## Upgrading to 0.6.5: metrics and traces you may query

Nothing to do for most installs. Four things change what a dashboard, an alert
or a trace query sees:

- **Histogram buckets.** `dexaflow_task_duration_seconds`,
  `dexaflow_task_cold_start_seconds`, `dexaflow_pod_pending_duration_seconds`,
  `dexaflow_task_pod_creation_duration_seconds` and
  `dexaflow_dispatch_latency_seconds` have buckets that reach their range (up
  to 6 h for task duration). Before, they stopped at 10 s and any quantile read
  the top bucket. Quantiles computed over a window that spans the upgrade mix
  both sets of buckets, so read them after one window has passed. The bucket
  count is about the same, so the series count does not grow.
- **New families.** Every role serves the Go runtime and process families
  (`go_*`, `process_*`), so memory, GC, goroutines and open files of the control
  plane show on `/metrics`.
- **Request spans.** The API request span is a server span with the stable
  HTTP names `http.request.method` and `http.response.status_code`, and a 5xx
  marks it failed. `http.method` and `http.status_code` stay until 0.7.0.
- **Default OTel endpoint.** With tracing on and no endpoint, boot now warns
  that spans go to `localhost:4317`. Set `observability.otel.endpoint` to your
  collector. The chart also gains `observability.otel.sampleRatio`,
  `observability.otel.skipProbeSpans` and `metrics.dropLegacyNames`, each
  rendering nothing unless set, and `observability.logFormat: console` now
  gives readable logs instead of JSON. See [Tracing](/operate/tracing/).

## Upgrading to 0.7.0: every release gets the cluster profile

From 0.5.10 to 0.6.x, `helm upgrade` kept the profile of the live release,
read from the `dexaflow.dexadata.ai/profile` annotation on its Deployment, so
a release installed before 0.5.10 stayed `legacy` on every upgrade. Since
0.7.0 the chart no longer reads that annotation
([#3069](https://github.com/dexadata/dexaflow/issues/3069)): with `profile`
empty, a fresh install, an upgrade and `helm template` all render `cluster`.
Only `profile: legacy` in your values keeps the older defaults, and any value
below that you set still wins over the profile, `0` and `false` included.

Check which profile a release runs before upgrading:

```shell
kubectl -n <namespace> get deploy -l app.kubernetes.io/instance=<release> \
  -o jsonpath='{.items[*].metadata.annotations.dexaflow\.dexadata\.ai/profile}'
```

`cluster` means nothing changes. `legacy` or nothing means the upgrade moves
the release to `cluster`, and these values change on the control plane:

| Value | Under `legacy` (before) | Under `cluster` (0.7.0) | To keep the old value |
|---|---|---|---|
| `config.scheduler.leaseFencing` | off | on: leader writes fenced by the lease term ([ADR 0106](/project/adrs/0106-leader-writes-fenced-by-a-lease-term/)), on a scheduler pool of its own of `database.schedulerMaxConns` connections, or 8 when unset | `false` |
| `config.scheduler.dispatch.bufferSize` / `workers` | synchronous dispatch in the tick | `512` / `16` (buffered dispatch, [ADR 0031](/project/adrs/0031-scheduler-architecture/)) | `bufferSize: 0` |
| `executor.kubeClient.qps` / `burst` | client-go's 5 / 10 | `50` / `100` | `5` / `10` |
| `executor.pendingTimeoutSeconds` | no bound | `900`: a task pod no node can take fails after 15 minutes | `0` |
| `goMemLimit.enabled` | off | on, at `goMemLimit.percent` of `resources.limits.memory` when a limit is set | `false` |
| `logs.tail.publish` | `always` (Redis datastore) | `on_demand` | `always` |
| `config.alerts.blockPrivateDestinations` | off | on: alert requests to private and metadata addresses are refused | `false` |
| `config.maxPageLimit` / `config.maxRequestBodyBytes` | no cap | `1000` rows / 32 MiB | `0` |

Before you upgrade a `legacy` release:

1. **Count the scheduler pool.** Lease fencing opens a scheduler pool on each
   pod that runs the scheduler (8 connections when `database.schedulerMaxConns`
   is unset). Check the Postgres connection budget, or keep fencing off.
2. **Set a memory limit you trust.** `GOMEMLIMIT` follows
   `resources.limits.memory`; with no limit it is not rendered.
3. **Check alert destinations.** An on-failure alert to a host on a private
   network is refused under `cluster`: list its range in
   `config.alerts.allowedCidrs` first.
4. **Check list clients.** A client that asks for more than 1000 rows per page
   gets 1000 and pages through the rest with the links of the response.

Task pods keep running through the upgrade; the control plane restarts with
buffered dispatch. To roll back to the old defaults without rolling back the
release, run `helm upgrade ... --set profile=legacy`. A server that runs with
any of the old values logs one warning per value at boot, as since 0.6.5.

## Upgrading to 0.7.0: API queries are bounded at 30 seconds

Under the `cluster` profile the chart now sets `statement_timeout` to 30
seconds on the main database pool, the one that serves the API and the UI
(`database.statementTimeoutMs`, `database.statement_timeout_ms`,
[#3071](https://github.com/dexadata/dexaflow/issues/3071)). Before, one slow
query, such as a list filter over a large table or a query behind a lock,
could run as long as Postgres let it and hold a pool connection the whole
time, until the pool filled and every request waited. Now Postgres cancels it
at 30 seconds and the request answers `500` with a request id; the server log
has the cause.

The chart sets it only where the scheduler has a pool of its own, so the
timeout never reaches a scheduler tick: lease fencing, which the profile turns
on, opens one, and so does `database.schedulerMaxConns`. With
`config.scheduler.leaseFencing: false` and no `schedulerMaxConns` nothing is
rendered. Deleting a DAG, clearing its history and the XCom janitor lift the
timeout for their own transaction. The `legacy` profile renders none.

Without `database.agentMaxConns` the agent handlers share the main pool, so a
heartbeat or an XCom push that waits on Postgres for more than 30 seconds now
fails instead of waiting. Set `database.agentMaxConns` to keep them off it.

| You want | Set |
|---|---|
| Another bound | `database.statementTimeoutMs: <milliseconds>` |
| No bound, as before | `database.statementTimeoutMs: 0` |
| PgBouncer in transaction mode | `0` here, and `statement_timeout` on the database role (a session `SET` does not stay on one server connection) |

## Upgrading to 0.7.0: secret scoping is enforced

With `auth.secret_scoping` unset, a cluster server now runs `enforce`
([#3070](https://github.com/dexadata/dexaflow/issues/3070)). Until 0.6.x an
install that already had DAGs when it reached 0.6.2 ran `permissive`
instead, which migration 069 recorded, and under `permissive` a task whose
DAG declares no Variables (or no Connections) receives every secret of that
kind in its tenant. Under `enforce` a task receives only what its DAG or the
task itself declares, and nothing when it declares nothing. Installs created
on 0.6.2 or later already ran `enforce` and see no change. Dexaflow Local keeps
`permissive`.

Before you upgrade an install that had DAGs before 0.6.2:

1. List the tasks that declare nothing, against the running server:

   ```shell
   dexaflow admin dags undeclared-secrets --server https://dexaflow.example.com
   ```

   It prints, per DAG and kind, the tasks that receive no secret of that kind
   under `enforce`. A task that reads no secret of a kind loses nothing; the
   `secret.scope_warning` events of the [audit log](/operate/audit-log/)
   (`declared=0`) name the DAGs that did read the vault while `permissive` ran.
2. Declare what each of those DAGs reads in its `dexaflow.yaml`
   ([Variables and Connections](/author-dags/variables-connections/#declare-what-a-task-consumes))
   and deploy it, then run the command again.
3. If a DAG cannot be declared before the upgrade, set
   `auth.secretScoping: permissive` (`DEXAFLOW_AUTH_SECRET_SCOPING`) in your
   values to keep the old delivery, and remove it once every DAG declares.

A server on such an install logs one warning at boot that names the command
above. A value you set, `permissive`, `enforce` or `off`, is kept as before.

## Upgrading to 0.7.0: the run state follows the leaf tasks

A DAG run now ends as Airflow 3 ends it
([#3097](https://github.com/dexadata/dexaflow/issues/3097)): once every task
has ended, the run is `failed` when a **leaf** task, one that no other task
depends on, is `failed` or `upstream_failed`, and `success` otherwise. A
`removed` leaf is not counted. Until 0.6.x any `failed` or `upstream_failed`
task failed the run.

Most DAGs end the same way: with the default `all_success` trigger rule a
failure in the middle reaches the leaves as `upstream_failed`. A run changes
from `failed` to `success` only when a task in the middle failed and every
leaf still ended well, which happens in DAGs like these:

- a cleanup or notification leaf with `trigger_rule="all_done"` or
  `"one_failed"` after the failed task;
- a join with `none_failed_min_one_success`, `one_success` or `all_done` past
  a failed or `upstream_failed` branch, followed by leaves that succeeded.

What reads the run state follows it from the first run on 0.7.0: on-failure
alerts and the DAG's `on_failure_callback` no longer fire for such a run (its
`on_success_callback` does), `depends_on_past` and `wait_for_downstream` read
the task states as before, an `ExternalTaskSensor` or `TriggerDagRunOperator`
waiting on the run with `failed_states` or `allowed_states` sees `success`,
and the grid shows it green. Runs that ended before the upgrade keep their
state.

If such a DAG must fail its run when the middle task fails, make that failure
reach a leaf: give the leaf the default `all_success` rule, or add a leaf with
`trigger_rule="one_failed"` that raises. There is no setting that restores the
old rule.

## Upgrading to 0.7.0: the chart refuses placeholder and missing secrets

The render now fails, with the value to set, when:

- neither `auth.jwtSecret` nor `auth.existingSecret` is set. Such an install
  never started: every control-plane pod stayed in
  `CreateContainerConfigError` on the missing `jwtSecret` key;
- an inline secret still holds a `CHANGEME` placeholder of the example values:
  `secretKey`, `auth.jwtSecret`, `auth.serviceToken`,
  `auth.oidc.clientSecret`, `bootstrap.password`, or a `database.url`,
  `database.readUrl` or `redis.url` with `CHANGEME` in it. The `secretKey` of
  `values-ha.yaml` is 32 characters and passed the length check, so an install
  copied verbatim encrypted every Connection with a key printed in the
  repository. If yours did, treat the Connections and Variables stored under
  it as readable by anyone who can read the database.

A value read from an existing Secret is not checked. The NOTES now also warn
when no `secretKey` is set: without it the Connections and Variables API
answers `503`.

Two migrate Job fixes need nothing from you: the Job now carries
`imagePullSecrets`, so a private registry mirror no longer leaves the
pre-install hook in `ImagePullBackOff`, and its name goes through the same
63-character limit as the other migrate objects. Releases with names under 47
characters keep the Job name `<fullname>-migrate`.

The migrate Job also follows `image.tag` now. With only `image.tag` set, it
used to run the migrate image of the chart's `appVersion`, so a newer server
could start over an older schema. Set `migrations.image.tag` to run another
migrate image on purpose.

The render also refuses a control-plane `resources.requests` above its
`resources.limits`, which the apiserver refused with only the two numbers.
Values that set `resources.requests` alone keep the chart's default limits
(cpu 1, memory 512Mi), so a memory request of `1Gi` needs
`resources.limits.memory` too.

## Upgrading to 0.7.0: the chart needs Kubernetes 1.33 and Helm 4

`Chart.yaml` declares `kubeVersion: ">=1.33.0-0"`, so `helm install` and
`helm upgrade` refuse a cluster older than 1.33 before they change anything:

```text
Error: chart requires kubeVersion: >=1.33.0-0 which is incompatible with Kubernetes v1.31.0
```

Check the control plane version first with `kubectl version`, and upgrade the
cluster before the chart. Managed versions such as `v1.33.5-gke.1200` pass.
Every Kubernetes the chart supported before 1.33 is out of upstream support.
There is no value that brings the old floor back: stay on 0.6.x until the
cluster is on 1.33.

The floor lets the chart drop two version gates:

- `deployment.preStopSleepSeconds` above 0 always renders the `sleep`
  preStop hook. Before, the hook was left out below 1.30 and the install
  notes said so.
- The migrate Job always carries its `podFailurePolicy`, so a failure a retry
  cannot fix fails the Job on the first pod. Before, the policy was left out
  below 1.31.

`helm template` without `--kube-version` still renders, because Helm 4
assumes a recent version. Pass `--kube-version` with your cluster's version
when you render offline, so the check runs.

Helm 4 is the supported client. Helm 3 (3.8 or later) still installs the
chart, but it is best effort: no CI job runs it and a bug that only Helm 3
shows does not block a release. Upstream Helm 3 stopped taking security fixes
in November 2026. Argo CD and Flux render with their own Helm library, so
check which major they embed. See [compatibility](/reference/compatibility/).

## Upgrading to 0.7.0: the schema lists the words a value takes

Thirteen values now take only a fixed list of words, and `helm install` and
`helm upgrade` refuse any other before rendering: `profile`, `tenancy.mode`,
`datastore`, `deployment.strategy`, `logs.persistence.accessMode`,
`logs.sink.provider`, `auth.agentTokenTransport`, `auth.secretLivenessMode`,
`auth.secretScoping`, `auth.oidc.logout`, `deploy.requireDigest`,
`executor.unit.enforce` and `service.type`. The lists are in
[the Helm chart page](/operate/helm-chart/#values-are-checked-before-anything-renders).

Almost every value refused here was already refused by the template or by
the server at boot, so a release that starts on 0.6.x passes. Three cases did
pass before and are refused now:

- a value with spaces around it, such as `deployment.strategy: "Recreate "`,
  which the template used to trim;
- a `logs.persistence.accessMode` that is not a PVC access mode while
  `logs.persistence.enabled` is false, which nothing read;
- `service.type: ExternalName`, which renders a Service no client can reach
  the control plane through.

Fix the value. `helm upgrade --skip-schema-validation` renders without the
schema as a last resort, and the template and server checks still apply.

## Upgrading to 0.7.0: the chart warns about images not pinned by digest

`deploy.requireDigest` defaults to `warn` in the chart, so the control plane
gets `DEXAFLOW_DEPLOY_REQUIRE_DIGEST=warn`. A DAG version whose image is a
tag still registers, and the answer carries a warning that `dexaflow push`,
`dexaflow deploy` and `dexaflow rollback` print, with a log line and a count
in `dexaflow_unpinned_image_total`. `dexaflow deploy` and `dexaflow push`
already register by digest, so most pipelines see nothing. A pipeline that
registers a tag on its own now shows up: pin it before moving to `enforce`.
See [what each value does](/operate/cicd-deploy/workflows/).

To keep the old behavior, set `deploy.requireDigest: "off"`. The server
default stays `off`, so an install without the chart sees no change.

## Upgrading to 0.7.0: the chart drops the leoflow names it still rendered

Two names that the chart rendered under the old spelling change:

| What | Before | From 0.7.0 | Keep the old one |
|---|---|---|---|
| Metric families on `/metrics` | `dexaflow_*` and `leoflow_*` | `dexaflow_*` only | `metrics.dropLegacyNames: false` |
| Control-plane container | `leoflow-server` | `dexaflow-server` | none |

Before upgrading, search your dashboards, alerts and recording rules for
`leoflow_` and change each to the `dexaflow_` name, which carries the same
labels and values. Search them, and your scripts, for `leoflow-server` too:
`kubectl logs -c leoflow-server` and a PromQL selector on
`container="leoflow-server"` (cAdvisor and kube-state-metrics series) find
nothing after the upgrade. The container name has no value to restore it.

The task ServiceAccount `leoflow-task`, the `leoflow.io/*` labels on task
pods and the task NetworkPolicy selectors on them keep their names for good,
since bindings and policies outside the chart point at them. See
[names from before the rename](/reference/configuration/#names-from-before-the-rename).

## Upgrading to 0.7.0: the production profile runs on Postgres alone

Nothing changes in a running install: a values file that sets `redis.*`
keeps Redis on upgrade, as since 0.6.3. What changes is the recommendation.
The [production profile](/operate/production-profile/), the configuration
each release's reliability checks and failover drill run on, now has no Redis:
XCom, the live log tail and the sign-in limits live in Postgres.
`values-ha.yaml` and `poc.yaml` no longer set `redis.url`, and an install on
Redis is best effort, though it stays tested in CI.

An install that copied `values-ha.yaml` and still points at a Redis keeps
it. To move it to Postgres, follow
[moving an install off Redis](/operate/datastore/#moving-an-install-off-redis).

## Upgrading to 0.7.0: warm workers run a task only with its own limits

Nothing changes with `executor.unit` set, or without warm pools
(`execution.warmPoolsEnabled`). With warm pools on and no unit, a task now
runs on a warm worker only when it would get there exactly the CPU, memory and
ephemeral storage limits it gets on a dedicated pod. These tasks move from
warm workers to dedicated pods:

- a task whose declared limit is below the warm pod's (it ran under the larger
  one);
- a task that declares an ephemeral storage limit the warm pod does not have
  (it ran without it);
- a task that declares only requests, when `executor.defaults.limits` differs
  from `executor.defaults.resources`;
- with neither `executor.defaults.resources` nor `executor.defaults.limits`
  set, a task that declares any limit (it ran unbounded on a warm worker).

Check: the register response of `dexaflow deploy` lists each task's
execution mode; a task that moved shows `dedicated` with the reason. To keep a
task warm, declare the same limits the warm pod has, or none. Warm pods that
are already running keep their old spec until their lifetime or idle TTL
ends them.

## Upgrading to 0.7.0: task pods get a default ceiling

The chart now sets a default limit and a default request for every task pod
(`executor.defaults.limits`: 2 CPU and 4Gi, `executor.defaults.requests`:
250m and 512Mi). Before, with the chart's empty defaults, a task that declared
nothing ran with no limit, and a task that declared only a small request
escaped every limit.

Affects you when your values leave `executor.defaults.limits` unset and
`executor.unit` is not set. Check:

- A task that needs more than 2 CPU or 4Gi of memory and declares no limit of
  its own is now throttled or OOM killed at that ceiling. Declare its
  `resources`, or raise the defaults.
- Each task pod now reserves 250m and 512Mi where it declares nothing. A
  namespace `ResourceQuota` on `requests.*` counts that.
- With warm pools on, each idle warm worker reserves the same 250m and 512Mi.

To keep the old behaviour, set `executor.defaults.limits.cpu` and `.memory`
to `""`; the chart then drops the default request of each dimension too.
`executor.defaults.limits: {}` is not enough, because Helm merges a map with
the chart's defaults. Outside Helm nothing changes: the server's own defaults
stay empty.

## Upgrading to 0.7.0: the runtime moves to the Airflow 3.4 Task SDK

The task runtime image, its data variant and the Local venv install the
Airflow Task SDK 1.4.1, which pairs with Airflow 3.4.1 (0.6.x shipped 1.3.1,
for Airflow 3.3.1). The embedded UI bundle stays on 3.3.2: the two are pinned
on their own ([ADR 0121](/project/adrs/0121-runtime-from-airflow-constraints/)).

- **Rebuild your DAG images.** A DAG image is built `FROM` the runtime base,
  so a DAG keeps the Task SDK it was built with until `dexaflow compile`
  builds it again on 0.7.0. Both run on a 0.7.0 control plane.
- **Python 3.11 or later.** The Task SDK 1.4 drops Python 3.10; every
  runtime image already runs 3.11 or later.
- **The data variant moves with it.** `py3.11-data-*` locks
  `apache-airflow` and `apache-airflow-core` 3.4.1, `cadwyn` 9.2.2,
  `fastapi` 0.170.4 and `pyyaml` 6.0.5. Every provider and dbt package
  keeps the version of 0.6.x.
- **Task code that catches `AirflowException` from
  `airflow.utils.helpers.validate_key`** gets a `ValueError` in Airflow
  3.4; catch both if the same code runs on either line.
- **Task loops and the other names new in Airflow 3.4** are refused at
  compile with a message, not compiled; see
  [Not supported](/author-dags/dag-authoring/#not-supported-dexaflow-compile-rejects-these).
- **The real-Airflow parser backend** (`LEOFLOW_PARSER_BACKEND=airflow`)
  accepts `apache-airflow` up to 3.4.x.

## Upgrading to 0.7.0: build.context and build.labels are refused

Two `dexaflow.yaml` fields were accepted and did nothing
([#1062](https://github.com/dexadata/dexaflow/issues/1062)): `build.context`,
since every build reads the directory holding `dexaflow.yaml`, and
`build.labels`, since no builder sets a label on the image. From 0.5.4 to
0.6.x `validate`, `compile` and `deploy` warned about them. From 0.7.0 they
stop with an error naming the field, so a project that still sets them fails
in CI until the line is removed.

Removing them changes nothing in the image: it was built without them
already. A project that set `build.labels` gets a new version label once,
since the label hashes `dexaflow.yaml`. `build.context: .` and an empty
`build.labels` are still accepted.

Before upgrading, search your projects for `context:` and `labels:` under
`build:` and remove them. If a monorepo needed a parent directory as the
context, keep `dexaflow.yaml` in the directory the build should read and list
the shared files in `include_paths`.

## Upgrading to 0.7.0: the server publishes dexaflow metrics only

Since 0.7.0 `observability.metrics.drop_legacy_names` defaults to `true`
([#3058](https://github.com/dexadata/dexaflow/issues/3058)): `/metrics` serves
each family once, under its `dexaflow_*` name, and stops the `leoflow_*` twin
that every family had since the rename. The chart's `metrics.dropLegacyNames`
already defaulted to `true`; this change makes `dexaflow local`, a server run
from a config file and every other install behave the same.

- **Check** dashboards, alerts and recording rules for `leoflow_`. Each
  `leoflow_<name>` has a `dexaflow_<name>` with the same labels and values.
- **To keep both names** while they move, set
  `observability.metrics.drop_legacy_names: false`, or
  `DEXAFLOW_OBSERVABILITY_METRICS_DROP_LEGACY_NAMES=false`. On the chart,
  `metrics.dropLegacyNames: false` now renders that explicit `false`; before
  0.7.0 it rendered nothing.

## Upgrading to 0.7.0: tracing needs an endpoint

`observability.otel.endpoint` has no default anymore
([#3052](https://github.com/dexadata/dexaflow/issues/3052)). Before, tracing
turned on without an endpoint exported to `localhost:4317` and boot logged a
warning; with no collector in the pod the exporter kept retrying and every span
was lost. From 0.7.0 the same setup fails: the chart refuses to render with
`observability.otel.enabled=true needs observability.otel.endpoint`, and the
server, run without the chart, refuses to boot with
`observability.otel.enabled=true but observability.otel.endpoint is empty`.

Installs with tracing off, or with an endpoint set, see no change. Before
upgrading, check for the 0.6.5 boot warning that names
`observability.otel.endpoint`: an install that logs it needs the collector
address in `observability.otel.endpoint`, or `localhost:4317` if a collector
really runs in the same pod, or tracing turned off.

## Upgrading to 0.7.0: traces report dexaflow-server

The server's spans carry `service.name=dexaflow-server` instead of
`leoflow-server`, and the instrumentation scope `dexaflow` instead of `leoflow`
([#3057](https://github.com/dexadata/dexaflow/issues/3057)). Only the names
change: the spans, their attributes and the sampling stay the same.

A tracing backend lists the server as a new service from the upgrade on, so a
saved query, dashboard or alert that filters on `service.name="leoflow-server"`
stops matching new spans. Before upgrading, change those filters to
`dexaflow-server`, or to both names while the old traces age out.

The server now honors the standard `OTEL_SERVICE_NAME` variable. To keep the
old name for a while, set `OTEL_SERVICE_NAME=leoflow-server` on the control
plane (with the chart, in `extraEnv`) and remove it once the
queries are moved. The scope is `dexaflow` either way.

## Upgrading to 0.7.0: downstream tasks start without waiting for the next tick

`scheduler.eager_promotion` is on by default
([#3094](https://github.com/dexadata/dexaflow/issues/3094)). It shipped off, as
every new gate does, and nothing has come up against it since. With it off the
scheduler promotes one step of a DAG per tick, so a chain of short dependent
tasks spends most of its wall time waiting for the next tick: on Local, a chain
of ten bash tasks took 21.9 s off and 2.8 s on.

Two things change. Within one tick, a task that becomes ready is queued at
once, and skips and upstream failures cascade down the DAG, in a bounded number
of passes per run. And a task's final state report starts an early tick on the
replica that receives it, no sooner than 100 ms, and no sooner than twice the
previous tick's duration, after the previous tick began. The loop interval stays
the upper bound, and max active tasks and pool limits apply across the extra
passes.

Database load grows with the task completion rate, one early tick per
completion at most, rate limited as above. Idle cost does not change.
`dexaflow_scheduler_woken_ticks_total` counts the early ticks. With a standby
scheduler, a report that lands on the standby runs an empty tick there and the
leader promotes on its next regular tick, as before.

To keep the old pace, set `scheduler.eager_promotion: false`, or
`DEXAFLOW_SCHEDULER_EAGER_PROMOTION=false` (with the chart, in `extraEnv`).

## Upgrading to 0.7.0: the agent dials with TLS unless told otherwise

The task agent dials the control plane with TLS when `LEOFLOW_AGENT_INSECURE`
(or `DEXAFLOW_AGENT_INSECURE`) is unset
([#2810](https://github.com/dexadata/dexaflow/issues/2810)). Before, unset
meant plaintext, and since 0.6.3 the agent warned about it. Only `true` dials in
plaintext now, and the warning is gone.

Every built-in executor states the mode, so installs that only use them see no
change. Task pods and warm workers get `false` with the CA when
`executor.agent_tls_ca_configmap` is set, and `true` without it, which is what
they dialed before. Dexaflow Local sets `true`.

Only an agent you start yourself, from a custom executor, a script or an image
entrypoint, can reach the default. If it logged the 0.6.3 warning, it was
dialing in plaintext: set `LEOFLOW_AGENT_INSECURE=true` to keep that, or give
it the CA in `LEOFLOW_AGENT_TLS_CA` against a control plane with a gRPC
certificate.

## Upgrading to 0.7.0: the session cookie is host-only

With `auth.session_cookie_name` unset, the browser session cookie is
`__Host-_token` instead of `_token` when the cookie is `Secure` and
`server.base_path` is empty, which is the default setup
([#2809](https://github.com/dexadata/dexaflow/issues/2809)). A browser accepts
a `__Host-` cookie only when it is `Secure`, has `Path=/` and no `Domain`, so a
page on a sibling host under the same parent domain can no longer plant or
shadow a session here.

Nobody is signed out by the upgrade. The server still reads a session from
`_token`, writes only `__Host-_token`, and expires `_token` on the next sign-in,
renewal or sign-out. The old name stays readable for at least one minor
release.

Installs that serve plain http with `auth.session_cookie_insecure`, installs
under a `server.base_path`, and installs that set `auth.session_cookie_name`
keep the name they have. Something outside the server that reads the cookie by
name, such as a proxy rule or a test script, should match both names during
the change; the bundled UI never reads it from a script.

## Upgrading to 0.7.0: request spans carry only the stable HTTP names

The API request span carries `http.request.method` and
`http.response.status_code` only. The older `http.method` and
`http.status_code`, kept beside them since 0.6.5
([#3054](https://github.com/dexadata/dexaflow/issues/3054)) as the 0.6.5
notes said, are gone. Before upgrading, change any trace query, dashboard or
alert that filters on the old names to the stable ones, which carry the same
values.

## Upgrading to 0.7.0: the incremental scheduler tick

Under the chart's cluster profile the scheduler leader now runs
`scheduler.incremental_tick: on`
([ADR 0115](/project/adrs/0115-control-plane-loops-cost-what-changed/)): it
keeps its view of active runs between ticks and reads only the runs a
committed change or a due timer names, with a full resync every
`scheduler.resync_interval` (60 s). Nothing to do for most installs. The
switch, the feed and its triggers have been in the schema since 0.6.2
(migration 068), so the upgrade runs no migration for it. Watch
`dexaflow_scheduler_resync_drift_total`, which should stay at zero, and the
`DexaflowPlanFeedXminStuck` and `DexaflowPlanFeedRowsHigh` alerts.

- To keep the full tick, set `config.scheduler.incrementalTick: "off"`. To
  compare both before switching, set `shadow` and watch
  `dexaflow_scheduler_shadow_drift_total`.
- With `config.scheduler.leaseFencing: false` the chart renders no tick
  setting and the server keeps `off`. Setting a mode but `off` together with
  `leaseFencing: false` fails at render.
- The legacy profile and `dexaflow local` keep `off`.
- To roll back, set `config.scheduler.incrementalTick: "off"` and upgrade:
  the leader clears the switch and empties the feed on its next leadership.
