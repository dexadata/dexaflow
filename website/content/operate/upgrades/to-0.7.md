---
title: "Upgrade to 0.7.0"
linkTitle: "Upgrade to 0.7.0"
weight: 5
description: "0.7.0 changes defaults that 0.6.x kept for older installs. What each change does, how to tell whether your install is affected, and the setting that keeps the old behavior."
---

0.7.0 carries no new features. It changes the defaults that 0.5.x and 0.6.x
kept for installs created before a fix landed, so every install runs the
same configuration before 1.0.0
([ADR 0133](/project/adrs/0133-the-1.0-contract-and-the-road-to-it/), point
6.2). Each change below has a setting that restores the old behavior for as
long as you need it. Upgrade from the latest 0.6.x patch
([upgrade path](/project/versioning/#upgrade-path)).

This page is the checklist. The [version notes](/operate/upgrades/version-notes/)
have the detail of each change.

## Am I affected?

| Change | Affects you when | Check | Keep the old behavior |
|---|---|---|---|
| [Every release gets the `cluster` profile](/operate/upgrades/version-notes/#upgrading-to-070-every-release-gets-the-cluster-profile) | The release was installed with a chart before 0.5.10 and your values do not set `profile` | The `dexaflow.dexadata.ai/profile` annotation of the Deployment says `legacy` or is missing (command below) | `profile: legacy` |
| [API queries are bounded at 30 seconds](/operate/upgrades/version-notes/#upgrading-to-070-api-queries-are-bounded-at-30-seconds) | The release runs the `cluster` profile (every release does, after the change above) and `database.statementTimeoutMs` is unset | A list or report in the UI or the API that takes longer than 30 seconds today | `database.statementTimeoutMs: 0` |
| [Secret scoping is enforced](/operate/upgrades/version-notes/#upgrading-to-070-secret-scoping-is-enforced) | The install had DAGs when it reached 0.6.2, and `auth.secretScoping` is unset | `dexaflow admin dags undeclared-secrets` lists DAGs (command below) | `auth.secretScoping: permissive` |
| [The run state follows the leaf tasks](/operate/upgrades/version-notes/#upgrading-to-070-the-run-state-follows-the-leaf-tasks) | A DAG has a task in the middle that may fail while its last tasks still succeed (an `all_done` cleanup, a `one_failed` notification, a join past a failed branch) | Runs that ended `failed` with every leaf task successful | No setting: make the failure reach a leaf (see the notes) |

## Before the upgrade

Run these against the 0.6.x install you are about to upgrade.

1. **Read the profile of the release.**

   ```shell
   kubectl -n <namespace> get deploy -l app.kubernetes.io/instance=<release> \
     -o jsonpath='{.items[*].metadata.annotations.dexaflow\.dexadata\.ai/profile}'
   ```

   `cluster`: nothing changes here. `legacy` or empty: the upgrade turns on
   lease fencing, buffered dispatch, raised Kubernetes client limits, a
   pending timeout, `GOMEMLIMIT`, the alert egress guard and the list page
   cap. Check the Postgres connection budget for the scheduler pool that
   fencing opens (8 connections per scheduler pod when
   `database.schedulerMaxConns` is unset), and list in
   `config.alerts.allowedCidrs` any alert endpoint on a private network. To
   move later, set `profile: legacy` now and remove it in a later upgrade.

2. **List the DAGs that declare no secrets.**

   ```shell
   dexaflow admin dags undeclared-secrets --server https://<your-dexaflow>
   ```

   For each task listed, declare in its `dexaflow.yaml` the Variables and
   Connections it reads and deploy it
   ([how](/author-dags/variables-connections/#declare-what-a-task-consumes)).
   A task that reads no secret needs nothing. The `secret.scope_warning`
   events in the [audit log](/operate/audit-log/) name the DAGs that read the
   whole vault while the install ran `permissive`. If some cannot be declared
   in time, set `auth.secretScoping: permissive` for the upgrade.

3. **Look for runs whose state will change.** Find DAGs whose leaf tasks use
   `all_done`, `one_failed`, `one_success`, `none_failed` or
   `none_failed_min_one_success`, and check the alerts and the DAGs that
   wait on them (`ExternalTaskSensor`, `TriggerDagRunOperator` with
   `wait_for_completion`): from 0.7.0 such a run ends `success` when its
   leaves succeeded, as it does in Airflow.

4. **Find slow requests.** If a list or a filter in the UI takes more than 30
   seconds today, it answers an error after the upgrade. Set
   `database.statementTimeoutMs` to a larger bound, or `0`, until the query
   is fixed, and report it.

## After the upgrade

- Boot logs one warning per old default still in effect: each names the
  value that ends it. A release that keeps `profile: legacy` or
  `auth.secretScoping: permissive` on purpose sees those warnings until it
  moves.
- Watch the first runs of the DAGs from step 3, and the error rate of the
  API for timeouts (`500` answers whose server log says
  `canceling statement due to statement timeout`).
- Remove each "keep the old behavior" setting once its cause is fixed: 1.0.0
  keeps the settings but tests only the defaults.

## Rolling back

0.7.0 adds no migration that changes data you need to undo. Each change can be
turned back with its setting in the table above and a `helm upgrade`, without
rolling back the release. To return to 0.6.x itself, follow the rollback
section of the 0.7.0 release page.
