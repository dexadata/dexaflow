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

## Coming from 0.5.x or an earlier 0.6.x

0.7.0 is tested from the latest 0.6.x patch. An install on 0.5.x, or on a
0.6.x patch before the latest, gets there one minor at a time: the latest
0.5.x patch, then the latest 0.6.x patch, then 0.7.0. A jump that skips a
minor is not tested yet
([#3078](https://github.com/dexadata/dexaflow/issues/3078)). For each hop:

1. Take a backup of the database.
2. Read the "Upgrading to" sections of the [version notes](/operate/upgrades/version-notes/)
   for every release in that hop. An upgrade from 0.5.4 also has the note
   on the retention janitor in 0.5.8.
3. Render it with `helm upgrade ... --dry-run=server`: from 0.6.0 the chart
   refuses values it does not know, so a values file written for 0.5.x may
   need keys renamed or removed first.
4. Upgrade, and wait until every replica runs the new version and its
   migrations are done before the next hop.

On the latest 0.6.x, the boot log names each old default still in effect
and the value that ends it. Keep that list: it is the list of rows below
that apply to you.

### Values that pin the old defaults

An install made before 0.5.10 often has `profile: legacy` and
`auth.secretScoping: permissive` in its values. 0.7.0 keeps both: a value you
set is never changed by the upgrade. So the 0.7.0 upgrade itself changes
neither, and boot keeps one warning for each. Move off them afterwards, one
at a time, each in an upgrade of its own:

1. **Secret scoping first.** Run step 2 of [Before the upgrade](#before-the-upgrade)
   until `dexaflow admin dags undeclared-secrets` lists no task that reads a
   secret, then remove `auth.secretScoping` and upgrade. If a task fails
   for a secret it did not declare, declare it, or set `permissive` again.
2. **Then the profile.** Run step 1 of [Before the upgrade](#before-the-upgrade)
   for the values that move, then remove `profile: legacy` and upgrade. A
   value you want to keep can stay set on its own: the
   [profile table](/operate/upgrades/version-notes/#upgrading-to-070-every-release-gets-the-cluster-profile)
   names each one.

The other rows below apply as for any install.

## Am I affected?

| Change | Affects you when | Check | Keep the old behavior |
|---|---|---|---|
| [Every release gets the `cluster` profile](/operate/upgrades/version-notes/#upgrading-to-070-every-release-gets-the-cluster-profile) | The release was installed with a chart before 0.5.10 and your values do not set `profile` | The `dexaflow.dexadata.ai/profile` annotation of the Deployment says `legacy` or is missing (command below) | `profile: legacy` |
| [API queries are bounded at 30 seconds](/operate/upgrades/version-notes/#upgrading-to-070-api-queries-are-bounded-at-30-seconds) | The release runs the `cluster` profile (every release does, after the change above) and `database.statementTimeoutMs` is unset | A list or report in the UI or the API that takes longer than 30 seconds today | `database.statementTimeoutMs: 0` |
| [The incremental scheduler tick](/operate/upgrades/version-notes/#upgrading-to-070-the-incremental-scheduler-tick) | The release runs the `cluster` profile with `config.scheduler.leaseFencing` on, and `config.scheduler.incrementalTick` is unset | `dexaflow_scheduler_resync_drift_total` after the upgrade, which should stay at zero | `config.scheduler.incrementalTick: "off"` |
| [Secret scoping is enforced](/operate/upgrades/version-notes/#upgrading-to-070-secret-scoping-is-enforced) | The install had DAGs when it reached 0.6.2, and `auth.secretScoping` is unset | `dexaflow admin dags undeclared-secrets` lists DAGs (command below) | `auth.secretScoping: permissive` |
| [Editing a connection to another server needs its password again](/connections/#editing-a-connection-keeps-its-password) | A script or the UI edits a connection's host, port, `conn_type` or an endpoint key in `extra` without sending the password | A 400 that names the missing fields on that edit | No setting: send the password (and every masked `extra` secret) with an edit that moves the connection |
| [`build.context` and `build.labels` are refused](/operate/upgrades/version-notes/#upgrading-to-070-buildcontext-and-buildlabels-are-refused) | A `dexaflow.yaml` sets `build.context` to anything but `.`, or sets `build.labels` | `dexaflow validate` on each project | No setting: remove the lines, the image does not change. A project that set `build.labels` gets a new version label once |
| [The run state follows the leaf tasks](/operate/upgrades/version-notes/#upgrading-to-070-the-run-state-follows-the-leaf-tasks) | A DAG has a task in the middle that may fail while its last tasks still succeed (an `all_done` cleanup, a `one_failed` notification, a join past a failed branch) | Runs that ended `failed` with every leaf task successful | No setting: make the failure reach a leaf (see the notes) |
| [Task logs are capped per attempt](/operate/task-log-limits/) | A task writes more than 512 MiB of log in one attempt, or more than 8 MiB per second on one stream | `dexaflow_log_limited_total` after the upgrade, and the `[dexaflow]` marker lines in the task log | `DEXAFLOW_LOGS_MAX_BYTES_PER_ATTEMPT=0` and `DEXAFLOW_LOGS_MAX_BYTES_PER_SECOND=0` (on the chart, through `extraEnv`) |
| [The chart needs Kubernetes 1.33 and Helm 4](/operate/upgrades/version-notes/#upgrading-to-070-the-chart-needs-kubernetes-133-and-helm-4) | The cluster runs Kubernetes 1.32 or older, or you deploy with Helm 3 | `kubectl version` | No setting: upgrade the cluster first, or stay on 0.6.x. Helm 3 still works, as best effort |
| [The chart refuses placeholder and missing secrets](/operate/upgrades/version-notes/#upgrading-to-070-the-chart-refuses-placeholder-and-missing-secrets) | Your values leave `auth.jwtSecret` unset, or keep a `CHANGEME` value from an example | `grep -n CHANGEME` over your values files | No setting: set the real value, or an `existingSecret` |
| [The schema lists the words a value takes](/operate/upgrades/version-notes/#upgrading-to-070-the-schema-lists-the-words-a-value-takes) | A value has a typo, a wrong case or spaces around it | `helm upgrade --dry-run` with your values | `--skip-schema-validation` as a last resort |
| [Images not pinned by digest get a warning](/operate/upgrades/version-notes/#upgrading-to-070-the-chart-warns-about-images-not-pinned-by-digest) | `deploy.requireDigest` is unset and a pipeline registers a tag | Warnings printed by `dexaflow push` or `dexaflow deploy` after the upgrade | `deploy.requireDigest: "off"` |
| [The chart drops the `leoflow` names it still rendered](/operate/upgrades/version-notes/#upgrading-to-070-the-chart-drops-the-leoflow-names-it-still-rendered) | A dashboard, alert or rule reads a `leoflow_*` metric, or a script or selector names the container `leoflow-server` | Search them for `leoflow_` and `leoflow-server` | `metrics.dropLegacyNames: false` for the metrics; no setting for the container name |
| [The server publishes `dexaflow_*` metrics only](/operate/upgrades/version-notes/#upgrading-to-070-the-server-publishes-dexaflow-metrics-only) | The server runs without the chart, and a dashboard, alert or rule reads a `leoflow_*` metric | Search them for `leoflow_` | `observability.metrics.drop_legacy_names: false` (on the chart, `metrics.dropLegacyNames: false`) |
| [Traces report `dexaflow-server`](/operate/upgrades/version-notes/#upgrading-to-070-traces-report-dexaflow-server) | Tracing is on and a saved query, dashboard or alert filters on `service.name="leoflow-server"` | Search the tracing backend for `leoflow-server` | `OTEL_SERVICE_NAME=leoflow-server` on the control plane (on the chart, through `extraEnv`) |
| [Request spans carry only the stable HTTP names](/operate/upgrades/version-notes/#upgrading-to-070-request-spans-carry-only-the-stable-http-names) | A trace query, dashboard or alert filters on `http.method` or `http.status_code` | Search the tracing backend for those names | No setting: use `http.request.method` and `http.response.status_code`, which carry the same values |
| [Tracing needs an endpoint](/operate/upgrades/version-notes/#upgrading-to-070-tracing-needs-an-endpoint) | `observability.otel.enabled` is true and `observability.otel.endpoint` is empty | The 0.6.5 boot warning that names `observability.otel.endpoint`, or `helm upgrade --dry-run` | No setting: set the collector address, or `localhost:4317` for a collector in the same pod |
| [Downstream tasks start without waiting for the next tick](/operate/upgrades/version-notes/#upgrading-to-070-downstream-tasks-start-without-waiting-for-the-next-tick) | Every install: a task that settles starts an early tick, so database load follows the task completion rate | Database CPU and `dexaflow_scheduler_woken_ticks_total` after the upgrade | `scheduler.eager_promotion: false` (on the chart, `DEXAFLOW_SCHEDULER_EAGER_PROMOTION=false` through `extraEnv`) |
| [The agent dials with TLS unless told otherwise](/operate/upgrades/version-notes/#upgrading-to-070-the-agent-dials-with-tls-unless-told-otherwise) | You start the task agent yourself (a custom executor, a script, an image entrypoint) without `LEOFLOW_AGENT_INSECURE` | The 0.6.3 warning `LEOFLOW_AGENT_INSECURE is unset` in those task logs | `LEOFLOW_AGENT_INSECURE=true` on that agent |
| [The session cookie is host-only](/operate/upgrades/version-notes/#upgrading-to-070-the-session-cookie-is-host-only) | Something outside the server reads the session cookie by the name `_token`, such as a proxy rule or a test script | Search them for `_token` | `auth.session_cookie_name: _token` (on the chart, `auth.sessionCookieName: _token`) |
| [The production profile runs on Postgres alone](/operate/upgrades/version-notes/#upgrading-to-070-the-production-profile-runs-on-postgres-alone) | You follow the production profile with Redis | Your values set `redis.*` | Nothing changes on upgrade: an install with `redis.*` keeps Redis |
| [Task pods get a default ceiling](/operate/upgrades/version-notes/#upgrading-to-070-task-pods-get-a-default-ceiling) | Your values do not set `executor.defaults.limits` or `executor.defaults.requests`, and a task needs more than 2 CPU or 4Gi | The peak CPU and memory of your largest tasks | `executor.defaults.limits.cpu: ""` and `executor.defaults.limits.memory: ""` (`executor.defaults.limits: {}` is not enough, since Helm merges it with the chart defaults) |
| [Warm workers run a task only with its own limits](/operate/upgrades/version-notes/#upgrading-to-070-warm-workers-run-a-task-only-with-its-own-limits) | A task declares resources that differ from the warm worker's | Tasks that start in a new pod instead of a warm worker after the upgrade | No setting: give the task the worker's limits, or none |
| [The runtime moves to the Airflow 3.4 Task SDK](/operate/upgrades/version-notes/#upgrading-to-070-the-runtime-moves-to-the-airflow-34-task-sdk) | Task code catches `AirflowException` from `validate_key`, or a DAG uses a name new in Airflow 3.4 (task loops) | `dexaflow compile` of every DAG on 0.7.0, which also rebuilds its image | No setting: DAG images built on 0.6.x keep their Task SDK until rebuilt, and run on 0.7.0 |
| [The UI moves to Airflow 3.4.1](/concepts/ui-compatibility/#332-to-341-v070) | Anyone uses the web UI; on a large `dag_runs` table, migration 077 builds an index concurrently (no lock, but it can take a while) | Pausing a DAG with runs in progress now offers only "Drain then pause": the runs finish, as a Dexaflow pause always did | No setting: the UI bundle follows the server version |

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

4. **Check the cluster and the values for the chart.** The control plane
   must be on Kubernetes 1.33 or later (`kubectl version`), since the chart
   refuses an older one. Render the upgrade without applying it:

   ```shell
   helm upgrade <release> oci://ghcr.io/dexadata/charts/dexaflow --version 0.7.0 \
     -n <namespace> -f <your-values>.yaml --dry-run=server > /dev/null
   ```

   It fails, naming the value, on a `CHANGEME` placeholder, a missing
   `auth.jwtSecret` or a word a value does not take. Fix each and run it
   again.

5. **Move dashboards and alerts to the `dexaflow_*` names.** Search them,
   and your recording rules, for `leoflow_`, and change each to the
   `dexaflow_` name, which carries the same labels and values. Change
   `-c leoflow-server` and `container="leoflow-server"` to `dexaflow-server`.
   To move later, set `metrics.dropLegacyNames: false`.

6. **Check tracing and self-started agents.** With tracing on, set
   `observability.otel.endpoint` if the 0.6.5 boot log warns about it, and
   move saved trace queries from `service.name="leoflow-server"` to
   `dexaflow-server`. An agent you start outside the built-in executors that
   logs `LEOFLOW_AGENT_INSECURE is unset` dials in plaintext today: set
   `LEOFLOW_AGENT_INSECURE=true` on it to keep that.

7. **Find slow requests.** If a list or a filter in the UI takes more than 30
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
