---
title: Metrics
linkTitle: Metrics
weight: 62
description: Every Prometheus metric family the control plane exports, with its type, labels and meaning.
---

The control plane serves Prometheus metrics at `/metrics` on its metrics listener
(`server.metrics_addr`, `0.0.0.0:9090` by default; see
[Configuration](/reference/configuration/)). Every role serves it, so a
scheduler-only pod in a split install is scraped like the API pod.

Since 0.7.0 each `dexaflow_*` family below is published once, under its
`dexaflow_*` name. Dashboards and alerts still written against the names from
before the rename can set `observability.metrics.drop_legacy_names: false`
(Helm: `metrics.dropLegacyNames: false`) to have every family published a
second time as `leoflow_*`, with the same values, at the cost of a scrape twice
the size.

Labels carry what the meaning names. `dag_id` and `task_id` grow with the DAGs
you deploy; `path` on the HTTP families is the route template, not the raw URL,
so it stays bounded.

The Helm chart ships alert rules on these families, each with a runbook: see
[Alerts and runbooks](/operate/runbooks/). For how to read the scheduler and
dispatch families during an incident, see
[Troubleshooting & observability](/operate/troubleshooting/) and
[Scheduler resilience](/operate/scheduler-resilience/).

## Grafana dashboard

The chart ships an overview dashboard, `helm/dexaflow/dashboards/dexaflow-overview.json`:
scheduler loop duration and schedule delay, leader step-downs, task queue wait,
task state transitions and failure ratio, dispatch latency, undispatchable
tasks and pod creation errors, API traffic, 5xx ratio and latency, database
pool usage and waits, and Redis failures. It picks a Prometheus data source and
one or more namespaces from the `dexaflow_build_info` series.

Set `metrics.grafanaDashboard.enabled: true` to install it as a ConfigMap
labeled `grafana_dashboard: "1"`, which the Grafana sidecar of
kube-prometheus-stack loads. `metrics.grafanaDashboard.namespace`,
`labels` and `annotations` match another sidecar setup. Without a sidecar,
import the JSON file in Grafana by hand. A test holds every metric and label
the dashboard and the alert rules query to the families listed below, so a
rename cannot leave a panel empty.

## Families

The table is generated from the collectors the server registers: run
`make gen-metrics-reference` after adding or changing a metric, and
`go test ./internal/tools/metricsref/` fails while the page is stale.

Next to these families, every role also serves the Go runtime and process
families of the Prometheus client (`go_goroutines`, `go_memstats_*`, `go_gc_*`,
`process_resident_memory_bytes`, `process_open_fds` and the rest), from 0.6.5.
They are not doubled under a `leoflow_*` name.

Duration histograms set buckets that reach the range of what they measure:
`dexaflow_task_duration_seconds` from 5 s to 6 h, the cold start and Pending
families from 0.5 s to 10 min, pod creation and dispatch latency from 10 ms to
1 min. Before 0.6.5 they used the client default, 5 ms to 10 s, so a quantile
over them read the top bucket for any task longer than 10 s.

<!-- BEGIN GENERATED metricsref -->
| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `dexaflow_agent_legacy_attempt_token_total` | counter | _(none)_ | Agent RPCs authenticated by a task token without the attempt_epoch claim: one minted before the upgrade, or one an old replica renewed or exchanged during a rolling upgrade. Reports from such a token are read as epoch 0. It falls to zero once the rollout has finished and every pre-upgrade attempt has finished; a later release rejects such tokens. |
| `dexaflow_agent_token_rejections_total` | counter | `reason` | Agent RPCs refused for their bearer token, by reason: expired (the credential lapsed: the agent could not renew it for a whole TTL, or its pod started after it ran out), wrong_audience (a token for another surface), bad_signature (another signing key), wrong_issuer, not_yet_valid, malformed, invalid, or missing (no bearer at all). |
| `dexaflow_aggregate_cache_lookups_total` | counter | `kind`, `result` | Cached UI reads (dashboard aggregates, grid task summaries) by kind and result: hit (from the shared cache), shared (another request's query on this replica), miss (a database query of its own) or error (the cache failed and the database answered). See ui.dashboard_cache_ttl and ui.grid_cache_ttl. |
| `dexaflow_alerts_dispatched_total` | counter | `dag_id`, `type`, `result` | Native on-failure alerts dispatched, by channel type and outcome (sent, failed). Operators alert on rate of result="failed" to catch a broken alert path (#424). |
| `dexaflow_api_requests_limited_total` | counter | `tenant`, `limit` | API requests answered 429 by a request limit, per tenant (the tenant's name) and limit: per_tenant, per_token or writes. See server.rate_limit. |
| `dexaflow_auth_failures_total` | counter | `reason` | Authentication failures by reason. |
| `dexaflow_build_info` | gauge | `version`, `commit`, `go_version`, `role` | Always 1, labeled with the version, commit and Go version of the binary and the role the process runs. count by (version) (dexaflow_build_info) > 1 means a rollout left replicas on another version. |
| `dexaflow_ci_oidc_exchange_total` | counter | `issuer`, `outcome` | CI OIDC token exchanges (auth.ci_oidc, ADR 0092) by issuer entry (unknown when none matched) and outcome (issued, invalid_token, unknown_issuer, no_rule, role_missing, keys_unavailable, error). |
| `dexaflow_db_pool_acquired_conns` | gauge | `pool` | Connections currently lent out by the database pool, by pool (main, health, scheduler, agent). |
| `dexaflow_db_pool_canceled_acquires_total` | counter | `pool` | Acquires that gave up waiting for a connection (their context ended), by pool (main, health, scheduler, agent). |
| `dexaflow_db_pool_empty_acquire_wait_seconds_total` | counter | `pool` | Time acquires spent waiting for a connection, in seconds, by pool (main, health, scheduler, agent). |
| `dexaflow_db_pool_empty_acquires_total` | counter | `pool` | Acquires that found no idle connection and had to wait for one, by pool (main, health, scheduler, agent). |
| `dexaflow_db_pool_idle_conns` | gauge | `pool` | Idle connections in the database pool, by pool (main, health, scheduler, agent). |
| `dexaflow_db_pool_max_conns` | gauge | `pool` | Maximum connections the database pool may open, by pool (main, health, scheduler, agent). |
| `dexaflow_db_pool_total_conns` | gauge | `pool` | Open connections in the database pool, idle, lent out and being opened, by pool (main, health, scheduler, agent). |
| `dexaflow_db_replica_fallbacks_total` | counter | `reason` | List and dashboard reads that fell back from the read replica (database.read_url) to the primary, by reason (unreachable, recovery, not_found). A steady unreachable rate means the replica is down and the primary carries its load. |
| `dexaflow_dispatch_admission_duration_seconds` | histogram | _(none)_ | Time the dispatch admission hooks took for one task attempt. |
| `dexaflow_dispatch_admission_total` | counter | `outcome` | Task attempts seen by the dispatch admission hooks (ADR 0100), by outcome (admitted, changed, held, refused, error, fail_open, breaker_open). |
| `dexaflow_dispatch_at_capacity_total` | counter | _(none)_ | Dispatch requests rejected because the buffer was full. |
| `dexaflow_dispatch_inner_errors_total` | counter | _(none)_ | Errors returned by the inner dispatcher inside a worker. |
| `dexaflow_dispatch_latency_seconds` | histogram | _(none)_ | End-to-end latency of one buffered dispatch (enqueue to worker completion). |
| `dexaflow_dispatch_queue_depth` | gauge | _(none)_ | Number of dispatch requests currently buffered. |
| `dexaflow_executor_finished_pods` | gauge | _(none)_ | Finished task pods the last reconciler sweep of the leader saw, collected in that sweep or not. Growing for minutes means the sweep's delete budget (executor.pod_gc_share) falls behind the finish rate. |
| `dexaflow_http_request_duration_seconds` | histogram | `method`, `path` | HTTP request duration. |
| `dexaflow_http_requests_total` | counter | `method`, `path`, `status` | HTTP requests. |
| `dexaflow_kubernetes_api_calls_total` | counter | `operation`, `result` | Kubernetes API calls. |
| `dexaflow_lineage_events_total` | counter | `result` | OpenLineage events by result (sent, failed, dropped) when lineage.enabled is on (ADR 0059). dropped means the send queue was full: the endpoint is down or slower than the event rate. |
| `dexaflow_log_limited_bytes_total` | counter | `reason` | Bytes of task log lines a log limit dropped instead of storing, by reason (size or rate, as dexaflow_log_limited_total). |
| `dexaflow_log_limited_total` | counter | `reason` | Task log streams cut by a log limit: reason size is an attempt truncated at logs.max_bytes_per_attempt (once per attempt), reason rate a run of lines dropped over logs.max_bytes_per_second (once per run). The stored log carries a marker line at each cut. |
| `dexaflow_log_tail_listen_reconnects_total` | counter | _(none)_ | Times the listening connection of the Postgres live tail failed and was opened again. Followers on this process miss the lines sent while it was down. |
| `dexaflow_log_tail_notify_queue_usage` | gauge | _(none)_ | pg_notification_queue_usage(): the share (0 to 1) of the Postgres NOTIFY queue in use, as seen by the live tail. At 1 every live tail publish fails. |
| `dexaflow_log_tail_replay_bytes` | gauge | _(none)_ | Bytes of task-log lines the on_demand live-tail gates hold for a follower who may subscribe, across all log streams. Bounded by logs.tail.replay_budget_bytes when set. |
| `dexaflow_log_tail_replay_evictions_total` | counter | _(none)_ | Live-tail replay rings dropped to keep the total under logs.tail.replay_budget_bytes, the longest silent stream first. A follower of a dropped stream reads the dropped lines from the stored log. |
| `dexaflow_pod_pending_duration_seconds` | histogram | _(none)_ | Pod pending duration. |
| `dexaflow_pods_created_total` | counter | `dag_id`, `result` | Pods created by dag and result. |
| `dexaflow_reconcile_infra_override_total` | counter | `mark` | Durable SUCCESS records the reconciler settled over a reaper's provisional infra mark (agent_lost, pod_lost, dispatch_lost), by the mark overridden: a task that finished while the control plane lost track of it, recovered instead of re-run. |
| `dexaflow_redis_command_failures_total` | counter | `reason` | Redis command failures classified by reason (timeout, connection_refused, auth, canceled, other). Alert on rate(...[5m]) to surface a degrading client-side path before user-visible XCom errors (#312 sibling). |
| `dexaflow_redis_dial_duration_seconds` | histogram | _(none)_ | Wall-clock time per Redis dial: TCP connect plus, with rediss://, the TLS handshake. |
| `dexaflow_redis_dial_failures_total` | counter | `reason` | Failures at TCP/TLS dial time to Redis, classified by reason (tls_handshake, connection_refused, dns, timeout, other). |
| `dexaflow_redis_evicted_keys` | gauge | _(none)_ | Redis evicted_keys as reported by INFO stats: keys the server deleted to stay under maxmemory since it started. Resets when Redis restarts. |
| `dexaflow_redis_eviction_policy_safe` | gauge | _(none)_ | 1 when Redis runs maxmemory-policy noeviction, 0 when it may delete keys under memory pressure. XCom values carry a TTL, so a volatile-* policy evicts them first and their downstream tasks fail with not found (#2354). |
| `dexaflow_redis_pool_active_conns` | gauge | _(none)_ | Redis pool: connections currently checked out for a command. |
| `dexaflow_redis_pool_idle_conns` | gauge | _(none)_ | Redis pool: idle connections available for the next command. |
| `dexaflow_redis_pool_timeouts_total` | counter | _(none)_ | Redis pool checkout timeouts: a caller waited PoolTimeout for an idle connection. A non-zero rate means the pool is too small or commands are too slow. |
| `dexaflow_redis_pool_total_conns` | gauge | _(none)_ | Redis pool: total connections (active + idle). Saturating against PoolSize is the leading indicator of throughput issues. |
| `dexaflow_redis_used_memory_bytes` | gauge | _(none)_ | Redis used_memory as reported by INFO memory. |
| `dexaflow_resilience_backstop_disabled` | gauge | `config_key` | 1 when this process booted with the resilience backstop of config_key disabled, 0 when it is in place. Set once at boot by processes that run the scheduler; alert on max(...) > 0. |
| `dexaflow_retention_cycle_duration_seconds` | histogram | _(none)_ | Wall-clock duration of one retention janitor cycle, pauses included. |
| `dexaflow_retention_rows_deleted_total` | counter | `table` | Metadata rows the retention janitor deleted, by table. |
| `dexaflow_retention_rows_eligible` | gauge | `table` | Rows the last retention dry run found eligible for deletion, by table, summed across all tenants. |
| `dexaflow_scheduler_decisions_total` | counter | `decision_type` | Scheduler decisions by type. |
| `dexaflow_scheduler_loop_duration_seconds` | histogram | _(none)_ | Duration of one scheduler loop iteration. |
| `dexaflow_scheduler_plan_feed_rows` | gauge | _(none)_ | Rows in the plan_changes feed, counted up to ten million at most every 30 seconds by the leader, after a prune or while it waits for the horizon. A replica that does not lead reports 0. |
| `dexaflow_scheduler_plan_feed_xmin_age_seconds` | gauge | _(none)_ | Seconds the xmin of the plan feed watermark has not moved, or, while a new leader waits for the horizon before it loads its view, how long it has waited. Growing means a long transaction holds the horizon back and the feed cannot be pruned below it. A replica that does not lead reports 0. |
| `dexaflow_scheduler_reacquire_seconds` | histogram | _(none)_ | Wall-clock seconds between a leader step-down and the same replica reacquiring leadership. A growing P99 signals leader churn that affects scheduling latency (#311). |
| `dexaflow_scheduler_resync_drift_total` | counter | `field` | Differences the incremental tick's resync found between the leader's kept view and a fresh read, by field. Any increase is a bug: the fresh value replaced the kept one, so its effect lasted one resync interval at most. |
| `dexaflow_scheduler_schedule_delay_seconds` | histogram | _(none)_ | Time from a scheduled run's slot to its creation, for the latest slot a tick created for a DAG. |
| `dexaflow_scheduler_shadow_drift_total` | counter | `kind` | Runs that scheduler.incremental_tick shadow found planned differently by the incremental and the full tick, by kind. Shadow applies the full tick; the incremental tick may be turned on only while this stays at zero. |
| `dexaflow_scheduler_step_downs_total` | counter | `reason` | Scheduler leadership step-downs by reason (lock_released, check_timeout, term_superseded, shutdown). Operators alert on rate(...[5m]); a sudden uptick usually indicates a Postgres connection-stability issue (#311). |
| `dexaflow_scheduler_tenant_plan_seconds_total` | counter | `tenant` | Seconds the leader's ticks spent advancing the active runs of each tenant, planning, state writes and dispatch included (tenant is the tenant id). Recorded only with scheduler.max_runs_per_tenant_per_tick set; one tenant's share of the rate shows how much of every tick its runs take. One series per tenant with active runs, kept until the scheduler restarts. |
| `dexaflow_scheduler_tenant_task_instances_planned_total` | counter | `tenant` | Task instances of each tenant's runs the leader's ticks planned over (tenant is the tenant id). Recorded only with scheduler.max_runs_per_tenant_per_tick set. |
| `dexaflow_scheduler_woken_ticks_total` | counter | _(none)_ | Scheduler ticks started early by a task completion instead of the loop interval (scheduler.eager_promotion). |
| `dexaflow_schema_ready` | gauge | `reason` | 1 when the database schema is one this binary can serve, 0 while it waits for it, with the reason (schema absent, schema behind, schema dirty, schema unreadable). Alert on 0 for 5 minutes. |
| `dexaflow_schema_wait_seconds` | gauge | _(none)_ | Seconds since this process found its database schema not ready, 0 when it is ready. |
| `dexaflow_task_attempts_total` | counter | `tenant`, `state` | Finished task attempts by tenant and the state each first ended in, from the usage events; with observability.usage_metrics on. Counted by the scheduler leader from the moment it took the lead. |
| `dexaflow_task_cold_start_seconds` | histogram | `dag_id` | Task cold start time. |
| `dexaflow_task_duration_seconds` | histogram | `dag_id`, `task_id`, `task_type` | Task execution duration. |
| `dexaflow_task_oldest_waiting_seconds` | gauge | `tenant`, `state` | Age of the oldest task attempt waiting in state (scheduled: for a pool slot, queued: for its pod or worker), by tenant. Set by the scheduler leader every 15 seconds; a tenant with nothing waiting has no series. |
| `dexaflow_task_pod_creation_duration_seconds` | histogram | _(none)_ | Time to create a task pod. |
| `dexaflow_task_queue_wait_seconds` | histogram | `tenant` | Seconds from an attempt's queued_at to its first running report, by tenant; one sample per attempt, recorded by the process that receives the report. |
| `dexaflow_task_retries_total` | counter | `dag_id`, `task_id` | Task retries. |
| `dexaflow_task_slot_seconds_total` | counter | `tenant` | Pool slots times run time of finished task attempts by tenant, from the usage events; with observability.usage_metrics on. Counted by the scheduler leader from the moment it took the lead. |
| `dexaflow_task_state_transitions_total` | counter | `from_state`, `to_state`, `dag_id` | Task state transitions. |
| `dexaflow_tasks_undispatchable_total` | counter | `reason` | Tasks queued with no executor to launch them, by reason. |
| `dexaflow_tls_reload_failures_total` | counter | `listener` | Rotated TLS certificate or key files that failed to load, by listener (api, agent_grpc). The listener keeps serving the last good certificate; alert on any increase (#637). |
| `dexaflow_unit_misfit_total` | counter | `stage` | Tasks accepted under executor.unit.enforce=warn although their resources exceed pool_slots x unit, by stage (register, set_current, dispatch). |
| `dexaflow_unpinned_image_total` | counter | `stage`, `outcome` | Images not pinned by digest that deploy.require_digest warned about (outcome=warned) or refused (outcome=refused), by stage (register, set_current). Dry runs are not counted. |
| `dexaflow_usage_events_lag_seconds` | gauge | _(none)_ | Age of the oldest usage event the service API cannot serve yet because an older transaction is still open; 0 while usage events are not recorded. Set by the scheduler leader. |
| `dexaflow_xcom_pull_total` | counter | `dag_id` | XCom pulls. |
| `dexaflow_xcom_push_total` | counter | `dag_id` | XCom pushes. |
| `dexaflow_xcom_rejected_total` | counter | `reason` | Rejected XCom writes by reason. |
| `dexaflow_xcom_size_bytes` | histogram | `dag_id` | XCom payload size in bytes. |
| `dexaflow_xcom_sweep_failures_total` | counter | _(none)_ | Cycles of the Postgres XCom sweep (every 10 minutes on each server process) that failed for at least one table. Values past their TTL stay in the database until a cycle succeeds. |
| `dexaflow_xcom_swept_rows_total` | counter | _(none)_ | Expired XCom values the Postgres XCom sweep removed. |
| `dexaflow_xcom_table_bytes` | gauge | `table` | Bytes on disk of the Postgres XCom tables, indexes and TOAST included: xcom_values (all partitions) and xcom_store (values of earlier releases). Sampled after each XCom sweep. |
<!-- END GENERATED metricsref -->

## Coming from Airflow metrics

Airflow publishes StatsD or OpenTelemetry metrics with the DAG and task in the
metric name. Dexaflow puts them in labels. The table maps the Airflow metrics
dashboards and alerts use most to the family and query that answer the same
question.

| Airflow metric | Dexaflow | Query |
|---|---|---|
| `dagrun.schedule_delay.<dag_id>` | `dexaflow_scheduler_schedule_delay_seconds` | `histogram_quantile(0.99, sum by (le) (rate(dexaflow_scheduler_schedule_delay_seconds_bucket[10m])))`. No `dag_id` label. |
| `ti.finish.<dag_id>.<task_id>.<state>` | `dexaflow_task_state_transitions_total` | `sum by (dag_id, to_state) (increase(dexaflow_task_state_transitions_total{to_state=~"success\|failed"}[1h]))`. By DAG, not by task. |
| `ti_failures` | `dexaflow_task_state_transitions_total` | `sum(increase(dexaflow_task_state_transitions_total{to_state="failed"}[1h]))` |
| `ti_successes` | `dexaflow_task_state_transitions_total` | `sum(increase(dexaflow_task_state_transitions_total{to_state="success"}[1h]))` |
| `dag.<dag_id>.<task_id>.duration` | `dexaflow_task_duration_seconds` | `histogram_quantile(0.95, sum by (le, dag_id, task_id) (rate(dexaflow_task_duration_seconds_bucket[1h])))` |
| `ti.retries` (per task in Airflow 3 OTel) | `dexaflow_task_retries_total` | `sum by (dag_id, task_id) (increase(dexaflow_task_retries_total[1h]))` |
| `scheduler_heartbeat`, `scheduler.scheduler_loop_duration` | `dexaflow_scheduler_loop_duration_seconds` | `rate(dexaflow_scheduler_loop_duration_seconds_count[5m]) == 0` for a stalled loop; the `DexaflowNoSchedulerLeader` alert covers a missing leader. |
| `executor.queued_tasks` | `dexaflow_task_oldest_waiting_seconds`, `dexaflow_dispatch_queue_depth` | `max by (tenant) (dexaflow_task_oldest_waiting_seconds{state="queued"})` |
| `dag.<dag_id>.<task_id>.queued_duration` | `dexaflow_task_queue_wait_seconds` | `histogram_quantile(0.99, sum by (le, tenant) (rate(dexaflow_task_queue_wait_seconds_bucket[10m])))`. By tenant, not by task. |
| `pool.open_slots.<pool>` and the other pool gauges | none yet | Tracked in #3060. |
| `dagrun.duration.success.<dag_id>`, `dagrun.duration.failed.<dag_id>` | none yet | Tracked in #3060. The run's duration is in the API (`/api/v2/dags/{dag_id}/dagRuns`). |
| `dag_processing.import_errors` | none yet | A failed compile or register fails the deploy and is listed at `/api/v2/importErrors`. A metric is tracked in #3060. |
| `triggerer.*`, deferred and rescheduled task counts | none yet | Tracked in #3060. |
| `dag_processing.*` parse times | none | DAGs are compiled once at deploy, not parsed on a loop, so there is nothing to time. |
