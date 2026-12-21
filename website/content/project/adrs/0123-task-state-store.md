---
title: "ADR 0123: a task instance has a state store that survives its retries, so a resumable operator reattaches to its external job"
linkTitle: "0123 · Task state store"
weight: 1230
description: "ADR 0123: Dexaflow serves Airflow 3.3's task state store. A running task reads and writes JSON values scoped to its task instance through the agent, which forwards them to the control plane; the values survive retries, are wiped when the task instance is cleared, expire after a retention, and only the live attempt may write them."
---

**Status:** Accepted (2026-12-21)
**Date:** 2026-12-21
**Relates:** ADR 0004 (thin agent), ADR 0051 (attempt epoch fence), ADR 0090 (expand and contract migrations), ADR 0104 (tenant policy), ADR 0122 (SIGTERM and on_kill), #2854

## Context

Airflow 3.3 gives a running task `context["task_state_store"]`: a small
key/value store scoped to the task instance (dag, run, task, map index) that
survives its retries and is wiped when the task instance is cleared. The
Task SDK's `ResumableJobMixin`, which `BigQueryInsertJobOperator` and other
provider operators use by default (`durable=True`), writes the id of the
external job it submitted there, and on the next try reads it back and
reattaches to the job instead of submitting a new one.

Dexaflow does not provide the key. The mixin logs "task_state_store not
available, crash recovery is disabled" and every retry submits a new job.
After a Spot preemption the first job keeps running (ADR 0122 now cancels it
when the pod gets its SIGTERM, but not when the node is lost without one),
and the retry pays for the same query a second time. #2854 found this in
production.

The runtime has no live channel to the control plane: the agent holds the
attempt's credential and talks gRPC, and the runtime reads files and
environment variables the agent prepared.

## Decision

1. **Storage.** A new table `task_state_store` (migration 074) holds one row
   per (task instance, key): a JSON value, `updated_at` and an optional
   `expires_at`. It carries `tenant_id` and the tenant policy of ADR 0104,
   like the other task tables. The task instance row is the scope: its id is
   stable across retries, and the row's deletion (a run deleted) cascades.
2. **Wiped on clear.** Clearing a task instance deletes its state in the
   clear's transaction, next to its XCom, as Airflow does. A retry keeps it.
   A success keeps it too (Airflow's `clear_on_success` defaults to off).
3. **The agent is the bridge.** The agent listens on a Unix socket in a
   private directory and passes its path to the task as
   `DEXAFLOW_TASK_STATE_SOCKET`. The runtime sends one JSON request per line
   (`get`, `set`, `delete`, `clear`) and the agent forwards each as a gRPC
   call with the attempt's credential (`GetTaskState`, `SetTaskState`,
   `DeleteTaskState`, `ClearTaskState`). The credential never reaches the
   task.
4. **Only the live attempt writes.** The control plane takes the scope from
   the credential, never from the request, and refuses a write from an
   attempt that is no longer live (the epoch fence of ADR 0051, as for XCom
   pushes in #2690). A read is allowed to any attempt of the task instance.
5. **The runtime provides the accessor.** `context["task_state_store"]` is
   an object with the Task SDK accessor's methods: `get(key, default=None)`,
   `set(key, value, *, retention=None)`, `delete(key)` and `clear()`.
   `retention` is a `timedelta`, `NEVER_EXPIRE`, or `None` for the default.
   Values are JSON; `None` is refused, as in the SDK.
6. **Limits.** The default retention is 30 days, Airflow's
   `[state_store] default_retention_days`, set with
   `retention.task_state_store_days` (`DEXAFLOW_RETENTION_TASK_STATE_STORE_DAYS`, 0 never expires). A value larger
   than 64 KiB (Airflow's `max_value_storage_bytes`) is refused rather than
   only warned about, since there is no external backend to offload it to;
   a task instance holds at most 100 keys. Expired rows are not returned and
   are deleted by the server's existing sweep.
7. **The REST API serves the reads and deletes.** The task instance
   `state-store` routes of Airflow 3.3 answer `GET` (list and one key) and
   `DELETE` (one key and all). Writing through the API (`PUT`, `PATCH`) stays
   unserved: the store is the task's own memory.
8. **Rollback.** The migration is expand only. Its down migration drops the
   table; the previous release never reads it, so a rollback loses only the
   reattach on the next retry.

## Consequences

- A resumable operator reattaches to its job on a retry, as on Airflow, so a
  preemption no longer bills the same query twice.
- Any task can keep a small state across its retries through the same
  accessor.
- The Airflow context contract test stops listing `task_state_store` as not
  provided.
- An external `[workers] state_store_backend` is not supported; values stay
  in Postgres.
- The asset state store stays unserved.
