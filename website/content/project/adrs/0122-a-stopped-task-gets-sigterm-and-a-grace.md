---
title: "ADR 0122: a stopped task gets SIGTERM and a grace before its process group is killed, so an operator's on_kill runs"
linkTitle: "0122 · A stopped task gets SIGTERM and a grace"
weight: 1220
description: "ADR 0122: when the agent stops a task (pod deletion or preemption, execution_timeout, mark failed, a clear), it sends the task process SIGTERM and kills the whole process group only once a bounded grace has passed; the runtime answers SIGTERM by calling the operator's on_kill once, as Airflow's task runner does."
---

**Status:** Accepted (2026-12-21)
**Date:** 2026-12-21
**Relates:** ADR 0004 (thin agent), ADR 0052 (durable outcome record), ADR 0058 (warm pools), #943, #2854

## Context

ADR 0004 says the agent "handles SIGTERM gracefully and propagates to the
child process". Since #943 it does not: to make `execution_timeout` apply to
a task and not only to its first process, the agent runs the task in its own
process group and, when it stops the task, SIGKILLs that group at once. Every
stop takes that path: the kubelet's SIGTERM to the agent on pod deletion or a
Spot preemption, the agent's own `execution_timeout`, and a `should_terminate`
heartbeat answer after mark failed or a clear.

So an operator's `on_kill` never runs. Airflow calls it on SIGTERM and on
timeout, and providers use it to cancel the work they started outside the
pod: BigQuery and Dataproc jobs, Databricks and EMR runs, dbt Cloud jobs, the
pod a KubernetesPodOperator created. In Dexaflow those keep running, and
billing, after the task that owned them is gone. #2854 found it in production
with a BigQuery job on a preempted node.

## Decision

1. **The agent stops a task in two steps.** It sends SIGTERM to the task
   process (the group leader) only, waits up to the stop grace, then SIGKILLs
   the whole process group as before. A task that exits within the grace is
   not waited on further. The group is not sent SIGTERM: the runtime forwards
   the signal where a tool needs it (dbt), and a group-wide signal would reach
   those processes twice. The reap after the task exits stays an immediate
   SIGKILL of the group (#1216).
2. **The grace fits the pod's termination grace.** The agent reads it from
   `DEXAFLOW_TASK_STOP_GRACE_SECONDS`, default 10 s, capped at 40 s. The
   executor sets it on a task pod that declares
   `termination_grace_period_seconds`, to that value less 20 s, the tail the
   agent keeps for the wait on output pipes, the durable outcome record and
   one report. With the kubelet's default of 30 s the default 10 s leaves the
   same 20 s. A declared grace of 20 s or less gives 0, which keeps the
   immediate kill. The pod deadline's grace term (60 s at most) still covers
   the stop grace, the pipe wait and the report.
3. **The runtime calls on_kill once.** While an operator's `execute` runs, the
   runtime answers SIGTERM by calling the operator's `on_kill`, then fails the
   attempt with `TaskTerminated`. Only the process that installed the handler
   acts on it, and only once, so a forked child or a second signal does not
   call `on_kill` again. A TaskFlow `@task` keeps the default end on SIGTERM.
4. **The attempt's outcome is unchanged.** The agent still decides why the
   task stopped from its own context (timeout, lost control plane, a stop
   request) and reports the attempt failed, so retries count the same way.

## Consequences

- Stopping a task now cancels the external work an operator started, as on
  Airflow. That includes mark failed and a clear of a running task, which
  before left the job running. Release notes say so.
- A Spot preemption gives the task its grace before the node goes, so the
  cancel usually lands. A SIGKILL from outside (OOM, a node lost without
  warning) still gives no chance to clean up; the task state store of #2854
  covers reattaching on the retry.
- A stop takes up to the grace longer when the task ignores SIGTERM. The
  agent's report still fits the pod's termination grace.
- Warm workers use the same grace for an attempt they stop.
