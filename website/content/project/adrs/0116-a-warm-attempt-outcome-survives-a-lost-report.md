---
title: "ADR 0116: a warm attempt's outcome survives a lost report"
linkTitle: "0116 · Warm attempt outcome"
weight: 1160
description: "ADR 0116 extends ADR 0052 to warm workers: a worker keeps the terminal outcome of an attempt whose report did not land and re-sends it on its control stream until the control plane takes it, and an infra mark on a warm-bound attempt is confirmed only once its worker is gone or says it holds no outcome for it, so a finished attempt is not run twice."
---

**Status:** Proposed
**Date:** 2026-12-12
**Amends:** ADR 0052 (for warm attempts)
**Relates:** ADR 0052 (durable task outcome), ADR 0058 (warm worker pools), ADR 0051 (orchestration and execution failures kept apart), #1610

## Context

A dedicated task pod's outcome survives a lost report: the runtime writes a
durable record to the pod (ADR 0052), the reconciler reads it from the pod,
and a SUCCESS record overrides a reaper's provisional infra mark
(`SucceedTaskInstanceOverInfraMark`). A warm attempt has no pod of its own, so
none of that applies to it.

What happens today when a warm attempt's terminal report does not land:

1. The agent retries the report: the retryable codes with backoff, and
   `Internal` within `transientRetryBudget` (`internal/agent/runner_report.go`).
   Past that it gives up, logs the attempt as finished with an error, sweeps,
   and sends `SlotFree`; the worker keeps serving (`internal/agent/warm.go`).
2. The attempt's row stays `running` and its heartbeat stops. The agent-lost
   reaper marks it `agent_lost`, a provisional infra mark.
3. The reconciler's confirmation pass finds no pod of the attempt, which reads
   as "no evidence" (`attemptEvidence`, `internal/executor/infra_confirm.go`),
   and confirms the mark on the next sweep.
4. The planner re-places the attempt as an infra failure, without counting a
   try, and the task's code runs a second time although the first run ended,
   possibly in success.

The warm-worker-lost reaper is not involved: the worker is alive. Today the
worker also reconnects only on a not-leader answer (`FailedPrecondition`,
`WarmRunner.Run`); a control plane that is unavailable, or a broken transport,
ends the worker, and so does an idle recycle or a drain. The bounded
`Internal` retry closed the common case; what is left is a control plane that
cannot take the report for longer than the budget (a database failover, a long
leader change), which is when a whole fleet of warm attempts hits this at once.

## Decision

### 1. The worker keeps an outcome until the control plane takes it

When a terminal report does not land, or is refused because the row already
holds a provisional infra mark for this same attempt, the worker keeps the
attempt's outcome
in memory: the attempt (task instance, try, epoch), the state, the exit code,
the failure reason, and for a success the return value reference and the branch
decision the report would have carried. A SUCCESS is kept only after its XCom
pushes landed, which they already must before the terminal report is sent
(under `outputRetryBudget`). A FAILED outcome is kept only when the attempt's
RUNNING report landed and its code exited on its own: a failure the agent
reports for code that never started (`settleUnreported`), a watchdog kill or a
teardown is not kept, since a re-place is the right answer for those. It keeps at most 16 of them, the
oldest dropped first with an error log, and loses them when the pod ends, which
is the case the warm-worker-lost reaper already handles.

While it holds a pending outcome, the worker reconnects on `Unavailable` and on
transport errors as it does on a not-leader answer, with the same backoff, and
does not recycle or drain until every outcome is acknowledged or
`InfraConfirmMaxWait` has passed since it was kept, after which it logs and
drops it.

The worker re-sends the kept outcomes on its control stream. `WorkerRegister`,
which the worker already re-sends as its stream heartbeat, gains a
`pending_outcomes` field, so every heartbeat carries them, and a
`running_attempts` field naming the attempts still running or still retrying
their report, plus a sequence number that grows with every heartbeat of the
worker. A new registration after a reconnect carries them too.

The server side of `AwaitAssignment` streams `WorkAssignment` messages, so the
acknowledgement rides on that message: a new `acked_outcomes` field, sent in a
message with no assignment id, which the worker reads as an acknowledgement
only. Only a worker that sends pending outcomes ever receives one, so an older
worker never sees it. An older control plane ignores the field and never
acknowledges; the worker then drops each outcome at the bound above.

### 2. The control plane applies it with the attempt's guards

`warm_worker_id` today holds the pod name the worker sends in `WorkerRegister`,
a locator, not an identity. The control plane applies a pending outcome only
for an attempt whose `warm_worker_id` is the pod name this stream registered
with, whose dispatch was to this worker's authenticated identity (the token's
`WorkerID`, which the dispatch records next to the pod name in a new
column), and whose pool is the token's, with the same
try and epoch guards as a report. It applies it:

- over the attempt while it is still `running`, as the report would have;
- over a provisional infra mark of exactly that attempt, inside the
  confirmation valve, as a pod's durable record does: a SUCCESS through
  `SucceedTaskInstanceOverInfraMark` (a branch task through a new branch
  variant that writes the decision in the same guarded write, as
  `SucceedTaskInstanceIfActive` does), and a FAILED through a new
  `FailTaskInstanceOverInfraMark` that turns the mark into an application
  failure and counts the try, since the task did run and fail.

Any other state means the row moved on (a user's mark, a confirmed re-place);
the outcome is acknowledged and dropped, and the control plane logs it.

### 3. A warm-bound infra mark waits for its worker

The worker registry, in the leader's agent RPC server, records each worker's
last heartbeat: its sequence number and its two lists. The reconciler, in the
same process, reads it through a narrow seam. The confirmation pass treats a
mark on an attempt with a `warm_worker_id` as pending, not as "no evidence",
while that worker's pod is in the live warm set (connected or not). The first
time the pass sees the mark it records the worker's current heartbeat sequence,
and it confirms the mark when:

- the worker's pod is gone (the same live set the warm-worker-lost reaper
  reads), or
- a heartbeat with a higher sequence names the attempt in neither
  `running_attempts` nor `pending_outcomes`, or
- `InfraConfirmMaxWait` (2 minutes) passes, the valve every mark already has.

Ordering by the worker's own sequence, not by receive time against the
database's clock, means a heartbeat sent before the mark can never confirm it.
The stream heartbeat comes every 15 seconds (`DefaultHeartbeatInterval`) and
the sweep every 30, so a worker that holds nothing delays the re-place by up to
about 45 seconds.

## Alternatives considered

- **Write the outcome to a file and let the reconciler read it.** The warm pod
  is shared by many attempts and its file system is not visible to the
  reconciler; a pod annotation per attempt would be a write to the apiserver
  per attempt, the cost the warm pools exist to avoid.
- **Keep retrying the report until it lands.** It holds the worker's slot for
  as long as the control plane is down, and the attempt's token can expire
  first. The stream heartbeat already exists and needs no attempt token.
- **Never confirm a warm-bound mark while its worker lives.** A worker that
  lost the outcome (dropped from the 16) would hold the attempt forever; the
  heartbeat without the attempt is the positive signal that nothing is coming.

## Consequences

- A warm attempt whose report did not land is settled with its real outcome
  once the control plane is back, instead of running again, for as long as its
  worker lives.
- A FAILED outcome over an infra mark now counts the try, for warm attempts
  only and only when the code ran and exited on its own; for a dedicated pod
  this stays as ADR 0052 decided (only SUCCESS overrides), and aligning it is a
  separate decision.
- A worker holding outcomes outlives a control plane outage instead of ending,
  for at most `InfraConfirmMaxWait` after its oldest outcome.
- Changes that follow: the `pending_outcomes` field and its acknowledgement
  (proto, backward compatible: an older control plane ignores it and an older
  worker never sends it), the worker's kept outcomes, the guarded apply in
  `internal/agentrpc` with the new query, the confirmation pass rule, and tests
  for a lost report followed by a reconnect, for a FAILED outcome over a mark,
  and for a worker that holds nothing.
- One migration: the column for the dispatching worker's identity, additive,
  with its `-- rollback:` marker.
- Open question for review: whether a worker holding a pending outcome should
  stop taking new assignments until it is acknowledged.
