---
title: "ADR 0116: a warm attempt's outcome survives a lost report"
linkTitle: "0116 · Warm attempt outcome"
weight: 1160
description: "ADR 0116 extends ADR 0052 to warm workers: a worker keeps the terminal outcome of an attempt whose report did not land and re-sends it on its control stream until the control plane takes it, and an infra mark on a warm-bound attempt is confirmed only once its worker is gone or says it holds no outcome for it, so a finished attempt is not run twice."
---

**Status:** Accepted
**Date:** 2026-12-15
**Amends:** ADR 0052 (for warm attempts), ADR 0058 (a warm worker's reconnect and recycle rules while it holds an outcome)
**Relates:** ADR 0052 (durable task outcome), ADR 0058 (warm worker pools), ADR 0051 (orchestration and execution failures kept apart), #1610

## Context

A dedicated task pod's outcome survives a lost report: the runtime writes a
durable record to the pod (ADR 0052), the reconciler reads it from the pod,
and a SUCCESS record overrides a reaper's provisional infra mark
(`SucceedTaskInstanceOverInfraMark`). A warm attempt has no pod of its own, so
none of that applies to it.

What happens today when a warm attempt's terminal report does not land:

1. The agent retries the report: the retryable codes with backoff, and
   `Internal` within `transientRetryBudget` (2 minutes,
   `internal/agent/runner_report.go`). Past that it gives up, logs the attempt
   as finished with an error, sweeps, and sends `SlotFree`; the worker keeps
   serving (`internal/agent/warm.go`).
2. The attempt's row stays `running` and its heartbeat stops. The agent-lost
   reaper marks it `agent_lost`, a provisional infra mark. In a fleet-wide
   outage that mark can come late: the reaper's mass-silence hold
   (`internal/executor/heartbeat_mass_silence.go`) holds agent-lost reaping
   for up to `massSilenceValve` (10 minutes) when half the fleet goes silent
   at once.
3. The reconciler's confirmation pass finds no pod of the attempt, which reads
   as "no evidence" (`attemptEvidence`, `internal/executor/infra_confirm.go`),
   and confirms the mark on the next sweep.
4. The planner re-places the attempt as an infra failure, without counting a
   try, and the task's code runs a second time although the first run ended,
   possibly in success.

A report that does land after the mark is no help either: `ReportState`
answers a report onto a row that moved on, the mark included, with
`Acknowledged` and `ShouldTerminate`, the same answer as for a row a user
settled, so the agent cannot tell the two apart.

The warm-worker-lost reaper is not involved: the worker is alive. Today the
worker also reconnects only on a not-leader answer (`FailedPrecondition`,
`WarmRunner.Run`); a control plane that is unavailable, or a broken transport,
ends the worker, and so does an idle recycle or a drain. The bounded
`Internal` retry closed the common case; what is left is a control plane that
cannot take the report for longer than the budget (a database failover, a long
leader change), which is when a whole fleet of warm attempts hits this at once.

## Decision

### 1. The report applies over a mark of its own attempt

`ReportState`, when its guarded write finds the row carrying an unconfirmed
provisional infra mark of exactly the reporting attempt (same try and epoch,
`infra_confirmed_at` still null), applies the report over the mark instead of
answering it as stale: a SUCCESS through `SucceedTaskInstanceOverInfraMark`
(a branch task through a new branch variant that writes the decision in the
same guarded write, as `SucceedTaskInstanceIfActive` does). A FAILED lands
over the mark only when it is a held outcome (section 2), through a new
`FailTaskInstanceOverInfraMark` that turns the mark into an application
failure and counts the try, since the task's code ran and exited on its own.
Any other FAILED report over a mark (a settle of an unreported attempt, a
watchdog or teardown failure) keeps today's answer, because re-placing the
attempt is right for those. Any other moved-on row keeps today's answer too.
The agent therefore never needs to detect a refusal caused by the mark: a late
report of its own attempt that the worker kept simply lands.

### 2. The worker keeps an outcome until the control plane takes it

When a terminal report does not land, the worker keeps the attempt's outcome
in memory: the attempt (task instance, try, epoch), the state, the exit code,
the failure reason (cut to 4 KiB), and for a branch task the decision the
report would have carried. Only SUCCESS and FAILED are kept. The outcome holds
no return value: the report carries none, the XCom pushes land before it
(under `outputRetryBudget`), and a SUCCESS is kept only after they landed. A
FAILED outcome is kept only when the attempt's RUNNING report landed and its
code exited on its own: a failure the agent reports for code that never
started (`settleUnreported`), a watchdog kill or a teardown is not kept, since
a re-place is the right answer for those.

The worker keeps at most 16 outcomes and at most 64 KiB of them in all. At
either cap it stops sending `SlotFree`, so it takes no new work, until an
acknowledgement makes room; it never drops the oldest to make room. Below the
cap it keeps taking assignments: a re-placed attempt carries a new epoch, so
an outcome kept for the old epoch can never settle it.

Outcomes live only in the worker process. Warm pods run with `RestartPolicy`
`Never`, so a process exit ends the pod, the outcomes with it, and the
warm-worker-lost reaper takes over the pod's attempts as it does today.

### 3. When the worker drops an outcome

The worker drops an outcome when the control plane acknowledges it, or when
one of two bounds passes:

- `InfraConfirmMaxWait` (2 minutes) after the first heartbeat carrying it on a
  stream a leader accepted (the registration header, `leaderAccepted`), or
  after the last "not settled" notice for it (below), whichever is later. The
  clock does not start at the keep: by then the report budget has already
  passed, and the mark may not exist yet.
- An absolute cap, measured from the keep: the worker's `MaxLifetime`, and
  never less than `massSilenceValve` plus `InfraConfirmMaxWait`.

The mass-silence hold is why the relative clock needs the notice. While the
agent-lost reaper holds, no mark is written, and the outcome is applied to the
still-running row as its report would have been. If that write commits, the
attempt is settled and no mark can follow. If it fails on a store error (the
degraded database that usually causes a mass silence), the leader answers
with a "not settled" notice for the attempt, which restarts the worker's
relative clock, so the worker keeps the outcome for as long as the leader
sees it and cannot write it, up to the absolute cap. A mark the reaper writes
once the hold ends then finds the worker still holding the outcome. Only a
control plane that never answers (an older release, which ignores the field)
lets the relative clock run out.

### 4. The worker's stream while it holds outcomes

While it holds an outcome, the worker reconnects on `Unavailable` and on
transport errors as it does on a not-leader answer, with the same backoff, and
does not idle-recycle, drain on `MaxAttempts` or `MaxLifetime`, or exit on a
closed stream until every outcome is acknowledged or dropped. These
reconnects do not count against `MaxReconnects`: a control plane outage is not
the misconfiguration that budget exists for, and the absolute cap bounds the
worker instead. Not-leader answers count as today, and a stream a leader
accepted starts the count over. Once the worker holds nothing, today's rules
apply again.

`WorkerRegister`, which the worker already re-sends as its stream heartbeat,
gains:

- `outcome_hold`, a capability flag the worker sets when it implements this
  ADR;
- `pending_outcomes`, the kept outcomes, so every heartbeat carries them, and
  a new registration after a reconnect too;
- `running_attempts`, the attempts still running or still retrying their
  report;
- `sequence`, a number that grows with every heartbeat of the process. It
  starts at 0 in each process; since a process exit ends the pod, it only ever
  grows for one pod name, and the control plane compares it only between
  heartbeats of the same pod.

The acknowledgements and notices come back on the `AwaitAssignment` stream in
a new `outcome_acks` field of `WorkAssignment`, in a message that carries no
assignment, keyed by (task instance, try, epoch). They do not go through the
registry's one-slot assignment channel: `Assign` sends to it without blocking
and refuses when it is occupied, so an acknowledgement there could cost an
assignment. Each registered worker gets its own server-side acknowledgement
queue, which `serveWorkerStream` drains in the same `select` as the assignment
channel. The worker's receive loop skips a message with no assignment id, after
reading its acknowledgements, and keeps its `IdleTTL` deadline as it was: an
acknowledgement is not work and must not hold off an idle recycle of a worker
that holds nothing. The control plane sends them only to a worker that set
`outcome_hold`, so an older worker never sees one.

### 5. The control plane applies it with the attempt's guards

`warm_worker_id` today holds the pod name the worker sends in `WorkerRegister`,
a locator, not an identity, and outcomes travel under the per-pod worker
token, not an attempt token. So the guards are narrower than a report's.
`BindWarmAttempt` writes, in the same statement as `warm_worker_id`, a new
column with the binding stream's authenticated identity (the token's
`WorkerID`). The control plane applies a pending outcome only when:

- the state is SUCCESS or FAILED;
- the attempt's `warm_worker_id` is the pod name this stream registered with,
  its recorded `WorkerID` is the token's, and its pool is the token's;
- the try and epoch match, with the same guards as a report;
- the row is `running`, or carries an unconfirmed provisional infra mark of
  exactly that attempt.

An attempt whose bind failed has no `warm_worker_id` and cannot be settled
this way.

Applying an outcome is a database write, and `pumpWorkerMessages` reads the
stream synchronously, so the write runs off the receive loop: the loop hands
each outcome to a per-worker applier that keeps at most one write in flight
per attempt and ignores a copy of an outcome already in flight. A running row
takes the outcome as the report would have; a marked row takes it through the
over-mark writes of section 1. The control plane acknowledges only after the
write committed or a guard refused it:

- committed: acknowledged as applied;
- the row already in the same terminal state for the same try and epoch (an
  earlier copy, or the report itself, landed): acknowledged as applied, not
  logged as moved on;
- any other state (a user's mark, a confirmed re-place, a later epoch):
  acknowledged and dropped, and the control plane logs it;
- a store error: no acknowledgement, a "not settled" notice, and the next
  heartbeat retries.

### 6. A warm-bound infra mark waits for its worker

The worker registry, in the leader's agent RPC server, records each worker's
last heartbeat: its sequence number, its capability flag and its two lists.
The reconciler, in the same process, reads it through a narrow seam.
`ListProvisionalInfraFailures` also returns `warm_worker_id`, so the pass
knows which marks are warm-bound without another query.

A mark on an attempt with a `warm_worker_id` is treated as pending, not as
"no evidence", while that worker's pod is in the live warm set (connected or
not) and its last registration set `outcome_hold`. A worker that never set
the flag (an older release) sends no sequence and no lists, and its marks
follow today's no-evidence rule, so a mixed fleet does not delay every
warm-bound mark by the valve.

The first time the pass sees a mark in a leader term, it records as the
baseline the worker's current heartbeat sequence. The baseline lives in the
reconciler's memory and belongs to the term: a new leader starts with an empty
registry and no baselines. When the registry has no entry for the pod, or an
entry with no sequence yet, the baseline is "none", and the mark stays pending
until the first heartbeat this leader receives from the pod. It then confirms
the mark when:

- the worker's pod is gone (the same live set the warm-worker-lost reaper
  reads), or
- a heartbeat with a higher sequence than the baseline (or, with no baseline,
  any heartbeat this leader received after recording it) names the attempt in
  neither `running_attempts` nor `pending_outcomes`, or
- `InfraConfirmMaxWait` (2 minutes) passes, the planner's valve every mark
  already has, which bounds the wait across a leader change too.

Ordering by the worker's own sequence, not by receive time against the
database's clock, means a heartbeat sent before the mark can never confirm it.
The stream heartbeat comes every 15 seconds (`DefaultHeartbeatInterval`) and
the sweep every 30, so a worker connected to the current leader that holds
nothing delays the re-place by up to about 45 seconds. A worker still finding
the leader delays it until its first heartbeat there, at most to the valve.

## Alternatives considered

- **Write the outcome to a file and let the reconciler read it.** The warm pod
  is shared by many attempts and its file system is not visible to the
  reconciler; a pod annotation per attempt would be a write to the apiserver
  per attempt, the cost the warm pools exist to avoid.
- **Keep retrying the report until it lands.** It holds the worker's slot for
  as long as the control plane is down, and the attempt's token can expire
  first. The stream heartbeat already exists and needs no attempt token.
- **Never confirm a warm-bound mark while its worker lives.** A worker that
  lost the outcome would hold the attempt forever; the heartbeat without the
  attempt is the positive signal that nothing is coming.
- **A distinct status detail for a report refused because of the mark, and a
  worker that keeps the outcome on it.** It adds a second path to the same
  write; applying the report over its own attempt's mark (section 1) settles it
  at once.
- **Drop the oldest outcome at the cap.** A dropped SUCCESS is the double run
  this ADR exists to prevent; refusing new work until there is room costs one
  worker's throughput instead.
- **Stop taking assignments while any outcome is held.** The epoch already
  fences a re-placed attempt, so holding an outcome is no reason to idle the
  worker; only the cap is.

## Consequences

- A warm attempt whose report did not land is settled with its real outcome
  once the control plane is back, instead of running again, for as long as its
  worker lives, a fleet-wide outage under the mass-silence hold included.
- A FAILED outcome over an infra mark now counts the try, for warm attempts
  only and only when the code ran and exited on its own; for a dedicated pod
  this stays as ADR 0052 decided (only SUCCESS overrides), and aligning it is a
  separate decision.
- A worker holding outcomes outlives a control plane outage instead of ending,
  bounded by its absolute cap, and holds off its idle recycle and drain
  meanwhile (amending ADR 0058). A worker at the cap takes no new work.
- Changes that follow: `outcome_hold`, `pending_outcomes`,
  `running_attempts` and `sequence` on `WorkerRegister`, and `outcome_acks` on
  `WorkAssignment` (proto, backward compatible: an older control plane ignores
  them and an older worker never sends or receives them); the worker's kept
  outcomes, caps and receive loop; the per-worker acknowledgement queue and
  applier in `internal/agentrpc`; the over-mark apply in `ReportState`; the new
  `FailTaskInstanceOverInfraMark` and the branch variant of the SUCCESS
  override; `warm_worker_id` in `ListProvisionalInfraFailures`; the
  confirmation pass rule; and tests for a lost report followed by a reconnect,
  a late report over its own mark, a FAILED outcome over a mark, a duplicate
  outcome, a worker that holds nothing, a worker at the cap, a mass-silence
  hold, a leader change with an empty registry, and an older worker.
- One migration: the column for the binding worker's identity, written by
  `BindWarmAttempt`, additive, with its `-- rollback:` marker.
