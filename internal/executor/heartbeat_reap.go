package executor

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"sync"
	"time"

	"github.com/dexadata/dexaflow/internal/logs"
)

// logSink is the slice of the log backend a reaper needs to append a final
// marker to a reaped attempt's log stream (#861). A reaper-killed pod stops
// mid-stream, so without this the task log ends with a silent truncation; the
// marker turns it into a diagnosable "killed: agent_lost …" line. It is
// logs.MarkerSink: AppendEvent preserves prior content on BOTH backends
// (O_APPEND on disk, read-modify-write on an object store), so the marker never
// clobbers the agent's streamed log. Nil disables the marker (Lite or an unwired
// sink) — the reaper's core work is unaffected.
type logSink interface {
	AppendEvent(ref logs.Ref, ev logs.Event) error
}

// AgentLostCandidate is one task instance in `running` whose agent may have
// gone silent, with the timestamp of its most recent heartbeat. The reaper
// compares the gap from this stamp to "now" against a stall threshold; a
// non-zero gap larger than the threshold means the agent is presumed gone
// and the TI is failed with reason "agent_lost".
type AgentLostCandidate struct {
	TaskInstanceID string
	TenantID       string
	DagRunID       string
	DagID          string
	TaskID         string
	// TryNumber is the attempt the candidate row is on, so the reaper can
	// tear down EXACTLY that attempt's pod after failing it (#474). A retry
	// bumps try_number in place and dispatches a new pod with a new
	// try-number label, so pinning it here means a newer live attempt's pod
	// can never be deleted by mistake.
	TryNumber int
	// AttemptEpoch is the epoch the row's current execution was dispatched
	// with (ADR 0051 amendment). The mark and the pod teardown are pinned to it
	// as well as to TryNumber, so a row re-placed or re-dispatched between the
	// list and the write is a different attempt and is left alone.
	AttemptEpoch int
	// StartedAt is when the attempt entered running (zero when unknown). The
	// reaper measures LastHeartbeat from it against
	// auth.max_attempt_credential_lifetime: an attempt that went silent past the
	// ceiling stopped getting its credential renewed, so its silence is the
	// credential lapsing, not a lost agent (#1461).
	StartedAt     time.Time
	LastHeartbeat time.Time
}

// attempt is the execution this candidate names, for the pod teardown.
func (c AgentLostCandidate) attempt() Attempt {
	return Attempt{RunID: c.DagRunID, TaskID: c.TaskID, TryNumber: c.TryNumber, AttemptEpoch: c.AttemptEpoch}
}

// IsAgentLost reports whether the agent has been silent long enough to be
// declared lost. A zero LastHeartbeat (never reported) is treated as alive,
// not lost — the TI may be inline (no agent ever exists), or simply has not
// completed its first interval yet. The reaper only fires on TIs that did
// heartbeat at least once and then went silent; this is the "do no harm"
// rule of ADR 0031. Future timestamps (clock skew) are treated as alive.
func IsAgentLost(c AgentLostCandidate, threshold time.Duration, now time.Time) bool {
	if c.LastHeartbeat.IsZero() {
		return false
	}
	return now.Sub(c.LastHeartbeat) >= threshold
}

// credentialCeilingSlack is how far before the credential ceiling an attempt's
// last heartbeat may fall and still be the credential lapsing: two agent
// heartbeat intervals (agent.DefaultHeartbeatInterval, a build-time constant).
// The control plane renews on every heartbeat while the attempt is younger than
// the ceiling, measured from the token's dispatch origin, so the last renewal
// lands at most one interval before the ceiling. The token it mints lives one
// attempt token TTL more, and the agent keeps heartbeating on it until the
// last beat before it runs out, which is at most one interval before its
// expiry. The origin is at most one TTL before the running transition, since
// the agent reports running with its first token. So when the credential
// lapses, the last heartbeat is never earlier than the ceiling less two
// intervals after the running transition.
const credentialCeilingSlack = 30 * time.Second

// OutlivedCredentialCeiling reports whether the candidate attempt went silent
// because its credential lapsed at the ceiling
// (auth.max_attempt_credential_lifetime). Past it the control plane refuses to
// renew the attempt's credential, so a silent agent there is the credential
// lapsing as designed and the attempt fails as a task failure instead of being
// re-placed as an infra loss with a fresh credential (#1461).
//
// It judges when the attempt went silent, its last heartbeat measured from its
// running transition, never the reap time: an agent lost shortly before the
// ceiling is reaped after it, and its credential never lapsed, so it stays
// agent_lost. A lapse has a last heartbeat later than the ceiling less
// credentialCeilingSlack. A non-positive ceiling is the operator's "no ceiling"
// and never matches; neither does an attempt with no recorded start or
// heartbeat.
func OutlivedCredentialCeiling(c AgentLostCandidate, ceiling time.Duration) bool {
	if ceiling <= 0 || c.StartedAt.IsZero() || c.LastHeartbeat.IsZero() {
		return false
	}
	return c.LastHeartbeat.Sub(c.StartedAt) > ceiling-credentialCeilingSlack
}

// HeartbeatReapStore is the slice of scheduler.Store the TI heartbeat reaper
// needs. The full scheduler.Store embeds this interface so production wires
// through one type; unit tests fake just this surface.
type HeartbeatReapStore interface {
	// ListAgentLostCandidates returns every `running` TI whose last heartbeat
	// is non-null (it has heartbeated at least once). The reaper applies the
	// threshold per candidate so the SQL stays simple and the decision is
	// purely in Go.
	ListAgentLostCandidates(ctx context.Context) ([]AgentLostCandidate, error)
	// MarkTaskAgentLost transitions one TI to `failed` with
	// error_message='agent_lost'. The WHERE state='running' guard makes this
	// idempotent. It returns whether a row was actually updated: false means a
	// late terminal report transitioned the TI between the list and this write,
	// so the caller must NOT treat it as reaped (no false log, no pod delete).
	MarkTaskAgentLost(ctx context.Context, taskInstanceID string, tryNumber, attemptEpoch int) (bool, error)
	// MarkTaskCredentialCeiling transitions one TI to `failed` with the
	// credential_ceiling reason as a TASK failure (no infra kind), for an
	// attempt that outlived auth.max_attempt_credential_lifetime (#1461). Same
	// guards and return contract as MarkTaskAgentLost.
	MarkTaskCredentialCeiling(ctx context.Context, taskInstanceID string, tryNumber, attemptEpoch int) (bool, error)
}

// agentLostReaper is the scheduler-internal worker that fails TIs whose agent
// went silent. Invoked once per scheduler tick, leader-only. Mirrors the
// shape of orphanReaper deliberately so the two reapers share the same
// resilience invariants: panic-safe, per-candidate isolated, metered.
type agentLostReaper struct {
	store     HeartbeatReapStore
	logger    *slog.Logger
	threshold time.Duration
	recorder  DecisionRecorder
	// pods tears down the reaped TI's pod after the DB transition (#474). A
	// silent agent may be a network-partitioned but still-running container;
	// deleting the pod is what actually stops the abandoned work. Nil in Lite.
	pods PodManager
	// sink appends a final "killed: agent_lost" marker to the reaped attempt's
	// log stream so a killed task's log does not end in a silent truncation
	// (#861). Nil disables the marker; the reap itself is unaffected.
	sink logSink
	// procs is the Lite liveness seam (see ProcessLiveness): a silent attempt
	// whose agent process is still alive is deferred, because Lite has no pod
	// delete to stop it and a re-placed attempt would run beside it. Nil on the
	// pod path, where the teardown above stops the abandoned container.
	procs ProcessLiveness
	// running lists running TIs with whether each has heartbeated. Lite only
	// (set with procs): it is how this reaper sees an agent that died before
	// its first heartbeat, which ListAgentLostCandidates never returns and
	// pod-lost cannot judge without pods (#916).
	running runningLister
	// gate is re-checked before every destructive call (see destructiveGate).
	gate destructiveGate
	// ceiling is auth.max_attempt_credential_lifetime. An attempt that went
	// silent past it is failed for the credential ceiling, not as agent_lost
	// (see OutlivedCredentialCeiling). In Lite it also bounds a live attempt:
	// one still running past it is failed and stopped (see runPastCeiling).
	// Zero or negative disables both.
	ceiling time.Duration
	// ceilingStops tracks the background stops runPastCeiling starts, so a
	// test can wait for them.
	ceilingStops sync.WaitGroup
	// ceilingPager and silentPager walk the running list across sweeps for
	// the two Lite passes, so live attempts cannot hide the rest behind a full
	// page (R-07, #1597).
	ceilingPager reapPager
	silentPager  reapPager
	// silentSince is when the current mass silence began and silentSeen the
	// last pass that saw it (see massSilenceHold); both zero while the fleet
	// heartbeats.
	silentSince time.Time
	silentSeen  time.Time
	// clock is time.Now outside tests.
	clock func() time.Time
	// clockSkewed is whether the last pass found this node's clock more than
	// a third of the threshold away from the database's, so the warning is
	// logged once per episode, not every pass.
	clockSkewed bool
}

// DatabaseClock is implemented by a store that can read the database's own
// clock, the one that writes last_heartbeat_at.
type DatabaseClock interface {
	DatabaseNow(ctx context.Context) (time.Time, error)
}

// heartbeatNow returns the time a heartbeat's age is measured against: the
// database's clock when the store can read it, so a skewed scheduler node
// cannot age live heartbeats past the threshold, and local, the scheduler's
// own clock, when it cannot or the read fails.
func (r *agentLostReaper) heartbeatNow(ctx context.Context, local time.Time) time.Time {
	clock, ok := r.store.(DatabaseClock)
	if !ok {
		return local
	}
	now, err := clock.DatabaseNow(ctx)
	if err != nil || now.IsZero() {
		r.record("agent_lost_database_clock_error")
		return local
	}
	skew := local.Sub(now)
	skewed := skew > r.threshold/3 || skew < -r.threshold/3
	if skewed {
		r.record("agent_lost_clock_skew")
	}
	if skewed != r.clockSkewed {
		if skewed {
			r.logger.WarnContext(ctx, "the scheduler's clock differs from the database's; measuring heartbeat ages on the database clock (check time sync on this node)",
				"skew", skew.Round(time.Second).String(), "threshold", r.threshold.String())
		} else {
			r.logger.InfoContext(ctx, "the scheduler's clock agrees with the database's again", "skew", skew.Round(time.Second).String())
		}
		r.clockSkewed = skewed
	}
	return now.UTC()
}

// runningLister is the ListRunningTasks slice of PodLostReapStore.
type runningLister interface {
	ListRunningTasks(ctx context.Context, grace time.Duration, after ReapCursor) ([]PodLostCandidate, error)
}

func newAgentLostReaper(store HeartbeatReapStore, logger *slog.Logger, threshold time.Duration, rec DecisionRecorder) *agentLostReaper {
	return &agentLostReaper{store: store, logger: logger, threshold: threshold, recorder: rec, clock: time.Now}
}

// run lists every candidate, fails the stale ones, returns any infra-level
// list error so the caller can log it. Per-TI failures are isolated; a panic
// at any point is recovered so the scheduler tick stays alive.
func (r *agentLostReaper) run(ctx context.Context) error {
	defer func() {
		if rec := recover(); rec != nil {
			r.logger.Error("agent-lost reaper panic recovered", "panic", rec, "stack", string(debug.Stack()))
			r.record("agent_lost_panic")
		}
	}()
	now := r.clock().UTC()
	// The ceiling pass runs first, so an attempt it settles is not listed again
	// below as a silent agent in the same pass.
	ceilingErr := r.runPastCeiling(ctx, now)
	// A control-plane restart manufactures the very silence this reaper punishes:
	// every in-flight TI's last heartbeat elapses during the outage, and the
	// heartbeat receiver is the process that just came back. Reaper.settling holds
	// the whole tick until the fleet has had a grace to re-heartbeat, so by the
	// time run is reached a stale heartbeat is a real one.
	candidates, err := r.store.ListAgentLostCandidates(ctx)
	if err != nil {
		return errors.Join(ceilingErr, err)
	}
	// The database writes last_heartbeat_at, so a heartbeat's age is measured
	// on its clock: a leader whose node runs ahead by more than the threshold
	// would otherwise see every live agent as silent and reap the fleet.
	hbNow := r.heartbeatNow(ctx, now)
	hold := r.massSilenceHold(ctx, candidates, hbNow)
	for _, c := range candidates {
		if !IsAgentLost(c, r.threshold, hbNow) {
			continue
		}
		if hold && !OutlivedCredentialCeiling(c, r.ceiling) {
			continue
		}
		if processDefers(ctx, r.procs, r.logger, r.record, "agent_lost", c.TaskInstanceID, c.DagRunID, c.TaskID, c.TryNumber) {
			continue
		}
		r.reapOne(ctx, c, now)
	}
	return errors.Join(ceilingErr, r.runNeverHeartbeated(ctx, now))
}

// runPastCeiling is the Lite-only bound on a live attempt (#1511): a `running`
// TI whose attempt has been running longer than the credential ceiling and
// whose agent or task is still alive is failed as credential_ceiling and its
// task is stopped. It is the Lite counterpart of the task pod's
// activeDeadlineSeconds floor. Without it such an attempt runs on with a
// credential that is no longer renewed, and is only failed once its task exits
// on its own, if ever. The age is measured from the running transition, which
// is after the dispatch the credential ceiling counts from, so the credential
// has always stopped renewing by then.
//
// An attempt whose processes are gone is left to the silent-agent paths, which
// already settle it as credential_ceiling or agent_lost; a liveness error
// defers. It needs a ProcessLiveness that can stop an attempt (AttemptStopper),
// the running lister Lite wires, and a positive ceiling; anything else (the
// pod path, or no ceiling) makes it a no-op.
func (r *agentLostReaper) runPastCeiling(ctx context.Context, now time.Time) error {
	stopper, ok := r.procs.(AttemptStopper)
	if !ok || r.running == nil || r.ceiling <= 0 {
		return nil
	}
	candidates, err := r.running.ListRunningTasks(ctx, r.ceiling, r.ceilingPager.after())
	if err != nil {
		return err
	}
	advancePager(&r.ceilingPager, candidates)
	for _, c := range candidates {
		if c.RunningSince.IsZero() || now.Sub(c.RunningSince) <= r.ceiling {
			continue
		}
		alive, perr := r.procs.AttemptProcessAlive(ctx, c.DagRunID, c.TaskID, c.TryNumber)
		if perr != nil {
			r.logger.Warn("credential ceiling: process liveness of an attempt past the ceiling unknown; deferring",
				"ti", c.TaskInstanceID, "run", c.DagRunID, "task", c.TaskID, "try", c.TryNumber, "error", perr)
			r.record("credential_ceiling_process_query_error")
			continue
		}
		if !alive {
			continue
		}
		r.failPastCeiling(ctx, stopper, c)
	}
	return nil
}

// failPastCeiling fails one live attempt past the ceiling and stops its task.
//
// The mark comes first and is the only finalization: it is the same guarded
// write the silent-agent path uses (state='running', pinned to the listed try
// and epoch), so whichever of it and the agent's own terminal report lands
// first wins, and the other is a no-op. Marking before the stop is what keeps
// the outcome credential_ceiling: a task stopped first would be reported by its
// still-authenticated agent as an ordinary failure. Once marked, the agent's
// next heartbeat or report is told to terminate, and its credential is never
// renewed again.
//
// The stop then runs in the background, since a task that ignores SIGTERM
// holds it for the grace and the kill wait, longer than a pass should wait.
// The log marker is written when the stop returns, after the agent has logged
// its task's end and exited, so the ceiling line is the last line of the try
// log. A stop that fails is metered and logged; the attempt stays failed.
func (r *agentLostReaper) failPastCeiling(ctx context.Context, stopper AttemptStopper, c PodLostCandidate) {
	if !gateOpen(r.gate, ctx) {
		r.record("credential_ceiling_gate_skip")
		return
	}
	applied, err := r.store.MarkTaskCredentialCeiling(ctx, c.TaskInstanceID, c.TryNumber, c.AttemptEpoch)
	if err != nil {
		r.logger.Error("marking task credential-ceiling",
			"ti", c.TaskInstanceID, "run", c.DagRunID, "dag", c.DagID, "task", c.TaskID, "error", err)
		r.record("credential_ceiling_error")
		return
	}
	if !applied {
		r.record("credential_ceiling_noop")
		return
	}
	r.logger.Warn("attempt still running past auth.max_attempt_credential_lifetime; failing as credential_ceiling and stopping its task",
		"ti", c.TaskInstanceID, "run", c.DagRunID, "dag", c.DagID, "task", c.TaskID, "try", c.TryNumber,
		"running_since", c.RunningSince, "ceiling", r.ceiling)
	r.record("credential_ceiling_stopped")
	// Detached from the pass's cancellation, which may come first: the stop
	// bounds itself (grace, kill wait, agent exit wait).
	stopCtx := context.WithoutCancel(ctx)
	r.ceilingStops.Add(1)
	go func() {
		defer r.ceilingStops.Done()
		r.stopPastCeiling(stopCtx, stopper, c)
	}()
}

// stopPastCeiling stops the attempt's task and then writes its log marker. ctx
// is detached from the pass's cancellation (see failPastCeiling).
func (r *agentLostReaper) stopPastCeiling(ctx context.Context, stopper AttemptStopper, c PodLostCandidate) {
	defer func() {
		if rec := recover(); rec != nil {
			r.logger.Error("credential ceiling stop panic recovered", "panic", rec, "stack", string(debug.Stack()))
			r.record("credential_ceiling_panic")
		}
	}()
	stopped, err := stopper.StopAttempt(ctx, c.DagRunID, c.TaskID, c.TryNumber)
	msg := fmt.Sprintf("killed: credential_ceiling (attempt running since %s outlived auth.max_attempt_credential_lifetime %s; task stopped)",
		c.RunningSince.UTC().Format(time.RFC3339), r.ceiling)
	if err != nil || !stopped {
		r.logger.Error("could not stop the task of an attempt failed for the credential ceiling",
			"ti", c.TaskInstanceID, "run", c.DagRunID, "task", c.TaskID, "try", c.TryNumber, "error", err)
		r.record("credential_ceiling_stop_error")
		msg = fmt.Sprintf("killed: credential_ceiling (attempt running since %s outlived auth.max_attempt_credential_lifetime %s; its task could not be stopped)",
			c.RunningSince.UTC().Format(time.RFC3339), r.ceiling)
	}
	r.writeMarker(AgentLostCandidate{
		TaskInstanceID: c.TaskInstanceID, TenantID: c.TenantID, DagRunID: c.DagRunID, DagID: c.DagID,
		TaskID: c.TaskID, TryNumber: c.TryNumber, AttemptEpoch: c.AttemptEpoch,
	}, time.Now().UTC(), msg)
}

// waitCeilingStops waits for every background stop runPastCeiling started.
func (r *agentLostReaper) waitCeilingStops() {
	r.ceilingStops.Wait()
}

// runNeverHeartbeated is the Lite-only half of agent-lost: a TI that reported
// RUNNING but never heartbeated, running longer than the agent-lost threshold,
// is failed as agent_lost when its agent AND its task process group both read
// dead. Without it such a TI stays running forever in Lite: this reaper's list
// skips it, pod-lost needs pods, and orphan-run skips a run with a running TI.
// Unlike the heartbeated path it never stops an orphaned task group: anything
// alive defers, so the reap needs both dead outright. Nil procs or running
// (the pod path, where pod-lost owns this window) makes it a no-op.
func (r *agentLostReaper) runNeverHeartbeated(ctx context.Context, now time.Time) error {
	if r.procs == nil || r.running == nil {
		return nil
	}
	candidates, err := r.running.ListRunningTasks(ctx, r.threshold, r.silentPager.after())
	if err != nil {
		return err
	}
	advancePager(&r.silentPager, candidates)
	for _, c := range candidates {
		if c.Heartbeated || !IsPodLostCandidate(c, r.threshold, now) {
			continue
		}
		alive, perr := r.procs.AttemptProcessAlive(ctx, c.DagRunID, c.TaskID, c.TryNumber)
		if perr != nil {
			r.logger.Warn("agent-lost: process liveness of a never-heartbeated task unknown; deferring",
				"ti", c.TaskInstanceID, "run", c.DagRunID, "task", c.TaskID, "try", c.TryNumber, "error", perr)
			r.record("agent_lost_never_heartbeated_process_query_error")
			continue
		}
		if alive {
			r.record("agent_lost_never_heartbeated_process_alive")
			continue
		}
		r.reapNeverHeartbeated(ctx, c, now)
	}
	return nil
}

// reapNeverHeartbeated fails one never-heartbeated TI whose agent and task
// group are both dead, through the same guarded write and log marker as a
// silent agent.
func (r *agentLostReaper) reapNeverHeartbeated(ctx context.Context, c PodLostCandidate, now time.Time) {
	if !gateOpen(r.gate, ctx) {
		r.record("agent_lost_gate_skip")
		return
	}
	applied, err := r.store.MarkTaskAgentLost(ctx, c.TaskInstanceID, c.TryNumber, c.AttemptEpoch)
	if err != nil {
		r.logger.Error("marking never-heartbeated task agent-lost",
			"ti", c.TaskInstanceID, "run", c.DagRunID, "dag", c.DagID, "task", c.TaskID, "error", err)
		r.record("agent_lost_error")
		return
	}
	if !applied {
		r.record("agent_lost_noop")
		return
	}
	r.logger.Warn("task agent died before its first heartbeat; failing as agent_lost",
		"ti", c.TaskInstanceID, "run", c.DagRunID, "dag", c.DagID, "task", c.TaskID, "running_since", c.RunningSince)
	r.record("agent_lost_never_heartbeated")
	r.writeAgentLostMarker(AgentLostCandidate{
		TaskInstanceID: c.TaskInstanceID, TenantID: c.TenantID, DagRunID: c.DagRunID, DagID: c.DagID,
		TaskID: c.TaskID, TryNumber: c.TryNumber, AttemptEpoch: c.AttemptEpoch,
	}, now)
}

// reapOne fails one silent TI, writes its log marker and tears down its pod,
// re-checking the destructive gate immediately before each write. An attempt
// that went silent past the credential ceiling is failed for that reason, as a task
// failure, instead of as agent_lost (#1461); everything else about the reap,
// the gate, the attempt pin, the marker and the teardown, is the same.
func (r *agentLostReaper) reapOne(ctx context.Context, c AgentLostCandidate, now time.Time) {
	if !gateOpen(r.gate, ctx) {
		r.record("agent_lost_gate_skip")
		return
	}
	pastCeiling := OutlivedCredentialCeiling(c, r.ceiling)
	mark := r.store.MarkTaskAgentLost
	if pastCeiling {
		mark = r.store.MarkTaskCredentialCeiling
	}
	applied, ferr := mark(ctx, c.TaskInstanceID, c.TryNumber, c.AttemptEpoch)
	if ferr != nil {
		r.logger.Error("marking task agent-lost",
			"ti", c.TaskInstanceID, "run", c.DagRunID, "dag", c.DagID, "task", c.TaskID, "error", ferr)
		r.record("agent_lost_error")
		return
	}
	if !applied {
		// A late terminal report transitioned the TI between our list and our
		// write (WHERE state='running' matched 0 rows). It is no longer ours
		// to reap — do not log a false reap or delete a pod for a settled TI.
		r.record("agent_lost_noop")
		return
	}
	if pastCeiling {
		r.logger.Warn("task agent silent after the attempt outlived auth.max_attempt_credential_lifetime; failing as credential_ceiling",
			"ti", c.TaskInstanceID, "run", c.DagRunID, "dag", c.DagID, "task", c.TaskID,
			"started", c.StartedAt, "last_heartbeat", c.LastHeartbeat, "ceiling", r.ceiling)
		r.record("agent_lost_credential_ceiling")
		r.writeMarker(c, now, fmt.Sprintf(
			"killed: credential_ceiling (attempt running since %s outlived auth.max_attempt_credential_lifetime %s; last heartbeat %s)",
			c.StartedAt.UTC().Format(time.RFC3339), r.ceiling, c.LastHeartbeat.UTC().Format(time.RFC3339)))
	} else {
		r.logger.Warn("task agent silent past threshold; failing as agent_lost",
			"ti", c.TaskInstanceID, "run", c.DagRunID, "dag", c.DagID, "task", c.TaskID,
			"last_heartbeat", c.LastHeartbeat)
		r.record("agent_lost")
		// Append a final marker to the attempt's log BEFORE deleting the pod, so a
		// killed task's log ends with the reason instead of a silent truncation
		// (#861); the log stream stops the moment the pod is gone.
		r.writeAgentLostMarker(c, now)
	}
	// The TI is now durably failed; delete its pod so a partitioned-but-alive
	// container stops (#474). Pinned to (run, task, try, epoch) so a newer
	// pod is never touched. Only reached after the DB mark, so we never delete
	// a pod for a TI we did not settle. Best-effort: a delete error is logged.
	//
	// This reaper reads no pod presence at all — it fires on heartbeat staleness
	// alone at a 90s threshold, and a task that finished and stopped
	// heartbeating is precisely its candidate. The evidence guard is therefore in
	// the teardown, not here: DeleteTaskPod skips a pod in a terminal phase and
	// leaves its outcome record to the reconciler (#928).
	if r.pods == nil {
		return
	}
	if !gateOpen(r.gate, ctx) {
		r.record("agent_lost_teardown_gate_skip")
		return
	}
	td, derr := r.pods.DeleteTaskPod(ctx, c.attempt())
	recordPreserved(r.record, "agent_lost_terminal_pod_preserved", td)
	if derr != nil {
		r.logger.Error("deleting agent-lost task pod",
			"ti", c.TaskInstanceID, "run", c.DagRunID, "task", c.TaskID, "try", c.TryNumber, "error", derr)
		r.record("agent_lost_pod_delete_error")
	}
}

// writeAgentLostMarker appends one terminal line to the reaped attempt's log
// stream so the user tailing it sees why it stopped instead of a truncation
// (#861). Best-effort: a nil sink or an open/write error never blocks the reap —
// the DB state and server slog remain the source of truth.
func (r *agentLostReaper) writeAgentLostMarker(c AgentLostCandidate, now time.Time) {
	msg := fmt.Sprintf("killed: agent_lost (last heartbeat %s, silent past %s threshold)", c.LastHeartbeat.UTC().Format(time.RFC3339), r.threshold)
	if c.LastHeartbeat.IsZero() {
		msg = fmt.Sprintf("killed: agent_lost (no heartbeat ever, agent and task processes gone, running past %s threshold)", r.threshold)
	}
	r.writeMarker(c, now, msg)
}

// writeMarker appends msg as the reaped attempt's final system log line.
// Best-effort, like writeAgentLostMarker: a nil sink or a write error never
// blocks the reap.
func (r *agentLostReaper) writeMarker(c AgentLostCandidate, now time.Time, msg string) {
	ref := logs.Ref{
		TenantID: c.TenantID, DagID: c.DagID, RunID: c.DagRunID, TaskID: c.TaskID,
		TryNumber: c.TryNumber, AttemptEpoch: c.AttemptEpoch,
	}
	if err := appendKilledMarker(r.sink, ref, now, msg); err != nil {
		r.record("agent_lost_log_marker_error")
	}
}

// appendKilledMarker appends msg as the final system line of the attempt ref
// names, so a log the reaper cut short ends with the reason instead of a
// silent truncation (#861). A nil sink is a no-op. The caller meters an error
// and carries on: the DB state and server slog remain the source of truth.
func appendKilledMarker(sink logSink, ref logs.Ref, now time.Time, msg string) error {
	if sink == nil {
		return nil
	}
	return sink.AppendEvent(ref, logs.Event{
		Time:    now,
		Level:   "error",
		Stream:  "system",
		Message: msg,
	})
}

func (r *agentLostReaper) record(decision string) {
	if r.recorder != nil {
		r.recorder.RecordSchedulerDecision(decision)
	}
}
