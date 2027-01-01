package scheduler

import (
	"fmt"
	"hash/fnv"
	"math"
	"time"

	"github.com/dexadata/dexaflow/internal/domain"
)

// PlannedTransition is a decided state change for a task instance within a run.
type PlannedTransition struct {
	TaskID string
	To     domain.TaskState
	// Decision is set on the success of a task the scheduler settles itself
	// with a branch decision, a latest_only (#2348) or time_branch (#2349)
	// task. The decision is written with the success in one guarded write.
	Decision *domain.BranchDecision
}

// PlanRun computes the task transitions for one dag run. It first handles
// retries: a failed task with retry budget moves to up_for_retry, and an
// up_for_retry task resets (none, try_number+1), then plans the rest off the
// resulting effective states: none -> scheduled (or skipped / upstream_failed
// per the trigger rule) and scheduled -> queued. A failed task that can still
// recover: app-retriable, or infra-failed with re-place budget left (even while
// parked in its re-place backoff): is treated as still active, so downstream
// tasks wait rather than seeing a failure; a downstream is condemned to
// upstream_failed only once its upstream is terminally failed. The result is
// deterministic: identical inputs yield identical output.
func PlanRun(run RunState) []PlannedTransition {
	out, _ := planRun(run)
	return out
}

// PoolWait is a scheduled task of more than one slot held only by its pool
// this tick: it passed its dispatch backoff and its DAG's max_active_tasks,
// and did not fit the pool's free slots (ADR 0066 §4). The scheduler tracks how
// long each has waited to decide when a pool is reserved.
type PoolWait struct {
	TaskID string
	Pool   string // budget key, PoolKey(tenant, pool)
	Slots  int
}

// undispatchedScheduled plans a scheduled task of a type the scheduler settles
// itself. A replica of an older release may have scheduled it during a rolling
// upgrade: a latest_only (#2348) or time_branch (#2349) task is settled here
// and a time_wait task waits here (#2345), none is dispatched.
func undispatchedScheduled(run RunState, g *TaskGraph, s int, t domain.TaskSpec) (PlannedTransition, bool) {
	if settled, ok := settleDecidedTransition(run, g, s); ok {
		return settled, true
	}
	if t.Type == domain.TaskTypeTimeWait {
		return PlannedTransition{TaskID: t.TaskID, To: domain.TaskStateDeferred}, true
	}
	return PlannedTransition{}, false
}

// planRun is PlanRun that also returns the tasks held only by their pool.
func planRun(run RunState) ([]PlannedTransition, []PoolWait) {
	g := run.taskGraph()
	n := len(run.Tasks)
	// Per-task rows are addressed by the graph's slot, not by task_id, so the
	// planner pays one States lookup per task instead of rebuilding three maps
	// per run. stored is the persisted state; effective folds pending retries in
	// so downstream planning sees a retriable failure as active rather than
	// terminal.
	rows := make([]domain.TaskState, 2*n)
	stored, effective := rows[:n:n], rows[n:]
	for i, t := range run.Tasks {
		if g.slot[i] == i {
			stored[i] = run.States[t.TaskID]
		}
	}
	copy(effective, stored)
	decided := make([]bool, n)
	out := make([]PlannedTransition, 0, n)

	out = planRetryTransitions(run, g, stored, effective, decided, out)

	// Admission gates (ADR 0053): a scheduled task promotes to queued only if it
	// clears BOTH the per-run max_active_tasks gate (Stage 1) and, on the Pro
	// path, the cross-DAG named-pool slot gate (Stage 3). headroom is the
	// remaining max_active_tasks budget this tick (math.MaxInt when unset, so that
	// gate is a no-op); promoted tracks what we spend against it. poolPromoted
	// tracks the slots promoted per pool this call (ADR 0066: a task takes its
	// pool_slots) so several ready tasks in one pool cannot together overshoot
	// the pool's free slots. Both gates only ever leave
	// a task parked (scheduled), the same "downstream waits" discipline the retry
	// and reschedule rails use.
	headroom := admissionHeadroom(run)
	promoted := 0
	var poolPromoted map[string]int
	var waits []PoolWait
	var upstreamStates []domain.TaskState
	// The branch filter (ADR 0064 D2) runs before the trigger rules: a none
	// task a branch parent did not follow is skipped whatever its rule.
	skips := branchSkips(run, g, effective)
	for i, t := range run.Tasks {
		s := g.slot[i]
		if decided[s] {
			continue
		}
		switch effective[s] {
		case domain.TaskStateNone:
			upstreamStates = g.upstreamStates(run, s, effective, upstreamStates[:0])
			if to, ok := decideNone(t, skips.has(s), upstreamStates); ok && pastAllows(&run, &run.Tasks[i], to) {
				out = append(out, settleWithoutDispatch(run, g, s, PlannedTransition{TaskID: t.TaskID, To: withoutDispatch(t, to)}))
			}
		case domain.TaskStateScheduled:
			if tr, ok := undispatchedScheduled(run, g, s, t); ok {
				out = append(out, tr)
				continue
			}
			// A previous dispatch may have failed; hold off re-dispatch until the
			// backoff elapses (ADR 0031 Amendment A), mirroring the reschedule gate.
			if !readyToDispatch(run, t.TaskID) {
				continue
			}
			if promoted >= headroom {
				continue // run at max_active_tasks: park until one of its tasks frees a slot.
			}
			if !taskCapAllows(run, t) {
				// At max_active_tis_per_dag: park before the pool gate, so a task
				// held by its own cap never ages into a pool reservation.
				continue
			}
			pk := poolKeyFor(run, t)
			slots := t.EffectivePoolSlots()
			if admit, wait := poolGate(run, pk, t.TaskID, slots, poolPromoted); !admit {
				if wait {
					waits = append(waits, PoolWait{TaskID: t.TaskID, Pool: pk, Slots: slots})
				}
				continue // park until the pool can take it.
			}
			out = append(out, PlannedTransition{TaskID: t.TaskID, To: domain.TaskStateQueued})
			promoted++
			poolPromoted = spendPoolSlots(poolPromoted, pk, slots)
		default:
			// queued/running/terminal/up_for_retry: nothing to plan here.
		}
	}
	return out, waits
}

// poolGate decides the pool gate for a task of slots slots (ADR 0053 Stage 3,
// ADR 0066): admit when it fits the pool's free slots and the pool is not
// reserved for another task. When it is held, wait reports whether it is
// waiting on capacity, which only a task of more than one slot that does not
// fit is. A size-1 task cannot be starved by smaller ones, and a task held
// only by a reservation would fit, so neither may age into a reservation:
// with no size set anywhere no pool is ever reserved and admission is exactly
// the unweighted one.
func poolGate(run RunState, poolKey, taskID string, slots int, promotedByPool map[string]int) (admit, wait bool) {
	fits := poolHasSlot(run, poolKey, slots, promotedByPool)
	if fits && !reservedForOther(run, poolKey, taskID) {
		return true, false
	}
	return false, !fits && slots > 1
}

// PoolReservation names the task a pool is reserved for (ADR 0066 §4).
type PoolReservation struct {
	RunID  string
	TaskID string
}

// reservedForOther reports whether the task's pool is reserved for a different
// task. A pool with no positive budget is unlimited and never held.
func reservedForOther(run RunState, poolKey, taskID string) bool {
	if poolKey == "" || run.PoolBudgets[poolKey] <= 0 {
		return false
	}
	r, ok := run.PoolReservations[poolKey]
	return ok && (r.RunID != run.RunID || r.TaskID != taskID)
}

// upstreamStates appends the effective state of each upstream of slot s to buf.
// An upstream outside the task list has no row, so its state comes from the
// run's stored states, which is what the map-keyed planner read for it.
func (g *TaskGraph) upstreamStates(run RunState, s int, effective, buf []domain.TaskState) []domain.TaskState {
	for j, p := range g.upstream[s] {
		if p >= 0 {
			buf = append(buf, effective[p])
		} else {
			buf = append(buf, run.States[g.upstreamIDs[s][j]])
		}
	}
	return buf
}

// defaultPoolName is the implicit pool a task with no declared pool draws from,
// so the pool gate is always well-defined (ADR 0053: "a task with no pool uses
// an implicit default pool"). Mirrors domain.DefaultPoolName.
const defaultPoolName = "default_pool"

// PoolKey composes the cross-DAG admission-budget key for a (tenant, pool) pair.
// Pools are tenant-scoped, so a pool name is only meaningful within its tenant;
// the key namespaces the pool budget and occupancy maps by tenant. The NUL
// separator cannot occur in a tenant UUID or an Airflow pool name, so the join is
// unambiguous. The scheduler store builds its budget map with the same key.
func PoolKey(tenant, pool string) string {
	return tenant + "\x00" + pool
}

// resolvePool maps an unset task pool to the implicit default pool.
func resolvePool(pool string) string {
	if pool == "" {
		return defaultPoolName
	}
	return pool
}

// poolKeyFor returns the admission-budget key for a task's pool, or "" when the
// named-pool gate is disabled (Lite / non-Pro). Returning "" makes poolHasSlot a
// no-op, so planning on the Lite path is byte-identical to the
// max_active_tasks-only path.
func poolKeyFor(run RunState, t domain.TaskSpec) string {
	if !run.PoolsEnabled {
		return ""
	}
	return effectivePoolKey(run.TenantID, t.Pool, run.PoolBudgets, run.ConfineUndefinedPools)
}

// effectivePoolKey is the budget key a task's pool is charged to: its declared
// pool, or default_pool when it declares none. With confine set, a pool the
// tenant has not defined (absent from budgets) is charged to default_pool too,
// so naming an unknown pool is not a way around the default budget.
func effectivePoolKey(tenantID, pool string, budgets map[string]int, confine bool) string {
	key := PoolKey(tenantID, resolvePool(pool))
	if confine {
		if _, defined := budgets[key]; !defined {
			return PoolKey(tenantID, defaultPoolName)
		}
	}
	return key
}

// poolHasSlot reports whether a task taking slots slots fits its pool this
// tick: its cross-DAG active occupancy (PoolActive) plus what this run already
// promoted into the pool this call (promotedByPool) plus the task's own slots
// must not exceed the pool's cap (ADR 0066). Occupancy and promotions are
// counted in slots, not tasks. A disabled gate (key ""), or a pool with a
// non-positive or absent budget (unset/undefined), is unlimited: fail open,
// never deadlock a DAG on a misconfigured pool.
func poolHasSlot(run RunState, poolKey string, slots int, promotedByPool map[string]int) bool {
	if poolKey == "" {
		return true
	}
	budget := run.PoolBudgets[poolKey]
	if budget <= 0 {
		return true
	}
	return run.PoolActive[poolKey]+promotedByPool[poolKey]+slots <= budget
}

// taskCapAllows reports whether a task with max_active_tis_per_dag (#2428)
// has room: its instances queued or running across the DAG's runs, this
// tick's earlier admissions included, are under the cap. A task without the
// cap always has room. One run holds one instance of a task, so a run never
// promotes the same task twice in one call and needs no count of its own.
func taskCapAllows(run RunState, t domain.TaskSpec) bool {
	return t.MaxActiveTisPerDag <= 0 || run.DagTaskActive[t.TaskID] < t.MaxActiveTisPerDag
}

// admissionHeadroom returns how many more of this run's scheduled tasks PlanRun
// may promote to queued this tick under the max_active_tasks cap, which is per
// DAG run as in Airflow 3 (ADR 0053 Stage 1, #2427). A non-positive cap means
// unlimited: the gate is a no-op, so an unset DAG (and all of Lite, which never
// sets the field) plans as before; math.MaxInt is the "unbounded" sentinel the
// promotion loop compares against. Otherwise it is the cap minus the run's
// already-active (queued+running) task instances, floored at zero (never
// negative, so a run over its cap simply admits nothing rather than wrapping).
func admissionHeadroom(run RunState) int {
	if run.MaxActiveTasks <= 0 {
		return math.MaxInt
	}
	if headroom := run.MaxActiveTasks - run.ActiveTaskCount; headroom > 0 {
		return headroom
	}
	return 0
}

// planRetryTransitions handles the retry/reschedule rail: a failed task with
// budget moves to up_for_retry; an up_for_retry or up_for_reschedule task resets
// to none once its cooldown/poke time elapses. It records the effective state and
// marks each handled task decided so the main loop leaves it alone, and appends
// the transitions to emit to out. Rows are addressed by the graph's slot.
func planRetryTransitions(run RunState, g *TaskGraph, stored, effective []domain.TaskState, decided []bool, out []PlannedTransition) []PlannedTransition {
	for i, t := range run.Tasks {
		s := g.slot[i]
		switch stored[s] {
		case domain.TaskStateFailed:
			switch {
			case run.InfraFailed[t.TaskID]:
				// Infra fault (agent/pod/dispatch lost): re-place the task WITHOUT
				// consuming its retry budget: an infrastructure failure is not the
				// user's task failing (ADR 0051 Phase 1). Bounded by a separate
				// infra-attempt limit so a poison placement can't loop forever;
				// exhausted → terminal (no fallback to the app-retry budget). The
				// store bumps infra_attempts (not try_number) when applying failed→none.
				//
				// The effective state downstream planning sees is decoupled from the
				// transition emitted this tick. A re-placeable task is ACTIVE for its
				// downstream from the moment it is re-placeable: not only once its
				// backoff elapses: mirroring the app-retry branch below. Otherwise a
				// downstream would be persisted upstream_failed (terminal; nothing
				// reverts it) during the backoff, condemning the run even though the
				// upstream goes on to re-run and succeed. A downstream may only see
				// `failed` once the upstream is terminally failed (budget exhausted).
				//
				// A mark the reconciler has not confirmed yet is only a guess
				// (ADR 0052 amendment): hold the task active, whatever its
				// budget, until confirmation or the liveness valve.
				if awaitingInfraConfirmation(run, t.TaskID) {
					effective[s] = domain.TaskStateUpForRetry
					decided[s] = true
					continue
				}
				if infraReplaceable(run, t.TaskID) {
					effective[s] = domain.TaskStateUpForRetry
					if readyToInfraReplace(run, t.TaskID) {
						out = append(out, PlannedTransition{TaskID: t.TaskID, To: domain.TaskStateNone})
						effective[s] = domain.TaskStateNone
					}
				}
				decided[s] = true
			case retriable(run, t.TaskID):
				out = append(out, PlannedTransition{TaskID: t.TaskID, To: domain.TaskStateUpForRetry})
				effective[s] = domain.TaskStateUpForRetry
				decided[s] = true
			}
		case domain.TaskStateUpForRetry:
			if !readyToRetry(run, t.TaskID) {
				decided[s] = true
				continue
			}
			out = append(out, PlannedTransition{TaskID: t.TaskID, To: domain.TaskStateNone})
			effective[s] = domain.TaskStateNone
			decided[s] = true
		case domain.TaskStateUpForReschedule:
			// Re-dispatch once reschedule_at passes, WITHOUT consuming retry budget
			// (reschedule is not a failure); until then keep it parked so downstream
			// waits. Mirrors the up_for_retry rail, gated on reschedule_at (#380).
			if !readyToReschedule(run, t.TaskID) {
				decided[s] = true
				continue
			}
			out = append(out, PlannedTransition{TaskID: t.TaskID, To: domain.TaskStateNone})
			effective[s] = domain.TaskStateNone
			decided[s] = true
		default:
			// none/scheduled/queued/running/terminal: no retry decision here.
		}
	}
	return out
}

// retriable reports whether a failed task still has retry budget (the current
// try number is below its max). Absent budget data it is false, so tasks fail
// terminally by default.
func retriable(run RunState, taskID string) bool {
	return run.Tries[taskID] < run.MaxTries[taskID]
}

// readyToRetry reports whether the cooldown window from the user's declared
// retry_delay_seconds (grown by retry_exponential_backoff, #2454) has elapsed
// since the task ended. The check honors the "absent data falls back to
// immediate retry" convention so legacy callers (tests, in-flight DAGs
// predating issue #201) keep working unchanged.
//
// Returns true when:
//   - the delay is 0 (no cooldown declared), OR
//   - the task's EndedAt is not recorded (can't compute, retry immediately), OR
//   - run.Now is zero (no clock provided: test seam preserves old behavior), OR
//   - run.Now >= EndedAt + delay (cooldown has elapsed)
func readyToRetry(run RunState, taskID string) bool {
	delay := RetryDelay(run, taskID)
	if delay <= 0 {
		return true
	}
	ended := run.EndedAt[taskID]
	if ended == nil {
		return true
	}
	if run.Now.IsZero() {
		return true
	}
	return !run.Now.Before(ended.Add(delay))
}

// MaxRetryDelay is the ceiling of a backoff delay whatever the multiplier and
// the try, Airflow's [core] max_task_retry_delay default (one day).
const MaxRetryDelay = 24 * time.Hour

// RetryDelay is how long a task waits in up_for_retry after its failed try,
// computed as Airflow 3 does (TaskInstance.next_retry_datetime, #2454).
//
// Without a backoff multiplier (0, 1 or unset) it is retry_delay_seconds. With
// one, the floor is retry_delay times multiplier to the power of the failed
// try minus one, at least one second; the delay is that floor plus a
// deterministic jitter below it, so tasks that failed together do not all come
// back in the same tick. It is capped by MaxRetryDelay, then by the task's
// max_retry_delay. As in Airflow, max_retry_delay applies only with a
// multiplier.
func RetryDelay(run RunState, taskID string) time.Duration {
	base := run.RetryDelaySeconds[taskID]
	m := run.RetryBackoff[taskID]
	if m <= 0 || m == 1 {
		return time.Duration(max(base, 0)) * time.Second
	}
	try := max(run.Tries[taskID], 1)
	limit := MaxRetryDelay.Seconds()
	floor := math.Ceil(float64(base) * math.Pow(m, float64(try-1)))
	if math.IsInf(floor, 0) || math.IsNaN(floor) || floor > limit {
		floor = limit
	}
	minBackoff := max(int64(floor), 1)
	secs := min(minBackoff+retryJitter(run, taskID, try, minBackoff), int64(limit))
	delay := time.Duration(secs) * time.Second
	if c := run.MaxRetryDelaySeconds[taskID]; c > 0 {
		delay = min(delay, time.Duration(c)*time.Second)
	}
	return delay
}

// retryJitter is a value in [0, n) fixed by the task instance and its try, so
// every scheduler tick (and every replica) computes the same retry time.
func retryJitter(run RunState, taskID string, try int, n int64) int64 {
	key := fmt.Sprintf("%s#%s#%s#%d", run.DagID, taskID, run.LogicalDate, try)
	// FNV-1a, 64 bit: what hash/fnv computes, without its error-returning Write.
	h := uint64(14695981039346656037)
	for i := range len(key) {
		h ^= uint64(key[i])
		h *= 1099511628211
	}
	return int64(h % uint64(n)) //nolint:gosec // n is a positive int64, so the remainder fits
}

// readyToDispatch reports whether a `scheduled` task may be dispatched now: true
// unless a prior synchronous dispatch failure set next_dispatch_at in the future.
// Honors the "absent data / zero clock falls back to immediate" convention
// (mirroring readyToReschedule), so the common case (never failed) and tests that
// do not populate NextDispatchAt/Now dispatch immediately.
func readyToDispatch(run RunState, taskID string) bool {
	at := run.NextDispatchAt[taskID]
	if at == nil {
		return true
	}
	if run.Now.IsZero() {
		return true
	}
	return !run.Now.Before(*at)
}

// readyToReschedule reports whether a task parked in up_for_reschedule may be
// re-dispatched: true when reschedule_at has passed. It honors the "absent data /
// zero clock falls back to immediate" convention (mirroring readyToRetry) so tests
// and callers that don't populate RescheduleAt/Now keep the simplest behavior.
//
// Returns true when:
//   - the task has no recorded reschedule_at (re-dispatch now), OR
//   - run.Now is zero (no clock provided: test seam), OR
//   - run.Now >= reschedule_at.
func readyToReschedule(run RunState, taskID string) bool {
	at := run.RescheduleAt[taskID]
	if at == nil {
		return true
	}
	if run.Now.IsZero() {
		return true
	}
	return !run.Now.Before(*at)
}

// decideNone is decideStart behind the branch filter: a task a branch parent
// did not follow is skipped whatever its trigger rule.
func decideNone(t domain.TaskSpec, branchSkipped bool, upstreamStates []domain.TaskState) (domain.TaskState, bool) {
	if branchSkipped {
		return domain.TaskStateSkipped, true
	}
	return decideStart(t, upstreamStates)
}

// pastAllows reports whether a none task may take the state its trigger rule
// decided: only a start waits for depends_on_past (#2350), a skip or
// upstream_failed does not. Kept small so it inlines into the planner loop.
func pastAllows(run *RunState, t *domain.TaskSpec, to domain.TaskState) bool {
	return to != domain.TaskStateScheduled || !t.WaitsOnPast() || pastAllowsStart(run, t)
}

func decideStart(t domain.TaskSpec, upstreamStates []domain.TaskState) (domain.TaskState, bool) {
	switch EvaluateTriggerRule(triggerRuleOf(t), upstreamStates) {
	case DecisionSchedule:
		return domain.TaskStateScheduled, true
	case DecisionSkip:
		return domain.TaskStateSkipped, true
	case DecisionUpstreamFailed:
		return domain.TaskStateUpstreamFailed, true
	default:
		return "", false
	}
}

func triggerRuleOf(t domain.TaskSpec) domain.TriggerRule {
	if t.TriggerRule == "" {
		return domain.TriggerRuleAllSuccess
	}
	return t.TriggerRule
}

// infraReplaceable reports whether a failed task is an infra fault (agent/pod/
// dispatch lost) still within its re-place budget: one the scheduler will
// return to 'none' rather than leave terminal (ADR 0051 Phase 1). Such a task is
// NOT terminal for run finalization, mirroring how a retriable failed task keeps
// the run active until the retry resolves.
func infraReplaceable(run RunState, taskID string) bool {
	return run.InfraFailed[taskID] && run.InfraAttempts[taskID] < infraMaxAttempts
}

// awaitingInfraConfirmation reports whether an infra-failed task's mark is
// still provisional (the pod reconciler has not confirmed it) and the liveness
// valve has not opened: less than InfraConfirmMaxWait has passed since the
// mark's ended_at (ADR 0052 amendment, part 2). Such a task is active for the
// planner. Absent ended_at or a zero clock opens the valve, following the
// "absent data falls back to today's behavior" convention of every gate here.
func awaitingInfraConfirmation(run RunState, taskID string) bool {
	if !run.InfraFailed[taskID] || !run.InfraProvisional[taskID] {
		return false
	}
	ended := run.EndedAt[taskID]
	if ended == nil || run.Now.IsZero() {
		return false
	}
	return run.Now.Before(ended.Add(InfraConfirmMaxWait))
}

// infraReplaceJitterWindow spreads sibling infra re-placements across this window
// so N tasks reaped in one tick (a control-plane restart marking the whole run
// agent_lost) do not all re-dispatch simultaneously. 2× the heartbeat interval:
// enough to de-synchronize the herd without materially delaying recovery.
const infraReplaceJitterWindow = 30 * time.Second

// readyToInfraReplace gates the infra re-placement (failed→none) behind the same
// exponential backoff as a synchronous dispatch failure, keyed on the
// infra-attempt count and measured from the reap's ended_at, plus a deterministic
// per-task jitter (#859). Without it, a mass infra fault re-dispatches every
// sibling on the next tick: a thundering herd of pod create/delete against the
// kube-apiserver from the just-recovered scheduler, which re-throttles it. Honors
// the "absent ended_at / zero clock → immediate" convention (mirroring
// readyToRetry) so the never-failed common case and tests are unaffected.
func readyToInfraReplace(run RunState, taskID string) bool {
	ended := run.EndedAt[taskID]
	if ended == nil {
		return true
	}
	if run.Now.IsZero() {
		return true
	}
	delay := dispatchBackoff(run.InfraAttempts[taskID]+1) + infraReplaceJitter(run.RunID, taskID)
	return !run.Now.Before(ended.Add(delay))
}

// infraReplaceJitter returns a stable per-(run,task) offset in
// [0, infraReplaceJitterWindow). Deterministic (FNV-1a over the key, no rand) so
// the planner stays reproducible and unit-testable; distinct across sibling
// task_ids so they spread rather than fire together.
func infraReplaceJitter(runID, taskID string) time.Duration {
	h := fnv.New64a()
	_, _ = h.Write([]byte(runID + "\x00" + taskID))
	return time.Duration(h.Sum64() % uint64(infraReplaceJitterWindow))
}

// FinalizeRun reports the terminal dag-run state once every task is terminal.
// A failed task that still has retry budget (or an infra re-place budget) counts
// as non-terminal, so the run keeps running until it resolves. The boolean is
// false while any task is still non-terminal.
//
// The state follows the leaf tasks, those no other task depends on, as Airflow
// 3 decides it (dagrun.py, _tis_for_dagrun_state; #3097): a leaf that failed or
// is upstream_failed fails the run, and otherwise the run succeeded, even when
// a task in the middle failed and a leaf with all_done, one_failed or a join
// rule ran past it. A removed leaf is not counted. Before 0.7.0 any failed or
// upstream_failed task failed the run (ADR 0064 named the difference).
func FinalizeRun(run RunState) (domain.DagRunState, bool) {
	for _, t := range run.Tasks {
		st := run.States[t.TaskID]
		if st == domain.TaskStateFailed {
			// Infra faults route EXCLUSIVELY through the infra budget, matching
			// planRetryTransitions. They preserve try_number, so `retriable` would
			// wrongly keep the run alive after the infra budget is spent: the
			// planner never app-retries an InfraFailed task, so the run would hang.
			if run.InfraFailed[t.TaskID] {
				if awaitingInfraConfirmation(run, t.TaskID) || infraReplaceable(run, t.TaskID) {
					return "", false
				}
			} else if retriable(run, t.TaskID) {
				return "", false
			}
		}
		if !st.IsTerminal() {
			return "", false
		}
	}
	if leafFailed(run) {
		return domain.DagRunStateFailed, true
	}
	return domain.DagRunStateSuccess, true
}

// leafFailed reports whether a leaf task of run, one no other task of it
// depends on, ended failed or upstream_failed.
func leafFailed(run RunState) bool {
	upstream := make(map[string]struct{}, len(run.Tasks))
	for _, t := range run.Tasks {
		for _, dep := range t.DependsOn {
			upstream[dep] = struct{}{}
		}
	}
	for _, t := range run.Tasks {
		if _, isUpstream := upstream[t.TaskID]; isUpstream {
			continue
		}
		if st := run.States[t.TaskID]; st == domain.TaskStateFailed || st == domain.TaskStateUpstreamFailed {
			return true
		}
	}
	return false
}

// withoutDispatch turns the scheduled of a task the scheduler evaluates itself
// into deferred: an external wait, a time wait or a run trigger is never
// dispatched (ADR 0103).
func withoutDispatch(t domain.TaskSpec, to domain.TaskState) domain.TaskState {
	if to == domain.TaskStateScheduled && (t.Type == domain.TaskTypeExternalWait || t.Type == domain.TaskTypeTimeWait || t.Type == domain.TaskTypeTriggerDagRun) {
		return domain.TaskStateDeferred
	}
	return to
}

// spendPoolSlots records slots promoted into pool pk this call, so the next
// ready task in the same pool sees them spent. An empty pk (no named pool)
// spends nothing.
func spendPoolSlots(promoted map[string]int, pk string, slots int) map[string]int {
	if pk == "" {
		return promoted
	}
	if promoted == nil {
		promoted = map[string]int{}
	}
	promoted[pk] += slots
	return promoted
}
