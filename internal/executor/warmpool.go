package executor

import (
	"context"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"time"
)

// WarmPodInfo identifies one existing warm-worker pod and the dag_version it
// serves (read from its labels). The reconciler counts these per version.
//
// Terminal marks a warm pod that has reached a terminal phase (Succeeded or
// Failed). Warm pods are RestartPolicy:Never and the agent has no reconnect, so
// a crashed/drained/finished worker lingers as a terminal pod that can never
// serve again. The reconciler must NOT count terminal pods toward the target
// (or a dead worker never gets replaced) and always reaps them.
// TenantID is the tenant that owns the dag_version this pod serves, read from the
// pod's leoflow.io/tenant-id label (M4). The reconciler counts a tenant's live
// pods by it — including pods of a draining/inactive version, which are absent
// from the active targets — so the per-tenant cap sees the tenant's whole warm
// footprint. A pre-label pod (rolling upgrade) carries "" here; the reconciler
// attributes it via its version when resolvable and NEVER deletes it for the cap.
type WarmPodInfo struct {
	Name         string
	DagVersionID string
	Terminal     bool
	// Deleting marks a pod with a deletion timestamp: it can never take an
	// attempt, so it is not idle, and it is not deleted again (#1622).
	Deleting bool
	// FailedOnStart marks a Failed pod whose worker never ran, or ran less than
	// warmStartGrace: a start failure, which backs the version's creates off
	// (#1622).
	FailedOnStart bool
	TenantID      string
	// TerminationReason is the warm-worker container's terminated reason as the
	// kubelet reported it (for example OOMKilled), or "" while it runs. The
	// warm-worker-lost reaper names an OOM kill from it (#1218).
	TerminationReason string

	// Waiting says why a pod that has not started its worker waits (#1622).
	Waiting WarmWaitReason

	// The start state (#1622), in Unix seconds so the fleet the tick copies
	// stays small. CreatedUnix is the pod's creation time and StartedUnix when
	// its worker container started running (0 while it has not). A pod that
	// has not started is stuck, deleted and replaced instead of counting as
	// idle forever, once it is warmFailingDeadline old while it waits on a
	// failure (an image it cannot pull, a bad container config), or
	// warmStartDeadline old otherwise. A CreatedUnix of 0 means the age is
	// unknown and the pod is never judged stuck.
	CreatedUnix int64
	StartedUnix int64
}

// WarmWaitReason is why a warm pod has not started its worker, reduced to the
// cases the start deadline tells apart (#1622).
type WarmWaitReason uint8

// The wait reasons. WarmWaitFailing covers the waits the kubelet does not get
// out of alone (ErrImagePull, ImagePullBackOff, InvalidImageName,
// CreateContainerConfigError, CreateContainerError).
const (
	WarmWaitNone WarmWaitReason = iota
	WarmWaitStarting
	WarmWaitUnschedulable
	WarmWaitFailing
)

// String names the reason for the log.
func (w WarmWaitReason) String() string {
	switch w {
	case WarmWaitStarting:
		return "Starting"
	case WarmWaitUnschedulable:
		return "Unschedulable"
	case WarmWaitFailing:
		return "ImageOrConfigError"
	default:
		return "StartTimeout"
	}
}

// Start deadline and backoff (#1622).
const (
	// warmStartDeadline is how long a warm pod may take to start its worker
	// before it is deleted and replaced. It covers a node the autoscaler adds
	// and a multi-gigabyte image pulled on it.
	warmStartDeadline = 20 * time.Minute
	// warmFailingDeadline is the shorter wait for a pod whose container waits
	// on an error the kubelet only retries (ImagePullBackOff and the like).
	warmFailingDeadline = 5 * time.Minute
	// warmStartGrace is how long a worker must run before its exit is no
	// longer a start failure, and before a running worker clears the backoff.
	warmStartGrace = time.Minute
	// warmStartBackoffBase and warmStartBackoffMax bound the wait before the
	// next create of a version whose workers keep failing to start: 30 s,
	// doubled per consecutive failure, at most 10 min.
	warmStartBackoffBase = 30 * time.Second
	warmStartBackoffMax  = 10 * time.Minute
)

// warmStartBackoff is the wait after n consecutive start failures (n >= 1).
func warmStartBackoff(n int) time.Duration {
	d := warmStartBackoffBase
	for i := 1; i < n; i++ {
		d *= 2
		if d >= warmStartBackoffMax {
			return warmStartBackoffMax
		}
	}
	return d
}

// warmStartState is one version's run of consecutive start failures.
type warmStartState struct {
	failures int
	last     time.Time
	until    time.Time
	noted    bool
	// pods are the pods already counted, so a pod a lagging cache shows
	// again is not counted twice.
	pods map[string]bool
}

// stuck reports whether a live pod has not started its worker within
// warmStartDeadline.
func (p *WarmPodInfo) stuck(now time.Time) bool {
	if p.Terminal || p.Deleting || p.StartedUnix != 0 || p.CreatedUnix == 0 {
		return false
	}
	deadline := warmStartDeadline
	if p.Waiting == WarmWaitFailing {
		deadline = warmFailingDeadline
	}
	return now.Unix()-p.CreatedUnix > int64(deadline/time.Second)
}

// canServe reports whether a live, non-busy pod is an idle worker: not being
// deleted and not stuck before its worker started.
func (p *WarmPodInfo) canServe(now time.Time) bool {
	return !p.Terminal && !p.Deleting && !p.stuck(now)
}

// healthy reports whether a live pod's worker has run for warmStartGrace.
func (p *WarmPodInfo) healthy(now time.Time) bool {
	return !p.Terminal && !p.Deleting && p.StartedUnix != 0 && now.Unix()-p.StartedUnix >= int64(warmStartGrace/time.Second)
}

// WarmPodClient is the cluster side of warm-pool reconciliation: list the warm
// fleet, create a new warm worker for a target (which mints the bootstrap token,
// builds the pod via BuildWarmPod, and Creates it — the auth/config-aware half,
// wired in main.go), delete one by name, and manage the per-dag-version GC-anchor
// ConfigMap (ADR 0058 D11). Kept as a narrow seam so the reconciler is unit-tested
// with a fake and the executor imports neither auth nor config. KubernetesWarmPods
// is the production implementation.
//
// EnsureWarmAnchor creates (idempotently) the version's anchor ConfigMap and
// returns its UID; every warm pod created for the version is stamped with an
// ownerReference to it, so on control-plane loss / namespace teardown the pods are
// cascade-GC'd. CreateWarmPod threads that anchor name+UID onto the pod. The
// reconciler ensures the anchor before any create and deletes it (DeleteWarmAnchor)
// ONLY once the version has fully drained to zero live pods — so the cascade is
// always a no-op and never kills a live attempt.
type WarmPodClient interface {
	ListWarmPods(ctx context.Context) ([]WarmPodInfo, error)
	// CreateWarmPod returns the created pod's name, which keys the event-driven
	// refill's create expectation.
	CreateWarmPod(ctx context.Context, t WarmTarget, anchorName, anchorUID string) (podName string, err error)
	DeleteWarmPod(ctx context.Context, name string) error
	EnsureWarmAnchor(ctx context.Context, dagVersionID string) (uid string, err error)
	DeleteWarmAnchor(ctx context.Context, dagVersionID string) error
	// ListWarmAnchors returns the dag_version of every GC anchor in the
	// namespace, so the reconciler can delete the anchor of an inactive version
	// that never had a pod (every create refused), which the drain never visits.
	ListWarmAnchors(ctx context.Context) ([]string, error)
}

// WarmPoolReconciler maintains the IDLE warm-worker buffer per active dag_version
// (ADR 0058 N1b2b + N1d-b, model A2). Each tick it reads the active targets, the
// existing warm fleet, and the busy set (pods serving a running attempt), then per
// version partitions the live pods into BUSY and IDLE and:
//   - CREATEs enough workers to restore EffectiveMinIdle IDLE workers, capped by
//     MaxPoolSize (the total ceiling) — so the pool grows past min_idle under load
//     and never exceeds the cap;
//   - DELETEs only EXCESS IDLE workers (idle over the target), never a busy one, so
//     a scale-down or a drain never kills an in-flight attempt (review M1). Each
//     delete re-reads the busy set first, and every delete of the tick runs before
//     any create, so a worker that takes an attempt during the tick is kept;
//   - reaps terminal pods unconditionally (H1);
//   - drains a no-longer-active version (target 0) down to its idle workers +
//     terminal pods, LEAVING busy workers to finish (they are deleted a later tick
//     once idle).
//
// It is leader-gated (run on a gated ticker, like the pod reconciler) so at
// replicaCount>1 only the leader mutates the fleet. Idempotent (it reconciles to
// the idle target, so re-running converges), panic-safe and per-version isolated
// (one bad dag_version never blocks the others), and O(active versions) per tick.
// It is only constructed and started when warm pools are enabled; with them off
// the reconciler never runs, every warm pool stays empty, and dispatch is
// byte-for-byte today's dedicated pod-per-task.
//
// The busy set is a hard safety input: without it every worker looks idle and a
// busy worker could be deleted, so a nil busy source or a busy-list error aborts
// the tick with zero mutations (do-no-harm).
//
// GC anchor (D11): before creating any pod for a version the reconciler ensures a
// per-dag-version anchor ConfigMap and stamps every warm pod with an ownerReference
// to it, so on control-plane loss / namespace teardown the fleet is cascade-GC'd.
// The anchor is create-only during a version's active life and deleted only once an
// inactive version has fully drained to zero pods (the footgun guard in Reconcile),
// so the cascade never kills a live attempt.
type WarmPoolReconciler struct {
	targets WarmTargetSource
	pods    WarmPodClient
	busy    BusyWarmWorkerSource
	logger  *slog.Logger
	rec     DecisionRecorder
	// maxWarmPodsPerTenant is the operator's per-tenant aggregate cap (M4,
	// execution.max_warm_pods_per_tenant): the total warm pods one tenant may hold
	// across all its dag_versions. <= 0 means "no tenant cap" — the reconciler skips
	// all tenant accounting and behaves byte-for-byte as the pre-M4 per-version
	// reconciler (this is what the pre-M4 unit tests exercise). In production it is
	// always >= 1 (boot validation), so the tenant budget always applies.
	maxWarmPodsPerTenant int

	// cache, when set (execution.warm_pool_event_refill), replaces the per-tick
	// LIST with the WarmPodInformer's view, and createParallelism bounds the
	// creates a tick issues at once. Nil keeps the live LIST and serial creates.
	cache             WarmPodCache
	createParallelism int
	// fleetFromCache records whether this tick's fleet came from the cache, so
	// the pending-create hold and the tenant count apply only to a cached view (a
	// live LIST already holds every create that returned). lastLiveList and now
	// pace the periodic live LIST that checks the cache (warmCacheLiveListInterval).
	fleetFromCache bool
	lastLiveList   time.Time
	now            func() time.Time
	// liveNames are the pods the last live LIST returned. Until the cache holds
	// (or saw deleted) every one of them it is behind the cluster, and the
	// reconciler keeps reading live: a cache that lost its watch must not drive
	// creates once the create expectations that covered it have expired.
	liveNames []string

	// lastTargets and draining are what the previous tick saw, kept only to log
	// and meter each prewarm start and each drain once (ADR 0082) rather than
	// on every tick. They steer no decision: a new leader starts with them
	// empty and logs the pools it finds once more.
	lastTargets map[string]bool
	draining    map[string]bool
	// noteNow, spareTargets and spareDraining are the sets notePoolChanges
	// fills for the tick, cleared and reused so a steady tick allocates none
	// (#1906): spareTargets and spareDraining swap with lastTargets and
	// draining at the end of each tick. prewarmRoom is boundPrewarm's
	// per-tenant room, reused the same way. They are scratch only, and safe
	// because one goroutine runs Reconcile.
	noteNow       map[string]bool
	spareTargets  map[string]bool
	spareDraining map[string]bool
	prewarmRoom   map[string]int
	// rationed is, per tenant, the prewarm versions the previous tick gave
	// less than their declared floor (boundPrewarm), joined, so a ration is
	// logged and metered when it changes rather than on every tick.
	rationed map[string]string
	// starts holds the versions whose workers failed to start, with the time
	// before which no new worker is created for them (#1622). Nil until the
	// first failure, so a healthy fleet allocates nothing for it.
	starts map[string]*warmStartState
}

// warmCacheLiveListInterval is how often a reconcile on the cached fleet reads it
// live instead, so a cache that silently lost pods cannot keep driving creates:
// at most one extra LIST per interval, about one in ten 30s ticks.
const warmCacheLiveListInterval = 5 * time.Minute

// WarmPodCache is the reconciler's cached read of the warm fleet (the
// WarmPodInformer), plus create expectations keyed by the created pod's name: a
// create the cache has not observed yet holds back further creates for its
// version and counts toward its tenant's budget, so a lagging cache cannot push a
// pool past its target, MaxPoolSize or MaxWarmPodsPerTenant.
type WarmPodCache interface {
	CachedWarmPods() ([]WarmPodInfo, bool)
	// BeginCreate is called before a create is issued, EndCreate after it with
	// the created pod's name, or "" when the create failed.
	BeginCreate(t WarmTarget)
	EndCreate(t WarmTarget, podName string)
	CreatesPending(dagVersionID string) bool
	PendingCreatesByTenant() map[string]int
	// ExpectationExpired reports, once, that an expectation timed out without
	// its pod being observed: the cache may be missing pods.
	ExpectationExpired() bool
	// Covers reports whether the cache holds, or saw deleted, every named pod:
	// false means it is behind the last live LIST and must not be trusted.
	Covers(podNames []string) bool
}

// SetCache switches the reconciler to the cached fleet view and parallel
// creates bounded by parallelism (values below 1 mean 1). The cascading anchor
// delete is still confirmed with a live LIST.
func (r *WarmPoolReconciler) SetCache(c WarmPodCache, parallelism int) {
	r.cache = c
	r.createParallelism = max(parallelism, 1)
	r.lastLiveList = r.now()
}

// listFleet reads the warm fleet from the synced cache when there is one, else
// live. fromCache tells the caller the view may lag the cluster. The cache is
// bypassed for one live LIST when an expectation expired unobserved (the cache
// missed a pod it should have seen) and every warmCacheLiveListInterval, so a
// stale cache cannot cause unbounded creates.
func (r *WarmPoolReconciler) listFleet(ctx context.Context) (pods []WarmPodInfo, fromCache bool, err error) {
	if r.cache != nil {
		if cached, synced := r.cache.CachedWarmPods(); synced {
			expired := r.cache.ExpectationExpired()
			switch {
			case expired || r.now().Sub(r.lastLiveList) >= warmCacheLiveListInterval:
				r.record("warm_pool_cache_live_check")
			case !r.cache.Covers(r.liveNames):
				// Still behind the last live LIST: keep reading live until it
				// catches up, or it would create pods that already exist.
				r.record("warm_pool_cache_behind")
			default:
				return cached, true, nil
			}
		}
	}
	pods, err = r.pods.ListWarmPods(ctx)
	if err == nil && r.cache != nil {
		r.lastLiveList = r.now()
		r.liveNames = r.liveNames[:0]
		for _, p := range pods {
			r.liveNames = append(r.liveNames, p.Name)
		}
	}
	return pods, false, err
}

// anchorDrainedLive confirms with a live LIST that no pod of dagVersionID
// remains before its anchor is deleted. The delete cascades to every pod still
// referencing the anchor, so a cached "drained" reading never authorizes it.
func (r *WarmPoolReconciler) anchorDrainedLive(ctx context.Context, dagVersionID string) bool {
	live, err := r.pods.ListWarmPods(ctx)
	if err != nil {
		r.logger.ErrorContext(ctx, "confirming a drained warm version live failed; keeping its anchor", "dag_version", dagVersionID, "error", err)
		r.record("warm_pool_anchor_confirm_error")
		return false
	}
	for _, p := range live {
		if p.DagVersionID == dagVersionID {
			return false
		}
	}
	return true
}

// NewWarmPoolReconciler builds a reconciler over the given target source, pod
// client, and busy-worker source. busy is REQUIRED: it classifies each live pod as
// busy or idle so scale-down never kills an in-flight attempt (ADR 0058 N1d-b M1);
// without it every worker would look idle and a busy worker could be deleted, so a
// nil busy source (or a busy-list error at tick time) makes the tick do nothing —
// do-no-harm. maxWarmPodsPerTenant is the per-tenant aggregate cap (M4); <= 0
// disables tenant accounting (pre-M4 per-version behavior). logger and rec
// (metrics) are optional — a nil logger falls back to the default and a nil rec
// skips metering.
func NewWarmPoolReconciler(targets WarmTargetSource, pods WarmPodClient, busy BusyWarmWorkerSource, maxWarmPodsPerTenant int, logger *slog.Logger, rec DecisionRecorder) *WarmPoolReconciler {
	if logger == nil {
		logger = slog.Default()
	}
	return &WarmPoolReconciler{targets: targets, pods: pods, busy: busy, maxWarmPodsPerTenant: maxWarmPodsPerTenant, logger: logger, rec: rec, now: time.Now}
}

// Reconcile brings the warm fleet in line with the active targets for one tick. It
// returns an error only when it could not read the world (the target source or the
// pod list failed) so the ticker logs it and retries next tick without acting on a
// bad view; per-version and per-pod failures are logged/metered and isolated, and
// never abort the sweep.
func (r *WarmPoolReconciler) Reconcile(ctx context.Context) error {
	targets, err := r.targets.ActiveWarmTargets(ctx)
	if err != nil {
		return err
	}
	existing, fromCache, err := r.listFleet(ctx)
	if err != nil {
		return err
	}
	r.fleetFromCache = fromCache

	// Read the busy set at the start of the tick. This is the safety input: it
	// tells the reconciler which live workers are serving a running attempt so
	// scale-down and drain delete only IDLE workers (ADR 0058 N1d-b M1). It plans
	// the tick; each delete re-reads it right before it is issued (#1601). Without it every worker
	// looks idle and a busy worker could be deleted mid-attempt, so a nil source or
	// a store error here ABORTS the tick with zero creates/deletes (do-no-harm):
	// log, meter, and return so the ticker retries next tick on a good view.
	if r.busy == nil {
		r.logger.ErrorContext(ctx, "warm-pool reconcile skipped: no busy-worker source wired; cannot classify workers, taking no action")
		r.record("warm_pool_busy_source_missing")
		return nil
	}
	busy, err := r.busy.ListBusyWarmWorkerPods(ctx)
	if err != nil {
		r.logger.ErrorContext(ctx, "warm-pool reconcile aborted: listing busy warm workers failed; taking no action this tick to avoid deleting a busy worker", "error", err)
		r.record("warm_pool_busy_list_error")
		return nil
	}
	// After the reads that can abort the tick, so an aborted tick notes no
	// ration.
	targets = r.boundPrewarm(ctx, targets)

	// Group the existing fleet by the dag_version each worker serves.
	byVersion := groupByVersion(existing, len(targets))

	// Ration each active version's create allowance under the per-tenant aggregate
	// cap (M4): reserve every version's promised idle floor, then ration the tenant's
	// remaining budget across its versions. allow[dagVersionID] is the max NEW warm
	// pods this version may create this tick under the tenant budget; nil means no
	// tenant cap is configured (pre-M4 per-version behavior — every version gets its
	// full idle shortfall). The cap is enforced by capping creates only; deletes
	// (excess idle + terminal) are untouched, so a busy worker is never killed to
	// honor the cap.
	allow := r.createAllowances(ctx, targets, existing, busy)

	// Reconcile every active version to its target, then drain any version that is
	// present in the fleet but no longer active (its target is implicitly 0). A
	// draining version has target 0, so it never creates — its allowance is moot; it
	// still counts against its tenant's live budget (its pods carry the tenant label
	// and were summed into tenant_live above).
	//
	// Every delete of the tick runs before any create (#1601). Creates are paced
	// by the client's rate limiter, so on a large tick they take minutes; a delete
	// queued behind them would act on a busy set read long before. Each delete
	// also re-reads the busy set right before it is issued (deleteIdleWarmPod).
	active := make(map[string]bool, len(targets))
	var creates []warmCreate
	r.notePoolChanges(ctx, targets, byVersion)
	for _, t := range targets {
		active[t.DagVersionID] = true
		// An ACTIVE version's anchor is create-only during its life: the create
		// phase below ensures it before creating, and it is NEVER deleted here, so
		// a scale-down (deleting idle excess) can never trigger the cascade. The
		// remaining-pod count is irrelevant for an active version and deliberately
		// ignored.
		if _, n := r.reconcileVersion(ctx, t, byVersion[t.DagVersionID], busy, allowanceFor(allow, t.DagVersionID)); n > 0 {
			creates = append(creates, warmCreate{target: t, n: n})
		}
	}
	for dagVersionID, have := range byVersion {
		if active[dagVersionID] {
			continue
		}
		remaining, _ := r.reconcileVersion(ctx, WarmTarget{DagVersionID: dagVersionID, EffectiveMinIdle: 0}, have, busy, unlimitedAllowance)
		r.clearStartFailures(dagVersionID) // a draining version creates nothing
		// DELETE FOOTGUN GUARD (ADR 0058 D11). The anchor's ownerReference makes
		// deleting it CASCADE-delete every pod that still references it. So the anchor
		// is deleted ONLY when, in THIS tick, the version is INACTIVE (not in
		// ActiveWarmTargets, drained with target 0) AND the drain above left ZERO live
		// pods referencing it (remaining == 0 — busy workers, un-reaped idle, and
		// failed deletes all keep it > 0). At zero pods the cascade is a no-op, so it
		// can NEVER kill a live (busy OR idle) warm attempt. The anchor's normal role
		// is create-only; this delete is bookkeeping to stop the anchor leaking once
		// its version is gone — the cascade itself is the BACKSTOP for external
		// teardown (namespace delete / uninstall), never for scale-down.
		if remaining == 0 && (!fromCache || r.anchorDrainedLive(ctx, dagVersionID)) {
			r.deleteWarmAnchor(ctx, dagVersionID)
		}
	}
	r.sweepOrphanAnchors(ctx, active, byVersion)
	for _, c := range creates {
		r.createForVersion(ctx, c.target, c.n)
	}
	return nil
}

// groupByVersion groups the fleet by the dag_version each worker serves,
// keeping list order within a version. Every group is a window of one backing
// array, capped so an append to it can never reach the next group, so the
// grouping allocates the same whether a version holds 2 workers or 200
// (#1906). versionsHint sizes the maps.
func groupByVersion(existing []WarmPodInfo, versionsHint int) map[string][]WarmPodInfo {
	counts := make(map[string]int, versionsHint)
	for _, p := range existing {
		counts[p.DagVersionID]++
	}
	backing := make([]WarmPodInfo, len(existing))
	byVersion := make(map[string][]WarmPodInfo, len(counts))
	next := 0
	for _, p := range existing {
		group, ok := byVersion[p.DagVersionID]
		if !ok {
			n := counts[p.DagVersionID]
			group = backing[next : next : next+n]
			next += n
		}
		byVersion[p.DagVersionID] = append(group, p)
	}
	return byVersion
}

// resetSet returns m emptied for reuse, or a new set when m is nil.
func resetSet(m map[string]bool, hint int) map[string]bool {
	if m == nil {
		return make(map[string]bool, hint)
	}
	clear(m)
	return m
}

// notePoolChanges logs and meters, once each, a prewarm pool starting (a
// Prewarm target the previous tick did not have) and a pool starting to drain
// (a version with pods that is no longer a target), so an operator sees a
// deploy's pool switch in the logs and in dexaflow_scheduler_decisions_total
// (decision_type warm_pool_prewarm_started and warm_pool_drain_started, ADR
// 0082).
func (r *WarmPoolReconciler) notePoolChanges(ctx context.Context, targets []WarmTarget, byVersion map[string][]WarmPodInfo) {
	now := resetSet(r.noteNow, len(targets))
	r.noteNow = now
	// warmed holds the targets with an idle floor this tick: a prewarm target
	// rationed to nothing has not started, so its start is noted when it
	// gets a share.
	warmed := resetSet(r.spareTargets, len(targets))
	for _, t := range targets {
		now[t.DagVersionID] = true
		if t.EffectiveMinIdle > 0 {
			warmed[t.DagVersionID] = true
		}
		if t.Prewarm && t.EffectiveMinIdle > 0 && !r.lastTargets[t.DagVersionID] {
			r.logger.InfoContext(ctx, "prewarming the warm pool of a DAG's current version before its first run",
				"dag_version", t.DagVersionID, "tenant", t.TenantID, "min_idle_workers", t.EffectiveMinIdle, "max_pool_size", t.MaxPoolSize)
			r.record("warm_pool_prewarm_started")
		}
	}
	draining := resetSet(r.spareDraining, 0)
	for dagVersionID, have := range byVersion {
		if now[dagVersionID] {
			continue
		}
		draining[dagVersionID] = true
		if r.draining[dagVersionID] {
			continue
		}
		r.logger.InfoContext(ctx, "draining the warm pool of a version that is no longer kept (superseded, no active run, or no warm-eligible task): idle workers are deleted, busy ones finish their attempt first",
			"dag_version", dagVersionID, "pods", len(have))
		r.record("warm_pool_drain_started")
	}
	// The previous tick's sets become next tick's scratch.
	r.spareTargets, r.lastTargets = r.lastTargets, warmed
	r.spareDraining, r.draining = r.draining, draining
}

// warmCreate is one active version's planned creates for the tick, issued after
// every delete of the tick.
type warmCreate struct {
	target WarmTarget
	n      int
}

// createForVersion runs one version's planned creates, isolated behind a recover
// so a panic in one version's create path never takes down the other versions.
func (r *WarmPoolReconciler) createForVersion(ctx context.Context, t WarmTarget, n int) {
	defer func() {
		if p := recover(); p != nil {
			r.logger.ErrorContext(ctx, "warm-pool create panicked for a dag_version; other versions unaffected",
				"dag_version", t.DagVersionID, "panic", p)
			r.record("warm_pool_version_panic")
		}
	}()
	r.ensureAnchorAndCreate(ctx, t, n)
}

// sweepOrphanAnchors deletes the GC anchor of every dag_version that is neither
// active nor present in the warm pod list (#1500). ensureAnchorAndCreate creates
// the anchor before the pods, so a version whose creates were all refused (an
// admission policy on the task namespace, say) has an anchor and no pod; the
// drain above only visits versions with pods and would never delete it. No pod
// references such an anchor, so the cascade is a no-op, exactly as for a version
// drained to zero. A version that still has a pod is left to the drain and its
// footgun guard. When the fleet came from the warm-pod cache, the candidates are
// confirmed with one live LIST first. If the anchors cannot be listed, or the
// live confirm fails, it takes no action this tick (do-no-harm) and the next
// tick retries. It also deletes the anchor of a version the event-refill drain
// emptied while its last pod was still Terminating.
func (r *WarmPoolReconciler) sweepOrphanAnchors(ctx context.Context, active map[string]bool, byVersion map[string][]WarmPodInfo) {
	anchors, err := r.pods.ListWarmAnchors(ctx)
	if err != nil {
		r.logger.ErrorContext(ctx, "listing warm anchors failed; skipping the orphan anchor sweep this tick", "error", err)
		r.record("warm_pool_anchor_list_error")
		return
	}
	var orphans []string
	for _, dagVersionID := range anchors {
		if dagVersionID == "" || active[dagVersionID] {
			continue
		}
		if _, hasPods := byVersion[dagVersionID]; hasPods {
			continue
		}
		orphans = append(orphans, dagVersionID)
	}
	if len(orphans) == 0 {
		return
	}
	if r.fleetFromCache {
		// The delete cascades to every pod still owned by the anchor, so a
		// cached "no pod" never authorizes it: a cache that missed a busy pod
		// would kill its attempt. One live LIST confirms every candidate, as
		// anchorDrainedLive does for the drain.
		live, err := r.pods.ListWarmPods(ctx)
		if err != nil {
			r.logger.ErrorContext(ctx, "confirming orphan warm anchors live failed; keeping them this tick", "error", err)
			r.record("warm_pool_anchor_confirm_error")
			return
		}
		hasLive := make(map[string]bool, len(live))
		for _, p := range live {
			hasLive[p.DagVersionID] = true
		}
		kept := orphans[:0]
		for _, dv := range orphans {
			if !hasLive[dv] {
				kept = append(kept, dv)
			}
		}
		orphans = kept
	}
	for _, dagVersionID := range orphans {
		r.deleteWarmAnchor(ctx, dagVersionID)
	}
}

// unlimitedAllowance is the sentinel create allowance meaning "no per-tenant cap
// applies to this version" (either no cap is configured, or the version is
// draining and cannot create anyway). reconcileVersion treats a negative allowance
// as unbounded and falls back to the per-version floor/MaxPoolSize gate alone.
const unlimitedAllowance = -1

// allowanceFor reads a version's rationed create allowance. A nil map (no tenant
// cap configured) yields unlimited, preserving the pre-M4 per-version behavior.
func allowanceFor(allow map[string]int, dagVersionID string) int {
	if allow == nil {
		return unlimitedAllowance
	}
	return allow[dagVersionID]
}

// createAllowances computes, per active dag_version, the maximum number of NEW
// warm pods it may create this tick under the per-tenant aggregate cap (M4). It
// returns nil when no cap is configured (maxWarmPodsPerTenant <= 0), so the caller
// falls back to the unbounded pre-M4 per-version behavior.
//
// The algorithm is RESERVE-then-RATION per tenant, tuned so the cap never starves
// a legitimate tenant and never has to delete a busy worker:
//
//   - min_idle is SACRED. The tenant's effective budget is
//     max(max_warm_pods_per_tenant, Σ EffectiveMinIdle over its ACTIVE versions).
//     A prewarm-only target's floor was already lowered to its share of the cap
//     (boundPrewarm), so only the floors of versions with an active run can
//     raise the budget.
//     If the promised floors already exceed the cap it is a misconfiguration, not a
//     reason to starve work: the budget is raised to the floor sum so every floor
//     is still creatable, and warm_pool_tenant_cap_below_min_idle_sum is logged +
//     metered loudly so an operator fixes the config.
//   - tenant_live is the count of the tenant's LIVE (non-terminal) warm pods across
//     the whole listed fleet, grouped by the tenant label — so it includes pods of a
//     draining/inactive version (absent from the active targets). A pre-label pod
//     ("" tenant) is attributed via its version→tenant mapping when resolvable
//     (metered warm_pool_untenanted_pod) and otherwise left uncounted — it is never
//     deleted for the cap.
//   - headroom = budget − tenant_live. It is rationed across the tenant's active
//     versions still short of their idle floor, in a STABLE order (versions with
//     an active run first, then prewarm targets, each kind by DagVersionID),
//     each taking min(idle shortfall, its own MaxPoolSize headroom, remaining
//     headroom). The idle workers a rationed prewarm target keeps above its share
//     (retiringPrewarmIdle) are not charged against the versions with an active
//     run: their headroom counts those workers back in, so the cap is exceeded by
//     them until they retire with the worker idle TTL (ADR 0082 D7). Prewarm
//     targets get no such credit and never create past the cap, so a prewarm
//     share also waits for those workers to retire. Because the budget already
//     covers Σ floors, every floor of a version with an active run is granted
//     unless busy pods, or the idle pods of a draining version in the tick they
//     are deleted, have consumed the budget; in that case the cap holds by
//     refusing to create, never by deleting the busy workers (they are reaped
//     on a later tick once idle).
func (r *WarmPoolReconciler) createAllowances(ctx context.Context, targets []WarmTarget, existing []WarmPodInfo, busy map[string]bool) map[string]int {
	if r.maxWarmPodsPerTenant <= 0 {
		return nil
	}

	// Active versions: their owning tenant, the per-tenant floor sum, and the set of
	// versions to ration across.
	versionTenant := make(map[string]string, len(targets))
	tenantFloors := make(map[string]int)
	tenantVersions := make(map[string][]WarmTarget)
	for _, t := range targets {
		versionTenant[t.DagVersionID] = t.TenantID
		tenantFloors[t.TenantID] += t.EffectiveMinIdle
		tenantVersions[t.TenantID] = append(tenantVersions[t.TenantID], t)
	}

	stat, tenantLive := r.countLiveByTenant(existing, busy, versionTenant)
	retiring := retiringPrewarmIdle(targets, stat)

	// Reserve-then-ration per tenant: raise the budget to the promised floor sum,
	// then ration the tenant's remaining headroom across its versions.
	allow := make(map[string]int, len(targets))
	for tenant, versions := range tenantVersions {
		budget := r.tenantBudget(ctx, tenant, tenantFloors[tenant])
		r.rationTenant(ctx, versions, stat, budget-tenantLive[tenant], retiring[tenant], allow)
	}
	return allow
}

// retiringPrewarmIdle counts, per tenant, the idle workers of rationed
// prewarm targets above their share (boundPrewarm). trimIdle keeps them until
// they retire with the worker idle TTL, so they are live but no longer part
// of any floor; rationTenant does not charge them against the floors of
// versions with an active run (ADR 0082 D7).
func retiringPrewarmIdle(targets []WarmTarget, stat map[string]warmVerStat) map[string]int {
	retiring := make(map[string]int)
	for _, t := range targets {
		if t.Rationed {
			retiring[t.TenantID] += max(stat[t.DagVersionID].idle-t.EffectiveMinIdle, 0)
		}
	}
	return retiring
}

// warmVerStat is one dag_version's live-pod accounting for one tick: idle is the
// count of live non-busy workers, live is idle + busy (terminal pods excluded).
type warmVerStat struct{ idle, live int }

// countLiveByTenant classifies the listed fleet ONCE (no second query): per
// dag_version it counts live idle/total workers, and per tenant it counts live
// pods attributed by the tenant label. A pre-label pod ("" tenant) is attributed
// via its version→tenant mapping when resolvable (metered warm_pool_untenanted_pod)
// and otherwise left uncounted — it is never deleted for the cap either way.
func (r *WarmPoolReconciler) countLiveByTenant(existing []WarmPodInfo, busy map[string]bool, versionTenant map[string]string) (stat map[string]warmVerStat, tenantLive map[string]int) {
	stat = make(map[string]warmVerStat, len(versionTenant))
	tenantLive = make(map[string]int)
	now := r.now()
	for i := range existing {
		p := &existing[i]
		// A pod being deleted or stuck before its worker started is not
		// counted toward the pool or the tenant: on a lost node it can stay
		// Terminating for a long time, and counting it would block its own
		// replacement (#1622). A busy pod always counts.
		if p.Terminal || (!busy[p.Name] && !p.canServe(now)) {
			continue
		}
		s := stat[p.DagVersionID]
		s.live++
		if !busy[p.Name] {
			s.idle++
		}
		stat[p.DagVersionID] = s

		tenant := p.TenantID
		if tenant == "" {
			vt, ok := versionTenant[p.DagVersionID]
			if !ok || vt == "" {
				r.record("warm_pool_untenanted_pod")
				continue // unmappable: never counted, never deleted for the cap
			}
			r.record("warm_pool_untenanted_pod")
			tenant = vt
		}
		tenantLive[tenant]++
	}
	// Creates the cache has not observed yet are live pods it does not show.
	// Counting them, for every version of the tenant (a draining one included),
	// keeps another version from spending the same budget off a lagging cache.
	if r.cache != nil && r.fleetFromCache {
		for tenant, n := range r.cache.PendingCreatesByTenant() {
			tenantLive[tenant] += n
		}
	}
	return stat, tenantLive
}

// boundPrewarm keeps the prewarm-only targets (Prewarm: a DAG's current
// version with no active run, ADR 0082 D7) inside the per-tenant cap: their
// floors share what max_warm_pods_per_tenant leaves after the floors of the
// tenant's versions with an active run, and never raise the budget the way
// those do. Within a tenant the prewarm targets are served by DAG id (then
// version id), each taking min(its floor, what is left), so the same DAGs
// keep their pools on every tick. A target given less than its floor is
// marked rationed: it creates toward its share only, and its idle workers
// above the share are left to the worker idle TTL instead of being deleted
// (createAllowances does not charge them against the floors of versions with
// an active run).
// The rationed versions are noted per tenant (noteRationedPrewarm). With no
// cap (maxWarmPodsPerTenant <= 0), or when the cap covers the floors of
// every tenant's targets, the targets are returned unchanged and nothing is
// allocated (#1906).
func (r *WarmPoolReconciler) boundPrewarm(ctx context.Context, targets []WarmTarget) []WarmTarget {
	if r.maxWarmPodsPerTenant <= 0 {
		return targets
	}
	if r.prewarmFloorsFit(targets) {
		r.noteRationedPrewarm(ctx, nil)
		return targets
	}
	left := make(map[string]int)
	prewarm := make([]int, 0, len(targets))
	for i, t := range targets {
		if t.Prewarm {
			prewarm = append(prewarm, i)
			continue
		}
		left[t.TenantID] -= t.EffectiveMinIdle
	}
	out := append([]WarmTarget(nil), targets...)
	sort.SliceStable(prewarm, func(a, b int) bool {
		ta, tb := out[prewarm[a]], out[prewarm[b]]
		if ta.DagID != tb.DagID {
			return ta.DagID < tb.DagID
		}
		return ta.DagVersionID < tb.DagVersionID
	})
	rationed := make(map[string][]string)
	for _, i := range prewarm {
		t := &out[i]
		share := max(r.maxWarmPodsPerTenant+left[t.TenantID], 0)
		if t.EffectiveMinIdle > share {
			rationed[t.TenantID] = append(rationed[t.TenantID], t.DagVersionID)
			t.EffectiveMinIdle, t.Rationed = share, true
		}
		left[t.TenantID] -= t.EffectiveMinIdle
	}
	r.noteRationedPrewarm(ctx, rationed)
	return out
}

// prewarmFloorsFit reports whether, in every tenant with a prewarm target,
// the floors of all the tenant's targets fit in maxWarmPodsPerTenant. Then
// each prewarm target's share covers its floor and boundPrewarm rations
// none, whatever their order.
func (r *WarmPoolReconciler) prewarmFloorsFit(targets []WarmTarget) bool {
	if r.prewarmRoom == nil {
		r.prewarmRoom = make(map[string]int)
	}
	room := r.prewarmRoom
	clear(room)
	for _, t := range targets {
		room[t.TenantID] += t.EffectiveMinIdle
	}
	for _, t := range targets {
		if t.Prewarm && room[t.TenantID] > r.maxWarmPodsPerTenant {
			return false
		}
	}
	return true
}

// maxLoggedRationed bounds the versions one ration log line lists.
const maxLoggedRationed = 10

// noteRationedPrewarm logs and meters (warm_pool_prewarm_rationed), per
// tenant, the prewarm versions given less than their declared floor, only
// when a tenant's set differs from the previous tick's, and logs when a
// tenant's set empties. A line lists at most maxLoggedRationed versions and
// how many more there are.
func (r *WarmPoolReconciler) noteRationedPrewarm(ctx context.Context, rationed map[string][]string) {
	if len(rationed) == 0 && len(r.rationed) == 0 {
		return // nothing rationed now or before: nothing to note
	}
	now := make(map[string]string, len(rationed))
	tenants := make([]string, 0, len(rationed))
	for tenant, versions := range rationed {
		now[tenant] = strings.Join(versions, ",")
		tenants = append(tenants, tenant)
	}
	sort.Strings(tenants)
	for _, tenant := range tenants {
		if r.rationed[tenant] == now[tenant] {
			continue
		}
		versions := rationed[tenant]
		shown := versions[:min(len(versions), maxLoggedRationed)]
		r.logger.WarnContext(ctx, "warm-pool per-tenant cap cannot cover the min_idle_workers of every prewarmed DAG; the DAGs first by id keep their pools, these versions get fewer idle workers until a run needs them (raise execution.max_warm_pods_per_tenant or lower the DAGs' min_idle_workers)",
			"tenant", tenant, "max_warm_pods_per_tenant", r.maxWarmPodsPerTenant, "dag_versions", shown, "more", len(versions)-len(shown))
		r.record("warm_pool_prewarm_rationed")
	}
	for tenant := range r.rationed {
		if _, ok := now[tenant]; !ok {
			r.logger.InfoContext(ctx, "warm-pool per-tenant cap covers every prewarmed DAG again", "tenant", tenant)
		}
	}
	r.rationed = now
}

// tenantBudget is the tenant's effective aggregate budget: the operator's cap,
// raised to the promised idle-floor sum when the floors exceed the cap so no
// promised buffer is starved (a misconfiguration, logged + metered loudly).
func (r *WarmPoolReconciler) tenantBudget(ctx context.Context, tenant string, floorSum int) int {
	if floorSum <= r.maxWarmPodsPerTenant {
		return r.maxWarmPodsPerTenant
	}
	r.logger.WarnContext(ctx, "warm-pool per-tenant cap is below the tenant's promised idle-floor sum; honoring the floors and raising the effective budget so no promised idle buffer is starved (fix execution.max_warm_pods_per_tenant or the DAGs' min_idle_workers)",
		"tenant", tenant, "max_warm_pods_per_tenant", r.maxWarmPodsPerTenant, "min_idle_sum", floorSum)
	r.record("warm_pool_tenant_cap_below_min_idle_sum")
	return floorSum
}

// rationTenant distributes a tenant's create headroom across its versions in a
// stable order, writing each version's create allowance into allow: the
// versions with an active run first, then the prewarm targets, each kind by
// DagVersionID. A prewarm floor is an anticipation and takes only what the cap
// leaves (ADR 0082 D7), so when busy pods have consumed part of the budget the
// run floors take the rest before any prewarm target, whatever their ids
// (#1905). Each version takes min(idle shortfall to its floor, its own MaxPoolSize
// headroom, remaining tenant headroom). A version with an active run also
// counts the retiring idle workers of rationed prewarm targets
// (retiringPrewarmIdle) as headroom, so those workers never hold back its
// floor and the cap is exceeded by them until they retire
// (noteRunFloorOverRetiring records each such grant); a prewarm target does
// not, so it never creates past the cap. Because the budget already covers
// the floor sum, every floor of a version with an active run is granted
// unless busy pods, or the idle pods of a draining version in the tick they
// are deleted, have consumed the budget; then the cap holds by granting
// less, never by deleting, and the floor is granted on a later tick.
func (r *WarmPoolReconciler) rationTenant(ctx context.Context, versions []WarmTarget, stat map[string]warmVerStat, headroom, retiring int, allow map[string]int) {
	runHeadroom := headroom + retiring
	sort.Slice(versions, func(i, j int) bool {
		if versions[i].Prewarm != versions[j].Prewarm {
			return !versions[i].Prewarm
		}
		return versions[i].DagVersionID < versions[j].DagVersionID
	})
	for _, t := range versions {
		s := stat[t.DagVersionID]
		maxPool := t.MaxPoolSize
		if maxPool < t.EffectiveMinIdle {
			maxPool = t.EffectiveMinIdle
		}
		want := t.EffectiveMinIdle - s.idle // idle shortfall to the floor
		if poolHeadroom := maxPool - s.live; poolHeadroom < want {
			want = poolHeadroom
		}
		if want < 0 {
			want = 0
		}
		avail := headroom
		if !t.Prewarm {
			avail = runHeadroom
		}
		grant := min(want, max(avail, 0))
		if over := grant - max(headroom, 0); over > 0 {
			r.noteRunFloorOverRetiring(ctx, t, over)
		}
		allow[t.DagVersionID] = grant
		headroom -= grant
		runHeadroom -= grant
	}
}

// noteRunFloorOverRetiring logs and meters
// (warm_pool_run_floor_over_retiring_prewarm) a version with an active run
// granted over creates past the tenant cap because rationed prewarm pools
// hold idle workers that retire with the worker idle TTL. It is noted on
// each tick that grants such creates, so an operator sees why the tenant
// holds more warm pods than max_warm_pods_per_tenant.
func (r *WarmPoolReconciler) noteRunFloorOverRetiring(ctx context.Context, t WarmTarget, over int) {
	r.logger.InfoContext(ctx, "warm-pool creating a run's idle floor past the per-tenant cap while prewarmed pools above their share retire with the worker idle TTL",
		"tenant", t.TenantID, "dag_version", t.DagVersionID, "max_warm_pods_per_tenant", r.maxWarmPodsPerTenant, "over_cap", over)
	r.record("warm_pool_run_floor_over_retiring_prewarm")
}

// reconcileVersion brings one dag_version's IDLE warm-worker buffer to its target
// under model A2 (ADR 0058 N1d-b), isolated behind a recover so a panic in one
// version's create/delete path never takes down the whole sweep. busy is the
// tick's live busy set (pod names serving a running attempt).
//
// The unit here is IDLE workers, not total workers: EffectiveMinIdle is how many
// idle workers to keep ready and MaxPoolSize is the total ceiling. So the pool
// grows past min_idle under load (busy workers do not consume the idle buffer) and
// never exceeds the ceiling, and scale-down/drain deletes only IDLE workers so an
// in-flight attempt is never killed (M1).
//
// createAllowance is the per-tenant cap's gate on NEW pods this tick (M4): the
// version creates min(idle shortfall, MaxPoolSize headroom, createAllowance). A
// negative allowance (unlimitedAllowance) means no tenant cap applies, so the
// create is bounded by the per-version floor/MaxPoolSize gate alone — the pre-M4
// behavior. The allowance gates CREATES only; the terminal reap and the
// excess-idle delete are unchanged, so the cap never deletes a busy worker.
//
// It issues this version's deletes and returns the number of workers to create;
// the caller creates them after every version's deletes (#1601).
func (r *WarmPoolReconciler) reconcileVersion(ctx context.Context, t WarmTarget, have []WarmPodInfo, busy map[string]bool, createAllowance int) (remaining, create int) {
	defer func() {
		if p := recover(); p != nil {
			r.logger.ErrorContext(ctx, "warm-pool reconcile panicked for a dag_version; other versions unaffected",
				"dag_version", t.DagVersionID, "panic", p)
			r.record("warm_pool_version_panic")
			// Conservative on panic: report every listed pod as still present so the
			// caller's footgun guard never deletes an anchor after a half-done drain.
			remaining = len(have)
			create = 0
		}
	}()

	// Reap every terminal warm pod first and keep only the live ones. Warm pods
	// are RestartPolicy:Never with no agent reconnect, so a Succeeded/Failed pod
	// is a dead worker: it can never serve again, must not count toward the
	// target (or a crashed/drained worker would never be replaced and the pool
	// would silently die), and must not leak. This runs regardless of target, so
	// the drain path (inactive version, target 0) reaps terminal pods too. Then
	// partition the live pods into BUSY (currently serving a running attempt) and
	// IDLE (the rest) — the reconciler only ever creates toward, or deletes from,
	// the IDLE set; busy workers are never touched (M1).
	//
	// `remaining` counts pods that STILL reference the version's anchor after this
	// tick's deletes (busy workers, kept idle, and any delete/reap that FAILED). The
	// caller uses it as the footgun guard: an inactive version's anchor is deleted
	// only when remaining == 0, so the cascade can never catch a live pod.
	//
	// The idle workers are counted here and listed only when some must be
	// trimmed, so a steady tick allocates nothing per version (#1906).
	//
	// A pod that is not ready to serve is not idle either (#1622): one being
	// deleted still references the anchor and is left to finish, and one that
	// has not started its worker within warmStartDeadline is deleted as a
	// start failure, so min_idle never looks satisfied by a pod that cannot
	// take an attempt.
	now := r.now()
	idle, busyCount, notLive := r.classifyWarmPods(ctx, t, have, busy, now)
	remaining += notLive
	remaining += busyCount // busy workers are never deleted this tick — they still reference the anchor
	live := busyCount + idle

	// Effective ceiling: the idle buffer must always be creatable, so never let the
	// ceiling fall below the idle target even if an operator (or a stale target)
	// hands us MaxPoolSize < EffectiveMinIdle. In practice MaxPoolSize >=
	// EffectiveMinIdle already (boot validation + upstream clamp), so this is a
	// defensive floor, not a normal path.
	maxPool := t.MaxPoolSize
	if maxPool < t.EffectiveMinIdle {
		maxPool = t.EffectiveMinIdle
	}

	switch {
	case idle < t.EffectiveMinIdle && live < maxPool:
		// Idle buffer is short AND the pool is below its total ceiling: create
		// enough to restore the buffer, but never past the ceiling OR the tenant's
		// rationed allowance. create = min(idle shortfall, headroom to the ceiling,
		// tenant allowance). Each create is isolated so one apiserver rejection does
		// not stop the rest of this version's workers.
		create = t.EffectiveMinIdle - idle
		if headroom := maxPool - live; headroom < create {
			create = headroom
		}
		if createAllowance >= 0 && create > createAllowance {
			create = createAllowance
		}
		if r.startBackingOff(ctx, t, now) {
			create = 0
		}
		remaining += idle // no idle deleted on the create path; every idle pod survives
	case idle > t.EffectiveMinIdle:
		remaining += r.trimIdle(ctx, t, idleWorkers(have, busy, idle, now))
	default:
		remaining += idle // steady state / at-ceiling: the idle workers survive
	}
	return remaining, create
}

// classifyWarmPods reaps the version's terminal and stuck pods and counts the
// rest: idle and busy workers, and notLive, the pods that still reference the
// anchor without being either (a failed reap, a pod being deleted).
func (r *WarmPoolReconciler) classifyWarmPods(ctx context.Context, t WarmTarget, have []WarmPodInfo, busy map[string]bool, now time.Time) (idle, busyCount, notLive int) {
	for _, p := range have {
		if p.Terminal && p.Deleting {
			// Already being deleted, by an earlier tick or a node going away:
			// deleting and counting it again would count one failure per tick.
			notLive++
			continue
		}
		if p.Terminal {
			if !r.deleteWarmPod(ctx, t, p, "deleting terminal warm worker") {
				notLive++ // reap failed: the pod still exists and references the anchor
			} else if p.FailedOnStart {
				r.noteStartFailure(ctx, t, p, now, p.TerminationReason)
			}
			continue
		}
		if r.starts != nil && p.healthy(now) {
			r.clearStartFailures(t.DagVersionID) // a busy worker proves the image too
		}
		if busy[p.Name] {
			busyCount++
			continue
		}
		if p.Deleting {
			notLive++
			continue
		}
		if p.stuck(now) {
			if !r.deleteWarmPod(ctx, t, p, "deleting a warm worker that did not start in time") {
				notLive++
			} else {
				r.noteStartFailure(ctx, t, p, now, p.Waiting.String())
			}
			continue
		}
		idle++
	}
	return idle, busyCount, notLive
}

// idleWorkers lists the idle workers of have, in order, by the rule the
// classifying pass counted them with; n is their count.
func idleWorkers(have []WarmPodInfo, busy map[string]bool, n int, now time.Time) []WarmPodInfo {
	idle := make([]WarmPodInfo, 0, n)
	for i := range have {
		p := have[i]
		if !busy[p.Name] && p.canServe(now) {
			idle = append(idle, p)
		}
	}
	return idle
}

// trimIdle handles a version with more idle workers than its target and
// returns how many of them still exist after this tick.
//
// A rationed prewarm target (boundPrewarm) above its share deletes nothing:
// its excess retires with the worker idle TTL, so a share that moves between
// ticks does not churn pods (ADR 0082 D7). Otherwise (over target, or the
// version is no longer active so the idle target is 0) it deletes the excess
// IDLE workers only. Busy workers are excluded from idle entirely, so a
// scale-down or a drain can never kill an in-flight attempt (M1): a busy
// worker is deleted only on a later tick, once it has gone idle. Deleting the
// tail is arbitrary but stable: every idle worker of a version is
// interchangeable.
func (r *WarmPoolReconciler) trimIdle(ctx context.Context, t WarmTarget, idle []WarmPodInfo) int {
	if t.Rationed {
		return len(idle)
	}
	remaining := t.EffectiveMinIdle // the idle workers kept within the target survive
	for _, p := range idle[t.EffectiveMinIdle:] {
		if !r.deleteIdleWarmPod(ctx, t, p) {
			remaining++ // kept or delete failed: the pod still exists and references the anchor
		}
	}
	return remaining
}

// deleteIdleWarmPod deletes a worker the tick classified idle, after re-reading
// the busy set right before the delete (#1601). The tick's busy set was read at
// its start, and deletes are paced by the client's rate limiter, so a worker can
// take an attempt (its binding lands) between that read and its delete. A worker
// busy now is kept; so is every worker when the busy set cannot be read
// (do-no-harm). It returns true iff the pod was deleted.
func (r *WarmPoolReconciler) deleteIdleWarmPod(ctx context.Context, t WarmTarget, p WarmPodInfo) bool {
	busy, err := r.busy.ListBusyWarmWorkerPods(ctx)
	if err != nil {
		r.logger.ErrorContext(ctx, "re-reading busy warm workers before a delete failed; keeping the worker",
			"dag_version", t.DagVersionID, "pod", p.Name, "error", err)
		r.record("warm_pool_busy_list_error")
		return false
	}
	if busy[p.Name] {
		r.record("warm_pool_delete_skipped_busy")
		return false
	}
	return r.deleteWarmPod(ctx, t, p, "deleting excess idle warm worker")
}

// ensureAnchorAndCreate creates `create` new warm workers for the version, after
// ensuring the version's GC anchor exists and learning its UID so every pod is
// stamped with an ownerReference to it (ADR 0058 D11). It is the ONLY place the
// reconciler creates the anchor — create-only during a version's active life. If
// the anchor cannot be ensured it skips ALL creates for this version this tick
// (do-no-harm: a missed create beats a warm pod with no GC owner) and lets other
// versions proceed. Each create is isolated so one apiserver rejection does not
// stop the rest of this version's workers.
func (r *WarmPoolReconciler) ensureAnchorAndCreate(ctx context.Context, t WarmTarget, create int) {
	if create <= 0 {
		return
	}
	if r.cache != nil && r.fleetFromCache && r.cache.CreatesPending(t.DagVersionID) {
		// Earlier creates are not in the cache yet; it would undercount this pool.
		// Their watch events re-trigger the reconcile once they land.
		r.record("warm_pool_create_held_pending")
		return
	}
	uid, err := r.pods.EnsureWarmAnchor(ctx, t.DagVersionID)
	if err != nil {
		r.logger.ErrorContext(ctx, "ensuring warm anchor; skipping creates for this dag_version this tick to avoid a warm pod with no GC owner",
			"dag_version", t.DagVersionID, "error", err)
		r.record("warm_pool_anchor_ensure_error")
		return
	}
	anchorName := warmAnchorName(t.DagVersionID)
	if r.cache == nil {
		for i := 0; i < create; i++ {
			_, _ = r.createOne(ctx, t, anchorName, uid)
		}
		return
	}
	// Event-driven refill: issue the creates concurrently, at most
	// createParallelism at once, so refilling N workers costs about one apiserver
	// round trip per batch instead of N in a row. Each raises its expectation
	// before the call and names its pod after it, so the cache's lag cannot cause
	// a duplicate on the next tick and only that pod's arrival clears it.
	sem := make(chan struct{}, r.createParallelism)
	var wg sync.WaitGroup
	for i := 0; i < create; i++ {
		sem <- struct{}{}
		wg.Add(1)
		go func() {
			defer func() { <-sem; wg.Done() }()
			r.cache.BeginCreate(t)
			name := ""
			defer func() {
				if p := recover(); p != nil {
					r.logger.ErrorContext(ctx, "warm worker create panicked", "dag_version", t.DagVersionID, "panic", p)
					r.record("warm_pool_version_panic")
				}
				r.cache.EndCreate(t, name)
			}()
			if created, ok := r.createOne(ctx, t, anchorName, uid); ok {
				name = created
			}
		}()
	}
	wg.Wait()
}

// createOne creates one warm worker, logging and metering a failure. It returns
// the created pod's name and whether the create was accepted.
func (r *WarmPoolReconciler) createOne(ctx context.Context, t WarmTarget, anchorName, uid string) (string, bool) {
	name, err := r.pods.CreateWarmPod(ctx, t, anchorName, uid)
	if err != nil {
		r.logger.ErrorContext(ctx, "creating warm worker",
			"dag_version", t.DagVersionID, "image", t.Image, "error", err)
		r.record("warm_pool_create_error")
		return "", false
	}
	r.record("warm_pool_pod_created")
	return name, true
}

// deleteWarmPod deletes one warm worker by name, logging/metering a failure
// without aborting the sweep. msg names why (terminal cleanup vs excess). It
// returns true iff the delete succeeded, so the caller can tell whether the pod
// still references its anchor (the footgun guard must not delete an anchor while
// any pod — including one whose delete failed — remains).
func (r *WarmPoolReconciler) deleteWarmPod(ctx context.Context, t WarmTarget, p WarmPodInfo, msg string) bool {
	if err := r.pods.DeleteWarmPod(ctx, p.Name); err != nil {
		r.logger.ErrorContext(ctx, msg,
			"dag_version", t.DagVersionID, "pod", p.Name, "error", err)
		r.record("warm_pool_delete_error")
		return false
	}
	r.record("warm_pool_pod_deleted")
	return true
}

// deleteWarmAnchor deletes a fully-drained inactive version's GC anchor, metering
// the outcome. It is called by Reconcile ONLY when the version has zero live pods
// remaining (the footgun guard), so the ownerReference cascade is a no-op.
func (r *WarmPoolReconciler) deleteWarmAnchor(ctx context.Context, dagVersionID string) {
	if err := r.pods.DeleteWarmAnchor(ctx, dagVersionID); err != nil {
		r.logger.ErrorContext(ctx, "deleting drained warm anchor",
			"dag_version", dagVersionID, "error", err)
		r.record("warm_pool_anchor_delete_error")
		return
	}
	r.logger.InfoContext(ctx, "warm pool drained: the version has no warm worker left", "dag_version", dagVersionID)
	r.record("warm_pool_anchor_deleted")
}

// noteStartFailure counts one start failure of the version's workers and
// sets the time before which no new worker is created for it (#1622): a warm
// image that crashes on start, or a pod that cannot be scheduled or pulled,
// is no longer recreated on every tick.
func (r *WarmPoolReconciler) noteStartFailure(ctx context.Context, t WarmTarget, p WarmPodInfo, now time.Time, reason string) {
	if r.starts == nil {
		r.starts = map[string]*warmStartState{}
	}
	s := r.starts[t.DagVersionID]
	if s == nil || now.Sub(s.last) > warmStartBackoffMax {
		// A failure long after the last one starts a new run: occasional
		// failures do not add up to the longest wait.
		s = &warmStartState{pods: map[string]bool{}}
		r.starts[t.DagVersionID] = s
	}
	if s.pods[p.Name] {
		return
	}
	s.pods[p.Name] = true
	s.failures++
	s.last = now
	wait := warmStartBackoff(s.failures)
	s.until = now.Add(wait)
	s.noted = false
	r.logger.WarnContext(ctx, "warm worker failed to start; backing off creates for this dag_version",
		"dag_version", t.DagVersionID, "pod", p.Name, "reason", reason, "consecutive_failures", s.failures, "next_create_in", wait.String())
	r.record("warm_pool_start_failure")
}

// startBackingOff reports whether the version's creates wait out a start
// failure backoff, noting it once per wait.
func (r *WarmPoolReconciler) startBackingOff(ctx context.Context, t WarmTarget, now time.Time) bool {
	s := r.starts[t.DagVersionID]
	if s == nil || !now.Before(s.until) {
		return false
	}
	if !s.noted {
		s.noted = true
		r.logger.InfoContext(ctx, "warm pool creates held after start failures",
			"dag_version", t.DagVersionID, "consecutive_failures", s.failures, "until", s.until)
	}
	r.record("warm_pool_start_backoff")
	return true
}

// clearStartFailures ends a version's backoff once one of its workers ran
// for warmStartGrace.
func (r *WarmPoolReconciler) clearStartFailures(dagVersionID string) {
	delete(r.starts, dagVersionID)
}

func (r *WarmPoolReconciler) record(decision string) {
	if r.rec != nil {
		r.rec.RecordSchedulerDecision(decision)
	}
}
