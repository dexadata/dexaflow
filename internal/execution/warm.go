package execution

import "context"

// WarmBoundTI is one `running` task instance durably bound to a warm worker
// (ADR 0058 N1d-a2): WarmWorkerID is the warm pod that acked and is serving this
// attempt. The failover reaper matches WarmWorkerID against the live warm-pod set
// to find attempts a dead warm pod held.
type WarmBoundTI struct {
	TaskInstanceID string
	DagRunID       string
	TaskID         string
	TryNumber      int
	// AttemptEpoch pins the failover mark to the bound execution (ADR 0051
	// amendment).
	AttemptEpoch int
	WarmWorkerID string
	// TenantID and DagID locate the attempt's log stream for the killed marker
	// (#861).
	TenantID string
	DagID    string
}

// WarmTarget is one active dag_version the warm-pool reconciler keeps warm workers
// ready for (model A2, ADR 0058 N1d-b). Image is the DAG's image the warm worker
// runs the agent from.
//
// EffectiveMinIdle is the number of IDLE workers to keep ready for this version:
// the warm buffer, already resolved through the clamp/fallback/flag gate (see
// config.ExecutionSection.EffectiveMinIdle). It is NOT a total pool size: busy
// workers do not count against it, so under load the pool grows past min_idle to
// keep the idle buffer available.
//
// MaxPoolSize is the TOTAL ceiling of live workers (idle + busy) the version may
// hold at once (config.ExecutionSection.MaxPoolSize). The reconciler never creates
// past it, so the pool breathes between EffectiveMinIdle-idle + busy and this cap.
// The N1a boot validation guarantees max_pool_size >= 1 when warm pools are on and
// EffectiveMinIdle is clamped to it upstream, so MaxPoolSize >= EffectiveMinIdle in
// practice; the reconciler still handles MaxPoolSize < EffectiveMinIdle defensively
// by taking the effective ceiling as max(EffectiveMinIdle, MaxPoolSize): the idle
// buffer must always be creatable.
// TenantID is the tenant that owns this dag_version, threaded through so the
// per-tenant aggregate warm-pod cap (M4) can sum a tenant's promised idle floors
// and ration its shared budget across versions. It comes from the active run's
// tenant_id (or the DAG's, for a prewarm target); the reconciler groups targets
// and live pods by it.
//
// Prewarm marks a target held only because the version is its DAG's current
// version (#1707, ADR 0082): no active run needs it yet, and its pool is
// started so the first run finds warm workers. Under a per-tenant cap its
// floor shares what the cap leaves and never raises the budget (boundPrewarm);
// otherwise the reconciler treats it like any other target and only logs and
// meters when a prewarm pool starts.
//
// DagID is the DAG's id, which orders a tenant's prewarm targets when the
// per-tenant cap cannot cover all of their floors, so the same DAGs keep
// their pools from one reconcile to the next.
type WarmTarget struct {
	DagVersionID     string
	DagID            string
	Image            string
	EffectiveMinIdle int
	MaxPoolSize      int
	TenantID         string
	// TenantName is the owning tenant's name, which the per-tenant execution
	// allowlist is keyed by (#2686). Empty when no tenant entry is configured.
	TenantName string
	Prewarm    bool
	// Rationed marks a prewarm target whose floor boundPrewarm lowered to
	// its share of the tenant cap. Its idle workers above the share are not
	// deleted: it only stops creating, and the excess retires with the worker
	// idle TTL, so a share that moves between ticks does not churn pods.
	Rationed bool
}

// WarmTargetSource yields the dag_versions to keep warm and their effective warm
// target: the current version of each unpaused DAG that declares
// min_idle_workers, and the versions of active runs that are still current
// (ADR 0082). A version absent from it
// drains. It is implemented on the storage/scheduler side (it reads active runs,
// the DAGs' current versions and their cached specs and applies the operator's
// clamp/fallback), and is defined HERE so the executor's reconciler depends on a
// narrow capability rather than importing the scheduler or storage package
// (which would be a dependency cycle: storage already imports executor).
type WarmTargetSource interface {
	ActiveWarmTargets(ctx context.Context) ([]WarmTarget, error)
}

// BusyWarmWorkerSource yields the set of warm-worker pod names currently serving a
// `running` attempt (ADR 0058 N1d-b): a warm worker is BUSY iff some `running`
// task_instance is durably bound to it (warm_worker_id = the pod's own name; the
// binding landed in N1d-a1/a2). Returned as a set keyed by pod name so the
// reconciler classifies each live pod in O(1).
//
// Implemented on the storage side and defined HERE so the reconciler depends on a
// narrow capability rather than importing storage. With warm pools off no TI is
// ever bound, so the set is always empty and every worker classifies as idle:
// byte-for-byte today's dedicated pod-per-task behavior.
type BusyWarmWorkerSource interface {
	ListBusyWarmWorkerPods(ctx context.Context) (map[string]bool, error)
}
