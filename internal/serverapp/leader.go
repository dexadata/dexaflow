package serverapp

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"time"

	"k8s.io/client-go/kubernetes"

	"github.com/dexadata/dexaflow/internal/agentrpc"
	"github.com/dexadata/dexaflow/internal/alerts"
	"github.com/dexadata/dexaflow/internal/api"
	"github.com/dexadata/dexaflow/internal/auth"
	"github.com/dexadata/dexaflow/internal/config"
	"github.com/dexadata/dexaflow/internal/failurealert"
	"github.com/dexadata/dexaflow/internal/lineage"
	"github.com/dexadata/dexaflow/internal/logs"
	"github.com/dexadata/dexaflow/internal/observability"
	"github.com/dexadata/dexaflow/internal/scheduler"
	"github.com/dexadata/dexaflow/internal/storage"
	"github.com/dexadata/dexaflow/internal/version"
	"github.com/dexadata/dexaflow/internal/xcom"
	"github.com/dexadata/dexaflow/pkg/admission"
)

// startSchedulerSide starts the scheduler-role components (ADR 0049): the agent
// gRPC endpoint, the XCom/log janitors, and, when cfg.Scheduler.Enabled, the
// scheduler loop + dispatch pool. It returns the scheduler's health handle (nil
// when the loop is off; the API reports scheduler health as healthy on nil),
// whether pod dispatch is on, and a stop func to defer. When servesScheduler is
// false (the api role) it starts nothing and returns a nil handle + no-op stop, so
// the caller defers unconditionally. The stop func fires drain-then-gRPC-stop,
// matching the pre-0049 defer order (LIFO: drainDispatch before the bounded
// graceful stop, see stopGRPCWithin).
func startSchedulerSide(ctx context.Context, cfg *config.ServerConfig, pg *storage.Postgres, repo *storage.Repository, execStore *storage.ExecutionStore, authn *auth.JWTAuthenticator, xcoms serverXCom, logSink logs.Sink, logTailer logs.Tailer, allowInsecureSecrets bool, servesScheduler bool, extraHooks []admission.Hook, logger *slog.Logger, metrics *observability.Metrics) (health api.Heartbeater, podDispatch bool, stop func(), err error) {
	if !servesScheduler {
		return nil, false, func() {}, nil
	}
	xcomSvc := xcoms.svc
	// Warm-worker assignment registry (ADR 0058 N1b1-place). Built ONCE here, only
	// when warm pools are enabled, and shared between the gRPC handler (workers
	// register/ack on it via SetWarmPools) and the dispatcher's placer (Assign).
	// nil when warm pools are off => the handler stays inert (FailedPrecondition)
	// and the dispatcher's placer stays nil, so every path is byte-for-byte
	// today's dedicated pod-per-task; nothing reclaims and RequeueForRedispatch is
	// never called. The reclaim observer (ADR 0058 N1d-c, H2) re-places reclaimed
	// attempts through execStore for the double-run-safe reasons only.
	var warmReg *agentrpc.WorkerRegistry
	if cfg.Execution.WarmPoolsEnabled {
		warmReg = agentrpc.NewWorkerRegistry(func(ev agentrpc.ReclaimEvent) {
			handleReclaim(ctx, execStore, logger, ev)
		})
		logger.Warn("warm worker pools enabled (ADR 0058 N1b1-place); admitted tasks place on a free warm worker of their dag_version, else dispatch dedicated")
		requireWarmSweep(cfg, warmReg, metrics)
	}
	// Fail closed (#700): when the operator selected the exchange transport, the
	// Kubernetes client is a hard prerequisite. buildTokenExchange returns an
	// error here rather than leaving the exchange unwired, so the server refuses
	// to boot instead of advertising itself healthy while every task pod's
	// ExchangeToken bootstrap fails Unimplemented.
	xchg, xerr := buildTokenExchange(cfg, func() (kubernetes.Interface, error) {
		return buildK8sClient(cfg.Executor.KubeClient.ExchangeLimits())
	})
	if xerr != nil {
		return nil, false, nil, xerr
	}
	// The bounded graceful stop reports how many handlers it left running, since
	// a log writer's final Put outlasts the post-force wait and an abandoned one
	// is otherwise silent. gRPC exposes no such number, so the counter rides on
	// the interceptor chain and the stop func reads it.
	inflight := agentrpc.NewInflightHandlers()
	// Heartbeats and state reports write through their own pool when
	// database.agent_max_conns is set (#1624), so API traffic that holds every
	// main pool connection cannot silence them while the reapers keep reaping.
	// XCom pushes and pulls follow them onto that pool (agentXCom).
	agentExec, agentPG, releaseAgentPG, aerr := agentExecStore(ctx, pg, execStore, cfg.Database, logger)
	if aerr != nil {
		return nil, false, nil, aerr
	}
	agentXComSvc := agentXCom(xcomSvc, xcoms.backend, xcoms.embedded, pg, agentPG)
	grpcSrv, agentSrv, gerr := startAgentGRPC(ctx, cfg.Server.GRPCAddr, authn, agentExec, repo, agentXComSvc, logSink, logTailer, cfg.Logs.Tail.OnDemand(cfg.SharedTail()), cfg.Logs.Tail.ReplayBudgetBytes, allowInsecureSecrets, cfg.Auth.SecretScoping, cfg.Auth.SecretLivenessMode, cfg.Auth.MaxAttemptCredentialLifetime, xchg, cfg.Server.GRPCTLSCert, cfg.Server.GRPCTLSKey, warmReg, inflight, metrics, logger)
	if gerr != nil {
		releaseAgentPG()
		return nil, false, nil, gerr
	}
	// The UI's public address prefixes each try's log_url (#2565).
	agentSrv.SetPublicURL(cfg.Server.PublicURL)
	// The task state store (ADR 0124): keys set without a retention expire
	// after retention.task_state_store_days.
	agentSrv.SetTaskStateStore(agentExec, time.Duration(cfg.Retention.TaskStateStoreDays)*24*time.Hour)
	// Meter task tokens that predate the attempt_epoch claim (ADR 0051 amendment)
	// and refused agent bearers by reason (#1125).
	if metrics != nil {
		agentSrv.SetLegacyTokenRecorder(metrics)
		agentSrv.SetTokenRejectionRecorder(metrics)
	}
	// The scheduler loop, its reapers and the janitors run on their own pool
	// when database.scheduler_max_conns is set, so API traffic cannot starve
	// them; unset, schedPG is pg and nothing changes. The agent gRPC handlers
	// above write their execution store through the agent pool, and read the
	// repository they share with the API on the main pool.
	lease, closeLease, schedPG, releaseSchedPG, perr := openSchedulerStorage(ctx, pg, cfg, metrics, logger)
	if perr != nil {
		stopGRPCWithin(grpcSrv, grpcStopTimeout, logger, inflight.Count)
		releaseAgentPG()
		return nil, false, nil, perr
	}
	schedExec := execStore
	if schedPG != pg {
		schedExec = storage.NewExecutionStore(schedPG)
		logger.Info("scheduler uses a dedicated database pool", "max_conns", cfg.Database.SchedulerMaxConns)
	}
	// XCom-TTL and log-retention janitors are maintenance the scheduler owns; the
	// api role runs no background writers.
	startCleanup(ctx, storage.NewXComIndex(schedPG), storage.NewTaskStateRepo(schedPG), logSink, cfg.Logs.Dir, logger)

	drain := func() {}
	if cfg.Scheduler.Enabled {
		sched, dispatchOn, dispatchCloser, serr := startScheduler(ctx, cfg, schedPG, repo, schedExec, authn, warmReg, xchg.podCaches(), logSink, xcomSvc, extraHooks, lease, closeLease, logger, metrics)
		if serr != nil {
			closeLease()
			releaseSchedPG()
			// Bounded, like every other stop of this server. At boot no stream is
			// open yet, so the unbounded form could not actually hang here, but a
			// second way to stop the same server is a way for the two to drift, and
			// the one that cannot exhaust the pod's grace is the one to keep.
			stopGRPCWithin(grpcSrv, grpcStopTimeout, logger, inflight.Count)
			releaseAgentPG()
			return nil, false, nil, serr
		}
		// Warm-pool Hole B: gate the assignment stream to the scheduler LEADER. This
		// replica gates on ITS OWN leadership (sched.IsLeading), so behind one Service
		// exactly the leader, whose leader-only placer consults the SAME in-memory
		// registry workers register into here, serves AwaitAssignment; a follower
		// refuses so the worker reconnects toward the leader. Only with warm pools on;
		// off, the handler already refuses before the gate and nothing changes.
		if cfg.Execution.WarmPoolsEnabled {
			agentSrv.SetLeaderCheck(sched.IsLeading)
		}
		// scheduler.eager_promotion: a terminal report wakes this replica's
		// scheduler for an early tick. Only a leader acts on it; a woken follower
		// runs its usual empty tick.
		if cfg.Scheduler.EagerPromotion {
			agentSrv.SetSettledHook(sched.Wake)
		}
		// On shutdown, drain the buffered dispatch pool (if any) so in-flight
		// dispatches settle (success or failed via the sink) instead of leaking
		// workers and leaving TIs stuck `queued` (#133). nil in Lite/passthrough.
		drain = func() { drainDispatch(dispatchCloser, logger) }
		// On the scheduler pool, with the loop and the other janitors: off the
		// API pool and its statement_timeout (#1339).
		startRetention(ctx, cfg.Retention, cfg.Usage.Events.Enabled, storage.NewRetentionStore(schedPG).WithXComValues(repo.XComValues(), logger), sched.IsLeading, metrics, logger)
		var usageLag usageLagGauge
		var usageCount usageCounters
		if metrics != nil {
			usageLag, usageCount = metrics, metrics
		}
		usageStore := storage.NewUsageStore(schedPG)
		startUsageSwitch(ctx, cfg.Usage.Events.Enabled, usageStore, usageLag, sched.IsLeading, logger)
		startUsageCounters(ctx, cfg.Usage.Events.Enabled, cfg.Observability.UsageMetrics, usageStore, usageCount, sched.LeaderSince, logger)
		startPlanFeedJanitor(ctx, cfg.Scheduler, schedPG, sched.LeaderSince, logger)
		if metrics != nil {
			startOldestWaiting(ctx, storage.NewTaskWaitStore(schedPG), metrics, sched.IsLeading, logger)
		}
		health = sched
		podDispatch = dispatchOn
	}
	stop = func() {
		drain()
		stopGRPCWithin(grpcSrv, grpcStopTimeout, logger, inflight.Count)
		releaseSchedPG()
		releaseAgentPG()
	}
	return health, podDispatch, stop, nil
}

// serverXCom is the server's XCom service with the store it was built on;
// embedded marks a store an embedder supplied (Options.XComBackend).
type serverXCom struct {
	svc      *xcom.Service
	backend  xcom.Backend
	embedded bool
}

// agentExecStore returns the execution store the agent gRPC handlers use and
// a func that releases its pool: execStore itself while database.agent_max_conns
// is unset, else a store over the dedicated agent pool (#1624).
func agentExecStore(ctx context.Context, pg *storage.Postgres, execStore *storage.ExecutionStore, db config.DatabaseSection, logger *slog.Logger) (*storage.ExecutionStore, *storage.Postgres, func(), error) {
	agentPG, release, err := pg.ForAgents(ctx, dbOptions(db))
	if err != nil {
		return nil, nil, nil, fmt.Errorf("agent pool: %w", err)
	}
	if agentPG == pg {
		return execStore, pg, release, nil
	}
	logger.Info("agent handlers use a dedicated database pool", "max_conns", db.AgentMaxConns)
	return execStore.OnPool(agentPG), agentPG, release, nil
}

// agentXCom returns the XCom service the agent handlers push and pull
// through: svc itself while they share the main pool, else svc with its index
// and, on the Postgres datastore, its value store on agentPG (Redis review
// R-06), so API traffic that holds every main pool connection cannot block a
// task's push. A store an embedder supplied (embedded) keeps the whole
// service as it was built: its index and values stay where the embedder put
// them.
func agentXCom(svc *xcom.Service, backend xcom.Backend, embedded bool, pg, agentPG *storage.Postgres) *xcom.Service {
	if agentPG == pg || embedded {
		return svc
	}
	return svc.WithStores(xcom.OnPool(backend, agentPG.Pool), storage.NewXComIndex(agentPG))
}

func startScheduler(ctx context.Context, cfg *config.ServerConfig, pg *storage.Postgres, repo *storage.Repository, execStore *storage.ExecutionStore, authn *auth.JWTAuthenticator, warmPools *agentrpc.WorkerRegistry, podCaches podCacheSink, logSink logs.Sink, xcoms lineage.XComFetcher, extraHooks []admission.Hook, lease *storage.SchedulerLease, closeLease func(), logger *slog.Logger, metrics *observability.Metrics) (*scheduler.Scheduler, bool, io.Closer, error) {
	alertClient, err := alertHTTPClient(cfg.Scheduler.Alerts)
	if err != nil {
		return nil, false, nil, err
	}
	store := storage.NewSchedulerStore(pg)
	sched := scheduler.NewScheduler(store, logger,
		time.Duration(cfg.Scheduler.LoopIntervalMS)*time.Millisecond)
	sched.SetRecorder(metrics)
	sched.SetLeaseTerms(lease)
	// TriggerDagRunOperator tasks create their runs through the repository,
	// with the API trigger's tenant limits (ADR 0103 item 4).
	if repo != nil {
		sched.SetRunTriggerer(repo)
	}
	if svc, ok := xcoms.(*xcom.Service); ok && svc != nil {
		sched.SetBranchXComWriter(schedulerBranchXCom{svc: svc})
	}
	// Bound the dispatch work of one tick, and of one tenant in a tick, so a
	// wide fan-out cannot stall every other run and cron creation (#1596).
	sched.SetDispatchTickBudget(cfg.Scheduler.Dispatch.TickBudget)
	sched.SetDispatchTenantLimit(cfg.Scheduler.Dispatch.MaxPerTenantPerTick)
	sched.SetPlanTenantLimit(cfg.Scheduler.MaxRunsPerTenantPerTick)
	// Named pools (ADR 0053): enable the cross-DAG slot gate only when
	// scheduler.pools.enabled says so, which unset means the cluster edition.
	// Left off, the tick never queries pool budgets and planning is
	// byte-identical to the max_active_tasks-only path.
	if cfg.PoolsEnabled() {
		sched.EnablePools()
		// A task held by its pool past the threshold reserves the pool, so
		// smaller tasks cannot starve it (ADR 0066 §4).
		sched.SetPoolStarvationThreshold(cfg.Scheduler.PoolStarvationThreshold)
		if cfg.Server.PoolsReadOnly {
			// Tenants cannot create pools, so an undefined pool name must not be
			// a way around default_pool (#646).
			sched.ConfineUndefinedPools()
			logger.Info("pools read-only: tasks naming an undefined pool draw on default_pool")
		}
	} else if cfg.Server.PoolsReadOnly {
		logger.Warn("server.pools_read_only has no effect: pools are off (scheduler.pools.enabled, which follows the edition when unset)")
	}
	// On by default since 0.7.0: see config.SchedulerSection.EagerPromotion.
	if cfg.Scheduler.EagerPromotion {
		sched.EnableEagerPromotion()
		logger.Info("scheduler eager promotion enabled: same-tick promotion and early ticks on task completion")
	}
	// Native on-failure alerting (#424): the scheduler fires the channel rules
	// declared in dexaflow.yaml when a run finalizes failed, resolving each rule's
	// managed connection to its endpoint URL. Best-effort, off the tick path.
	sched.SetAlerter(failurealert.New(
		alerts.NewNotifier(alertClient),
		connEndpointResolver{repo},
		metrics,
		logger,
	))
	// OpenLineage emission (ADR 0059): off unless lineage.enabled. The
	// emitter sends from its own goroutine, so a slow catalog never holds
	// the tick.
	if cfg.Lineage.Enabled {
		emitter := newLineageEmitter(cfg.Lineage, xcoms, metrics.RecordLineageEvent, logger)
		go emitter.Run(ctx)
		sched.SetLineageEmitter(emitter)
		logger.Info("OpenLineage emission enabled", "namespace", cfg.Lineage.Namespace)
	}
	// DAG-level callbacks (ADR 0113): a settle claims one, and the tick
	// dispatches it, only while every replica handles callback attempts.
	sched.SetDagCallbacks(store, storage.NewControlPlaneReplicas(pg))
	// scheduler.incremental_tick (ADR 0115): read the active runs through the
	// plan_changes feed on this primary pool, fenced by the lease term.
	wireIncrementalTick(cfg.Scheduler, sched, pg, store, logger, metrics)
	podDispatch, dispatchCloser, err := setupDispatch(ctx, cfg, sched, execStore, authn, store, warmPools, podCaches, logSink, extraHooks, logger, metrics)
	if err != nil {
		return nil, false, nil, err
	}
	go func() {
		defer closeLease()
		scheduler.CampaignAndRun(ctx, lease, sched, logger)
	}()
	return sched, podDispatch, dispatchCloser, nil
}

// drainDispatch closes the buffered dispatch pool on shutdown so in-flight
// dispatches drain instead of leaking workers / leaving TIs stuck `queued`
// (#133). Nil closer (Lite/passthrough) is a no-op; a close error is logged.
func drainDispatch(closer io.Closer, logger *slog.Logger) {
	if closer == nil {
		return
	}
	if err := closer.Close(); err != nil {
		logger.Error("draining dispatch pool on shutdown", "error", err)
	}
}

// openSchedulerLease opens the leadership lease of a process that runs the
// scheduler loop, nil for one that does not. With scheduler.lease_fencing on
// it ends the sessions of older terms on every acquisition (ADR 0106).
func openSchedulerLease(ctx context.Context, cfg *config.ServerConfig, logger *slog.Logger) (*storage.SchedulerLease, func(), error) {
	if !cfg.Scheduler.Enabled {
		return nil, func() {}, nil
	}
	lease, closeLease, err := storage.OpenSchedulerLease(ctx, dbOptions(cfg.Database))
	if err != nil {
		return nil, nil, fmt.Errorf("leader pool: %w", err)
	}
	if host, herr := os.Hostname(); herr == nil {
		lease.SetHolder(host)
	}
	if cfg.Scheduler.LeaseFencing {
		lease.EnableFencing()
		logger.Info("scheduler leader writes are fenced by the lease term (scheduler.lease_fencing, ADR 0106)")
	}
	return lease, closeLease, nil
}

// openSchedulerStorage opens the leadership lease and the scheduler side's
// database handle, closing the lease when the handle cannot be opened.
func openSchedulerStorage(ctx context.Context, pg *storage.Postgres, cfg *config.ServerConfig, metrics *observability.Metrics, logger *slog.Logger) (lease *storage.SchedulerLease, closeLease func(), schedPG *storage.Postgres, release func(), err error) {
	lease, closeLease, err = openSchedulerLease(ctx, cfg, logger)
	if err != nil {
		return nil, nil, nil, nil, err
	}
	if lease != nil {
		// The term gate reads on the server's pool, never on the leader
		// pool's lock session (ADR 0106).
		lease.SetTermReader(pg.Pool)
	}
	schedPG, release, err = schedulerPool(ctx, pg, cfg, lease, metrics)
	if err != nil {
		closeLease()
		return nil, nil, nil, nil, fmt.Errorf("scheduler pool: %w", err)
	}
	return lease, closeLease, schedPG, release, nil
}

// schedulerPool returns the scheduler side's database handle: with fencing
// on, a dedicated pool whose sessions carry the lease's term, otherwise
// ForScheduler's.
func schedulerPool(ctx context.Context, pg *storage.Postgres, cfg *config.ServerConfig, lease *storage.SchedulerLease, metrics *observability.Metrics) (*storage.Postgres, func(), error) {
	if lease == nil || !cfg.Scheduler.LeaseFencing {
		return pg.ForScheduler(ctx, dbOptions(schedulerDatabase(cfg)))
	}
	var onFenced func()
	if metrics != nil {
		onFenced = func() { metrics.RecordSchedulerDecision("leader_write_fenced") }
	}
	return pg.ForFencedScheduler(ctx, dbOptions(cfg.Database), lease, onFenced)
}

// newLineageEmitter is the OpenLineage emitter of an enabled lineage section:
// a successful task's event carries the datasets its agent stored in xcoms
// (ADR 0059 Amendment C).
func newLineageEmitter(cfg config.LineageSection, xcoms lineage.XComFetcher, observe func(string), logger *slog.Logger) *lineage.Emitter {
	emitter := lineage.New(cfg, version.Get().Version, observe, logger)
	if xcoms != nil {
		emitter.SetDatasets(lineage.NewXComDatasets(xcoms))
	}
	return emitter
}

// schedulerBranchXCom adapts *xcom.Service to scheduler.BranchXComWriter so
// scheduler-decided branch tasks persist skipmixin_key and return_value (#3098).
type schedulerBranchXCom struct {
	svc *xcom.Service
}

// PushBranchXCom writes one JSON XCom entry for a scheduler-decided branch task.
func (a schedulerBranchXCom) PushBranchXCom(ctx context.Context, tenantID, dagID, runID, taskID, key string, value []byte) error {
	return a.svc.Push(ctx, xcom.Key{
		TenantID: tenantID,
		DagID:    dagID,
		RunID:    runID,
		TaskID:   taskID,
		Name:     key,
	}, value, "application/json", nil)
}
