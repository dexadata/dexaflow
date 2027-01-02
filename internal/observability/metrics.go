package observability

import (
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"

	"github.com/dexadata/dexaflow/internal/version"
)

// Metrics holds every Prometheus collector required by ADR 0010. Construct it
// once with NewMetrics and pass it to the components that emit values.
type Metrics struct {
	// Scheduler
	SchedulerLoopDuration prometheus.Histogram
	ScheduleDelay         prometheus.Histogram
	SchedulerWokenTicks   prometheus.Counter
	SchedulerDecisions    *prometheus.CounterVec
	TasksUndispatchable   *prometheus.CounterVec
	SchedulerStepDowns    *prometheus.CounterVec // #311 leader churn observability
	// ReplicaFallbacks counts list reads that fell back from the read
	// replica to the primary, by reason (#2331).
	ReplicaFallbacks *prometheus.CounterVec
	// LineageEvents counts OpenLineage events by result (ADR 0059).
	LineageEvents      *prometheus.CounterVec
	SchedulerReacquire prometheus.Histogram   // #311 step-down → re-acquire latency
	AlertsDispatched   *prometheus.CounterVec // #424 on-failure alerts, by outcome

	// Task lifecycle
	TaskStateTransitions    *prometheus.CounterVec
	TaskDuration            *prometheus.HistogramVec
	TaskRetries             *prometheus.CounterVec
	TaskPodCreationDuration prometheus.Histogram
	TaskColdStart           *prometheus.HistogramVec

	// XCom
	XComSize     *prometheus.HistogramVec
	XComPush     *prometheus.CounterVec
	XComPull     *prometheus.CounterVec
	XComRejected *prometheus.CounterVec

	// API
	HTTPRequests        *prometheus.CounterVec
	HTTPRequestDuration *prometheus.HistogramVec
	AuthFailures        *prometheus.CounterVec

	// Agent credentials: task tokens authenticated without an attempt_epoch
	// claim, accepted under the epoch-0 rule (ADR 0051 amendment).
	AgentLegacyAttemptTokens prometheus.Counter
	// AgentTokenRejections counts agent RPCs refused for their bearer token, by
	// reason (#1125).
	AgentTokenRejections *prometheus.CounterVec
	// Reconciler: durable SUCCESS records settled over a reaper's provisional
	// infra mark, by the mark overridden (ADR 0052 amendment).
	ReconcileInfraOverrides *prometheus.CounterVec

	// Executor (Kubernetes)
	PodsCreated        *prometheus.CounterVec
	PodPendingDuration prometheus.Histogram
	KubernetesAPICalls *prometheus.CounterVec

	// Dispatch pool (#127, ADR 0031): depth gauge, capacity-saturation counter,
	// per-dispatch latency, inner-dispatcher error counter.
	DispatchQueueDepth  prometheus.Gauge
	DispatchAtCapacity  prometheus.Counter
	DispatchLatency     prometheus.Histogram
	DispatchInnerErrors prometheus.Counter
	// UnitMisfits counts tasks let through under executor.unit.enforce=warn
	// although they do not fit their size, by stage (register, dispatch;
	// ADR 0066 §3).
	UnitMisfits *prometheus.CounterVec
	// Admissions counts the dispatch admission hooks' outcomes (ADR 0100);
	// AdmissionDuration is how long the hook chain took for one attempt.
	Admissions        *prometheus.CounterVec
	AdmissionDuration prometheus.Histogram
	// UnpinnedImages counts images not pinned by digest that
	// deploy.require_digest warned about or refused, by stage (register,
	// set_current) and outcome (warned, refused) (#1703).
	UnpinnedImages *prometheus.CounterVec
	// CIOIDCExchanges counts CI OIDC token exchanges by issuer entry
	// ("unknown" when the token named none) and outcome (ADR 0092).
	CIOIDCExchanges *prometheus.CounterVec

	// Redis observability: port of the #311 step-down pattern for Redis (Pro
	// only; Lite uses Postgres + in-process tailer per ADR 0026, so these
	// gauges stay at 0). Operators alert on the per-reason rate, not on log
	// content: a sudden rate spike on RedisCommandFailures{reason="timeout"}
	// or RedisDialFailures{reason="tls_handshake"} catches an outage before
	// the surrounding components (XCom, log tailer) start surfacing tail
	// errors to users.
	RedisCommandFailures *prometheus.CounterVec
	RedisDialFailures    *prometheus.CounterVec
	RedisDialDuration    prometheus.Histogram
	RedisPoolActive      prometheus.Gauge
	RedisPoolIdle        prometheus.Gauge
	RedisPoolTotalConns  prometheus.Gauge
	RedisPoolTimeouts    prometheus.Counter
	// Postgres datastore observability (ADR 0117, #3012): the XCom sweep that
	// replaces Redis's key expiry, the XCom volume, and the LISTEN/NOTIFY
	// live tail. They stay at 0 on the Redis datastore.
	XComSweepFailures       prometheus.Counter
	XComSweptRows           prometheus.Counter
	XComTableBytes          *prometheus.GaugeVec
	LogTailListenReconnects prometheus.Counter
	LogTailNotifyQueueUsage prometheus.Gauge

	// RedisEvictionPolicySafe is 1 when Redis runs maxmemory-policy noeviction (#2354).
	RedisEvictionPolicySafe prometheus.Gauge
	// RedisUsedMemory is the server's used_memory, in bytes.
	RedisUsedMemory prometheus.Gauge
	// RedisEvictedKeys is the server's evicted_keys since it started.
	RedisEvictedKeys prometheus.Gauge

	// Retention janitor (D5): rows deleted per table, rows a dry run found
	// eligible per table, and the duration of each cycle.
	RetentionRowsDeleted   *prometheus.CounterVec
	RetentionRowsEligible  *prometheus.GaugeVec
	RetentionCycleDuration prometheus.Histogram

	// UsageEventsLag is the age of the oldest usage event (ADR 0096) the
	// service API cannot serve yet because an older transaction is still
	// open, set by the leader; 0 while recording is off.
	UsageEventsLag prometheus.Gauge
	// TaskAttempts and TaskSlotSeconds are the per-tenant usage counters,
	// advanced by the leader from the usage events when
	// observability.usage_metrics is on. Their cardinality is the number of
	// tenants, so they stay empty by default.
	TaskAttempts    *prometheus.CounterVec
	TaskSlotSeconds *prometheus.CounterVec

	// TLSReloadFailures counts certificate or key files that changed on disk
	// but failed to load, by listener (api, agent_grpc). The listener keeps
	// serving the last good pair, so a non-zero rate means a rotation is stuck
	// and the served certificate will expire unless the files are fixed (#637).
	TLSReloadFailures *prometheus.CounterVec

	// LogTailReplayBytes is what the on_demand live-tail gates hold for replay
	// together, and LogTailReplayEvictions the rings logs.tail.replay_budget_bytes
	// dropped to stay under it (#1621).
	LogTailReplayBytes     prometheus.Gauge
	LogTailReplayEvictions prometheus.Counter
	// LogLimited counts the cuts of logs.max_bytes_per_attempt (reason
	// "size", once per attempt) and logs.max_bytes_per_second (reason
	// "rate", once per run of dropped lines), and LogLimitedBytes the bytes
	// they dropped (#3076).
	LogLimited      *prometheus.CounterVec
	LogLimitedBytes *prometheus.CounterVec

	// SchedulerTenantPlanSeconds and SchedulerTenantTaskInstancesPlanned are the
	// leader tick's time spent planning, and the task instance rows it read,
	// per tenant (#2327).
	SchedulerTenantPlanSeconds          *prometheus.CounterVec
	SchedulerTenantTaskInstancesPlanned *prometheus.CounterVec
	// AggregateCacheLookups counts the dashboard aggregate reads by kind and by
	// how they were served (#2359).
	AggregateCacheLookups *prometheus.CounterVec
	// APIRequestsLimited counts the API requests refused by a request limit,
	// per tenant and per limit (#2739).
	APIRequestsLimited *prometheus.CounterVec

	// ResilienceBackstopDisabled is 1 for each resilience backstop a boot
	// setting removed and 0 for each one in place, set once at boot (#941).
	ResilienceBackstopDisabled *prometheus.GaugeVec

	// TaskQueueWait is the wait of each attempt from queued to its first running
	// report, and TaskOldestWaiting the age of the oldest attempt still waiting
	// in scheduled or queued, both by tenant (#2300).
	TaskQueueWait     *prometheus.HistogramVec
	TaskOldestWaiting *prometheus.GaugeVec

	// ExecutorFinishedPods is the number of finished task pods the last
	// reconciler sweep saw, collected or not (ADR 0115 section 6). A vector
	// without labels, so a process that never swept serves no series.
	ExecutorFinishedPods *prometheus.GaugeVec

	// PlanFeedXminAge is how long the plan feed watermark's xmin has not
	// moved (ADR 0115 section 2); PlanFeedRows is the feed's rows. Vectors
	// without labels: a leader whose tick does not read the feed serves
	// neither.
	PlanFeedXminAge *prometheus.GaugeVec
	// PlanFeedRows is the rows in plan_changes the last prune left.
	PlanFeedRows *prometheus.GaugeVec
	// SchedulerResyncDrift counts the differences the incremental tick's
	// resync found between its kept view and a fresh read, by field (ADR
	// 0115 section 3); SchedulerShadowDrift the differences shadow mode found
	// between the incremental and the full tick, by kind (section 4).
	SchedulerResyncDrift *prometheus.CounterVec
	// SchedulerShadowDrift: see SchedulerResyncDrift.
	SchedulerShadowDrift *prometheus.CounterVec

	// BuildInfo is dexaflow_build_info: one series per process, value 1,
	// labeled with the version, commit, Go version and role it runs (#2299).
	BuildInfo *prometheus.GaugeVec

	// schema backs dexaflow_schema_ready and dexaflow_schema_wait_seconds
	// (RecordSchemaState, ADR 0090 decision 6).
	schema *schemaState
}

// NewMetrics registers every ADR 0010 collector with reg and returns the set.
func NewMetrics(reg prometheus.Registerer) *Metrics {
	f := promauto.With(reg)
	sizeBuckets := prometheus.ExponentialBuckets(64, 4, 8)
	// Duration families set their own buckets: the client default stops at
	// 10 s, and tasks and Pending pods take minutes, so every observation
	// landed in +Inf (#3053). Each keeps about the default's 11 buckets, since
	// the task duration family is labeled per task.
	taskBuckets := []float64{5, 15, 30, 60, 120, 300, 600, 1800, 3600, 7200, 21600}
	podBuckets := []float64{0.5, 1, 2, 5, 10, 20, 30, 60, 120, 300, 600}
	dispatchBuckets := []float64{0.01, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60}
	return &Metrics{
		schema: newSchemaState(f),
		SchedulerLoopDuration: f.NewHistogram(prometheus.HistogramOpts{
			Name: "dexaflow_scheduler_loop_duration_seconds", Help: "Duration of one scheduler loop iteration.",
		}),
		ScheduleDelay: f.NewHistogram(prometheus.HistogramOpts{
			Name:    "dexaflow_scheduler_schedule_delay_seconds",
			Help:    "Time from a scheduled run's slot to its creation, for the latest slot a tick created for a DAG.",
			Buckets: []float64{0.5, 1, 2, 5, 10, 30, 60, 300, 900, 3600},
		}),
		SchedulerDecisions: f.NewCounterVec(prometheus.CounterOpts{
			Name: "dexaflow_scheduler_decisions_total", Help: "Scheduler decisions by type.",
		}, []string{"decision_type"}),
		SchedulerWokenTicks: f.NewCounter(prometheus.CounterOpts{
			Name: "dexaflow_scheduler_woken_ticks_total",
			Help: "Scheduler ticks started early by a task completion instead of the loop interval (scheduler.eager_promotion).",
		}),
		TasksUndispatchable: f.NewCounterVec(prometheus.CounterOpts{
			Name: "dexaflow_tasks_undispatchable_total", Help: "Tasks queued with no executor to launch them, by reason.",
		}, []string{"reason"}),
		LineageEvents: f.NewCounterVec(prometheus.CounterOpts{
			Name: "dexaflow_lineage_events_total",
			Help: "OpenLineage events by result (sent, failed, dropped) when lineage.enabled is on (ADR 0059). " +
				"dropped means the send queue was full: the endpoint is down or slower than the event rate.",
		}, []string{"result"}),
		ReplicaFallbacks: f.NewCounterVec(prometheus.CounterOpts{
			Name: "dexaflow_db_replica_fallbacks_total",
			Help: "List and dashboard reads that fell back from the read replica (database.read_url) to the primary, by reason " +
				"(unreachable, recovery, not_found). A steady unreachable rate means the replica is down and the primary carries its load.",
		}, []string{"reason"}),
		SchedulerStepDowns: f.NewCounterVec(prometheus.CounterOpts{
			Name: "dexaflow_scheduler_step_downs_total",
			Help: "Scheduler leadership step-downs by reason (lock_released, check_timeout, term_superseded, shutdown). " +
				"Operators alert on rate(...[5m]); a sudden uptick usually indicates a Postgres connection-stability issue (#311).",
		}, []string{"reason"}),
		SchedulerReacquire: f.NewHistogram(prometheus.HistogramOpts{
			Name: "dexaflow_scheduler_reacquire_seconds",
			Help: "Wall-clock seconds between a leader step-down and the same replica reacquiring leadership. " +
				"A growing P99 signals leader churn that affects scheduling latency (#311).",
			// Buckets span ~10ms (transient blip) to ~5min (extended outage); the
			// issue body reports observed re-acquire ~10ms, so the low end is the
			// reportable distribution.
			Buckets: []float64{0.01, 0.05, 0.1, 0.5, 1, 5, 10, 30, 60, 300},
		}),
		AlertsDispatched: f.NewCounterVec(prometheus.CounterOpts{
			Name: "dexaflow_alerts_dispatched_total",
			Help: "Native on-failure alerts dispatched, by channel type and outcome (sent, failed). " +
				"Operators alert on rate of result=\"failed\" to catch a broken alert path (#424).",
		}, []string{"dag_id", "type", "result"}),

		TaskStateTransitions: f.NewCounterVec(prometheus.CounterOpts{
			Name: "dexaflow_task_state_transitions_total", Help: "Task state transitions.",
		}, []string{"from_state", "to_state", "dag_id"}),
		TaskDuration: f.NewHistogramVec(prometheus.HistogramOpts{
			Name: "dexaflow_task_duration_seconds", Help: "Task execution duration.", Buckets: taskBuckets,
		}, []string{"dag_id", "task_id", "task_type"}),
		TaskRetries: f.NewCounterVec(prometheus.CounterOpts{
			Name: "dexaflow_task_retries_total", Help: "Task retries.",
		}, []string{"dag_id", "task_id"}),
		TaskPodCreationDuration: f.NewHistogram(prometheus.HistogramOpts{
			Name: "dexaflow_task_pod_creation_duration_seconds", Help: "Time to create a task pod.", Buckets: dispatchBuckets,
		}),
		TaskColdStart: f.NewHistogramVec(prometheus.HistogramOpts{
			Name: "dexaflow_task_cold_start_seconds", Help: "Task cold start time.", Buckets: podBuckets,
		}, []string{"dag_id"}),

		XComSize: f.NewHistogramVec(prometheus.HistogramOpts{
			Name: "dexaflow_xcom_size_bytes", Help: "XCom payload size in bytes.", Buckets: sizeBuckets,
		}, []string{"dag_id"}),
		XComPush: f.NewCounterVec(prometheus.CounterOpts{
			Name: "dexaflow_xcom_push_total", Help: "XCom pushes.",
		}, []string{"dag_id"}),
		XComPull: f.NewCounterVec(prometheus.CounterOpts{
			Name: "dexaflow_xcom_pull_total", Help: "XCom pulls.",
		}, []string{"dag_id"}),
		XComRejected: f.NewCounterVec(prometheus.CounterOpts{
			Name: "dexaflow_xcom_rejected_total", Help: "Rejected XCom writes by reason.",
		}, []string{"reason"}),

		HTTPRequests: f.NewCounterVec(prometheus.CounterOpts{
			Name: "dexaflow_http_requests_total", Help: "HTTP requests.",
		}, []string{"method", "path", "status"}),
		HTTPRequestDuration: f.NewHistogramVec(prometheus.HistogramOpts{
			Name: "dexaflow_http_request_duration_seconds", Help: "HTTP request duration.",
		}, []string{"method", "path"}),
		AuthFailures: f.NewCounterVec(prometheus.CounterOpts{
			Name: "dexaflow_auth_failures_total", Help: "Authentication failures by reason.",
		}, []string{"reason"}),

		AgentLegacyAttemptTokens: f.NewCounter(prometheus.CounterOpts{
			Name: "dexaflow_agent_legacy_attempt_token_total",
			Help: "Agent RPCs authenticated by a task token without the attempt_epoch claim: one minted before the upgrade, " +
				"or one an old replica renewed or exchanged during a rolling upgrade. Reports from such a token are read as epoch 0. " +
				"It falls to zero once the rollout has finished and every pre-upgrade attempt has finished; a later release rejects such tokens.",
		}),

		AgentTokenRejections: f.NewCounterVec(prometheus.CounterOpts{
			Name: "dexaflow_agent_token_rejections_total",
			Help: "Agent RPCs refused for their bearer token, by reason: expired (the credential lapsed: the agent could not renew it for a whole TTL, " +
				"or its pod started after it ran out), wrong_audience (a token for another surface), bad_signature (another signing key), " +
				"wrong_issuer, not_yet_valid, malformed, invalid, or missing (no bearer at all).",
		}, []string{"reason"}),

		ReconcileInfraOverrides: f.NewCounterVec(prometheus.CounterOpts{
			Name: "dexaflow_reconcile_infra_override_total",
			Help: "Durable SUCCESS records the reconciler settled over a reaper's provisional infra mark (agent_lost, pod_lost, dispatch_lost), " +
				"by the mark overridden: a task that finished while the control plane lost track of it, recovered instead of re-run.",
		}, []string{"mark"}),

		PodsCreated: f.NewCounterVec(prometheus.CounterOpts{
			Name: "dexaflow_pods_created_total", Help: "Pods created by dag and result.",
		}, []string{"dag_id", "result"}),
		PodPendingDuration: f.NewHistogram(prometheus.HistogramOpts{
			Name: "dexaflow_pod_pending_duration_seconds", Help: "Pod pending duration.", Buckets: podBuckets,
		}),
		KubernetesAPICalls: f.NewCounterVec(prometheus.CounterOpts{
			Name: "dexaflow_kubernetes_api_calls_total", Help: "Kubernetes API calls.",
		}, []string{"operation", "result"}),

		DispatchQueueDepth: f.NewGauge(prometheus.GaugeOpts{
			Name: "dexaflow_dispatch_queue_depth", Help: "Number of dispatch requests currently buffered.",
		}),
		DispatchAtCapacity: f.NewCounter(prometheus.CounterOpts{
			Name: "dexaflow_dispatch_at_capacity_total", Help: "Dispatch requests rejected because the buffer was full.",
		}),
		DispatchLatency: f.NewHistogram(prometheus.HistogramOpts{
			Name: "dexaflow_dispatch_latency_seconds", Help: "End-to-end latency of one buffered dispatch (enqueue to worker completion).", Buckets: dispatchBuckets,
		}),
		DispatchInnerErrors: f.NewCounter(prometheus.CounterOpts{
			Name: "dexaflow_dispatch_inner_errors_total", Help: "Errors returned by the inner dispatcher inside a worker.",
		}),
		UnitMisfits: f.NewCounterVec(prometheus.CounterOpts{
			Name: "dexaflow_unit_misfit_total",
			Help: "Tasks accepted under executor.unit.enforce=warn although their resources exceed pool_slots x unit, by stage (register, set_current, dispatch).",
		}, []string{"stage"}),
		Admissions: f.NewCounterVec(prometheus.CounterOpts{
			Name: "dexaflow_dispatch_admission_total",
			Help: "Task attempts seen by the dispatch admission hooks (ADR 0100), by outcome (admitted, changed, held, refused, error, fail_open, breaker_open).",
		}, []string{"outcome"}),
		AdmissionDuration: f.NewHistogram(prometheus.HistogramOpts{
			Name:    "dexaflow_dispatch_admission_duration_seconds",
			Help:    "Time the dispatch admission hooks took for one task attempt.",
			Buckets: []float64{0.0005, 0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1},
		}),
		UnpinnedImages: f.NewCounterVec(prometheus.CounterOpts{
			Name: "dexaflow_unpinned_image_total",
			Help: "Images not pinned by digest that deploy.require_digest warned about (outcome=warned) or refused (outcome=refused), by stage (register, set_current). Dry runs are not counted.",
		}, []string{"stage", "outcome"}),
		CIOIDCExchanges: f.NewCounterVec(prometheus.CounterOpts{
			Name: "dexaflow_ci_oidc_exchange_total",
			Help: "CI OIDC token exchanges (auth.ci_oidc, ADR 0092) by issuer entry (unknown when none matched) and outcome " +
				"(issued, invalid_token, unknown_issuer, no_rule, role_missing, keys_unavailable, error).",
		}, []string{"issuer", "outcome"}),

		RedisCommandFailures: f.NewCounterVec(prometheus.CounterOpts{
			Name: "dexaflow_redis_command_failures_total",
			Help: "Redis command failures classified by reason (timeout, connection_refused, auth, canceled, other). " +
				"Alert on rate(...[5m]) to surface a degrading client-side path before user-visible XCom errors (#312 sibling).",
		}, []string{"reason"}),
		RedisDialFailures: f.NewCounterVec(prometheus.CounterOpts{
			Name: "dexaflow_redis_dial_failures_total",
			Help: "Failures at TCP/TLS dial time to Redis, classified by reason (tls_handshake, connection_refused, dns, timeout, other).",
		}, []string{"reason"}),
		RedisDialDuration: f.NewHistogram(prometheus.HistogramOpts{
			Name:    "dexaflow_redis_dial_duration_seconds",
			Help:    "Wall-clock time per Redis dial: TCP connect plus, with rediss://, the TLS handshake.",
			Buckets: []float64{0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1, 5},
		}),
		RedisPoolActive: f.NewGauge(prometheus.GaugeOpts{
			Name: "dexaflow_redis_pool_active_conns", Help: "Redis pool: connections currently checked out for a command.",
		}),
		RedisPoolIdle: f.NewGauge(prometheus.GaugeOpts{
			Name: "dexaflow_redis_pool_idle_conns", Help: "Redis pool: idle connections available for the next command.",
		}),
		RedisPoolTotalConns: f.NewGauge(prometheus.GaugeOpts{
			Name: "dexaflow_redis_pool_total_conns", Help: "Redis pool: total connections (active + idle). Saturating against PoolSize is the leading indicator of throughput issues.",
		}),
		TLSReloadFailures: f.NewCounterVec(prometheus.CounterOpts{
			Name: "dexaflow_tls_reload_failures_total",
			Help: "Rotated TLS certificate or key files that failed to load, by listener (api, agent_grpc). " +
				"The listener keeps serving the last good certificate; alert on any increase (#637).",
		}, []string{"listener"}),
		XComSweepFailures: f.NewCounter(prometheus.CounterOpts{
			Name: "dexaflow_xcom_sweep_failures_total",
			Help: "Cycles of the Postgres XCom sweep (every 10 minutes on each server process) that failed for at least one table. Values past their TTL stay in the database until a cycle succeeds.",
		}),
		XComSweptRows: f.NewCounter(prometheus.CounterOpts{
			Name: "dexaflow_xcom_swept_rows_total",
			Help: "Expired XCom values the Postgres XCom sweep removed.",
		}),
		XComTableBytes: f.NewGaugeVec(prometheus.GaugeOpts{
			Name: "dexaflow_xcom_table_bytes",
			Help: "Bytes on disk of the Postgres XCom tables, indexes and TOAST included: xcom_values (all partitions) and xcom_store (values of earlier releases). Sampled after each XCom sweep.",
		}, []string{"table"}),
		LogTailListenReconnects: f.NewCounter(prometheus.CounterOpts{
			Name: "dexaflow_log_tail_listen_reconnects_total",
			Help: "Times the listening connection of the Postgres live tail failed and was opened again. Followers on this process miss the lines sent while it was down.",
		}),
		LogTailNotifyQueueUsage: f.NewGauge(prometheus.GaugeOpts{
			Name: "dexaflow_log_tail_notify_queue_usage",
			Help: "pg_notification_queue_usage(): the share (0 to 1) of the Postgres NOTIFY queue in use, as seen by the live tail. At 1 every live tail publish fails.",
		}),
		RedisEvictionPolicySafe: f.NewGauge(prometheus.GaugeOpts{
			Name: "dexaflow_redis_eviction_policy_safe",
			Help: "1 when Redis runs maxmemory-policy noeviction, 0 when it may delete keys under memory pressure. XCom values carry a TTL, " +
				"so a volatile-* policy evicts them first and their downstream tasks fail with not found (#2354).",
		}),
		RedisUsedMemory: f.NewGauge(prometheus.GaugeOpts{
			Name: "dexaflow_redis_used_memory_bytes", Help: "Redis used_memory as reported by INFO memory.",
		}),
		RedisEvictedKeys: f.NewGauge(prometheus.GaugeOpts{
			Name: "dexaflow_redis_evicted_keys",
			Help: "Redis evicted_keys as reported by INFO stats: keys the server deleted to stay under maxmemory since it started. Resets when Redis restarts.",
		}),
		RedisPoolTimeouts: f.NewCounter(prometheus.CounterOpts{
			Name: "dexaflow_redis_pool_timeouts_total", Help: "Redis pool checkout timeouts: a caller waited PoolTimeout for an idle connection. A non-zero rate means the pool is too small or commands are too slow.",
		}),

		LogTailReplayBytes: f.NewGauge(prometheus.GaugeOpts{
			Name: "dexaflow_log_tail_replay_bytes",
			Help: "Bytes of task-log lines the on_demand live-tail gates hold for a follower who may subscribe, across all log streams. " +
				"Bounded by logs.tail.replay_budget_bytes when set.",
		}),
		LogTailReplayEvictions: f.NewCounter(prometheus.CounterOpts{
			Name: "dexaflow_log_tail_replay_evictions_total",
			Help: "Live-tail replay rings dropped to keep the total under logs.tail.replay_budget_bytes, the longest silent stream first. " +
				"A follower of a dropped stream reads the dropped lines from the stored log.",
		}),

		LogLimited: f.NewCounterVec(prometheus.CounterOpts{
			Name: "dexaflow_log_limited_total",
			Help: "Task log streams cut by a log limit: reason size is an attempt truncated at logs.max_bytes_per_attempt (once per attempt), " +
				"reason rate a run of lines dropped over logs.max_bytes_per_second (once per run). The stored log carries a marker line at each cut.",
		}, []string{"reason"}),
		LogLimitedBytes: f.NewCounterVec(prometheus.CounterOpts{
			Name: "dexaflow_log_limited_bytes_total",
			Help: "Bytes of task log lines a log limit dropped instead of storing, by reason (size or rate, as dexaflow_log_limited_total).",
		}, []string{"reason"}),

		SchedulerTenantPlanSeconds: f.NewCounterVec(prometheus.CounterOpts{
			Name: "dexaflow_scheduler_tenant_plan_seconds_total",
			Help: "Seconds the leader's ticks spent advancing the active runs of each tenant, planning, state writes and dispatch included " +
				"(tenant is the tenant id). Recorded only with scheduler.max_runs_per_tenant_per_tick set; one tenant's share of the rate " +
				"shows how much of every tick its runs take. One series per tenant with active runs, kept until the scheduler restarts.",
		}, []string{"tenant"}),
		SchedulerTenantTaskInstancesPlanned: f.NewCounterVec(prometheus.CounterOpts{
			Name: "dexaflow_scheduler_tenant_task_instances_planned_total",
			Help: "Task instances of each tenant's runs the leader's ticks planned over (tenant is the tenant id). " +
				"Recorded only with scheduler.max_runs_per_tenant_per_tick set.",
		}, []string{"tenant"}),
		APIRequestsLimited: f.NewCounterVec(prometheus.CounterOpts{
			Name: "dexaflow_api_requests_limited_total",
			Help: "API requests answered 429 by a request limit, per tenant (the tenant's name) and limit: per_tenant, per_token or writes. See server.rate_limit.",
		}, []string{"tenant", "limit"}),
		AggregateCacheLookups: f.NewCounterVec(prometheus.CounterOpts{
			Name: "dexaflow_aggregate_cache_lookups_total",
			Help: "Cached UI reads (dashboard aggregates, grid task summaries) by kind and result: hit (from the shared cache), shared (another request's query on this replica), " +
				"miss (a database query of its own) or error (the cache failed and the database answered). See ui.dashboard_cache_ttl and ui.grid_cache_ttl.",
		}, []string{"kind", "result"}),

		ResilienceBackstopDisabled: f.NewGaugeVec(prometheus.GaugeOpts{
			Name: "dexaflow_resilience_backstop_disabled",
			Help: "1 when this process booted with the resilience backstop of config_key disabled, 0 when it is in place. " +
				"Set once at boot by processes that run the scheduler; alert on max(...) > 0.",
		}, []string{"config_key"}),

		TaskQueueWait: f.NewHistogramVec(prometheus.HistogramOpts{
			Name: "dexaflow_task_queue_wait_seconds",
			Help: "Seconds from an attempt's queued_at to its first running report, by tenant; one sample per attempt, " +
				"recorded by the process that receives the report.",
			Buckets: []float64{0.5, 1, 2, 5, 10, 30, 60, 120, 300, 600, 1800, 3600},
		}, []string{"tenant"}),
		TaskOldestWaiting: f.NewGaugeVec(prometheus.GaugeOpts{
			Name: "dexaflow_task_oldest_waiting_seconds",
			Help: "Age of the oldest task attempt waiting in state (scheduled: for a pool slot, queued: for its pod or worker), by tenant. " +
				"Set by the scheduler leader every 15 seconds; a tenant with nothing waiting has no series.",
		}, []string{"tenant", "state"}),

		ExecutorFinishedPods: f.NewGaugeVec(prometheus.GaugeOpts{
			Name: "dexaflow_executor_finished_pods",
			Help: "Finished task pods the last reconciler sweep of the leader saw, collected in that sweep or not. " +
				"Growing for minutes means the sweep's delete budget (executor.pod_gc_share) falls behind the finish rate.",
		}, nil),

		PlanFeedXminAge: f.NewGaugeVec(prometheus.GaugeOpts{
			Name: "dexaflow_scheduler_plan_feed_xmin_age_seconds",
			Help: "Seconds the xmin of the plan feed watermark has not moved, or, while a new leader waits for the horizon before it loads its view, how long it has waited. " +
				"Growing means a long transaction holds the horizon back and the feed cannot be pruned below it. A replica that does not lead reports 0.",
		}, nil),
		PlanFeedRows: f.NewGaugeVec(prometheus.GaugeOpts{
			Name: "dexaflow_scheduler_plan_feed_rows",
			Help: "Rows in the plan_changes feed, counted up to ten million at most every 30 seconds by the leader, after a prune or while it waits for the horizon. A replica that does not lead reports 0.",
		}, nil),
		SchedulerResyncDrift: f.NewCounterVec(prometheus.CounterOpts{
			Name: "dexaflow_scheduler_resync_drift_total",
			Help: "Differences the incremental tick's resync found between the leader's kept view and a fresh read, by field. " +
				"Any increase is a bug: the fresh value replaced the kept one, so its effect lasted one resync interval at most.",
		}, []string{"field"}),
		SchedulerShadowDrift: f.NewCounterVec(prometheus.CounterOpts{
			Name: "dexaflow_scheduler_shadow_drift_total",
			Help: "Runs that scheduler.incremental_tick shadow found planned differently by the incremental and the full tick, by kind. " +
				"Shadow applies the full tick; the incremental tick may be turned on only while this stays at zero.",
		}, []string{"kind"}),

		BuildInfo: f.NewGaugeVec(prometheus.GaugeOpts{
			Name: "dexaflow_build_info",
			Help: "Always 1, labeled with the version, commit and Go version of the binary and the role the process runs. " +
				"count by (version) (dexaflow_build_info) > 1 means a rollout left replicas on another version.",
		}, []string{"version", "commit", "go_version", "role"}),

		RetentionRowsDeleted: f.NewCounterVec(prometheus.CounterOpts{
			Name: "dexaflow_retention_rows_deleted_total", Help: "Metadata rows the retention janitor deleted, by table.",
		}, []string{"table"}),
		RetentionRowsEligible: f.NewGaugeVec(prometheus.GaugeOpts{
			Name: "dexaflow_retention_rows_eligible", Help: "Rows the last retention dry run found eligible for deletion, by table, summed across all tenants.",
		}, []string{"table"}),
		RetentionCycleDuration: f.NewHistogram(prometheus.HistogramOpts{
			Name:    "dexaflow_retention_cycle_duration_seconds",
			Help:    "Wall-clock duration of one retention janitor cycle, pauses included.",
			Buckets: []float64{0.1, 1, 10, 30, 60, 300, 900, 1800},
		}),
		UsageEventsLag: f.NewGauge(prometheus.GaugeOpts{
			Name: "dexaflow_usage_events_lag_seconds",
			Help: "Age of the oldest usage event the service API cannot serve yet because an older transaction is still open; 0 while usage events are not recorded. Set by the scheduler leader.",
		}),
		TaskAttempts: f.NewCounterVec(prometheus.CounterOpts{
			Name: "dexaflow_task_attempts_total",
			Help: "Finished task attempts by tenant and the state each first ended in, from the usage events; with observability.usage_metrics on. Counted by the scheduler leader from the moment it took the lead.",
		}, []string{"tenant", "state"}),
		TaskSlotSeconds: f.NewCounterVec(prometheus.CounterOpts{
			Name: "dexaflow_task_slot_seconds_total",
			Help: "Pool slots times run time of finished task attempts by tenant, from the usage events; with observability.usage_metrics on. Counted by the scheduler leader from the moment it took the lead.",
		}, []string{"tenant"}),
	}
}

// ObserveTaskQueueWait records one attempt's wait from queued to running.
func (m *Metrics) ObserveTaskQueueWait(tenant string, seconds float64) {
	if m == nil || m.TaskQueueWait == nil {
		return
	}
	m.TaskQueueWait.WithLabelValues(tenant).Observe(seconds)
}

// WaitingAge is one series of dexaflow_task_oldest_waiting_seconds.
type WaitingAge struct {
	Tenant     string
	State      string
	AgeSeconds float64
}

// SetOldestWaiting replaces every dexaflow_task_oldest_waiting_seconds series
// with ages, so a tenant that stopped waiting drops out. A nil ages clears it.
func (m *Metrics) SetOldestWaiting(ages []WaitingAge) {
	if m == nil || m.TaskOldestWaiting == nil {
		return
	}
	m.TaskOldestWaiting.Reset()
	for _, a := range ages {
		m.TaskOldestWaiting.WithLabelValues(a.Tenant, a.State).Set(a.AgeSeconds)
	}
}

// SetExecutorFinishedPods sets dexaflow_executor_finished_pods to the
// finished task pods the last sweep saw.
func (m *Metrics) SetExecutorFinishedPods(n int) {
	if m == nil || m.ExecutorFinishedPods == nil {
		return
	}
	m.ExecutorFinishedPods.WithLabelValues().Set(float64(n))
}

// SetPlanFeedXminAge sets dexaflow_scheduler_plan_feed_xmin_age_seconds.
func (m *Metrics) SetPlanFeedXminAge(d time.Duration) {
	if m == nil || m.PlanFeedXminAge == nil {
		return
	}
	m.PlanFeedXminAge.WithLabelValues().Set(d.Seconds())
}

// RecordSchedulerResyncDrift counts one drifted field the resync repaired.
func (m *Metrics) RecordSchedulerResyncDrift(field string) {
	if m == nil || m.SchedulerResyncDrift == nil {
		return
	}
	m.SchedulerResyncDrift.WithLabelValues(field).Inc()
}

// RecordSchedulerShadowDrift counts one difference shadow mode found.
func (m *Metrics) RecordSchedulerShadowDrift(kind string) {
	if m == nil || m.SchedulerShadowDrift == nil {
		return
	}
	m.SchedulerShadowDrift.WithLabelValues(kind).Inc()
}

// SetPlanFeedRows sets dexaflow_scheduler_plan_feed_rows.
func (m *Metrics) SetPlanFeedRows(n int64) {
	if m == nil || m.PlanFeedRows == nil {
		return
	}
	m.PlanFeedRows.WithLabelValues().Set(float64(n))
}

// RecordBuildInfo sets dexaflow_build_info for this process. It replaces any
// series an earlier call left, so a process never reports two versions.
func (m *Metrics) RecordBuildInfo(info version.Info, role string) {
	if m == nil || m.BuildInfo == nil {
		return
	}
	m.BuildInfo.Reset()
	m.BuildInfo.WithLabelValues(info.Version, info.GitCommit, info.GoVersion, role).Set(1)
}

// RecordTaskAttempt counts one finished attempt of tenant in state and adds
// its slot seconds.
func (m *Metrics) RecordTaskAttempt(tenant, state string, slotSeconds float64) {
	m.TaskAttempts.WithLabelValues(tenant, state).Inc()
	if slotSeconds > 0 {
		m.TaskSlotSeconds.WithLabelValues(tenant).Add(slotSeconds)
	}
}

// SetUsageEventsLag sets the age of the oldest usage event held back.
func (m *Metrics) SetUsageEventsLag(d time.Duration) {
	m.UsageEventsLag.Set(d.Seconds())
}

// RecordRetentionDeleted counts n rows the retention janitor deleted from table.
func (m *Metrics) RecordRetentionDeleted(table string, n int64) {
	m.RetentionRowsDeleted.WithLabelValues(table).Add(float64(n))
}

// RecordRetentionEligible sets the rows a retention dry run found eligible in table.
func (m *Metrics) RecordRetentionEligible(table string, n int64) {
	m.RetentionRowsEligible.WithLabelValues(table).Set(float64(n))
}

// RecordXComSweep counts one cycle of the Postgres XCom sweep: the rows it
// removed and whether it failed (#3012).
func (m *Metrics) RecordXComSweep(rows int64, failed bool) {
	if rows > 0 {
		m.XComSweptRows.Add(float64(rows))
	}
	if failed {
		m.XComSweepFailures.Inc()
	}
}

// SetXComTableBytes records the size of the Postgres XCom tables.
func (m *Metrics) SetXComTableBytes(values, legacy int64) {
	m.XComTableBytes.WithLabelValues("xcom_values").Set(float64(values))
	m.XComTableBytes.WithLabelValues("xcom_store").Set(float64(legacy))
}

// ListenReconnected counts one reconnect of the Postgres live tail's
// listening connection (logs.PostgresTailObserver).
func (m *Metrics) ListenReconnected() { m.LogTailListenReconnects.Inc() }

// NotifyQueueUsage records pg_notification_queue_usage()
// (logs.PostgresTailObserver).
func (m *Metrics) NotifyQueueUsage(usage float64) { m.LogTailNotifyQueueUsage.Set(usage) }

// ObserveRetentionCycle observes the duration of one retention cycle.
func (m *Metrics) ObserveRetentionCycle(d time.Duration) {
	m.RetentionCycleDuration.Observe(d.Seconds())
}

// RecordRedisCommandFailure increments the per-reason command failure counter
// (#312 sibling, paralleling #311's step-down reason). Caller is the go-redis
// hook's ProcessHook: it classifies the error before incrementing so the
// label cardinality stays bounded.
func (m *Metrics) RecordRedisCommandFailure(reason string) {
	m.RedisCommandFailures.WithLabelValues(reason).Inc()
}

// RecordRedisDialFailure increments the per-reason dial failure counter.
// Separated from command failures because a dial failure means we never even
// reached the Redis instance: the cause is upstream (DNS, TLS, network),
// not Redis itself.
func (m *Metrics) RecordRedisDialFailure(reason string) {
	m.RedisDialFailures.WithLabelValues(reason).Inc()
}

// ObserveRedisDialDuration records one TCP/TLS dial latency sample.
func (m *Metrics) ObserveRedisDialDuration(d time.Duration) {
	m.RedisDialDuration.Observe(d.Seconds())
}

// UpdateRedisPoolStats refreshes the three pool gauges. The internal/serverapp
// goroutine that calls this scrapes go-redis's PoolStats every N seconds.
func (m *Metrics) UpdateRedisPoolStats(active, idle, total uint32) {
	m.RedisPoolActive.Set(float64(active))
	m.RedisPoolIdle.Set(float64(idle))
	m.RedisPoolTotalConns.Set(float64(total))
}

// RecordRedisPoolTimeout increments the pool-checkout timeout counter. The
// go-redis hook fires this when a caller waited PoolTimeout for an idle
// connection: the leading indicator that the pool is too small for the
// command rate.
func (m *Metrics) RecordRedisPoolTimeout() { m.RedisPoolTimeouts.Inc() }

// SetRedisMemory publishes what INFO reports about the Redis eviction policy,
// used memory and evicted keys (#2354). No-op on a nil receiver.
func (m *Metrics) SetRedisMemory(evictionSafe bool, usedBytes, evictedKeys int64) {
	if m == nil {
		return
	}
	v := 0.0
	if evictionSafe {
		v = 1
	}
	m.RedisEvictionPolicySafe.Set(v)
	m.RedisUsedMemory.Set(float64(usedBytes))
	m.RedisEvictedKeys.Set(float64(evictedKeys))
}

// SetLogTailReplayBytes reports what the live-tail gates hold for replay.
// No-op on a nil receiver.
func (m *Metrics) SetLogTailReplayBytes(n int64) {
	if m == nil {
		return
	}
	m.LogTailReplayBytes.Set(float64(n))
}

// RecordTaskLogLimited counts one cut of a log limit and the bytes it
// dropped (agentrpc.LogLimitMeter). No-op on a nil receiver.
func (m *Metrics) RecordTaskLogLimited(reason string, droppedBytes int64) {
	if m == nil {
		return
	}
	m.LogLimited.WithLabelValues(reason).Inc()
	m.LogLimitedBytes.WithLabelValues(reason).Add(float64(droppedBytes))
}

// RecordLogTailReplayEviction counts a replay ring the budget dropped. No-op
// on a nil receiver.
func (m *Metrics) RecordLogTailReplayEviction() {
	if m == nil {
		return
	}
	m.LogTailReplayEvictions.Inc()
}

// RecordSchedulerTenantTick adds one tick's time and planned task instances
// for one tenant to its counters (#2327). No-op on a nil receiver.
func (m *Metrics) RecordSchedulerTenantTick(tenant string, d time.Duration, taskInstances int) {
	if m == nil {
		return
	}
	m.SchedulerTenantPlanSeconds.WithLabelValues(tenant).Add(d.Seconds())
	m.SchedulerTenantTaskInstancesPlanned.WithLabelValues(tenant).Add(float64(taskInstances))
}

// RecordAggregateCache counts one dashboard aggregate read (#2359). No-op on
// a nil receiver.
func (m *Metrics) RecordAggregateCache(kind, result string) {
	if m == nil {
		return
	}
	m.AggregateCacheLookups.WithLabelValues(kind, result).Inc()
}

// RecordRequestLimited counts one request refused by limit for tenant
// (#2739). No-op on a nil receiver.
func (m *Metrics) RecordRequestLimited(tenant, limit string) {
	if m == nil {
		return
	}
	m.APIRequestsLimited.WithLabelValues(tenant, limit).Inc()
}

// RecordResilienceBackstop sets the boot posture of the backstop of key:
// disabled or in place. No-op on a nil receiver.
func (m *Metrics) RecordResilienceBackstop(key string, disabled bool) {
	if m == nil {
		return
	}
	v := 0.0
	if disabled {
		v = 1
	}
	m.ResilienceBackstopDisabled.WithLabelValues(key).Set(v)
}

// RecordTLSReloadFailure counts one rotated certificate pair that failed to
// load on the given listener. It is a no-op on a nil receiver so a caller
// without metrics wired needs no guard.
func (m *Metrics) RecordTLSReloadFailure(listener string) {
	if m == nil {
		return
	}
	m.TLSReloadFailures.WithLabelValues(listener).Inc()
}

// RecordHTTPRequest records a completed HTTP request (count + duration).
func (m *Metrics) RecordHTTPRequest(method, path string, status int, dur time.Duration) {
	m.HTTPRequests.WithLabelValues(method, path, strconv.Itoa(status)).Inc()
	m.HTTPRequestDuration.WithLabelValues(method, path).Observe(dur.Seconds())
}

// RecordSchedulerWokenTick counts one scheduler tick started early by a task
// completion (scheduler.eager_promotion).
func (m *Metrics) RecordSchedulerWokenTick() { m.SchedulerWokenTicks.Inc() }

// RecordSchedulerDecision records one scheduler decision by type.
func (m *Metrics) RecordSchedulerDecision(decisionType string) {
	m.SchedulerDecisions.WithLabelValues(decisionType).Inc()
}

// RecordAlert counts one on-failure alert dispatch (#424) by dag, channel type,
// and outcome ("sent" or "failed"). Satisfies failurealert.Recorder.
func (m *Metrics) RecordAlert(dagID, channelType, result string) {
	m.AlertsDispatched.WithLabelValues(dagID, channelType, result).Inc()
}

// RecordLineageEvent counts one OpenLineage event by result (ADR 0059).
func (m *Metrics) RecordLineageEvent(result string) {
	m.LineageEvents.WithLabelValues(result).Inc()
}

// RecordReplicaFallback counts a read that fell back from the read replica to
// the primary (#2331).
func (m *Metrics) RecordReplicaFallback(reason string) {
	m.ReplicaFallbacks.WithLabelValues(reason).Inc()
}

// RecordSchedulerStepDown increments the leader step-down counter (#311). The
// reason label lets operators distinguish a transient lock_released (pgx blip)
// from a check_timeout (the lock-check failed repeatedly) or a clean shutdown,
// so they can alert on the rate of the noisy reasons without paging on
// expected shutdowns.
func (m *Metrics) RecordSchedulerStepDown(reason string) {
	m.SchedulerStepDowns.WithLabelValues(reason).Inc()
}

// ObserveSchedulerReacquire records the wall-clock duration of a step-down →
// re-acquire cycle (#311). Use the histogram's P99 in alerts: a P99 growing
// past a second indicates churn that is starting to delay scheduling.
func (m *Metrics) ObserveSchedulerReacquire(d time.Duration) {
	m.SchedulerReacquire.Observe(d.Seconds())
}

// ObserveSchedulerLoop records the wall time of one leader scheduler tick, the
// SLI dexaflow_scheduler_loop_duration_seconds exists for (#1186). It satisfies
// scheduler.Recorder.
func (m *Metrics) ObserveSchedulerLoop(d time.Duration) {
	m.SchedulerLoopDuration.Observe(d.Seconds())
}

// ObserveScheduleDelay records how late a scheduled run was created, from its
// slot to its creation (#2175). It satisfies scheduler.Recorder.
func (m *Metrics) ObserveScheduleDelay(d time.Duration) {
	m.ScheduleDelay.Observe(d.Seconds())
}

// RecordTaskRetry counts one retry the scheduler released for a task (its
// up_for_retry reset to none with a new try number). It satisfies
// scheduler.Recorder.
func (m *Metrics) RecordTaskRetry(dagID, taskID string) {
	m.TaskRetries.WithLabelValues(dagID, taskID).Inc()
}

// ObservePodCreation counts one task pod create by dag and result ("success"
// or "error", ADR 0010) and observes the API call's latency. It satisfies
// executor.PodCreationRecorder.
func (m *Metrics) ObservePodCreation(dagID, result string, d time.Duration) {
	m.PodsCreated.WithLabelValues(dagID, result).Inc()
	m.TaskPodCreationDuration.Observe(d.Seconds())
}

// RecordTaskTransition records a task instance state transition.
func (m *Metrics) RecordTaskTransition(from, to, dagID string) {
	m.TaskStateTransitions.WithLabelValues(from, to, dagID).Inc()
}

// RecordUndispatchable records a task that became queued but has no executor to
// launch it (e.g. pod dispatch disabled), so an operator can distinguish a
// resource/config gap from an actual bug.
func (m *Metrics) RecordUndispatchable(reason string) {
	m.TasksUndispatchable.WithLabelValues(reason).Inc()
}

// RecordTaskDuration records how long a task took to execute, in seconds.
func (m *Metrics) RecordTaskDuration(dagID, taskID, taskType string, seconds float64) {
	m.TaskDuration.WithLabelValues(dagID, taskID, taskType).Observe(seconds)
}

// RecordDispatchQueueDepth sets the current depth of the buffered dispatch
// queue (#127). Sampled on every successful enqueue.
func (m *Metrics) RecordDispatchQueueDepth(depth int) {
	m.DispatchQueueDepth.Set(float64(depth))
}

// RecordDispatchAtCapacity counts one rejection because the buffered dispatch
// queue was full. Each rejection means the scheduler will retry on the next
// tick: a rising rate signals the pool needs more workers or a deeper queue.
func (m *Metrics) RecordDispatchAtCapacity() { m.DispatchAtCapacity.Inc() }

// RecordDispatchLatencySeconds observes one end-to-end dispatch latency, from
// enqueue to the worker's inner-dispatcher return, for every buffered dispatch
// (successful or not).
func (m *Metrics) RecordDispatchLatencySeconds(seconds float64) {
	m.DispatchLatency.Observe(seconds)
}

// RecordLegacyAttemptToken counts one agent RPC authenticated by a task token
// without an attempt_epoch claim (ADR 0051 amendment). It satisfies
// agentrpc.LegacyTokenRecorder.
func (m *Metrics) RecordLegacyAttemptToken() { m.AgentLegacyAttemptTokens.Inc() }

// RecordAgentTokenRejection counts one agent RPC refused for its bearer token.
// It satisfies agentrpc.TokenRejectionRecorder.
func (m *Metrics) RecordAgentTokenRejection(reason string) {
	m.AgentTokenRejections.WithLabelValues(reason).Inc()
}

// RecordInfraOverride counts one durable SUCCESS settled over an infra mark.
// It satisfies executor.InfraOverrideRecorder.
func (m *Metrics) RecordInfraOverride(mark string) {
	m.ReconcileInfraOverrides.WithLabelValues(mark).Inc()
}

// RecordDispatchInnerError counts one error returned by the inner dispatcher
// inside a worker: typically a Kubernetes API failure or pod-create rejection.
func (m *Metrics) RecordDispatchInnerError() { m.DispatchInnerErrors.Inc() }

// RecordUnitMisfit counts one task let through under executor.unit.enforce=warn
// although it does not fit its size. It satisfies dispatch.UnitMisfitRecorder
// and api.UnitMisfitRecorder.
func (m *Metrics) RecordUnitMisfit(stage string) { m.UnitMisfits.WithLabelValues(stage).Inc() }

// RecordAdmission counts one attempt's admission outcome and how long the
// hooks took. It satisfies dispatch.AdmissionRecorder.
func (m *Metrics) RecordAdmission(outcome string, took time.Duration) {
	m.Admissions.WithLabelValues(outcome).Inc()
	m.AdmissionDuration.Observe(took.Seconds())
}

// RecordUnpinnedImage counts one image not pinned by digest that
// deploy.require_digest warned about or refused at stage. It satisfies
// api.UnpinnedImageRecorder.
func (m *Metrics) RecordUnpinnedImage(stage, outcome string) {
	m.UnpinnedImages.WithLabelValues(stage, outcome).Inc()
}

// RecordCIOIDCExchange counts one CI OIDC token exchange. It satisfies
// api.CIOIDCExchangeRecorder.
func (m *Metrics) RecordCIOIDCExchange(issuer, outcome string) {
	m.CIOIDCExchanges.WithLabelValues(issuer, outcome).Inc()
}
