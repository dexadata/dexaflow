// Package serverapp wires and runs the Dexaflow control plane: the HTTP API,
// auth, metrics, and (when enabled) the scheduler. cmd/dexaflow-server is a
// thin caller of it (ADR 0099).
package serverapp

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"github.com/dexadata/dexaflow/internal/api"
	"github.com/dexadata/dexaflow/internal/auth"
	"github.com/dexadata/dexaflow/internal/config"
	"github.com/dexadata/dexaflow/internal/envcompat"
	"github.com/dexadata/dexaflow/internal/logs"
	"github.com/dexadata/dexaflow/internal/observability"
	"github.com/dexadata/dexaflow/internal/secrets"
	"github.com/dexadata/dexaflow/internal/storage"
	"github.com/dexadata/dexaflow/internal/version"
	"github.com/dexadata/dexaflow/internal/workspace"
	"github.com/dexadata/dexaflow/internal/xcom"
	"github.com/dexadata/dexaflow/pkg/admission"
)

// startupConfig loads the configuration Run serves with and refuses one,
// or a combination with opts, the server cannot start on.
func startupConfig(opts Options) (*config.ServerConfig, error) {
	cfg, err := loadConfig(opts)
	if err != nil {
		return nil, err
	}
	if verr := validateStartup(cfg); verr != nil {
		return nil, verr
	}
	if verr := validateAPIOptions(cfg, opts.TrustedIssuer, opts.TrustedIssuerOrigins); verr != nil {
		return nil, verr
	}
	return cfg, nil
}

// applyLegacyPaths keeps an install upgraded in place on the leoflow paths
// its defaults gave it before 0.6.0, when only those exist on this host, and
// logs one warning per path kept (#2155). A configuration passed in through
// opts.Config is the embedder's own and is left as given.
func applyLegacyPaths(opts Options, cfg *config.ServerConfig, logger *slog.Logger) {
	if opts.Config != nil {
		return
	}
	for _, w := range cfg.ResolveLegacyPaths() {
		logger.Warn(w)
	}
}

// loadConfig returns opts.Config, or when it is nil the configuration the
// binary loads: the file opts.ConfigFile names, or else the one
// LEOFLOW_CONFIG names (mirrored from DEXAFLOW_CONFIG), then the
// environment.
func loadConfig(opts Options) (*config.ServerConfig, error) {
	if opts.Config != nil {
		return opts.Config, nil
	}
	file := opts.ConfigFile
	if file == "" {
		file = os.Getenv("LEOFLOW_CONFIG")
	}
	loaded, err := config.LoadServer(file, nil)
	if err != nil {
		return nil, fmt.Errorf("loading config: %w", err)
	}
	return loaded, nil
}

// openVerifiedPostgres opens the pool and waits, serving only the probes and
// metrics, until the schema is one this binary can serve (ADR 0090 decision
// 1), instead of exiting into a crash loop on an absent or behind schema. The
// check is a read-only SELECT, so it works for the migration-less role:api
// (ADR 0049); the blessed Helm path applies migrations in a
// pre-install/upgrade Job before any role starts.
func openVerifiedPostgres(ctx context.Context, cfg *config.ServerConfig, tel *observability.Telemetry) (*storage.Postgres, error) {
	pg, err := storage.NewPostgres(ctx, dbOptions(openedPools(cfg)))
	if err != nil {
		return nil, err
	}
	// Registered before the schema wait, so a pod that waits still shows its
	// pools; the probe's own pool keeps readiness green while the request pool
	// is exhausted, and these series are what shows it (#1049).
	tel.Registry.MustRegister(storage.NewPoolCollector(pg))
	// A pod that was serving keeps the metric current through its readiness
	// probe, so an emptied database shows on dexaflow_schema_ready too.
	pg.SetSchemaObserver(tel.Metrics.RecordSchemaState)
	// Its readiness log names the same command as the boot gate.
	pg.SetRecoveryHint(newRecoveryHint(cfg).forClass)
	if werr := awaitSchema(ctx, cfg, tel, pg); werr != nil {
		pg.Close()
		return nil, werr
	}
	// With row level security on, the main pool binds every request's
	// connection to its tenant (ADR 0104). The binding is only a barrier when
	// the tables enforce it and the server's role does not bypass it, so a
	// half-done setup refuses to boot instead of looking protected.
	if cfg.Database.RowLevelSecurity {
		if rerr := pg.CheckRowSecurity(ctx); rerr != nil {
			pg.Close()
			return nil, rerr
		}
	}
	return pg, nil
}

// Options are the components a caller of pkg/server supplies instead of, or
// next to, the ones the configuration builds.
type Options struct {
	// Config is the configuration to run with. Nil loads it the way the
	// binary does.
	Config *config.ServerConfig
	// ConfigFile, when set and Config is nil, is the config file to read in
	// place of the one DEXAFLOW_CONFIG names. The environment still applies
	// on top of it.
	ConfigFile string
	// AdmissionHooks run before the configured webhook, in this order
	// (ADR 0100 §6).
	AdmissionHooks []admission.Hook
	// LogSink, when set, stores task logs in place of the sink logs.backend
	// would build (ADR 0099 §3). The caller owns it: the server never closes
	// it.
	LogSink logs.Sink
	// XComBackend, when set, stores XCom values in place of Redis or the
	// embedded Postgres store (ADR 0099 §3). Redis, when configured, still
	// serves the live log tail. The caller owns the backend.
	XComBackend xcom.Backend
	// UIServer, when set, is served in place of the embedded SPA (ADR 0099
	// §3).
	UIServer api.UIServer
	// Authenticator, when set, checks the request tokens the engine's own
	// authenticator does not recognize and takes password sign-in (ADR 0099
	// §3, §6).
	Authenticator auth.Authenticator
	// TrustedIssuer, when set, verifies trusted-issuer handoffs posted from
	// TrustedIssuerOrigins in place of auth.trusted_issuer, which must then be
	// empty.
	TrustedIssuer        api.TrustedIssuer
	TrustedIssuerOrigins []string
}

// serverServiceName is the service.name of the control plane's spans;
// OTEL_SERVICE_NAME overrides it (#3057).
const serverServiceName = "dexaflow-server"

// Run builds every component and serves until ctx is done. A nil
// opts.Config is loaded the way the binary loads it: the config file named
// by DEXAFLOW_CONFIG (or LEOFLOW_CONFIG), then the environment. Its error
// maps to the process exit code through ExitCode.
func Run(ctx context.Context, opts Options) error {
	cfg, err := startupConfig(opts)
	if err != nil {
		return err
	}

	tel, shutdownTel, err := observability.Setup(ctx, observability.Config{
		ServiceName:    serverServiceName,
		LogLevel:       cfg.Observability.LogLevel,
		LogFormat:      cfg.Observability.LogFormat,
		OTelEnabled:    cfg.Observability.OTel.Enabled,
		OTelEndpoint:   cfg.Observability.OTel.Endpoint,
		SampleRatio:    cfg.Observability.OTel.SampleRatio,
		SkipProbeSpans: cfg.Observability.OTel.SkipProbeSpans,
	})
	if err != nil {
		return fmt.Errorf("observability setup: %w", err)
	}
	defer shutdownTel()
	// Point Go's package-level slog at the same handler. This does NOT replace
	// injection, and both exist deliberately: a component that needs a specific
	// logger takes one (logs.NewDurableSink, the gRPC interceptors), because a
	// library must honor the contract its owner configured rather than depend on
	// its caller having reassigned a global. But injection only covers the seams
	// that have actually been threaded, and internal/agentrpc alone still makes
	// two dozen bare slog calls (token-review rejections, secret-liveness
	// denials, the log stream's failed final flush), every one of which landed as
	// plain text on stderr, outside the configured format and level, where
	// nothing that collects the control plane's logs would see it. That is what
	// left the eviction-log failure modes unmeasurable (#918). One line fixes
	// every remaining site and takes nothing away from injection.
	slog.SetDefault(tel.Logger)
	applyLegacyPaths(opts, cfg, tel.Logger)
	warnStartup(cfg, tel.Logger)
	recordResiliencePosture(cfg, tel.Metrics)
	tel.Metrics.RecordBuildInfo(version.Get(), cfg.Server.EffectiveRole())

	// Lite only: the key-migration lock is held before anything reads or writes
	// a stored secret, and the server stops if it is lost (ADR 0065 section 3).
	pg, ctx, releaseKeyLock, err := openPostgresHoldingKeyLock(ctx, cfg, tel)
	if err != nil {
		return stoppedWhileWaiting(err, tel.Logger)
	}
	defer pg.Close()
	defer releaseKeyLock()
	// A readiness probe that finds the database replaced under this process
	// stops it (ADR 0090 decision 5).
	ctx, releaseReplaced := stopOnReplaced(ctx, pg)
	defer releaseReplaced()
	// An unset auth.secret_scoping takes the install default before the API
	// and the agent server read it.
	if serr := resolveSecretScoping(ctx, cfg, databaseSecretScopingDefault(pg), tel.Logger); serr != nil {
		return serr
	}
	// Every replica, in every role, records its release and capabilities, so
	// the leader claims DAG callbacks only once the whole control plane
	// handles them (ADR 0113, section 6).
	go heartbeatReplica(ctx, storage.NewControlPlaneReplicas(pg), replicaName(), version.Get().Version, replicaBeat, tel.Logger)

	// Datastore for XCom + live-log tailing: Redis on the Redis datastore
	// (ADR 0006), Postgres and in-process backends on the Postgres datastore
	// (Lite, ADR 0026; Cluster with datastore: postgres, ADR 0117).
	xcomBackend, logTailer, redisHealth, dsCleanup, err := selectDatastore(ctx, cfg, pg, opts.XComBackend, tel.Logger, tel.Metrics)
	if err != nil {
		return err
	}
	defer dsCleanup()

	repo, reads, closeReads, err := openRepositories(ctx, cfg, pg, xcomBackend, tel)
	if err != nil {
		return err
	}
	defer closeReads()
	authn := newJWTAuthenticator(cfg, repo)
	execStore := storage.NewExecutionStore(pg)
	if tel.Metrics != nil {
		execStore.SetQueueWaitObserver(tel.Metrics.ObserveTaskQueueWait)
	}
	xcomSvc := xcom.NewService(xcomBackend, storage.NewXComIndex(pg), xcom.DefaultTTL)
	xcomReader := storage.NewXComReader(pg, xcomBackend)
	// A secret rotation (#2689): tokens signed with a previous secret still
	// verify until they lapse; every new or renewed token uses the current one.
	authn.AcceptPreviousSecrets(cfg.Auth.JWT.PreviousSecrets)

	if err := bootstrapAdmin(ctx, repo, cfg.Bootstrap, tel.Logger); err != nil {
		return err
	}
	// The name check needs the database, so it cannot live in warnStartup with the
	// rest. It is bounded because it is still on the boot path ahead of the
	// listener: a hung lookup must not hold the probe endpoint down (the same
	// reason discovery is bounded), and its bound is counted in the startup-probe
	// budget.
	//
	// It runs AFTER bootstrapAdmin, and that order is the whole point. The break-glass
	// check asks whether a listed address has a local password login, and the
	// bootstrap admin is the only such account a fresh install has. Running first
	// meant a first install with bootstrap.password set and admin@dexaflow.local in
	// break_glass_emails, which is the chart's own documented posture, warned that
	// its escape hatch does not open when it does. It cleared on the next restart,
	// which is worse than plainly wrong: wrong on the one boot an operator reads,
	// right afterwards, and that is how a whole family of warnings gets learned as
	// noise. Found by installing the chart, not by any test.
	warnOIDCNames(ctx, repo, cfg, tel.Logger)
	// Only a log line, so it does not hold the boot.
	go noteTenancy(ctx, repo, cfg, tel.Logger)

	logSink, closeSink, lerr := selectLogSink(ctx, cfg, opts.LogSink, tel.Logger)
	if lerr != nil {
		return lerr
	}
	// Deferred before the scheduler side's stop, so it runs after the agent
	// streams have drained and their writers made the last flush.
	defer closeSink()
	// Secrets are served over the agent channel only when explicitly allowed
	// insecure (dev) until gRPC TLS lands (issue #58); otherwise the handlers
	// fail closed on a plaintext channel.
	allowInsecureSecrets := cfg.Agent.AllowInsecureSecrets
	// Edition-gated boot guards (#58, #281): a Pro deployment must not ship
	// secrets over a plaintext channel (the insecure escape hatch) and must have
	// TLS on the agent gRPC channel. Lite (edition=lite) and the unmarked default
	// (edition="") still tolerate the plaintext dev loop.
	if err := guardEditionSecurity(cfg.UI.Edition, allowInsecureSecrets, cfg.Server.GRPCTLSCert, cfg.Server.GRPCTLSKey); err != nil {
		return err
	}
	// Role gating (ADR 0049). "all" (the default, and Lite's only mode) serves both
	// sides, so both predicates are true and the wiring below is identical to the
	// pre-0049 monolith. The "scheduler" role runs the agent gRPC, the scheduler
	// loop, and the janitors; the "api" role runs the HTTP API + UI. Metrics run in
	// every role. The Helm two-Deployment rendering that lets an operator select a
	// role is a later phase; today the flag is process-level and covered by tests.
	servesAPI := cfg.Server.ServesAPI()
	servesScheduler := cfg.Server.ServesScheduler()

	// Start the scheduler-role components (agent gRPC, janitors, scheduler loop +
	// dispatch). In the api role this starts nothing and returns a nil health handle
	// + no-op stop; in "all"/"scheduler" it is the pre-0049 wiring unchanged.
	schedulerHealth, podDispatch, stopScheduler, serr := startSchedulerSide(ctx, cfg, pg, repo, execStore, authn, serverXCom{svc: xcomSvc, backend: xcomBackend, embedded: opts.XComBackend != nil}, logSink, logTailer, allowInsecureSecrets, servesScheduler, opts.AdmissionHooks, tel.Logger, tel.Metrics)
	if serr != nil {
		return serr
	}
	defer stopScheduler()

	executorInfo := api.ExecutorInfo{
		PodDispatchEnabled:    executorDispatchEnabled(cfg, servesScheduler, podDispatch),
		TaskNamespace:         cfg.Executor.TaskNamespace,
		AgentControlPlaneAddr: agentControlPlaneAddr(cfg),
	}

	// Dependency health probes (Postgres, and Redis when configured). Built once
	// and shared read-only by the API's /readyz and the metrics-port /readyz.
	checks := healthChecks(pg, redisHealth)

	schedulerHealth = sharedSchedulerHealth(schedulerHealth, pg, servesAPI, servesScheduler)

	// The API side (HTTP + embedded UI) is built only in the api/"all" role. The
	// scheduler role serves no API, so none of the UI/handler machinery is even
	// constructed: apiSrv stays nil and serveHTTP omits it.
	aggStore, closeAggStore := aggregateStore(cfg, tel.Logger)
	defer closeAggStore()
	apiSrv, aerr := startAPISide(ctx, cfg, tel, authn, pg, repo, xcomReader, logSink, logTailer, checks, executorInfo, schedulerHealth, servesAPI, apiExtras{ui: opts.UIServer, authenticator: opts.Authenticator, issuer: opts.TrustedIssuer, issuerOrigins: opts.TrustedIssuerOrigins, sharedLimits: sharedRateLimits(cfg, redisHealth, pg), requestLimiter: requestLimiter(cfg, redisHealth, tel.Logger), aggregates: aggStore, reads: reads})
	if aerr != nil {
		return aerr
	}

	// The metrics listener also serves /healthz + /readyz in every role so a
	// scheduler-only pod (ADR 0049), which serves no API, still has a probe target
	// for the kubelet. Additive on the api/"all" role, whose probes still hit the
	// HTTP port.
	//nolint:contextcheck // the readiness handler runs under each request's own context
	metricsSrv := newHTTPServer(cfg.Server.MetricsAddr, api.ObservabilityHandler(tel.Registry, checks, append(observabilityOptions(cfg), api.WithLivenessCheck(schedulerStallCheck(cfg, schedulerHealth)))...), cfg)

	tel.Logger.Info("dexaflow-server started", "role", cfg.Server.EffectiveRole(), "http_addr", cfg.Server.HTTPAddr, "metrics_addr", cfg.Server.MetricsAddr, "serves_api", servesAPI, "serves_scheduler", servesScheduler)
	return serveExit(ctx, serveHTTP(ctx, tel.Logger, servesAPI, apiSrv, metricsSrv))
}

// sharedSchedulerHealth is the scheduler health the monitor reports. In the
// split api role the scheduler runs in another process, so
// startSchedulerSide returned a nil health handle. Reporting the scheduler as
// healthy from nil would be a lie (finding F1); instead read its liveness
// from shared DB state: a live scheduler leader holds the leadership advisory
// lock (ADR 0009). A replica that runs the scheduler but does not lead asks
// the same lock, so an install where no replica leads stops reporting healthy
// once the failover grace passes (#2770); the leader keeps its tick heartbeat.
func sharedSchedulerHealth(local api.Heartbeater, pg *storage.Postgres, servesAPI, servesScheduler bool) api.Heartbeater {
	if servesAPI && !servesScheduler {
		return storage.NewLeaderHealthReader(pg.Pool)
	}
	if sched, ok := local.(api.LocalScheduler); ok {
		return api.LeaderAwareHeartbeat(sched, storage.NewLeaderHealthReader(pg.Pool), api.LeaderGrace)
	}
	return local
}

// stallReporter is the in-process scheduler's view of its own loop. The api
// role's LeaderHealthReader does not have it: a pod must not be restarted for
// a scheduler that runs in another process.
type stallReporter interface {
	StalledFor(limit time.Duration) (bool, time.Time)
}

// schedulerStallCheck is the liveness check of server.liveness_scheduler_stall
// (#539): it fails while this process leads the scheduler and its loop has not
// started an iteration within the limit, so the kubelet restarts the pod and
// another replica takes the lease. Nil, leaving /healthz unconditional, when
// the setting is 0 or this process runs no scheduler.
func schedulerStallCheck(cfg *config.ServerConfig, health api.Heartbeater) api.LivenessCheck {
	limit := cfg.Server.LivenessSchedulerStall
	reporter, ok := health.(stallReporter)
	if limit <= 0 || !ok {
		return nil
	}
	return func() error {
		if stalled, last := reporter.StalledFor(limit); stalled {
			return fmt.Errorf("scheduler leader has not ticked since %s (server.liveness_scheduler_stall %s)", last.Format(time.RFC3339), limit)
		}
		return nil
	}
}

// observabilityOptions maps the observability.metrics config and
// server.probe_budget onto the metrics listener.
func observabilityOptions(cfg *config.ServerConfig) []api.ObservabilityOption {
	opts := []api.ObservabilityOption{api.WithProbeBudget(cfg.Server.ProbeBudget)}
	if cfg.Observability.Metrics.DropLegacyNames {
		opts = append(opts, api.WithoutLegacyMetricNames())
	}
	return opts
}

// awaitShutdown blocks until a server errors or the context is canceled, then
// gracefully shuts the HTTP servers down.
func awaitShutdown(ctx context.Context, errCh <-chan error, logger *slog.Logger, servers ...*http.Server) error {
	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
		logger.Info("shutting down")
		// The inherited ctx is already canceled, so shutdown keeps only its
		// values, under a bound of its own (#2517).
		shutCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel()
		for _, srv := range servers {
			if serr := srv.Shutdown(shutCtx); serr != nil {
				logger.Error("server shutdown", "addr", srv.Addr, "error", serr)
			}
		}
		return nil
	}
}

// showLiteBadge reports whether the served UI shows the silver LITE badge: the
// Lite edition, or the legacy dev auth bypass.
func showLiteBadge(cfg *config.ServerConfig) bool {
	return cfg.LocalEdition() || cfg.Auth.DevNoAuth
}

// showProBadge reports whether the served UI shows the gold edition badge: the
// cluster edition, set explicitly by the Helm chart (ui.edition). Demo and
// empty editions show no badge.
func showProBadge(cfg *config.ServerConfig) bool {
	return cfg.ClusterEdition()
}

// liteEditorFS builds the workspace filesystem backing the Lite web editor when
// a workspace is configured (Lite only). A misconfigured workspace logs a
// warning and disables the editor rather than failing server boot.
func liteEditorFS(cfg *config.ServerConfig, logger *slog.Logger) api.WorkspaceFS {
	if cfg.UI.Workspace == "" {
		return nil
	}
	fs, err := workspace.New(cfg.UI.Workspace)
	if err != nil {
		logger.Warn("Local editor disabled: invalid workspace", "workspace", cfg.UI.Workspace, "error", err)
		return nil
	}
	return fs
}

// secretCipher builds the AES-256-GCM cipher for connection secrets (ADR
// 0019), or nil without a usable key. Without a key the connection store stays
// plaintext-incapable: writes are refused, never silently stored in the clear.
func secretCipher(secretKey string, logger *slog.Logger) (secrets.Cipher, error) {
	keys, kerr := secrets.ParseKeys(secretKey)
	if kerr != nil {
		// The reason, not just the outcome. ParseKeys says WHICH entry of the
		// list is malformed, and an operator told only "no usable key set" after
		// setting one will go looking at the wrong thing. One bad entry disables
		// encryption even when the first key is perfect, so naming it matters
		// more here than it did with a single key.
		logger.Warn("no usable DEXAFLOW_SECRET_KEY; connection management disabled (Variables still work)",
			"error", kerr)
		return nil, nil //nolint:nilerr,nilnil // a missing/unusable key is non-fatal: run without connection encryption
	}
	ciphers := make([]secrets.Cipher, 0, len(keys))
	for i, k := range keys {
		c, cerr := secrets.NewAESGCM(k)
		if cerr != nil {
			return nil, fmt.Errorf("building secret cipher from key %d: %w", i+1, cerr)
		}
		ciphers = append(ciphers, c)
	}
	// The first key encrypts; the rest only decrypt, so a rotation reads what a
	// previous key wrote instead of orphaning it (#486). Nothing is ever written
	// under a later key, which is what makes the rotation real rather than
	// cosmetic.
	cipher := secrets.WithFallback(ciphers[0], ciphers[1:]...)
	if len(ciphers) > 1 {
		logger.Info("secret key rotation: the first key encrypts, the rest only decrypt",
			"decrypt_only_keys", len(ciphers)-1)
	}
	// A 32-character all-hex key is what `openssl rand -hex 16` produces, which
	// this project's own docs recommended until they were corrected. ParseKey
	// takes those 32 characters as 32 raw bytes, so the cipher is AES-256 over
	// 128 bits of entropy and nothing else would ever mention it. Warn rather
	// than refuse: the shape is indistinguishable from a legitimate 32-character
	// passphrase, and breaking an operator who did nothing wrong is worse.
	//
	// Checked on EVERY key in the list, not just the first: an operator rotating
	// AWAY from a half-entropy key puts it in the tail, which is exactly the
	// case the warning's own advice ("re-encrypt existing connections") is for.
	for i, raw := range strings.Split(secretKey, ",") {
		trimmed := strings.TrimSpace(raw)
		if trimmed == "" || !secrets.LooksLikeHalfEntropyHexKey(trimmed) {
			continue
		}
		logger.Warn("a DEXAFLOW_SECRET_KEY entry looks like `openssl rand -hex 16` output: "+
			"32 hex characters are consumed as 32 raw bytes, giving 128 bits of entropy where AES-256 expects 256. "+
			"Generate a replacement with `openssl rand -hex 32` (64 characters) and re-encrypt existing connections",
			"key_position", i+1, "key_length", len(trimmed))
	}
	logger.Info("connection secret encryption enabled (AES-256-GCM)")
	return cipher, nil
}

// discoverOIDCFlow discovers the IdP and builds the Authorization Code + PKCE
// login flow. It is only called under provider: oidc (so it always returns a
// flow or an error, never nil,nil). The client secret comes from the environment
// (LEOFLOW_AUTH_OIDC_CLIENT_SECRET, bound by viper); it is never logged.
// Discovery failure is a boot failure: fail closed.

// startCleanup runs a periodic janitor that purges expired XCom index rows,
// prunes old log files, and warns on low disk for the datastore dir. The
// buildLogSink selects the durable task-log sink from configuration. The default
// (logs.backend "disk" or unset) is the on-disk sink, unchanged behavior for
// Lite and every deployment that does not opt in. "s3" ships each attempt to an
// S3-compatible bucket (AWS S3, MinIO, Ceph RGW) via aws-sdk-go-v2; "gcs" ships
// to Google Cloud Storage via its native SDK. Both default to keyless auth
// (ADR 0035): IRSA/instance-profile for S3, GKE Workload Identity for GCS. ctx
// bounds the store operations for the sink's lifetime. The config layer has
// already validated that an object backend carries a bucket
// (config.validateLogs), so a nil sink here is a real build error.
func buildLogSink(ctx context.Context, cfg *config.ServerConfig, logger *slog.Logger) (logs.Sink, error) {
	switch cfg.Logs.Backend {
	case "", "disk":
		return logs.NewDurableSink(ctx, cfg.Logs.Backend, cfg.Logs.Dir, nil, "", logger)
	case "s3":
		store, err := logs.NewS3Store(ctx, logs.S3Config{
			Bucket:          cfg.Logs.Sink.Bucket,
			Region:          cfg.Logs.Sink.Region,
			Endpoint:        cfg.Logs.Sink.Endpoint,
			ForcePathStyle:  cfg.Logs.Sink.ForcePathStyle,
			AccessKeyID:     cfg.Logs.Sink.AccessKeyID,
			SecretAccessKey: cfg.Logs.Sink.SecretAccessKey,
		})
		if err != nil {
			return nil, fmt.Errorf("building s3 log store: %w", err)
		}
		logger.Info("task logs: s3 object-store backend enabled",
			"bucket", cfg.Logs.Sink.Bucket, "endpoint", cfg.Logs.Sink.Endpoint, "prefix", cfg.Logs.Sink.Prefix, "layout", cfg.Logs.Sink.Layout)
		return logs.NewDurableSink(ctx, "s3", "", store, cfg.Logs.Sink.Prefix, logger, logs.WithObjectLayout(cfg.Logs.Sink.Layout))
	case "gcs":
		store, err := logs.NewGCSStore(ctx, logs.GCSConfig{
			Bucket:          cfg.Logs.Sink.Bucket,
			CredentialsFile: cfg.Logs.Sink.CredentialsFile,
		})
		if err != nil {
			return nil, fmt.Errorf("building gcs log store: %w", err)
		}
		logger.Info("task logs: gcs object-store backend enabled",
			"bucket", cfg.Logs.Sink.Bucket, "prefix", cfg.Logs.Sink.Prefix, "layout", cfg.Logs.Sink.Layout)
		return logs.NewDurableSink(ctx, "gcs", "", store, cfg.Logs.Sink.Prefix, logger, logs.WithObjectLayout(cfg.Logs.Sink.Layout))
	default:
		return nil, fmt.Errorf("unknown logs.backend %q", cfg.Logs.Backend)
	}
}

// selectLogSink returns the task log sink the server runs with, and how to
// release it at shutdown. A sink passed as an option replaces the configured
// one and stays the caller's to close; boot logs that it came from an option,
// so a support conversation does not start from the logs.backend setting.
func selectLogSink(ctx context.Context, cfg *config.ServerConfig, fromOptions logs.Sink, logger *slog.Logger) (sink logs.Sink, release func(), err error) {
	if fromOptions != nil {
		logger.Info("task logs: sink from options, logs.backend ignored", "type", fmt.Sprintf("%T", fromOptions))
		return fromOptions, func() {}, nil
	}
	sink, err = buildLogSink(ctx, cfg, logger)
	if err != nil {
		return nil, nil, err
	}
	return sink, func() { closeLogSink(sink, logger) }, nil
}

// closeLogSink releases the client of a sink that holds one (the GCS object
// store, #647). A failure is logged: the process is stopping anyway.
func closeLogSink(sink logs.Sink, logger *slog.Logger) {
	c, ok := sink.(io.Closer)
	if !ok {
		return
	}
	if err := c.Close(); err != nil {
		logger.Warn("closing the task log sink failed", "error", err)
	}
}

// openedPools is the database section with only the pools this process
// opens: no scheduler pool when the scheduler is off, and neither the
// scheduler nor the agent pool on a role that does not serve the scheduler
// side. The boot connection budget check counts these (#1620 M-23).
func openedPools(cfg *config.ServerConfig) config.DatabaseSection {
	db := schedulerDatabase(cfg)
	if !cfg.Server.ServesScheduler() {
		db.SchedulerMaxConns = 0
		db.AgentMaxConns = 0
	}
	return db
}

// schedulerDatabase is the database section the scheduler side opens its
// pool from. The dedicated pool (database.scheduler_max_conns) is only for a
// process that runs the scheduler loop; with scheduler.enabled=false the
// janitors stay on the main pool and no extra connections are opened.
func schedulerDatabase(cfg *config.ServerConfig) config.DatabaseSection {
	db := cfg.Database
	if !cfg.Scheduler.Enabled {
		db.SchedulerMaxConns = 0
	}
	return db
}

// selectDatastore chooses the XCom backend and live-log tailer for the run.
// On the Redis datastore it uses the Redis backends (ADR 0006). On the
// Postgres datastore (datastore: postgres, or no Redis configured, ADR 0117)
// it keeps XCom on Postgres and tails logs over LISTEN/NOTIFY (Cluster) or in
// process (Lite), so neither needs Redis (ADR 0026); with Redis still configured there, XCom
// reads fall back to it for the values pushed before the move, and nothing
// else uses it. It returns a health checker for Redis (nil on the Postgres
// datastore: a Redis kept only for the fallback does not gate readiness) and
// a cleanup to defer. A backend from options replaces the XCom store either
// way; Redis, when it is the datastore, still serves the tailer.
func selectDatastore(ctx context.Context, cfg *config.ServerConfig, pg *storage.Postgres, fromOptions xcom.Backend, logger *slog.Logger, metrics *observability.Metrics) (backend xcom.Backend, tailer logs.Tailer, redisHealth api.HealthChecker, cleanup func(), err error) {
	if fromOptions != nil {
		logger.Info("xcom: backend from options", "type", fmt.Sprintf("%T", fromOptions))
	}
	if cfg.PostgresDatastore() {
		return postgresDatastore(ctx, cfg, pg, fromOptions, logger, metrics)
	}
	rd, err := storage.NewRedis(ctx, redisOptions(cfg.Redis))
	if err != nil {
		return nil, nil, nil, nil, fmt.Errorf("redis: %w", err)
	}
	// Attach the per-reason error counter, dial-latency histogram, and pool
	// gauges (#312 sibling: same shape as the #311 step-down observability).
	// 5s scrape interval is comfortably under the default 15s Prometheus
	// scrape, so a P99 spike never reaches the dashboard from missing data.
	// Lite already returned above (no Redis), so metrics is always non-nil
	// here on the Pro path.
	stopObs := storage.AttachRedisObservability(ctx, rd, metrics, 5*time.Second)
	// A policy other than noeviction lets Redis delete the XCom values of
	// running DAGs under memory pressure (#2354): warn, or refuse to boot with
	// redis.require_noeviction.
	if _, cerr := storage.CheckRedisEviction(ctx, rd, cfg.Redis.RequireNoEviction, logger); cerr != nil {
		stopObs()
		return nil, nil, nil, nil, errors.Join(fmt.Errorf("redis: %w", cerr), rd.Close())
	}
	// Redis holds every tenant's XCom values and live logs, and task pods share
	// its network: a Redis without a password is open to any task that reaches it.
	storage.WarnUnauthenticatedRedis(redisOptions(cfg.Redis), logger)
	stopMem := storage.WatchRedisMemory(ctx, rd, metrics, logger, 30*time.Second)
	// The live tail's blocking stream reads get a client of their own (#2738).
	tailReads, terr := storage.NewTailReadClient(redisOptions(cfg.Redis))
	if terr != nil {
		stopMem()
		stopObs()
		return nil, nil, nil, nil, errors.Join(fmt.Errorf("redis tail client: %w", terr), rd.Close())
	}
	cleanup = func() {
		stopMem()
		stopObs()
		if cerr := tailReads.Close(); cerr != nil {
			logger.Error("closing the redis tail client", "error", cerr)
		}
		if cerr := rd.Close(); cerr != nil {
			logger.Error("closing redis", "error", cerr)
		}
	}
	backend = xcom.NewRedisBackend(rd.Client, xcom.WithBinaryEnvelope(cfg.Redis.XComFormat == "binary"))
	if fromOptions != nil {
		backend = fromOptions
	}
	return backend, logs.NewRedisTailer(rd.Client, logs.WithTailReadClient(tailReads)), rd, cleanup, nil
}

// postgresDatastore is selectDatastore on the Postgres datastore (ADR 0117):
// XCom on Postgres, read through to Redis while an install moves off it, and
// the live tail of postgresDatastoreTailer.
func postgresDatastore(ctx context.Context, cfg *config.ServerConfig, pg *storage.Postgres, fromOptions xcom.Backend, logger *slog.Logger, metrics *observability.Metrics) (backend xcom.Backend, tailer logs.Tailer, redisHealth api.HealthChecker, cleanup func(), err error) {
	tailer, stopTail, err := postgresDatastoreTailer(ctx, cfg, pg, logger, metrics)
	if err != nil {
		return nil, nil, nil, nil, err
	}
	if fromOptions != nil {
		return fromOptions, tailer, nil, stopTail, nil
	}
	pgBackend := xcom.NewPostgresBackend(pg.Pool)
	startXComSweep(ctx, pgBackend, logger, sweepRecorder(metrics))
	if !cfg.RedisXComFallback() {
		logger.Info("postgres datastore: XCom on Postgres")
		return pgBackend, tailer, nil, stopTail, nil
	}
	rd, err := storage.NewRedis(ctx, redisOptions(cfg.Redis))
	if err != nil {
		stopTail()
		return nil, nil, nil, nil, fmt.Errorf("redis (read fallback of datastore postgres): %w", err)
	}
	logger.Warn("postgres datastore: XCom pushes go to Postgres, reads fall back to Redis for values pushed before the move; remove redis.* once the XCom TTL has passed")
	cleanup = func() {
		if cerr := rd.Close(); cerr != nil {
			logger.Error("closing redis", "error", cerr)
		}
		stopTail()
	}
	previous := xcom.NewRedisBackend(rd.Client, xcom.WithBinaryEnvelope(cfg.Redis.XComFormat == "binary"))
	return xcom.NewFallbackBackend(pgBackend, previous), tailer, nil, cleanup, nil
}

// postgresDatastoreTailer is the live tailer of the Postgres datastore: in
// a Cluster server or a split api or scheduler process, LISTEN/NOTIFY on a
// listening connection of its own, so a follower on any replica hears the
// lines received on any other (ADR 0117, #2733); in a single process such as
// Lite, the in-process tailer.
func postgresDatastoreTailer(ctx context.Context, cfg *config.ServerConfig, pg *storage.Postgres, logger *slog.Logger, metrics *observability.Metrics) (logs.Tailer, func(), error) {
	if !cfg.PostgresTail() {
		logger.Info("live log tail: in process (Postgres datastore)")
		return logs.NewMemoryTailer(), func() {}, nil
	}
	listen, err := storage.NewListenPool(ctx, dbOptions(cfg.Database))
	if err != nil {
		return nil, nil, fmt.Errorf("live log tail: %w", err)
	}
	tctx, stop := context.WithCancel(ctx)
	tailer := logs.NewPostgresTailer(pg.Pool, listen)
	if metrics != nil {
		tailer.SetObserver(metrics)
	}
	tailer.Start(tctx)
	logger.Info("live log tail: Postgres LISTEN/NOTIFY (Postgres datastore)")
	return tailer, func() {
		stop()
		listen.Close()
	}, nil
}

// healthChecks builds the health checks read by /readyz and
// /api/v2/monitor/health, including Redis only when it is the active datastore
// (redisHealth is nil in the embedded edition), as a dependency whose failure
// only degrades readiness (api.Degrading).
//
// The "postgres" entry must keep satisfying api.SchemaChecker. Both endpoints
// discover the schema assertion with a runtime type assertion on the VALUE in
// this map, and an assertion that stops matching is silent: they would fall
// back to Ping-only and report ready over an empty database with every test
// still green, which is #1023. A compile-time `var _ api.SchemaChecker =
// (*storage.Postgres)(nil)` does not cover that: it pins the TYPE, so wrapping
// the value in any decorator that implements only Ping (metrics, a circuit
// breaker, a tenant router) still compiles. The guard is on the value, in
// TestHealthChecksPostgresCarriesTheSchemaAssertion.
func healthChecks(pg *storage.Postgres, redisHealth api.HealthChecker) map[string]api.HealthChecker {
	checks := map[string]api.HealthChecker{"postgres": pg}
	if redisHealth != nil {
		// Shared by every replica, so a Redis outage would fail them all at
		// once: it degrades readiness instead (#2637).
		checks["redis"] = api.Degrading(redisHealth)
	}
	return checks
}

// serve runs one listener until it is shut down. A server with a TLSConfig
// (the API listener with server.http_tls_cert/key, #638) serves HTTPS; its
// certificate comes from TLSConfig.GetCertificate, so no file names are passed.
func serve(s *http.Server, errCh chan<- error) {
	listen := s.ListenAndServe
	if s.TLSConfig != nil {
		listen = func() error { return s.ListenAndServeTLS("", "") }
	}
	if err := listen(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		errCh <- fmt.Errorf("serving %s: %w", s.Addr, err)
	}
}

// LogEnvCompat reports the result of mirroring the environment: every
// conflicting pair (the DEXAFLOW_* value won) and, in one line, how many
// variables are set only under their LEOFLOW_* names, which keep working.
func LogEnvCompat(r envcompat.Report) {
	for _, note := range r.ConflictNotes() {
		slog.Warn("environment: " + note)
	}
	if n := len(r.Legacy); n > 0 {
		slog.Info("environment: variables set under their LEOFLOW_* names are also read as DEXAFLOW_*", "count", n)
	}
}

// newServerRepository builds the control plane's repository with every
// dependency it reads given at construction (#1949), then runs the boot sweeps
// over the stored secrets.
func newServerRepository(ctx context.Context, cfg *config.ServerConfig, pg *storage.Postgres, xcomBackend storage.XComValueDeleter, logger *slog.Logger) (*storage.Repository, error) {
	secretOpts, varMode, err := secretOptions(cfg, logger)
	if err != nil {
		return nil, err
	}
	// A clear deletes the stored XCom of the attempts it clears, not just their
	// index rows, since agents fetch values by key (#1131).
	repo, err := storage.NewServerRepository(pg, append(secretOpts,
		storage.WithXComBackend(xcomBackend), registrationOption(cfg), clearOption(cfg), tenancyOption(cfg))...)
	if err != nil {
		return nil, err
	}
	convergeSecrets(ctx, repo, cfg, varMode, logger)
	return repo, nil
}

// openRepositories builds the server's repository and, with database.read_url
// on a process that serves the API, its replica-routed form for the API's list
// pages (#2331).
func openRepositories(ctx context.Context, cfg *config.ServerConfig, pg *storage.Postgres, xcomBackend storage.XComValueDeleter, tel *observability.Telemetry) (repo *storage.Repository, reads *storage.ReadRouted, closeReads func(), err error) {
	if repo, err = newServerRepository(ctx, cfg, pg, xcomBackend, tel.Logger); err != nil {
		return nil, nil, nil, err
	}
	if !cfg.Server.ServesAPI() {
		return repo, nil, func() {}, nil
	}
	if reads, closeReads, err = openReadReplica(ctx, cfg, repo, tel); err != nil {
		return nil, nil, nil, err
	}
	return repo, reads, closeReads, nil
}

// openReadReplica opens database.read_url (#2331), the replica the API's list
// pages and dashboard read from, and routes repo's reads there. Without it,
// it returns nil and everything reads from the primary. A replica that cannot
// be reached at boot is logged and does not stop the boot: its reads fall back
// to the primary until it is back. With row level security on, a replica role
// that bypasses it fails the boot, as it would on the primary.
func openReadReplica(ctx context.Context, cfg *config.ServerConfig, repo *storage.Repository, tel *observability.Telemetry) (*storage.ReadRouted, func(), error) {
	if cfg.Database.ReadURL == "" {
		return nil, func() {}, nil
	}
	logger := tel.Logger
	sec := cfg.Database
	sec.URL = sec.ReadURL
	replica, err := storage.NewReplicaPostgres(ctx, dbOptions(sec))
	if err != nil {
		return nil, nil, fmt.Errorf("database.read_url: %w", err)
	}
	pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if perr := replica.Pool.Ping(pingCtx); perr != nil {
		logger.Warn("database: the replica at database.read_url cannot be reached; the list pages read from the primary until it can", "error", perr)
	} else if cfg.Database.RowLevelSecurity {
		if rerr := replica.CheckRowSecurity(pingCtx); rerr != nil {
			replica.Close()
			return nil, nil, fmt.Errorf("database.read_url: %w", rerr)
		}
	}
	reads := storage.NewReadRouted(repo, replica)
	reads.SetFallbackObserver(replicaFallbackObserver(tel))
	logger.Info("database: list pages and the dashboard read from the replica at database.read_url")
	return reads, replica.Close, nil
}

// replicaFallbackObserver counts each read that fell back from the replica and
// logs at most one warning a minute for a replica that cannot be reached.
func replicaFallbackObserver(tel *observability.Telemetry) func(reason string, err error) {
	var lastWarn atomic.Int64
	return func(reason string, err error) {
		if tel.Metrics != nil {
			tel.Metrics.RecordReplicaFallback(reason)
		}
		if reason != storage.FallbackUnreachable {
			return
		}
		now := time.Now().UnixNano()
		last := lastWarn.Load()
		if now-last < int64(time.Minute) || !lastWarn.CompareAndSwap(last, now) {
			return
		}
		tel.Logger.Warn("database: the replica at database.read_url cannot be reached; the list pages read from the primary", "error", err)
	}
}

// registrationOption is the setting DAG registration reads: whether a DAG
// registered for the first time starts paused (dags_are_paused_at_creation,
// #1705). A DAG's own is_paused_upon_creation still wins over it.
func registrationOption(cfg *config.ServerConfig) storage.Option {
	return storage.WithDagsArePausedAtCreation(cfg.DagsArePausedAtCreation)
}

// clearOption is the setting a DAG history clear reads: whether it keeps the
// schedule's place when the request does not say (dag_clear_keeps_schedule,
// #2872).
func clearOption(cfg *config.ServerConfig) storage.Option {
	return storage.WithClearKeepsSchedule(cfg.DagClearKeepsSchedule)
}

// agentControlPlaneAddr is the address task agents dial: the configured
// executor override, else the server's own gRPC address.
func agentControlPlaneAddr(cfg *config.ServerConfig) string {
	if addr := cfg.Executor.AgentControlPlaneAddr; addr != "" {
		return addr
	}
	return cfg.Server.GRPCAddr
}
