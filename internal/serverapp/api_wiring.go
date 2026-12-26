package serverapp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"k8s.io/client-go/kubernetes"

	dexaflow "github.com/dexadata/dexaflow"
	"github.com/dexadata/dexaflow/internal/aggcache"
	"github.com/dexadata/dexaflow/internal/api"
	"github.com/dexadata/dexaflow/internal/auth"
	"github.com/dexadata/dexaflow/internal/config"
	"github.com/dexadata/dexaflow/internal/iap"
	"github.com/dexadata/dexaflow/internal/issuer"
	"github.com/dexadata/dexaflow/internal/logs"
	"github.com/dexadata/dexaflow/internal/observability"
	"github.com/dexadata/dexaflow/internal/oidc"
	"github.com/dexadata/dexaflow/internal/reqlimit"
	"github.com/dexadata/dexaflow/internal/storage"
	"github.com/dexadata/dexaflow/internal/ui"
)

// loginRateLimit returns the per-minute failed-login cap with a safe floor: a
// missing or nonsensical (<=0) config value falls back to the conservative
// default rather than 0, which would lock every user out.
func loginRateLimit(cfg *config.ServerConfig) int {
	if cfg.Auth.LoginRateLimitPerMinute > 0 {
		return cfg.Auth.LoginRateLimitPerMinute
	}
	return 5
}

// buildAPIServer assembles the HTTP API + embedded UI server for the api/"all"
// role (ADR 0049). It is called only when the role serves the API, so the UI
// shell, editor FS, rate limiter, and full route set are never constructed in a
// scheduler-only process.
// startAPISide builds the HTTP API + embedded UI server, or nothing in a
// scheduler-only role (ADR 0049). It is factored out of run() so the OIDC-flow
// build and its error handling do not inflate run()'s complexity. Under
// provider: oidc it discovers the IdP and builds the login flow now, so a
// misconfigured issuer fails boot closed rather than at first login.
func startAPISide(ctx context.Context, cfg *config.ServerConfig, tel *observability.Telemetry, authn *auth.JWTAuthenticator, pg *storage.Postgres, repo *storage.Repository, xcomReader *storage.XComReader, logSink logs.Sink, logTailer logs.Tailer, checks map[string]api.HealthChecker, executorInfo api.ExecutorInfo, schedulerHealth api.Heartbeater, servesAPI bool, extras apiExtras) (*http.Server, error) {
	if !servesAPI {
		return nil, nil //nolint:nilnil // scheduler-only role serves no API; that is not an error
	}
	var oidcFlow *oidc.Flow
	if cfg.Auth.Provider == config.AuthProviderOIDC {
		flow, err := discoverOIDCFlow(ctx, cfg, tel.Logger)
		if err != nil {
			return nil, err
		}
		oidcFlow = flow
	}
	if oidcFlow != nil {
		startCLIDeviceSweep(ctx, repo, tel.Logger)
	}
	if cfg.Auth.Provider == config.AuthProviderIAP {
		v, err := iap.NewVerifier(ctx, iapVerifierSettings(cfg.Auth.IAP))
		if err != nil {
			return nil, fmt.Errorf("auth.iap: %w", err)
		}
		extras.iap = v
	}
	//nolint:contextcheck // buildAPIServer wires per-request handlers; each request carries its own context
	srv, err := buildAPIServer(cfg, tel, authn, pg, repo, xcomReader, logSink, logTailer, checks, executorInfo, schedulerHealth, oidcFlow, extras.withConfiguredIssuer(ctx, cfg))
	if err != nil {
		return nil, err
	}
	// Optional HTTPS on the API listener (#638); plain HTTP when unset.
	if err := configureAPITLS(srv, cfg.Server, tel.Metrics); err != nil {
		return nil, err
	}
	tel.Logger.Info("api listener", "http_addr", cfg.Server.HTTPAddr, "tls", srv.TLSConfig != nil)
	return srv, nil
}

func discoverOIDCFlow(ctx context.Context, cfg *config.ServerConfig, logger *slog.Logger) (*oidc.Flow, error) {
	discCtx, cancel := context.WithTimeout(ctx, oidcDiscoveryTimeout)
	defer cancel()
	flow, err := oidc.NewFlow(discCtx, cfg.Auth.OIDC, cfg.Auth.JWT.Secret)
	if err != nil {
		// Keyed on the returned error rather than on discCtx.Err(): the deadline
		// belongs to this request only if the request is what hit it, and a
		// context that happens to expire while an unrelated error is on its way
		// back would otherwise be reported as a hung IdP. ctx.Err() == nil then
		// separates our own bound from a parent that was canceled or timed out,
		// which is a shutdown and not an IdP problem.
		if errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil {
			// The prose stops at what a deadline actually proves. An accepted-and-
			// silent issuer, a name that never resolves, and a SYN dropped by a
			// NetworkPolicy all surface as the same context deadline, so claiming
			// the connection was accepted would point at the IdP for a failure
			// that is usually inside the cluster. The wrapped error carries the
			// URL and the transport-level detail that does separate them.
			return nil, fmt.Errorf("oidc setup: %s did not answer discovery within %s. "+
				"Nothing about the request completed, which narrows it to the failures that wait rather than refuse: "+
				"a NetworkPolicy or firewall that DROPs egress instead of REJECTing it, a name that never resolves, "+
				"an egress proxy or intercepting TLS middlebox holding the request open, or an issuer that accepts the "+
				"connection and never answers. A refused connection and an unknown host both fail fast instead. "+
				"Discovery runs before the HTTP listener binds, so without this bound the probe endpoint never comes up "+
				"and the pod restarts on a probe failure that names nothing: %w",
				cfg.Auth.OIDC.Issuer, oidcDiscoveryTimeout, err)
		}
		return nil, fmt.Errorf("oidc setup: %w", err)
	}
	logger.Info("oidc login enabled",
		"issuer", cfg.Auth.OIDC.Issuer,
		"jit_provisioning", cfg.Auth.OIDC.JITProvisioning,
		"link_by_email", cfg.Auth.OIDC.LinkByEmail,
		"break_glass_accounts", len(cfg.Auth.OIDC.BreakGlassEmails),
		"logout", oidcLogoutMode(cfg.Auth.OIDC, flow.EndSessionEndpoint()))
	warnLocalOnlyLogout(logger, cfg.Auth.OIDC, flow.EndSessionEndpoint())
	return flow, nil
}

// oidcLogoutMode is what sign-out will actually end (#1165): "idp" only when it
// is asked for and the issuer publishes an end_session_endpoint.
func oidcLogoutMode(o config.OIDCSection, endSession string) string {
	if o.Logout == config.OIDCLogoutLocal || endSession == "" {
		return config.OIDCLogoutLocal
	}
	return config.OIDCLogoutIDP
}

// warnLocalOnlyLogout says at boot when auth.oidc.logout asks for the IdP
// sign-out and the issuer cannot give it (Google publishes no
// end_session_endpoint), so the operator learns it before a user reports that
// sign-out signs them straight back in.
func warnLocalOnlyLogout(logger *slog.Logger, o config.OIDCSection, endSession string) {
	if o.Logout == config.OIDCLogoutLocal || endSession != "" {
		return
	}
	logger.Warn("oidc: the issuer publishes no end_session_endpoint, so sign-out ends only this server's session "+
		"and the identity provider session stays signed in; set auth.oidc.logout: local to silence this",
		"issuer", o.Issuer)
}

// apiExtras are the API components a program built on pkg/server passed as
// options (ADR 0099 §3); a zero field keeps the configured component.
type apiExtras struct {
	ui            api.UIServer
	authenticator auth.Authenticator
	issuer        api.TrustedIssuer
	issuerOrigins []string
	// sharedLimits is the counter the sign-in rate limits share across API
	// replicas (#2357): Redis, or Postgres in a cluster install without Redis
	// or on the Postgres datastore (#2734, #2735); nil in Lite.
	sharedLimits auth.SharedCounter
	// requestLimiter spends the API's request budgets (#2739): in Redis when
	// it is the datastore, else in this process; nil when no budget is set.
	requestLimiter reqlimit.Limiter
	// reads routes the list pages and the dashboard to database.read_url
	// (#2331); nil reads them from the primary.
	reads *storage.ReadRouted
	// aggregates is the store the dashboard's aggregates are shared through
	// (#2359): Redis across API replicas, process memory on the Postgres
	// datastore.
	aggregates aggcache.Store
	// iap verifies the Identity-Aware Proxy assertion under auth.provider:
	// iap (ADR 0120), nil otherwise.
	iap api.IAPVerifier
}

// withConfiguredIssuer returns e with the trusted issuer auth.trusted_issuer
// configures, unless one came from options. validateOptions has already
// refused both at once.
func (e apiExtras) withConfiguredIssuer(ctx context.Context, cfg *config.ServerConfig) apiExtras {
	if e.issuer == nil {
		var replay issuer.ReplayCounter
		if e.sharedLimits != nil {
			replay = e.sharedLimits
		}
		e.issuer = newTrustedIssuer(ctx, cfg, replay)
		e.issuerOrigins = cfg.Auth.TrustedIssuer.AllowedOrigins
	}
	return e
}

// newTrustedIssuer builds the #1284 verifier from auth.trusted_issuer, or nil
// when none is configured. It makes no network call: the JWKS is fetched on
// first use, so an issuer outage never blocks boot. replay, when not nil, is
// the counter the API replicas share (the one the sign-in rate limits use),
// so a handoff token is accepted once across replicas (#2690).
func newTrustedIssuer(ctx context.Context, cfg *config.ServerConfig, replay issuer.ReplayCounter) api.TrustedIssuer {
	s := cfg.Auth.TrustedIssuer
	if !s.Enabled() {
		return nil
	}
	c := trustedIssuerConfig(s)
	c.SharedReplay = replay
	return issuer.New(ctx, c)
}

// trustedIssuerConfig maps auth.trusted_issuer onto the verifier's config.
func trustedIssuerConfig(s config.TrustedIssuerSection) issuer.Config {
	return issuer.Config{
		Name:           s.Name,
		Issuer:         s.Issuer,
		JWKSURL:        s.JWKSURL,
		Audience:       s.Audience,
		TenantClaim:    s.TenantClaim,
		AllowedTenants: s.AllowedTenants,
		MaxLifetime:    time.Duration(s.MaxLifetimeSeconds) * time.Second,

		BearerAudiences:   s.BearerAudiences,
		BearerMaxLifetime: time.Duration(s.BearerMaxLifetimeSeconds) * time.Second,
		DeployAudience:    s.DeployAudience,
	}
}

// issuerBearer returns the trusted issuer as the verifier of request bearers
// when auth.trusted_issuer.bearer_audiences (#1468) or deploy_audience
// (#1773) is set, or nil, which leaves the bearer mode off.
func issuerBearer(ti api.TrustedIssuer) api.TrustedIssuerBearer {
	v, ok := ti.(*issuer.Verifier)
	if !ok || !v.BearerEnabled() {
		return nil
	}
	return v
}

// newUIServer builds the embedded UI server from cfg and returns it with the
// Lite editor's workspace (nil when the editor is off).
func newUIServer(cfg *config.ServerConfig, logger *slog.Logger) (*ui.Server, api.WorkspaceFS) {
	// Show the LITE badge for the Lite edition (independent of the auth mode), and
	// also when the legacy dev auth bypass is on. The demo/production show neither.
	uiSrv := ui.New()
	uiSrv.SetLiteBanner(showLiteBadge(cfg))
	uiSrv.SetProBanner(showProBadge(cfg))
	uiSrv.SetInstanceName(cfg.UI.InstanceName)
	uiSrv.SetHomeLink(cfg.UI.HomeLink.Label, cfg.UI.HomeLink.URL)
	uiSrv.SetFavicon(cfg.UI.FaviconURL)
	uiSrv.SetStylesheets(cfg.UI.StylesheetURLs)

	editorFS := liteEditorFS(cfg, logger)
	uiSrv.SetEditorButton(editorFS != nil)
	return uiSrv, editorFS
}

// selectUIServer returns the UI the API serves and the Lite editor's
// workspace. A UI passed as an option replaces the embedded SPA, and the ui.*
// keys that configure the embedded one (banners, instance name, home link,
// favicon, stylesheets) do not reach it; boot logs the choice. The embedded
// SPA bundle is gzipped once, off the startup path, so no browser pays it.
func selectUIServer(cfg *config.ServerConfig, fromOptions api.UIServer, logger *slog.Logger) (api.UIServer, api.WorkspaceFS) {
	if fromOptions != nil {
		logger.Info("ui: server from options, the embedded SPA is not served", "type", fmt.Sprintf("%T", fromOptions))
		return fromOptions, liteEditorFS(cfg, logger)
	}
	uiSrv, editorFS := newUIServer(cfg, logger)
	go uiSrv.Precompress()
	return uiSrv, editorFS
}

// uiTheme returns ui.theme as raw JSON for /ui/config, or nil when unset.
// Validate has already checked it is a JSON object.
func uiTheme(cfg *config.ServerConfig) json.RawMessage {
	if cfg.UI.Theme == "" {
		return nil
	}
	return json.RawMessage(cfg.UI.Theme)
}

// rawJSON passes a JSON setting validated at boot through as is; empty is nil.
func rawJSON(s string) json.RawMessage {
	if s == "" {
		return nil
	}
	return json.RawMessage(s)
}

// optionalBool reads a "true", "false" or empty setting validated at boot;
// empty is nil, left to the UI's own default.
func optionalBool(s string) *bool {
	if s == "" {
		return nil
	}
	b := s == "true"
	return &b
}

// iapVerifierSettings maps auth.iap onto the verifier's settings.
func iapVerifierSettings(c config.IAPSection) iap.Settings {
	return iap.Settings{
		Audience:            c.Audience,
		JWKSURL:             c.JWKSURL,
		Tenant:              c.Tenant,
		TenantClaim:         c.TenantClaim,
		TenantClaims:        c.TenantClaims,
		AllowedEmailDomains: c.AllowedEmailDomains,
		ClockSkew:           time.Duration(c.ClockSkewSeconds) * time.Second,
	}
}

// signInSettings is what the API's sign-in reads: auth.iap's under
// auth.provider: iap, which signs in through the same user resolution as
// OIDC with no role mappings (the assertion carries no groups), and
// auth.oidc's otherwise.
func signInSettings(a config.AuthSection) api.OIDCSettings {
	if a.Provider == config.AuthProviderIAP {
		return api.OIDCSettings{
			DefaultRole:      a.IAP.DefaultRole,
			BreakGlassEmails: a.IAP.BreakGlassEmails,
			JITProvisioning:  a.IAP.JITProvisioning,
		}
	}
	return oidcSettings(a.OIDC)
}

// oidcSettings maps auth.oidc onto the settings the API reads.
func oidcSettings(o config.OIDCSection) api.OIDCSettings {
	return api.OIDCSettings{
		Issuer:           o.Issuer,
		RedirectURL:      o.RedirectURL,
		RoleMappings:     o.RoleMappings,
		DefaultRole:      o.DefaultRole,
		BreakGlassEmails: o.BreakGlassEmails,
		JITProvisioning:  o.JITProvisioning,
		LinkByEmail:      o.LinkByEmail,
		AutoRedirect:     o.AutoRedirect,
		Logout:           o.Logout,
	}
}

func buildAPIServer(cfg *config.ServerConfig, tel *observability.Telemetry, authn *auth.JWTAuthenticator, pg *storage.Postgres, repo *storage.Repository, xcomReader *storage.XComReader, logSink logs.Sink, logTailer logs.Tailer, checks map[string]api.HealthChecker, executorInfo api.ExecutorInfo, schedulerHealth api.Heartbeater, oidcFlow *oidc.Flow, extras apiExtras) (*http.Server, error) {
	lists := listStores(repo, extras.reads)
	if cfg.Auth.DevNoAuth {
		tel.Logger.Warn("AUTHENTICATION DISABLED (auth.dev_no_auth): every request is treated as admin. Dev only: NEVER use in production")
	}
	uiSrv, editorFS := selectUIServer(cfg, extras.ui, tel.Logger)
	plugins, err := loadUIPlugins(cfg, tel.Logger)
	if err != nil {
		return nil, err
	}

	// CI OIDC (ADR 0092): unchanged deps unless auth.ci_oidc lists an issuer.
	handler, err := api.NewServer(withCIOIDC(withAPITokens(api.Dependencies{
		Observability: api.ObservabilityDeps{
			Logger:          tel.Logger,
			Registry:        tel.Registry,
			Metrics:         tel.Metrics,
			Tracer:          tel.Tracer,
			HealthChecks:    checks,
			ExecutorInfo:    executorInfo,
			SchedulerHealth: schedulerHealth,
			Liveness:        schedulerStallCheck(cfg, schedulerHealth),
			ProbeBudget:     cfg.Server.ProbeBudget,
		},
		Server: api.ServerDeps{
			RequestLimits:       requestLimits(cfg, extras.requestLimiter, tel),
			CORSOrigins:         cfg.Server.CORS.AllowedOrigins,
			TrustedProxies:      cfg.Server.TrustedProxies,
			GzipResponses:       cfg.Server.GzipResponses,
			MaxPageLimit:        cfg.Server.MaxPageLimit,
			MaxRequestBodyBytes: cfg.Server.MaxRequestBodyBytes,
			MaxUploadBodyBytes:  cfg.Server.MaxUploadBodyBytes,
			Pools:               cfg.PoolsEnabled(),
			PoolsReadOnly:       cfg.Server.PoolsReadOnly,
			ReadReplica:         extras.reads != nil,
		},
		Auth: api.AuthDeps{
			// withAPITokens puts the API tokens (ADR 0074) in front of it unless
			// auth.api_tokens.disabled is true.
			Authenticator:        requestAuthenticator(authn, extras.authenticator, tel.Logger),
			RateLimiter:          auth.NewRateLimiter(loginRateLimit(cfg), time.Minute).Share(extras.sharedLimits, "login"),
			SharedRateLimits:     extras.sharedLimits,
			TokenTTLSecs:         cfg.Auth.JWT.TokenTTLSeconds,
			TokenRenewer:         authn,
			TokenMaxLifetimeSecs: cfg.Auth.JWT.MaxLifetimeSeconds,
			DevNoAuth:            cfg.Auth.DevNoAuth,

			// OIDC/SSO login flow (nil in JWT mode → routes not registered). The repo
			// resolves/JIT-provisions identities and records auth-event audit.
			OIDCFlow:     oidcFlow,
			OIDCEnabled:  cfg.Auth.Provider == config.AuthProviderOIDC,
			OIDCSettings: signInSettings(cfg.Auth),
			// IAP sign-in (ADR 0120): nil unless auth.provider is iap.
			IAPVerifier:         extras.iap,
			IAPRequireAssertion: cfg.Auth.IAP.RequireAssertion,
			ExternalSignInURL:   cfg.Auth.ExternalSignInURL,
			ExternalSignOutURL:  cfg.Auth.ExternalSignOutURL,
			OIDCUsers:           repo,
			AuthAudit:           repo,
			APITokenMaxTTL:      cfg.Auth.APITokens.MaxTTL,
			JWTSecret:           cfg.Auth.JWT.Secret,
			// The device sign-in of the CLI (ADR 0081) keeps its pending
			// sign-ins in the database, shared by every replica.
			CLIDevices: repo,

			SessionCookieInsecure: cfg.Auth.SessionCookieInsecure,
			SessionCookieName:     cfg.Auth.SessionCookieName,
		},
		Issuers: api.IssuerDeps{
			// Trusted-issuer handoff (#1284): nil unless auth.trusted_issuer is set,
			// which leaves POST /api/v2/auth/session unregistered.
			// An issuer passed as an option brings its own origins and leaves
			// the auth.trusted_issuer section empty (checked at startup).
			TrustedIssuer:        extras.issuer,
			TrustedIssuerUsers:   repo,
			TrustedIssuerOrigins: extras.issuerOrigins,
			// Host binding (#1463): empty unless auth.trusted_issuer.host_pattern is set.
			TrustedIssuerHostPattern: cfg.Auth.TrustedIssuer.HostPattern,
			// Trusted-issuer bearer (#1468): nil unless bearer audiences are set.
			TrustedIssuerBearer: issuerBearer(extras.issuer),
			// Deploys through the issuer only (#1773): off unless
			// auth.trusted_issuer.deploy_audience is set.
			DeployViaIssuer: cfg.Auth.TrustedIssuer.DeployAudience != "",
			// Operator service API (#1283): off unless auth.service_token is set.
			ServiceToken:   cfg.Auth.ServiceToken,
			ServiceTenants: repo,
			// The service API links users only in tenants the issuer may sign in to.
			ServiceAllowedTenants: cfg.Auth.TrustedIssuer.AllowedTenants,
			// Usage events (ADR 0096): the route answers 404 while recording is off.
			ServiceUsage: storage.NewUsageStore(pg),
		},
		UI: api.UIDeps{
			InstanceName:                 cfg.UI.InstanceName,
			AutoRefreshIntervalSeconds:   cfg.UI.AutoRefreshIntervalSeconds,
			Theme:                        uiTheme(cfg),
			ETagRevalidation:             cfg.UI.ETagRevalidation,
			HidePausedDagsByDefault:      cfg.UI.HidePausedDagsByDefault,
			RequireConfirmationDagChange: cfg.UI.RequireConfirmationDagChange,
			DefaultWrap:                  cfg.UI.DefaultWrap,
			DashboardAlert:               rawJSON(cfg.UI.DashboardAlert),
			RerunWithLatestVersion:       optionalBool(cfg.UI.RerunWithLatestVersion),
			ExternalLogURL:               cfg.UI.ExternalLogURL,
			ExternalLogName:              cfg.UI.ExternalLogName,
			GridSummaries:                gridSummaryCache(cfg, extras.aggregates, tel),
			SPA:                          uiSrv,
			Plugins:                      plugins,
			Workspace:                    editorFS,
			MonacoDir:                    cfg.UI.MonacoDir,
			ExamplesFS:                   dexaflow.ExampleDAGs(),
		},
		Execution: api.ExecutionDeps{
			ResourceUnit:        resourceUnit(cfg),
			UnitMisfits:         unitMisfits(tel.Metrics),
			SourceModeImage:     cfg.Execution.SourceMode.RuntimeImage(),
			SourceModePrevious:  cfg.Execution.SourceMode.PreviousRuntimeImages(),
			SecretScoping:       cfg.Auth.SecretScoping,
			EngineTasks:         cfg.Experimental.Engine,
			ConnectionPoolSlots: connectionPoolSlots(cfg),
			ExecutionPolicy:     executionPolicy(cfg.Executor.Defaults),
			DeployDefaults:      cfg.AdvertisedDeployDefaults(),
			RequireDigest:       cfg.Deploy.RequireDigest,
			UnpinnedImages:      unpinnedImages(tel.Metrics),
			WarmPolicy:          warmPolicy(cfg),
			WarmPools:           cfg.Execution.WarmPoolDefaults(),
			WarmWorkersAbsent:   warmWorkersAbsent(cfg, executorInfo.PodDispatchEnabled),
			TaskPods: taskPodSettings(cfg, executorInfo.PodDispatchEnabled, func() (kubernetes.Interface, error) {
				return buildK8sClient(cfg.Executor.KubeClient)
			}, tel.Logger),
		},
		Stores: api.StoreDeps{
			Dags:           lists.Dags,
			DagRuns:        lists.DagRuns,
			Tasks:          lists.Tasks,
			Versions:       repo,
			Xcoms:          xcomReader,
			TaskState:      storage.NewTaskStateRepo(pg),
			Logs:           storage.NewLogReader(pg, logSink, logTailer),
			EphemeralLogs:  cfg.Logs.Backend == "disk" && !cfg.Logs.PersistenceEnabled,
			Specs:          repo,
			DagSources:     repo,
			LatestRuns:     lists.LatestRuns,
			TaskSummary:    lists.TaskSummary,
			DagVersions:    repo,
			DashboardStats: dashboardStats(cfg, lists.DashboardStats, extras.aggregates, tel),
			AuditLog:       lists.AuditLog,
			Variables:      repo,
			Users:          repo,
			UserAudit:      repo,
			Connections:    repo,
			Pools:          repo,
			Favorites:      repo,
			ImportErrors:   repo,
			DbtManifests:   repo,
			DagCallbacks:   repo,
			Audit:          repo,
		},
	}, cfg, repo), cfg, repo, tel.Metrics))
	if err != nil {
		return nil, err
	}
	// Under server.base_path the UI and the API answer below the prefix, the
	// probes at the root as well (#1145).
	return newHTTPServer(cfg.Server.HTTPAddr, api.MountAtBasePath(cfg.Server.BasePath, handler), cfg), nil
}

// loadUIPlugins reads ui.plugins_dir (#1456). A directory that cannot be read
// fails boot; a plugin that does not validate is logged and reported at
// /api/v2/plugins/importErrors, and the others are served.
func loadUIPlugins(cfg *config.ServerConfig, logger *slog.Logger) (*api.UIPlugins, error) {
	plugins, err := api.LoadUIPlugins(cfg.UI.PluginsDir)
	if err != nil {
		return nil, err
	}
	if cfg.UI.PluginsDir == "" {
		return plugins, nil
	}
	for _, e := range plugins.ImportErrors() {
		logger.Warn("ui plugin skipped", "source", e.Source, "error", e.Error)
	}
	logger.Info("ui plugins loaded", "dir", cfg.UI.PluginsDir, "plugins", plugins.Len(), "import_errors", len(plugins.ImportErrors()))
	return plugins, nil
}

// newHTTPServer builds an HTTP listener with the configured timeouts. The
// header timeout is always on. ReadTimeout and IdleTimeout come from
// server.read_timeout and server.idle_timeout (0, the default, leaves them
// off). WriteTimeout is deliberately never set: a write deadline would cut
// live log tails and long downloads mid-stream.
//
// net/http uses ReadTimeout as the idle timeout when IdleTimeout is 0, so with
// only a read timeout set an idle 0 is passed on as negative (no idle timeout):
// idle keep-alive connections stay open, as before, until idle_timeout is set.
// The header timeout is 10s, or read_timeout when that is shorter.
func newHTTPServer(addr string, handler http.Handler, cfg *config.ServerConfig) *http.Server {
	idle := cfg.Server.IdleTimeout
	if idle == 0 && cfg.Server.ReadTimeout > 0 {
		idle = -1
	}
	header := 10 * time.Second
	if rt := cfg.Server.ReadTimeout; rt > 0 && rt < header {
		header = rt
	}
	return &http.Server{
		Addr:              addr,
		Handler:           handler,
		ReadHeaderTimeout: header,
		ReadTimeout:       cfg.Server.ReadTimeout,
		IdleTimeout:       idle,
	}
}

// serveHTTP starts the process's HTTP listeners, the api role's API+UI (when
// servesAPI) plus /metrics in every role, so a scheduler-only pod stays scrapable,
// and blocks until one errors or ctx is canceled, then shuts them down.
func serveHTTP(ctx context.Context, logger *slog.Logger, servesAPI bool, apiSrv, metricsSrv *http.Server) error {
	servers := []*http.Server{metricsSrv}
	if servesAPI {
		servers = append([]*http.Server{apiSrv}, servers...)
	}
	errCh := make(chan error, len(servers))
	for _, srv := range servers {
		go serve(srv, errCh)
	}
	return awaitShutdown(ctx, errCh, logger, servers...)
}

// aggregateStore picks the store the dashboard's aggregates are shared
// through: Redis when the server has it, through a client of its own that
// fails fast, so every API replica shares one value per key; else process
// memory (Lite, or the Postgres datastore of ADR 0117, where each replica
// keeps its own copy for one TTL). The grid summaries (#2737) share it. The
// returned func closes what it opened.
func aggregateStore(cfg *config.ServerConfig, logger *slog.Logger) (store aggcache.Store, closeStore func()) {
	if cfg.PostgresDatastore() || (cfg.UI.DashboardCacheTTL <= 0 && cfg.UI.GridCacheTTL <= 0) {
		return aggcache.NewMemoryStore(), func() {}
	}
	client, err := storage.NewCacheRedisClient(redisOptions(cfg.Redis))
	if err != nil {
		logger.Warn("dashboard cache: no Redis client; caching in process", "error", err)
		return aggcache.NewMemoryStore(), func() {}
	}
	return aggcache.NewRedisStore(client), func() { _ = client.Close() } //nolint:errcheck // shutdown
}

// dashboardStats serves the home dashboard's aggregates through the cache
// ui.dashboard_cache_ttl sets; 0 reads the repository on every request.
func dashboardStats(cfg *config.ServerConfig, base api.DashboardStatsReader, store aggcache.Store, tel *observability.Telemetry) api.DashboardStatsReader {
	if cfg.UI.DashboardCacheTTL <= 0 || store == nil {
		return base
	}
	var rec aggcache.Recorder
	if tel.Metrics != nil {
		rec = tel.Metrics
	}
	return aggcache.NewDashboard(base, aggcache.New(store, cfg.UI.DashboardCacheTTL, tel.Logger, rec))
}

// gridSummaryCache shares the grid's task summaries through store for
// ui.grid_cache_ttl (#2737); nil when the TTL is 0 or there is no store.
func gridSummaryCache(cfg *config.ServerConfig, store aggcache.Store, tel *observability.Telemetry) api.GridSummaryCache {
	if cfg.UI.GridCacheTTL <= 0 || store == nil {
		return nil
	}
	var rec aggcache.Recorder
	if tel.Metrics != nil {
		rec = tel.Metrics
	}
	cache := aggcache.New(store, cfg.UI.GridCacheTTL, tel.Logger, rec)
	return func(ctx context.Context, key string, load func(context.Context) (api.GridSummaries, error)) (api.GridSummaries, error) {
		return aggcache.Load(ctx, cache, "grid_summaries", key, load)
	}
}

// requestLimiter returns where the API's request budgets are spent (#2739):
// Redis when it is the datastore, with each replica's own share as the
// fallback while Redis fails, else process memory with each replica's share.
// nil when server.rate_limit sets no budget.
func requestLimiter(cfg *config.ServerConfig, redisHealth api.HealthChecker, logger *slog.Logger) reqlimit.Limiter {
	if !cfg.Server.RateLimit.On() {
		return nil
	}
	local := reqlimit.NewLocal(cfg.Server.RateLimit.Replicas)
	rd, ok := redisHealth.(*storage.Redis)
	if !ok || rd == nil {
		return local
	}
	return reqlimit.NewFallback(storage.NewRedisRequestLimiter(rd.Client), local, func(err error) {
		logger.Warn("request limits: Redis failed; enforcing this replica's share", "error", err)
	})
}

// requestLimits maps server.rate_limit onto the API's middleware.
func requestLimits(cfg *config.ServerConfig, limiter reqlimit.Limiter, tel *observability.Telemetry) api.RequestLimits {
	l := api.RequestLimits{
		Limiter:   limiter,
		PerTenant: cfg.Server.RateLimit.PerTenant.Budget(),
		PerToken:  cfg.Server.RateLimit.PerToken.Budget(),
		Writes:    cfg.Server.RateLimit.Writes.Budget(),
	}
	if tel.Metrics != nil {
		l.Recorder = tel.Metrics
	}
	return l
}

// sharedRateLimits returns the counter the sign-in rate limits share across
// API replicas (#2357): Redis when it is the datastore, Postgres in a cluster
// edition install without Redis (ADR 0117, #2734), or nil in Lite, which
// runs one process and keeps every limiter in process.
func sharedRateLimits(cfg *config.ServerConfig, redisHealth api.HealthChecker, pg *storage.Postgres) auth.SharedCounter {
	if rd, ok := redisHealth.(*storage.Redis); ok && rd != nil {
		return storage.NewRedisRateCounter(rd.Client)
	}
	if pg == nil || pg.Pool == nil || !cfg.ClusterEdition() {
		return nil
	}
	return storage.NewPostgresRateCounter(pg.Pool)
}

// apiLists are the stores of the API's list pages and dashboard: the
// repository, or with database.read_url its replica-routed form (#2331).
type apiLists struct {
	Dags           api.DagRepository
	DagRuns        api.DagRunRepository
	Tasks          api.TaskInstanceRepository
	LatestRuns     api.DagLatestRunsReader
	TaskSummary    api.TaskSummaryReader
	DashboardStats api.DashboardStatsReader
	AuditLog       api.AuditLogReader
}

func listStores(repo *storage.Repository, reads *storage.ReadRouted) apiLists {
	if reads == nil {
		return apiLists{repo, repo, repo, repo, repo, repo, repo}
	}
	return apiLists{reads, reads, reads, reads, reads, reads, reads}
}

// The clear follows ExternalTaskMarker tasks only through a store that lists
// runs by logical date (#2344); both API run stores must.
var (
	_ api.MarkerRunFinder = (*storage.Repository)(nil)
	_ api.MarkerRunFinder = (*storage.ReadRouted)(nil)
)

// connectionPoolSlots is the slots the register creates a connection pool
// with (ADR 0128 item 4): scheduler.pools.connection_slots while pools are on,
// else 0, since without pools no gate reads it. With server.pools_read_only
// the platform sizes every pool, and a pool a register created would be a
// budget outside the tenant's default_pool, so it is 0 too: the readers of
// a connection pool the platform has not defined then share default_pool.
func connectionPoolSlots(cfg *config.ServerConfig) int {
	if !cfg.PoolsEnabled() || cfg.Server.PoolsReadOnly {
		return 0
	}
	return cfg.Scheduler.Pools.ConnectionSlots
}
