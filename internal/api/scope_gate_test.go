package api

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/dexadata/dexaflow/internal/auth"
	"github.com/dexadata/dexaflow/internal/domain"
)

// scopedWrites is every non-read route a scoped token may call, with the
// scope it needs (ADR 0067 section 1). A write missing here must be refused
// to every scoped token.
var scopedWrites = map[string]string{
	"PATCH /api/v2/dags/:dag_id":                                                              auth.ScopeRun,
	"PATCH /api/v2/dags/bulk":                                                                 auth.ScopeRun,
	"POST /api/v2/dags/:dag_id/dagRuns":                                                       auth.ScopeRun,
	"PATCH /api/v2/dags/:dag_id/dagRuns/:dag_run_id":                                          auth.ScopeRun,
	"PATCH /api/v2/dags/:dag_id/dagRuns/:dag_run_id/taskInstances/:task_id":                   auth.ScopeRun,
	"PATCH /api/v2/dags/:dag_id/dagRuns/:dag_run_id/taskInstances/:task_id/*action":           auth.ScopeRun,
	"POST /api/v2/dags/:dag_id/clearTaskInstances":                                            auth.ScopeRun,
	"DELETE /api/v2/dags/:dag_id/dagRuns/:dag_run_id/taskInstances/:task_id/state-store":      auth.ScopeRun,
	"DELETE /api/v2/dags/:dag_id/dagRuns/:dag_run_id/taskInstances/:task_id/state-store/*key": auth.ScopeRun,
	"POST /api/v2/dags/:dag_id/dagRuns/:dag_run_id/clear":                                     auth.ScopeRun,
	// The bulk actions of the runs and task instances lists (#2909): each
	// item is then checked again on its own route.
	"PATCH /api/v2/dags/:dag_id/dagRuns":                           auth.ScopeRun,
	"POST /api/v2/dags/:dag_id/clearDagRuns":                       auth.ScopeRun,
	"PATCH /api/v2/dags/:dag_id/dagRuns/:dag_run_id/taskInstances": auth.ScopeRun,
	"POST /api/v2/dags/:dag_id/versions":                           auth.ScopeDeploy,
	"POST /api/v2/dags/:dag_id/versions/dry_run":                   auth.ScopeDeploy,
	"PUT /api/v2/dags/:dag_id/currentVersion":                      auth.ScopeDeploy,
	"PUT /api/v2/dags/:dag_id/versions/:version/dbtManifest":       auth.ScopeDeploy,
}

// deployReads are the GET routes dexaflow:deploy opens besides dexaflow:read:
// what a deploy reads about the DAG it deploys (ADR 0074). Every other GET
// needs dexaflow:read.
var deployReads = map[string]bool{
	"GET /api/v2/dags":                                     true,
	"GET /api/v2/dags/:dag_id":                             true,
	"GET /api/v2/dags/:dag_id/details":                     true,
	"GET /api/v2/dags/:dag_id/dagVersions":                 true,
	"GET /api/v2/dags/:dag_id/dagVersions/:version_number": true,
	// The deployed dbt manifest, which a Slim CI job reads before its build
	// (#570).
	"GET /api/v2/dags/:dag_id/dbtManifest":  true,
	"GET /api/v2/dags/:dag_id/dbtManifests": true,
	// The cluster's deploy defaults, read before the build (#1704).
	"GET /api/v2/deployDefaults": true,
}

// scopelessReads are the protected GET routes a scoped token cannot call at
// all, because they check no permission of their own: UI-only screens and
// stubs an API client has no use for. Every other protected GET needs
// dexaflow:read. Adding a GET route without RequirePermission or RequireScope
// fails TestScopeGateClassifiesEveryRoute until it is listed here or guarded.
var scopelessReads = map[string]bool{
	// Empty answers of the Airflow 3.4 UI reads Dexaflow does not serve.
	"GET /api/v2/dagBundles":                                               true,
	"GET /api/v2/dagBundles/:bundle_name":                                  true,
	"GET /api/v2/dagBundles/:bundle_name/files":                            true,
	"GET /ui/dags/:dag_id/dagRuns/:dag_run_id/execution":                   true,
	"GET /ui/dags/:dag_id/dagRuns/:dag_run_id/callbacks/:callback_id/logs": true,
	"GET /ui/dagBundles/count":                                             true,
	"GET /ui/grid/loop/:dag_id/:run_id/:group_id":                          true,
	"GET /ui/grid/loop-history/:dag_id/:group_id":                          true,
	"GET /ui/assets":                                     true,
	"GET /ui/assets/:asset_id/partitions":                true,
	"GET /ui/calendar/:dag_id/deadlines":                 true,
	"GET /ui/auth/me":                                    true,
	"GET /ui/auth/menus":                                 true,
	"GET /ui/dashboard/dag_stats":                        true,
	"GET /ui/dashboard/historical_metrics_data":          true,
	"GET /ui/dependencies":                               true,
	"GET /ui/calendar/:dag_id":                           true,
	"GET /ui/backfills":                                  true,
	"GET /ui/teams":                                      true,
	"GET /ui/connections/hook_meta":                      true,
	"GET /ui/next_run_assets/:dag_id":                    true,
	"GET /ui/dags/:dag_id/deadlineAlerts":                true,
	"GET /ui/dags/:dag_id/dagRuns/:dag_run_id/deadlines": true,
	"GET /ui/dags/:dag_id/dagRuns/:dag_run_id/stats":     true,
	// A token never lists tokens (ADR 0074).
	"GET /api/v2/apiTokens":                                    true,
	"GET /api/v2/dagWarnings":                                  true,
	"GET /api/v2/plugins":                                      true,
	"GET /api/v2/plugins/importErrors":                         true,
	"GET /api/v2/assets":                                       true,
	"GET /api/v2/assets/events":                                true,
	"GET /api/v2/providers":                                    true,
	"GET /api/v2/jobs":                                         true,
	"GET /api/v2/config":                                       true,
	"GET /api/v2/dags/:dag_id/dagRuns/:dag_run_id/hitlDetails": true,
	// Airflow 3.3 calls Dexaflow does not serve (airflow33_unserved.go).
	"GET /api/v2/assets/:asset_id/state-store":                         true,
	"GET /api/v2/assets/:asset_id/state-store/:key":                    true,
	"GET /ui/partitioned_dag_runs":                                     true,
	"GET /ui/pending_partitioned_dag_run/:dag_id":                      true,
	"GET /api/v2/dags/:dag_id/dagRuns/:dag_run_id/upstreamAssetEvents": true,
	"GET /api/v2/dags/:dag_id/assets/queuedEvents":                     true,
	"GET /api/v2/dags/:dag_id/assets/:asset_id/queuedEvents":           true,
	"GET /api/v2/assets/:asset_id/queuedEvents":                        true,
}

// newFullScopeServer wires every optional dependency that adds routes, so the
// walk below sees the whole protected surface.
func newFullScopeServer(t *testing.T) *gin.Engine {
	t.Helper()
	ws, _ := newWorkspace(t)
	sched := "0 5 * * *"
	return newTestServer(Dependencies{
		Observability: ObservabilityDeps{
			Logger: discardLogger(),
		},
		Server: ServerDeps{
			Pools: true,
		},
		Auth: AuthDeps{
			Authenticator: engineAdmin{},
			RateLimiter:   auth.NewRateLimiter(1000, time.Minute),
			TokenTTLSecs:  900,
			AuthAudit:     &fakeAuthAudit{},
		},
		Issuers: IssuerDeps{
			TrustedIssuerBearer: scopedIssuer{},
			TrustedIssuerUsers:  &fakeIssuerUsers{user: linkedAdmin(), active: true},
		},
		UI: UIDeps{
			Workspace:  ws,
			ExamplesFS: fstest.MapFS{},
		},
		Stores: StoreDeps{
			Dags:           &fakeDagRepo{dags: []domain.DAG{{DagID: "etl", Schedule: &sched}}},
			DagRuns:        &fakeRunRepo{},
			Tasks:          &fakeTaskRepo{},
			Versions:       &fakeVersionRepo{},
			Xcoms:          &fakeXComReader{},
			Specs:          &fakeSpecReader{},
			LatestRuns:     &fakeLatestRuns{},
			TaskSummary:    &fakeTaskSummary{},
			DagVersions:    &fakeVersionLister{},
			DagSources:     rolledBackSources(),
			DashboardStats: &fakeStatsReader{},
			AuditLog:       &fakeAuditReader{},
			Variables:      &fakeVariableStore{},
			Users:          &fakeUserStore{},
			UserAudit:      &fakeUserAudit{},
			Connections:    &fakeConnStore{},
			ConnectionTest: &fakeConnTester{},
			Pools:          &fakePoolStore{},
			Favorites:      &fakeFavoriteStore{},
			ImportErrors:   &fakeImportErrorStore{},
			APITokens:      &fakeAPITokens{},
			DbtManifests:   &fakeDbtManifests{},
		},
	})
}

// concretePath fills a route pattern's parameters with sample values.
func concretePath(pattern string) string {
	segs := strings.Split(pattern, "/")
	for i, s := range segs {
		switch {
		case strings.HasPrefix(s, ":"):
			segs[i] = "x"
		case strings.HasPrefix(s, "*"):
			segs[i] = "x"
		}
	}
	return strings.Join(segs, "/")
}

// scopeRefused reports a 403 from the scope checks, not from a handler.
func scopeRefused(rec *httptest.ResponseRecorder) bool {
	body := rec.Body.String()
	return rec.Code == http.StatusForbidden &&
		(strings.Contains(body, "missing scope") || strings.Contains(body, "a scoped token cannot call this route"))
}

// TestScopeGateClassifiesEveryRoute walks every registered route and checks
// what a scoped token gets there (ADR 0067), so a route added later cannot
// stay open to scoped tokens by forgetting its permission check:
//   - a token with every scope reaches only the mapped writes, the guarded
//     reads, and nothing listed in scopelessReads;
//   - a token without dexaflow:read reaches no GET route;
//   - every write outside scopedWrites is refused whatever the scopes.
func TestScopeGateClassifiesEveryRoute(t *testing.T) {
	srv := newFullScopeServer(t)
	const all = "scopes:dexaflow:read dexaflow:run dexaflow:deploy"

	seenWrites, seenReads := map[string]bool{}, map[string]bool{}
	for _, ri := range srv.Routes() {
		if isPublic(ri.Path) {
			continue
		}
		key := ri.Method + " " + ri.Path
		call := scopeCall{key, ri.Method, concretePath(ri.Path), "{}"}
		withAll := call.do(srv, all)
		switch ri.Method {
		case http.MethodGet, http.MethodHead:
			if scopelessReads[key] {
				if !scopeRefused(withAll) {
					t.Errorf("%s with every scope = %d %s, want refused (listed as scopeless)", key, withAll.Code, withAll.Body.String())
				}
				continue
			}
			if scopeRefused(withAll) {
				t.Errorf("%s with every scope = %d %s: a GET route without a permission check; guard it or list it in scopelessReads", key, withAll.Code, withAll.Body.String())
			}
			if rec := call.do(srv, "scopes:dexaflow:run"); !scopeRefused(rec) {
				t.Errorf("%s without dexaflow:read = %d %s, want refused", key, rec.Code, rec.Body.String())
			}
			seenReads[key] = true
			deployOnly := call.do(srv, "scopes:dexaflow:deploy")
			if deployReads[key] && scopeRefused(deployOnly) {
				t.Errorf("%s with dexaflow:deploy = %d %s, want past the scope checks (a deploy read)", key, deployOnly.Code, deployOnly.Body.String())
			}
			if !deployReads[key] && !scopeRefused(deployOnly) {
				t.Errorf("%s with only dexaflow:deploy = %d %s, want refused", key, deployOnly.Code, deployOnly.Body.String())
			}
		default:
			scope, mapped := scopedWrites[key]
			if !mapped {
				if !scopeRefused(withAll) {
					t.Errorf("%s with every scope = %d %s, want refused: no scope grants this write", key, withAll.Code, withAll.Body.String())
				}
				continue
			}
			seenWrites[key] = true
			if scopeRefused(withAll) {
				t.Errorf("%s with every scope = %d %s, want past the scope checks", key, withAll.Code, withAll.Body.String())
			}
			if rec := call.do(srv, "scopes:dexaflow:read"); !scopeRefused(rec) || !strings.Contains(rec.Body.String(), scope) {
				t.Errorf("%s with only dexaflow:read = %d %s, want refused naming %s", key, rec.Code, rec.Body.String(), scope)
			}
		}
	}
	for key := range deployReads {
		if !seenReads[key] {
			t.Errorf("deployReads names %s, which is not a registered guarded read", key)
		}
	}
	for key := range scopedWrites {
		if !seenWrites[key] {
			t.Errorf("scopedWrites names %s, which is not registered", key)
		}
	}
}

// TestMonitorRoutesNeedOnlyTheReadScope: the control-plane health the MCP
// reads (monitor and version) checks no role permission, so a scoped token
// reaches it with dexaflow:read alone, and not without it.
func TestMonitorRoutesNeedOnlyTheReadScope(t *testing.T) {
	srv := newFullScopeServer(t)
	for _, path := range []string{"/api/v2/monitor/health", "/api/v2/monitor/executor", "/api/v2/version"} {
		c := scopeCall{path, http.MethodGet, path, ""}
		if rec := c.do(srv, "scopes:dexaflow:read"); scopeRefused(rec) {
			t.Errorf("%s with dexaflow:read = %d %s, want past the scope checks", path, rec.Code, rec.Body.String())
		}
		refusedForScope(t, c, c.do(srv, "scopes:dexaflow:run"), auth.ScopeRead)
		if rec := c.do(srv, "engine"); scopeRefused(rec) {
			t.Errorf("%s with an engine token = %d, want unscoped access", path, rec.Code)
		}
	}
}

// TestScopelessRouteRefusesAScopedToken: a protected route that checks no
// permission is closed to scoped tokens, and stays open to engine tokens.
func TestScopelessRouteRefusesAScopedToken(t *testing.T) {
	srv := newFullScopeServer(t)
	c := scopeCall{"dashboard", http.MethodGet, "/ui/dashboard/dag_stats", ""}

	rec := c.do(srv, "scopes:dexaflow:read dexaflow:run dexaflow:deploy")

	if rec.Code != http.StatusForbidden || !strings.Contains(rec.Body.String(), "a scoped token cannot call this route") {
		t.Errorf("dashboard with every scope = %d %s, want 403", rec.Code, rec.Body.String())
	}
	if rec := c.do(srv, "engine"); rec.Code != http.StatusOK {
		t.Errorf("dashboard with an engine token = %d, want 200", rec.Code)
	}
}
