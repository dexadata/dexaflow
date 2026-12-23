package api

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"

	"github.com/dexadata/dexaflow/internal/auth"
)

// dagScopedAuthn authenticates a deploy credential limited to team_a_* DAGs
// ("narrow") and one with no DAG limit ("wide").
type dagScopedAuthn struct{}

func (dagScopedAuthn) IssueToken(context.Context, auth.Credentials) (string, error) { return "", nil }
func (dagScopedAuthn) Authenticate(_ context.Context, token string) (*auth.User, error) {
	u := &auth.User{ID: "ci:gh", TenantID: "default", Roles: []string{"deployer"},
		Permissions: []auth.Permission{{Action: "deploy", Resource: "dag"}, {Action: "write", Resource: "dag"}},
		Scoped:      true, Scopes: []string{auth.ScopeDeploy}}
	switch token {
	case "narrow":
		u.DagIDs = []string{"team_a_*", "shared_report"}
	case "wide":
	default:
		return nil, auth.ErrInvalidToken
	}
	return u, nil
}

// dagScopeServer serves the deploy routes a DAG limit applies to.
func dagScopeServer(buf *bytes.Buffer) *gin.Engine {
	gin.SetMode(gin.TestMode)
	r := gin.New()
	r.Use(RequestID(), StructuredLogger(slog.New(slog.NewJSONHandler(buf, nil))), JWTAuth(dagScopedAuthn{}))
	ok := func(c *gin.Context) { c.Status(http.StatusOK) }
	r.POST("/api/v2/dags/:dag_id/versions", RequireDeployPermission(false), ok)
	r.POST("/api/v2/dags/:dag_id/versions/dry_run", RequireDeployPermission(false), ok)
	r.PUT("/api/v2/dags/:dag_id/currentVersion", RequireDeployPermission(false), ok)
	r.PUT("/api/v2/dags/:dag_id/versions/:version/dbtManifest", RequireDeployPermission(false), ok)
	return r
}

// A deploy credential limited to some DAGs (dag_ids, #2817) registers,
// dry runs, switches and deletes only those; another DAG of the tenant is
// refused with 403 naming the patterns, and the refusal logs its reason.
func TestDeployCredentialsLimitedToTheirDAGs(t *testing.T) {
	routes := []struct{ method, path string }{
		{http.MethodPost, "/api/v2/dags/%s/versions"},
		{http.MethodPost, "/api/v2/dags/%s/versions/dry_run"},
		{http.MethodPut, "/api/v2/dags/%s/currentVersion"},
		{http.MethodPut, "/api/v2/dags/%s/versions/v1/dbtManifest"},
	}
	for _, rt := range routes {
		for _, tc := range []struct {
			token, dag string
			want       int
		}{
			{"narrow", "team_a_etl", http.StatusOK},
			{"narrow", "shared_report", http.StatusOK},
			{"narrow", "team_b_etl", http.StatusForbidden},
			{"narrow", "shared_report_2", http.StatusForbidden},
			{"wide", "team_b_etl", http.StatusOK},
		} {
			var buf bytes.Buffer
			path := strings.Replace(rt.path, "%s", tc.dag, 1)
			req := httptest.NewRequestWithContext(context.Background(), rt.method, path, http.NoBody)
			req.Header.Set("Authorization", "Bearer "+tc.token)
			rec := httptest.NewRecorder()
			dagScopeServer(&buf).ServeHTTP(rec, req)
			if rec.Code != tc.want {
				t.Errorf("%s %s with %s: status %d, want %d: %s", rt.method, path, tc.token, rec.Code, tc.want, rec.Body.String())
				continue
			}
			if tc.want != http.StatusForbidden {
				continue
			}
			var p Problem
			_ = json.Unmarshal(rec.Body.Bytes(), &p)
			if !strings.Contains(p.Detail, "team_a_*") || !strings.Contains(p.Detail, tc.dag) {
				t.Errorf("%s %s: detail %q, want the DAG and the patterns named", rt.method, path, p.Detail)
			}
			var line map[string]any
			if err := json.Unmarshal(buf.Bytes(), &line); err != nil || line["auth_reason"] != reasonDAGOutsideCredential {
				t.Errorf("%s %s: log %s, want auth_reason %s", rt.method, path, buf.String(), reasonDAGOutsideCredential)
			}
		}
	}
}

func TestDAGIDPatternsValidate(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		in   []string
		ok   bool
		name string
	}{
		{[]string{"team_a_*"}, true, "glob"},
		{[]string{"etl", "report_?"}, true, "exact and single char"},
		{nil, true, "none"},
		{[]string{""}, false, "empty"},
		{[]string{"["}, false, "bad pattern"},
		{[]string{"*"}, false, "matches every DAG"},
		{[]string{"?*"}, false, "matches every DAG, written with ?"},
		{[]string{"[^~]*"}, false, "a class that matches every DAG"},
		{[]string{"[^.]*"}, true, "a class that leaves out a dag_id starting with a dot"},
		{[]string{"team/a"}, false, "a slash is not in a dag_id"},
	} {
		if err := auth.ValidateDagIDPatterns(tc.in); (err == nil) != tc.ok {
			t.Errorf("%s: ValidateDagIDPatterns(%q) = %v, want ok %v", tc.name, tc.in, err, tc.ok)
		}
	}
}

// A deploy token can be created limited to some DAGs: dag_ids is stored,
// audited and answered; an invalid pattern, or dag_ids on a read token,
// is a 400 (#2817).
func TestCreateDeployTokenLimitedToDAGs(t *testing.T) {
	store, audit := &fakeAPITokens{}, &fakeAuthAudit{}
	srv := tokenServer(deployerUser(), store, audit)
	rec := authGet(srv, http.MethodPost, "/api/v2/apiTokens", `{"name":"ci-a","scope":"deploy","dag_ids":["team_a_*","report"]}`)
	if rec.Code != http.StatusCreated || len(store.created) != 1 {
		t.Fatalf("create = %d %s, want 201", rec.Code, rec.Body.String())
	}
	if got := store.created[0].DagIDs; len(got) != 2 || got[0] != "team_a_*" || got[1] != "report" {
		t.Errorf("stored dag_ids %v, want the request's", got)
	}
	var body struct {
		DagIDs []string `json:"dag_ids"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil || len(body.DagIDs) != 2 {
		t.Errorf("response %s, want dag_ids", rec.Body.String())
	}
	if len(audit.events) != 1 || audit.events[0].extra["dag_ids"] != "team_a_* report" {
		t.Errorf("audit %+v, want dag_ids recorded", audit.events)
	}
	for name, b := range map[string]string{
		"bad pattern": `{"name":"ci","scope":"deploy","dag_ids":["["]}`,
		"every dag":   `{"name":"ci","scope":"deploy","dag_ids":["*"]}`,
		"read token":  `{"name":"ci","scope":"read","dag_ids":["etl"]}`,
	} {
		s := &fakeAPITokens{}
		if rec := authGet(tokenServer(deployerUser(), s, nil), http.MethodPost, "/api/v2/apiTokens", b); rec.Code != http.StatusBadRequest || len(s.created) != 0 {
			t.Errorf("%s = %d %s, want 400", name, rec.Code, rec.Body.String())
		}
	}
}

// A caller limited to some DAGs creates only tokens inside its own limit:
// none without dag_ids, and none naming a pattern it does not hold.
func TestLimitedCallerCreatesNoWiderToken(t *testing.T) {
	limited := deployerUser()
	limited.DagIDs = []string{"team_a_*"}
	for body, want := range map[string]int{
		`{"name":"ci","scope":"deploy"}`:                        http.StatusForbidden,
		`{"name":"ci","scope":"deploy","dag_ids":["team_b_*"]}`: http.StatusForbidden,
		`{"name":"ci","scope":"deploy","dag_ids":["team_a_*"]}`: http.StatusCreated,
	} {
		store := &fakeAPITokens{}
		if rec := authGet(tokenServer(limited, store, nil), http.MethodPost, "/api/v2/apiTokens", body); rec.Code != want {
			t.Errorf("%s = %d %s, want %d", body, rec.Code, rec.Body.String(), want)
		}
	}
}

// The CI exchange carries the matching rule's dag_ids into the session it
// mints and its answer, so the session deploys only those DAGs.
func TestCIExchangeCarriesTheRuleDAGLimit(t *testing.T) {
	id := acmeIdentity()
	id.DagIDs = []string{"team_a_*"}
	v := &fakeCIVerifier{id: id}
	s := newCIServer(v, fakeCIRoles{})
	rec := postCIToken(s.srv, `{"token":"`+providerToken+`"}`)
	var got ciTokenResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil || rec.Code != http.StatusOK {
		t.Fatalf("exchange = %d %s", rec.Code, rec.Body.String())
	}
	if len(got.DagIDs) != 1 || got.DagIDs[0] != "team_a_*" {
		t.Errorf("response dag_ids %v, want the rule's", got.DagIDs)
	}
	u, err := auth.NewCISessionAuthenticator(&fakeAuthn{authErr: auth.ErrInvalidToken}, ciAPISecret, v, fakeCIRoles{}).Authenticate(context.Background(), got.AccessToken)
	if err != nil {
		t.Fatal(err)
	}
	if u.MayDeployDAG("team_b_etl") || !u.MayDeployDAG("team_a_etl") {
		t.Errorf("session principal DagIDs %v, want limited to team_a_*", u.DagIDs)
	}
}

// runScopedAuthn authenticates a credential limited to team_a_* DAGs that
// also carries the run scope, as a CI rule with scopes [deploy, run] does.
type runScopedAuthn struct{}

func (runScopedAuthn) IssueToken(context.Context, auth.Credentials) (string, error) { return "", nil }
func (runScopedAuthn) Authenticate(context.Context, string) (*auth.User, error) {
	return &auth.User{ID: "ci:gh", TenantID: "default", Roles: []string{"op"},
		Permissions: []auth.Permission{{Action: "write", Resource: "dag"}, {Action: "read", Resource: "dag"}, {Action: "write", Resource: "dag_run"}},
		Scoped:      true, Scopes: []string{auth.ScopeDeploy, auth.ScopeRun, auth.ScopeRead}, DagIDs: []string{"team_a_*"}}, nil
}

// The DAG limit covers everything the credential changes on a DAG, not only
// deploys: pausing or triggering another team's DAG is refused, its own DAGs
// are not, and reads stay unlimited (#2817).
func TestDAGLimitCoversRunControl(t *testing.T) {
	gin.SetMode(gin.TestMode)
	r := gin.New()
	r.Use(RequestID(), JWTAuth(runScopedAuthn{}))
	ok := func(c *gin.Context) { c.Status(http.StatusOK) }
	r.PATCH("/api/v2/dags/:dag_id", RequireScopedPermission("write", "dag", auth.ScopeRun), ok)
	r.POST("/api/v2/dags/:dag_id/dagRuns", RequireScopedPermission("write", "dag_run", auth.ScopeRun), ok)
	r.GET("/api/v2/dags/:dag_id", RequirePermission("read", "dag"), ok)
	for _, tc := range []struct {
		method, path string
		want         int
	}{
		{http.MethodPatch, "/api/v2/dags/team_a_etl", http.StatusOK},
		{http.MethodPatch, "/api/v2/dags/team_b_etl", http.StatusForbidden},
		{http.MethodPost, "/api/v2/dags/team_b_etl/dagRuns", http.StatusForbidden},
		{http.MethodPost, "/api/v2/dags/~/dagRuns", http.StatusForbidden},
		{http.MethodGet, "/api/v2/dags/team_b_etl", http.StatusOK},
	} {
		req := httptest.NewRequestWithContext(context.Background(), tc.method, tc.path, http.NoBody)
		req.Header.Set("Authorization", "Bearer x")
		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, req)
		if rec.Code != tc.want {
			t.Errorf("%s %s: status %d, want %d: %s", tc.method, tc.path, rec.Code, tc.want, rec.Body.String())
		}
	}
}
