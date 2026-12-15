package api

import (
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/auth"
	"github.com/dexadata/dexaflow/internal/domain"
)

// A push is refused when a task names a ServiceAccount its tenant may not use
// (issue #2686), so the author learns it at push rather than at dispatch.
func TestRegisterVersionRejectsAServiceAccountOfAnotherTenant(t *testing.T) {
	policy, err := domain.ParseExecutionPolicy(domain.ExecutionPolicyConfig{Tenants: map[string]domain.TenantExecutionAllowlist{
		"team-a": {ServiceAccounts: []string{"team-a-sa"}},
		"team-b": {ServiceAccounts: []string{"team-b-sa"}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	srv := newTestServer(Dependencies{
		Observability: ObservabilityDeps{Logger: discardLogger()},
		Server:        ServerDeps{CORSOrigins: []string{"*"}},
		Auth: AuthDeps{
			Authenticator: &fakeAuthn{user: &auth.User{ID: "u1", TenantID: "team-a", Roles: []string{"admin"}}},
			RateLimiter:   auth.NewRateLimiter(100, time.Minute),
		},
		Execution: ExecutionDeps{ExecutionPolicy: policy},
		Stores:    StoreDeps{Versions: &fakeVersionRepo{created: true}},
	})
	body := func(sa string) string {
		return `{"schema_version":"1.0","dag_id":"etl","dag_version":"v1","image":"img:v1","tasks":[` +
			`{"task_id":"train","type":"python","entrypoint":"dag:a","execution":{"service_account":"` + sa + `"}}]}`
	}
	rec := authGet(srv, http.MethodPost, "/api/v2/dags/etl/versions", body("team-b-sa"))
	if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "team-b-sa") || !strings.Contains(rec.Body.String(), "team-a") {
		t.Errorf("another tenant's ServiceAccount = %d %s, want 400 naming the account and the tenant", rec.Code, rec.Body.String())
	}
	if rec := authGet(srv, http.MethodPost, "/api/v2/dags/etl/versions", body("team-a-sa")); rec.Code != http.StatusCreated {
		t.Errorf("the tenant's own ServiceAccount = %d %s, want 201", rec.Code, rec.Body.String())
	}
	// The refusal names only the pushing tenant's entry, never another
	// tenant's accounts.
	if strings.Contains(rec.Body.String(), "tenants.team-b") {
		t.Errorf("refusal leaks another tenant's entry: %s", rec.Body.String())
	}
}
