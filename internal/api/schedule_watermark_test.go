package api

import (
	"net/http"
	"testing"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/dexadata/dexaflow/internal/auth"

	"github.com/dexadata/dexaflow/internal/domain"
)

// DELETE /api/v2/dags/{dag_id} passes reset_schedule to the clear (#2872):
// absent leaves it to the server setting, true starts the schedule over,
// false keeps its place; any other value is a 400 that clears nothing.
func TestDeleteDagPassesResetSchedule(t *testing.T) {
	yes, no := true, false
	for query, want := range map[string]*bool{"": nil, "?reset_schedule=true": &yes, "?reset_schedule=0": &no} {
		repo := &fakeDagRepo{dags: []domain.DAG{{DagID: "etl"}}}
		rec := authGet(dagOnlyServer(repo), http.MethodDelete, "/api/v2/dags/etl"+query, "")
		if rec.Code != http.StatusNoContent || len(repo.resets) != 1 {
			t.Fatalf("%q = %d %s, resets %v", query, rec.Code, rec.Body.String(), repo.resets)
		}
		if got := repo.resets[0]; (got == nil) != (want == nil) || (got != nil && *got != *want) {
			t.Errorf("%q passed reset %v, want %v", query, got, want)
		}
	}
	repo := &fakeDagRepo{dags: []domain.DAG{{DagID: "etl"}}}
	if rec := authGet(dagOnlyServer(repo), http.MethodDelete, "/api/v2/dags/etl?reset_schedule=soon", ""); rec.Code != http.StatusBadRequest || len(repo.cleared) != 0 {
		t.Errorf("a bad reset_schedule = %d, cleared %v; want 400 and no clear", rec.Code, repo.cleared)
	}
}

// A history clear answers whether the schedule kept its place
// (Dexaflow-Schedule: kept or reset) and records it in its audit entry, so a
// client and an operator can tell; reset_schedule with deregister=true is a
// 400, since a deregister always starts over.
func TestDeleteDagSaysWhetherTheScheduleKeptItsPlace(t *testing.T) {
	for _, tc := range []struct {
		query       string
		keepDefault bool
		want        string
	}{
		{"", false, "reset"},
		{"", true, "kept"},
		{"?reset_schedule=false", false, "kept"},
		{"?reset_schedule=true", true, "reset"},
	} {
		repo := &fakeDagRepo{dags: []domain.DAG{{DagID: "etl"}}, keepsSchedule: tc.keepDefault}
		audit := &fakeAuditWriter{}
		rec := authGet(dagAuditServer(repo, audit), http.MethodDelete, "/api/v2/dags/etl"+tc.query, "")
		if rec.Code != http.StatusNoContent || rec.Header().Get("Dexaflow-Schedule") != tc.want {
			t.Errorf("%q with default keep=%v: %d, Dexaflow-Schedule %q; want %q", tc.query, tc.keepDefault, rec.Code, rec.Header().Get("Dexaflow-Schedule"), tc.want)
		}
		if len(audit.calls) != 1 || audit.calls[0].metadata["schedule"] != tc.want {
			t.Errorf("%q: audit %+v, want schedule=%s", tc.query, audit.calls, tc.want)
		}
	}
	repo := &fakeDagRepo{dags: []domain.DAG{{DagID: "etl"}}}
	if rec := authGet(dagOnlyServer(repo), http.MethodDelete, "/api/v2/dags/etl?deregister=true&reset_schedule=false", ""); rec.Code != http.StatusBadRequest || len(repo.dags) != 1 {
		t.Errorf("deregister with reset_schedule = %d, dags %v; want 400 and the DAG kept", rec.Code, repo.dags)
	}
}

// dagAuditServer serves the DAG routes on repo, recording audit entries.
func dagAuditServer(repo DagRepository, audit AuditWriter) *gin.Engine {
	return newTestServer(Dependencies{
		Observability: ObservabilityDeps{Logger: discardLogger()},
		Server:        ServerDeps{CORSOrigins: []string{"*"}},
		Auth: AuthDeps{
			Authenticator: &fakeAuthn{user: &auth.User{ID: "u1", TenantID: "default", Roles: []string{"admin"}}},
			RateLimiter:   auth.NewRateLimiter(100, time.Minute),
		},
		Stores: StoreDeps{Dags: repo, Audit: audit},
	})
}
