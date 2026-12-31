package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/dexadata/dexaflow/internal/auth"
	"github.com/dexadata/dexaflow/internal/domain"
)

// pauseSetRecorder is a fakeDagRepo that remembers every pause it was asked for.
type pauseSetRecorder struct {
	*fakeDagRepo
	set map[string]bool
}

func (p *pauseSetRecorder) SetPausedBy(ctx context.Context, tenant, actor, dagID string, paused bool) (domain.DAG, error) {
	d, err := p.fakeDagRepo.SetPausedBy(ctx, tenant, actor, dagID, paused)
	if err == nil {
		p.set[dagID] = paused
	}
	return d, err
}

func pauseServer(dags ...string) (*gin.Engine, *pauseSetRecorder) {
	repo := &pauseSetRecorder{fakeDagRepo: &fakeDagRepo{}, set: map[string]bool{}}
	for _, id := range dags {
		repo.dags = append(repo.dags, domain.DAG{DagID: id})
	}
	srv := newTestServer(Dependencies{
		Observability: ObservabilityDeps{Logger: discardLogger()},
		Server:        ServerDeps{CORSOrigins: []string{"*"}},
		Auth: AuthDeps{
			Authenticator: &fakeAuthn{user: &auth.User{ID: "u1", TenantID: "default", Roles: []string{"admin"}}},
			RateLimiter:   auth.NewRateLimiter(100, time.Minute),
		},
		Stores: StoreDeps{Dags: repo},
	})
	return srv, repo
}

func TestPatchDagTakesTheSchedulingStateOfAirflow34(t *testing.T) {
	srv, repo := pauseServer("etl")
	for _, tc := range []struct {
		body   string
		status int
		paused *bool
	}{
		{`{"scheduling_state":"paused"}`, http.StatusOK, boolPtr(true)},
		{`{"scheduling_state":"active"}`, http.StatusOK, boolPtr(false)},
		{`{"is_paused":true}`, http.StatusOK, boolPtr(true)},
		{`{"scheduling_state":"draining"}`, http.StatusOK, boolPtr(true)},
		{`{"is_paused":true,"scheduling_state":"draining"}`, http.StatusOK, boolPtr(true)},
		{`{"scheduling_state":"sleepy"}`, http.StatusBadRequest, nil},
		{`{"is_paused":false,"scheduling_state":"paused"}`, http.StatusBadRequest, nil},
		{`{}`, http.StatusBadRequest, nil},
	} {
		delete(repo.set, "etl")
		rec := authGet(srv, http.MethodPatch, "/api/v2/dags/etl", tc.body)
		if rec.Code != tc.status {
			t.Errorf("%s: status %d, want %d (%s)", tc.body, rec.Code, tc.status, rec.Body.String())
		}
		got, ok := repo.set["etl"]
		switch {
		case tc.paused == nil && ok:
			t.Errorf("%s: paused set to %v, want untouched", tc.body, got)
		case tc.paused != nil && (!ok || got != *tc.paused):
			t.Errorf("%s: paused = %v (set %v), want %v", tc.body, got, ok, *tc.paused)
		}
	}
}

func TestBulkDagsPausesAndResumesEachDag(t *testing.T) {
	srv, repo := pauseServer("a", "b")
	body := `{"actions":[{"action":"update","action_on_non_existence":"skip","entities":[
		{"dag_id":"a","scheduling_state":"paused"},{"dag_id":"b","is_paused":false},{"dag_id":"ghost","scheduling_state":"paused"}]}]}`
	rec := authGet(srv, http.MethodPatch, "/api/v2/dags/bulk", body)
	if rec.Code != http.StatusOK {
		t.Fatalf("status %d: %s", rec.Code, rec.Body.String())
	}
	var out bulkResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatal(err)
	}
	if out.Update == nil || !reflect.DeepEqual(out.Update.Success, []string{"a", "b"}) || len(out.Update.Errors) != 0 {
		t.Fatalf("update = %+v, want a and b applied, ghost skipped", out.Update)
	}
	if !reflect.DeepEqual(repo.set, map[string]bool{"a": true, "b": false}) {
		t.Errorf("paused = %v", repo.set)
	}
}

// TestBulkDagsDrainsAsAPause pins the drain of the Dags list: a Dexaflow
// pause lets the runs in progress finish, so draining is a pause.
func TestBulkDagsDrainsAsAPause(t *testing.T) {
	srv, repo := pauseServer("a", "b")
	body := `{"actions":[{"action":"update","entities":[{"dag_id":"a","scheduling_state":"draining"},{"dag_id":"b","scheduling_state":"paused"}]}]}`
	rec := authGet(srv, http.MethodPatch, "/api/v2/dags/bulk", body)
	if rec.Code != http.StatusOK {
		t.Fatalf("status %d: %s", rec.Code, rec.Body.String())
	}
	var out bulkResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatal(err)
	}
	if out.Update == nil || !reflect.DeepEqual(out.Update.Success, []string{"a", "b"}) || len(out.Update.Errors) != 0 {
		t.Fatalf("update = %+v, want a and b applied", out.Update)
	}
	if !reflect.DeepEqual(repo.set, map[string]bool{"a": true, "b": true}) {
		t.Errorf("paused = %v, want both paused", repo.set)
	}
}

func TestBulkDagsRefusesCreateAndDelete(t *testing.T) {
	srv, repo := pauseServer("a")
	body := `{"actions":[{"action":"create","entities":[{"dag_id":"a"}]},{"action":"delete","entities":["a"]}]}`
	rec := authGet(srv, http.MethodPatch, "/api/v2/dags/bulk", body)
	if rec.Code != http.StatusOK {
		t.Fatalf("status %d: %s", rec.Code, rec.Body.String())
	}
	var out bulkResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatal(err)
	}
	if out.Create == nil || len(out.Create.Errors) != 1 || out.Delete == nil || len(out.Delete.Errors) != 1 {
		t.Errorf("create %+v delete %+v, want one error each", out.Create, out.Delete)
	}
	if len(repo.dags) != 1 || len(repo.set) != 0 {
		t.Error("a refused action changed the DAG")
	}
}

func boolPtr(b bool) *bool { return &b }

// TestBulkDagsKeepsTheCredentialDAGLimit pins the DAG limit (dag_ids, #2817)
// on the bulk pause: the single PATCH refuses another team's DAG, and the
// bulk route, whose DAG ids are in the body, must refuse it per entity.
func TestBulkDagsKeepsTheCredentialDAGLimit(t *testing.T) {
	gin.SetMode(gin.TestMode)
	repo := &pauseSetRecorder{fakeDagRepo: &fakeDagRepo{dags: []domain.DAG{{DagID: "team_a_etl"}, {DagID: "team_b_etl"}}}, set: map[string]bool{}}
	r := gin.New()
	r.Use(RequestID(), JWTAuth(runScopedAuthn{}))
	r.PATCH("/api/v2/dags/bulk", RequireScopedPermission("write", "dag", auth.ScopeRun), bulkDagsHandler(repo))
	body := `{"actions":[{"action":"update","entities":[{"dag_id":"team_a_etl","scheduling_state":"paused"},{"dag_id":"team_b_etl","scheduling_state":"paused"}]}]}`
	req := httptest.NewRequestWithContext(context.Background(), http.MethodPatch, "/api/v2/dags/bulk", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer x")
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status %d: %s", rec.Code, rec.Body.String())
	}
	var out bulkResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatal(err)
	}
	if out.Update == nil || !reflect.DeepEqual(out.Update.Success, []string{"team_a_etl"}) || len(out.Update.Errors) != 1 ||
		out.Update.Errors[0]["status_code"] != float64(http.StatusForbidden) {
		t.Fatalf("update = %+v, want team_a_etl applied and one 403 for team_b_etl", out.Update)
	}
	if _, touched := repo.set["team_b_etl"]; touched {
		t.Error("the bulk pause changed a DAG outside the credential's limit")
	}
}
