package api

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/dexadata/dexaflow/internal/auth"
	"github.com/dexadata/dexaflow/internal/domain"
)

// fakeDagCallbacks is the DagCallbackReader of these tests.
type fakeDagCallbacks struct {
	tries  []domain.DagCallbackTry
	err    error
	tenant string
}

func (f *fakeDagCallbacks) ListDagCallbackTries(_ context.Context, tenant, dagID, runID string) ([]domain.DagCallbackTry, error) {
	f.tenant = tenant
	if f.err != nil {
		return nil, f.err
	}
	if dagID != "etl" || runID != "r1" {
		return nil, domain.ErrNotFound
	}
	return f.tries, nil
}

func dagCallbacksServer(t *testing.T, store *fakeDagCallbacks) *gin.Engine {
	t.Helper()
	return newTestServer(Dependencies{
		Observability: ObservabilityDeps{Logger: discardLogger()},
		Server:        ServerDeps{CORSOrigins: []string{"*"}},
		Auth: AuthDeps{
			Authenticator: &fakeAuthn{user: &auth.User{ID: "u1", TenantID: "acme", Roles: []string{"viewer"}}},
			RateLimiter:   auth.NewRateLimiter(100, time.Minute),
			TokenTTLSecs:  3600,
		},
		Stores: StoreDeps{
			Tasks:        &fakeTaskRepo{},
			DagRuns:      &fakeRunRepo{runs: []domain.DagRun{{DagID: "etl", RunID: "r1"}}},
			DagCallbacks: store,
		},
	})
}

// The run's callbacks endpoint (ADR 0113, section 3) lists each try of the
// run's callback attempt with its state, timestamps and a link to its log,
// inside the caller's tenant.
func TestRunCallbacksEndpointListsEachTryWithItsLog(t *testing.T) {
	start := time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC)
	end := start.Add(3 * time.Second)
	dur := 3.0
	store := &fakeDagCallbacks{tries: []domain.DagCallbackTry{
		{TryNumber: 1, State: domain.TaskStateFailed, MaxTries: 1, StartedAt: &start, EndedAt: &end, DurationSeconds: &dur, ErrorMessage: "boom"},
		{TryNumber: 2, State: domain.TaskStateScheduled, MaxTries: 2, Kind: domain.DagCallbackOnFailure, ScheduledAt: &end},
	}}
	srv := dagCallbacksServer(t, store)
	rec := authGet(srv, http.MethodGet, "/api/v2/dags/etl/dagRuns/r1/callbacks", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("GET callbacks = %d (%s)", rec.Code, rec.Body.String())
	}
	if store.tenant != "acme" {
		t.Errorf("read in tenant %q, want the caller's", store.tenant)
	}
	var body struct {
		Callbacks []struct {
			TaskID        string   `json:"task_id"`
			Kind          *string  `json:"kind"`
			State         string   `json:"state"`
			TryNumber     int      `json:"try_number"`
			MaxTries      int      `json:"max_tries"`
			ScheduledWhen *string  `json:"scheduled_when"`
			StartDate     *string  `json:"start_date"`
			EndDate       *string  `json:"end_date"`
			Duration      *float64 `json:"duration"`
			ErrorMessage  *string  `json:"error_message"`
			LogURL        string   `json:"log_url"`
		} `json:"callbacks"`
		TotalEntries int `json:"total_entries"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if body.TotalEntries != 2 || len(body.Callbacks) != 2 {
		t.Fatalf("callbacks = %s", rec.Body.String())
	}
	first, second := body.Callbacks[0], body.Callbacks[1]
	if first.TaskID != domain.DagCallbackTaskID || first.State != "failed" || first.TryNumber != 1 ||
		first.StartDate == nil || *first.StartDate != "2026-12-15T10:00:00Z" || first.EndDate == nil ||
		first.Duration == nil || *first.Duration != 3 || first.ErrorMessage == nil || *first.ErrorMessage != "boom" || first.Kind != nil {
		t.Errorf("first try = %+v", first)
	}
	if first.LogURL != "/api/v2/dags/etl/dagRuns/r1/taskInstances/__dag_callback__/logs/1" {
		t.Errorf("first try log = %q", first.LogURL)
	}
	if second.Kind == nil || *second.Kind != "on_failure" || second.State != "scheduled" || second.ScheduledWhen == nil || second.StartDate != nil {
		t.Errorf("second try = %+v", second)
	}
	if rec := authGet(srv, http.MethodGet, "/api/v2/dags/etl/dagRuns/nope/callbacks", ""); rec.Code != http.StatusNotFound {
		t.Errorf("GET callbacks of an unknown run = %d, want 404", rec.Code)
	}
}

// A run with no callback attempt has an empty list, not an error.
func TestRunCallbacksEndpointIsEmptyWithoutACallback(t *testing.T) {
	srv := dagCallbacksServer(t, &fakeDagCallbacks{})
	rec := authGet(srv, http.MethodGet, "/api/v2/dags/etl/dagRuns/r1/callbacks", "")
	if rec.Code != http.StatusOK || rec.Body.String() != `{"callbacks":[],"total_entries":0}` {
		t.Fatalf("GET callbacks = %d %s", rec.Code, rec.Body.String())
	}
}
