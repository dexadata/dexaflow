package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/dexadata/dexaflow/internal/domain"
)

// fakeTaskState serves one task instance's keys.
type fakeTaskState struct {
	entries []domain.TaskStateEntry
	deleted []*string
}

func (f *fakeTaskState) ListTaskState(_ context.Context, _, _, _, taskID string) ([]domain.TaskStateEntry, error) {
	if taskID != "load" {
		return nil, nil
	}
	return f.entries, nil
}

func (f *fakeTaskState) DeleteTaskState(_ context.Context, _, _, _, _ string, key *string) (int64, error) {
	f.deleted = append(f.deleted, key)
	if key != nil && *key == "missing" {
		return 0, nil
	}
	return 1, nil
}

func taskStateRouter(store TaskStateStore) *gin.Engine {
	gin.SetMode(gin.TestMode)
	r := gin.New()
	r.Use(func(c *gin.Context) { c.Set(contextKeyUser, adminUser()); c.Next() })
	h := taskInstanceActionHandler(nil, nil, nil, nil, nil, nil, false, "", store)
	r.GET("/api/v2/dags/:dag_id/dagRuns/:dag_run_id/taskInstances/:task_id/*action", h)
	registerTaskStateStore(r, store)
	return r
}

func TestTaskStateStoreRoutes(t *testing.T) {
	exp := time.Date(2027, 1, 20, 12, 0, 0, 0, time.UTC)
	store := &fakeTaskState{entries: []domain.TaskStateEntry{
		{Key: "job", Value: []byte(`{"id":"bq_1"}`), UpdatedAt: time.Date(2026, 12, 21, 12, 0, 0, 0, time.UTC), ExpiresAt: &exp},
	}}
	r := taskStateRouter(store)
	base := "/api/v2/dags/d/dagRuns/r1/taskInstances/load/state-store"

	w := httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequestWithContext(context.Background(), http.MethodGet, base, http.NoBody))
	var list struct {
		TaskStateStore []map[string]any `json:"task_state_store"`
		TotalEntries   int              `json:"total_entries"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &list); err != nil || w.Code != http.StatusOK || list.TotalEntries != 1 {
		t.Fatalf("list = %d %s", w.Code, w.Body)
	}
	if e := list.TaskStateStore[0]; e["key"] != "job" || e["expires_at"] != "2027-01-20T12:00:00Z" || e["value"].(map[string]any)["id"] != "bq_1" {
		t.Errorf("entry = %v", e)
	}

	w = httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequestWithContext(context.Background(), http.MethodGet, base+"/job", http.NoBody))
	if w.Code != http.StatusOK {
		t.Errorf("get one key = %d %s", w.Code, w.Body)
	}
	w = httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequestWithContext(context.Background(), http.MethodGet, base+"/nope", http.NoBody))
	if w.Code != http.StatusNotFound {
		t.Errorf("get a missing key = %d", w.Code)
	}

	w = httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequestWithContext(context.Background(), http.MethodDelete, base+"/job", http.NoBody))
	if w.Code != http.StatusNoContent || len(store.deleted) != 1 || *store.deleted[0] != "job" {
		t.Errorf("delete one key = %d, deleted %v", w.Code, store.deleted)
	}
	w = httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequestWithContext(context.Background(), http.MethodDelete, base+"/jobs/bq", http.NoBody))
	if w.Code != http.StatusNoContent || *store.deleted[len(store.deleted)-1] != "jobs/bq" {
		t.Errorf("delete a key with a slash = %d, deleted %v", w.Code, store.deleted)
	}
	w = httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequestWithContext(context.Background(), http.MethodDelete, base+"/missing", http.NoBody))
	if w.Code != http.StatusNotFound {
		t.Errorf("delete a missing key = %d", w.Code)
	}
	w = httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequestWithContext(context.Background(), http.MethodDelete, base, http.NoBody))
	if w.Code != http.StatusNoContent || store.deleted[len(store.deleted)-1] != nil {
		t.Errorf("delete all = %d, deleted %v", w.Code, store.deleted)
	}
}

func TestTaskStateStoreRoutesWithoutAStore(t *testing.T) {
	r := taskStateRouter(nil)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/api/v2/dags/d/dagRuns/r1/taskInstances/load/state-store", http.NoBody))
	if w.Code != http.StatusOK {
		t.Errorf("list without a store = %d", w.Code)
	}
}
