package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
)

func externalLogRouter(template string) *gin.Engine {
	gin.SetMode(gin.TestMode)
	r := gin.New()
	r.GET("/api/v2/dags/:dag_id/dagRuns/:dag_run_id/taskInstances/:task_id/*action",
		taskInstanceActionHandler(nil, nil, nil, nil, nil, nil, false, template, nil))
	return r
}

// The log view's external button (#1930): the URL template is filled with the
// attempt's ids, each escaped so it stays one value.
func TestExternalLogURLFillsTheTemplate(t *testing.T) {
	r := externalLogRouter("https://logs.example/app?q={dag_id}/{run_id}/{task_id}&try={try_number}&mi={map_index}")
	rec := httptest.NewRecorder()
	req := httptest.NewRequestWithContext(context.Background(), http.MethodGet,
		"/api/v2/dags/etl/dagRuns/manual__2026-01-01T00:00:00+00:00/taskInstances/load%20a/externalLogUrl/2?map_index=3", http.NoBody)
	r.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d: %s", rec.Code, rec.Body)
	}
	var body struct{ URL string }
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	want := "https://logs.example/app?q=etl/manual__2026-01-01T00%3A00%3A00%2B00%3A00/load%20a&try=2&mi=3"
	if body.URL != want {
		t.Errorf("url = %s, want %s", body.URL, want)
	}
}

func TestExternalLogURLRefusals(t *testing.T) {
	for name, tc := range map[string]struct {
		template, path string
		want           int
	}{
		"no template":      {"", "/externalLogUrl/1", http.StatusNotFound},
		"try not a number": {"https://l.example/{try_number}", "/externalLogUrl/x", http.StatusBadRequest},
		"try zero":         {"https://l.example/{try_number}", "/externalLogUrl/0", http.StatusBadRequest},
		"bad map index":    {"https://l.example/{map_index}", "/externalLogUrl/1?map_index=a", http.StatusBadRequest},
	} {
		t.Run(name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			req := httptest.NewRequestWithContext(context.Background(), http.MethodGet,
				"/api/v2/dags/d/dagRuns/r/taskInstances/t"+tc.path, http.NoBody)
			externalLogRouter(tc.template).ServeHTTP(rec, req)
			if rec.Code != tc.want {
				t.Errorf("status = %d, want %d", rec.Code, tc.want)
			}
		})
	}
}
