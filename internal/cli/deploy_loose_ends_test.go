package cli

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

// Two triggers in the same second get two run ids: the id was
// manual__<unix seconds>, so the second trigger collided (#2830).
func TestTriggerRunIDsDifferWithinASecond(t *testing.T) {
	var mu sync.Mutex
	var ids []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			DagRunID string `json:"dag_run_id"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		mu.Lock()
		ids = append(ids, body.DagRunID)
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "{}")
	}))
	defer srv.Close()
	for range 2 {
		if _, err := triggerDeployRun(context.Background(), io.Discard, srv.URL, "tok", "etl"); err != nil {
			t.Fatal(err)
		}
	}
	if len(ids) != 2 || ids[0] == ids[1] || !strings.HasPrefix(ids[0], "manual__") {
		t.Errorf("run ids %q, want two different manual__ ids", ids)
	}
}

// An error body is quoted up to a bound, so a server answering an error page
// of megabytes does not flood the terminal or a CI log (#2830).
func TestServerErrorBodiesAreCut(t *testing.T) {
	big := strings.Repeat("x", 1<<20)
	if err := apiStatusError(http.StatusBadGateway, []byte(big)); len(err.Error()) > 4096 || !strings.Contains(err.Error(), "bytes more") {
		t.Errorf("apiStatusError of a 1 MiB body is %d bytes long, want it cut and saying so", len(err.Error()))
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
		_, _ = io.WriteString(w, big)
	}))
	defer srv.Close()
	_, err := triggerDeployRun(context.Background(), io.Discard, srv.URL, "tok", "etl")
	if err == nil || len(err.Error()) > 4096 || !strings.Contains(err.Error(), "bytes more") {
		t.Errorf("trigger error of a 1 MiB body is %d bytes long, want it cut and saying so", errLen(err))
	}
}

// errLen is the length of err's text, 0 for nil.
func errLen(err error) int {
	if err == nil {
		return 0
	}
	return len(err.Error())
}
