package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/logs"
)

// taskEventLog is a stored log with a Python logging record and the task's
// error, as the runtime reports them (#2754).
func taskEventLog() string {
	at := time.Date(2026, 12, 15, 1, 2, 3, 0, time.UTC)
	warn := logs.TaskLine(logs.TaskEventMarker+`{"level":"warning","logger":"etl.load","event":"3 rows skipped","filename":"dag.py","lineno":17}`, "stderr", "error")
	warn.Time = at
	fail := logs.TaskLine(logs.TaskEventMarker+`{"level":"error","logger":"task","event":"Task failed with exception","error_detail":[{"exc_type":"ValueError","exc_value":"boom","exc_notes":[],"syntax_error":null,"is_cause":false,"frames":[{"filename":"dag.py","lineno":9,"name":"load"}]}]}`, "stderr", "error")
	fail.Time = at
	return logs.EncodeLine(warn) + "\n" + logs.EncodeLine(fail) + "\n"
}

func TestStructuredLogsCarryTheRecordSourceAndErrorDetail(t *testing.T) {
	srv := logsServer(&fakeLogReader{body: taskEventLog()})
	req := httptest.NewRequestWithContext(context.Background(), http.MethodGet,
		"/api/v2/dags/etl/dagRuns/run-1/taskInstances/extract/logs/1", http.NoBody)
	req.Header.Set("Authorization", "Bearer token")
	req.Header.Set("Accept", "application/x-ndjson")
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("logs = %d (%s)", rec.Code, rec.Body.String())
	}
	lines := strings.Split(strings.TrimSpace(rec.Body.String()), "\n")
	items := make([]map[string]any, 0, len(lines))
	for _, l := range lines {
		var m map[string]any
		if err := json.Unmarshal([]byte(l), &m); err != nil {
			t.Fatalf("line %q: %v", l, err)
		}
		items = append(items, m)
	}
	var warn, fail map[string]any
	for _, m := range items {
		switch m["event"] {
		case "3 rows skipped":
			warn = m
		case "Task failed with exception":
			fail = m
		}
	}
	if warn == nil || warn["level"] != "warning" || warn["logger"] != "etl.load" || warn["filename"] != "dag.py" || warn["lineno"] != float64(17) {
		t.Errorf("warning record = %v", warn)
	}
	detail, _ := fail["error_detail"].([]any)
	if fail == nil || fail["level"] != "error" || len(detail) != 1 || detail[0].(map[string]any)["exc_type"] != "ValueError" {
		t.Errorf("error record = %v", fail)
	}
	// A line without a logger keeps Airflow's task.<stream> source.
	plain := toStructuredEvent(logs.Event{Message: "hi", Stream: "stdout", Level: "info"})
	if plain.Logger != "task.stdout" || plain.ErrorDetail != nil || plain.Filename != "" {
		t.Errorf("plain line = %+v", plain)
	}
}

func TestPlainLogsPrintTheTraceback(t *testing.T) {
	rec := authGet(logsServer(&fakeLogReader{body: taskEventLog()}), http.MethodGet,
		"/api/v2/dags/etl/dagRuns/run-1/taskInstances/extract/logs/1", "")
	want := "3 rows skipped\nTask failed with exception\nTraceback (most recent call last):\n  File \"dag.py\", line 9, in load\nValueError: boom\n"
	if rec.Code != http.StatusOK || rec.Body.String() != want {
		t.Errorf("plain logs = %d %q, want %q", rec.Code, rec.Body.String(), want)
	}
}
