package api

import (
	"context"
	"encoding/json"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/domain"
)

// TestAirflow34RequiredFieldsAreSent pins the fields Airflow 3.4 made
// required in responses Dexaflow already served.
func TestAirflow34RequiredFieldsAreSent(t *testing.T) {
	for name, v := range map[string]struct {
		value any
		field string
	}{
		"task instance in_loop":        {toTaskInstanceDTO(domain.TaskInstance{TaskID: "t"}), `"in_loop":false`},
		"event log owner_display_name": {toEventLogDTO(domain.AuditLogEntry{Owner: "ana@example.com"}), `"owner_display_name":"ana@example.com"`},
		"gantt id":                     {ganttTaskInstanceDTO{ID: "x"}, `"id":"x"`},
		"gantt map_index":              {ganttTaskInstanceDTO{MapIndex: -1}, `"map_index":-1`},
		"dag list has_unfinished_runs": {dagWithRunsDTO{}, `"has_unfinished_runs":false`},
	} {
		raw, err := json.Marshal(v.value)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(raw), v.field) {
			t.Errorf("%s: %s lacks %s", name, raw, v.field)
		}
	}
}

func TestDetailedHealthFollowsTheStatus(t *testing.T) {
	for status, want := range map[string]any{healthStatusHealthy: "healthy", healthStatusUnhealthy: "down", "": nil} {
		if got := detailedHealth(status); got != want {
			t.Errorf("%q: %v, want %v", status, got, want)
		}
	}
}

func TestUIDagsReportUnfinishedRuns(t *testing.T) {
	dags := []domain.DAG{{DagID: "busy"}, {DagID: "idle"}}
	counts := &fakeDagListCounts{counts: map[string]map[string]int{
		"busy": {"queued": 0, "running": 1, "success": 0, "failed": 0},
		"idle": {"queued": 0, "running": 0, "success": 3, "failed": 0},
	}}
	rec := authGet(dagListCountsServer(dags, counts), http.MethodGet, "/ui/dags", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("status %d: %s", rec.Code, rec.Body.String())
	}
	var col dagWithRunsCollectionDTO
	if err := json.Unmarshal(rec.Body.Bytes(), &col); err != nil {
		t.Fatal(err)
	}
	got := map[string]bool{}
	for _, d := range col.Dags {
		got[d.DagID] = d.HasUnfinishedRuns
	}
	if !got["busy"] || got["idle"] {
		t.Errorf("has_unfinished_runs = %v, want busy only", got)
	}

	// Without the counts, the latest runs the page read answer it.
	latest := map[string][]domain.DagRun{"idle": {{State: domain.DagRunStateQueued}}}
	if out := unfinishedRuns(nil, nil, []string{"busy", "idle"}, latest); out["busy"] || !out["idle"] {
		t.Errorf("fallback = %v, want idle only", out)
	}
}

// TestDagResponsesCarryTheSchedulingState pins scheduling_state on every DAG
// shape: the 3.4 DAG header only asks whether runs are in progress when the
// DAG reads "active", and without it the pause toggle prompted on every DAG.
func TestDagResponsesCarryTheSchedulingState(t *testing.T) {
	dags := []domain.DAG{{DagID: "on", IsActive: true}, {DagID: "off", IsActive: true, IsPaused: true}}
	srv := dagListCountsServer(dags, &fakeDagListCounts{})
	for _, path := range []string{"/ui/dags", "/api/v2/dags"} {
		rec := authGet(srv, http.MethodGet, path, "")
		if rec.Code != http.StatusOK {
			t.Fatalf("%s: status %d: %s", path, rec.Code, rec.Body.String())
		}
		var col struct {
			Dags []struct {
				DagID           string `json:"dag_id"`
				SchedulingState string `json:"scheduling_state"`
			} `json:"dags"`
		}
		decodeJSON(t, rec.Body.Bytes(), &col)
		got := map[string]string{}
		for _, d := range col.Dags {
			got[d.DagID] = d.SchedulingState
		}
		if got["on"] != "active" || got["off"] != "paused" {
			t.Errorf("%s: scheduling_state = %v, want on active and off paused", path, got)
		}
	}
}

// TestDagListsFilterBySchedulingState pins the 3.4 list filter: the
// Dashboard's Active Dags link and the Dags list state filter send
// scheduling_state instead of paused. No Dexaflow DAG drains.
func TestDagListsFilterBySchedulingState(t *testing.T) {
	dags := []domain.DAG{{DagID: "on", IsActive: true}, {DagID: "off", IsActive: true, IsPaused: true}}
	srv := dagListCountsServer(dags, &fakeDagListCounts{})
	for _, path := range []string{"/ui/dags", "/api/v2/dags"} {
		for state, want := range map[string]string{"active": "on", "paused": "off", "draining": ""} {
			rec := authGet(srv, http.MethodGet, path+"?scheduling_state="+state, "")
			if rec.Code != http.StatusOK {
				t.Fatalf("%s %s: status %d: %s", path, state, rec.Code, rec.Body.String())
			}
			var col struct {
				Dags []struct {
					DagID string `json:"dag_id"`
				} `json:"dags"`
				TotalEntries int `json:"total_entries"`
			}
			decodeJSON(t, rec.Body.Bytes(), &col)
			ids := make([]string, 0, len(col.Dags))
			for _, d := range col.Dags {
				ids = append(ids, d.DagID)
			}
			if strings.Join(ids, ",") != want || col.TotalEntries != len(ids) {
				t.Errorf("%s?scheduling_state=%s = %v (total %d), want [%s]", path, state, ids, col.TotalEntries, want)
			}
		}
		if rec := authGet(srv, http.MethodGet, path+"?scheduling_state=bogus", ""); rec.Code != http.StatusUnprocessableEntity {
			t.Errorf("%s?scheduling_state=bogus = %d, want 422", path, rec.Code)
		}
	}
}

// TestDagDetailsCountActiveRuns pins active_runs_count on the DAG details:
// the DAG header shows "N of max" from it, and its page polls the details
// only while it is above zero, so without it the header never refreshed
// while runs were in progress.
func TestDagDetailsCountActiveRuns(t *testing.T) {
	dags := []domain.DAG{{DagID: "busy", IsActive: true, MaxActiveRuns: 16}}
	counts := &fakeDagListCounts{counts: map[string]map[string]int{
		"busy": {"queued": 1, "running": 2, "success": 7, "failed": 0},
	}}
	rec := authGet(dagListCountsServer(dags, counts), http.MethodGet, "/api/v2/dags/busy/details", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("status %d: %s", rec.Code, rec.Body.String())
	}
	var d struct {
		ActiveRunsCount *int `json:"active_runs_count"`
	}
	decodeJSON(t, rec.Body.Bytes(), &d)
	if d.ActiveRunsCount == nil || *d.ActiveRunsCount != 3 {
		t.Errorf("active_runs_count = %v, want 3 (queued and running)", d.ActiveRunsCount)
	}
}

// offsetAuditReader pages its entries by offset, like the storage repository.
type offsetAuditReader struct{ entries []domain.AuditLogEntry }

func (f *offsetAuditReader) ListAuditLogs(_ context.Context, _, _ string, limit, offset int) ([]domain.AuditLogEntry, int, error) {
	end := min(len(f.entries), offset+limit)
	if offset > end {
		offset = end
	}
	return f.entries[offset:end], len(f.entries), nil
}

// TestEventLogsPageByBodyCursor pins cursor paging on the event log. The 3.4
// Audit Log page sends cursor (empty on the first page) and moves only with
// the next_cursor and previous_cursor of the body: without them its pager
// changed the page number but kept showing the first page.
func TestEventLogsPageByBodyCursor(t *testing.T) {
	reader := &offsetAuditReader{}
	for i := range 5 {
		reader.entries = append(reader.entries, domain.AuditLogEntry{ID: int64(10 - i), When: time.Now().UTC(), Action: "auth.login", Extra: "{}"})
	}
	srv := auditServer(reader)
	type page struct {
		EventLogs []struct {
			EventLogID int64 `json:"event_log_id"`
		} `json:"event_logs"`
		NextCursor     *string `json:"next_cursor"`
		PreviousCursor *string `json:"previous_cursor"`
	}
	get := func(cursor string) page {
		t.Helper()
		rec := authGet(srv, http.MethodGet, "/api/v2/eventLogs?limit=2&cursor="+cursor, "")
		if rec.Code != http.StatusOK {
			t.Fatalf("cursor %q: status %d: %s", cursor, rec.Code, rec.Body.String())
		}
		var p page
		decodeJSON(t, rec.Body.Bytes(), &p)
		return p
	}
	ids := func(p page) []int64 {
		out := make([]int64, 0, len(p.EventLogs))
		for _, e := range p.EventLogs {
			out = append(out, e.EventLogID)
		}
		return out
	}
	first := get("")
	if got := ids(first); !slices.Equal(got, []int64{10, 9}) || first.NextCursor == nil || first.PreviousCursor != nil {
		t.Fatalf("first page = %v next=%v prev=%v, want [10 9] with only a next cursor", got, first.NextCursor, first.PreviousCursor)
	}
	second := get(*first.NextCursor)
	if got := ids(second); !slices.Equal(got, []int64{8, 7}) || second.NextCursor == nil || second.PreviousCursor == nil {
		t.Fatalf("second page = %v next=%v prev=%v, want [8 7] with both cursors", got, second.NextCursor, second.PreviousCursor)
	}
	if got := ids(get(*second.PreviousCursor)); !slices.Equal(got, []int64{10, 9}) {
		t.Errorf("previous of the second page = %v, want [10 9]", got)
	}
	last := get(*second.NextCursor)
	if got := ids(last); !slices.Equal(got, []int64{6}) || last.NextCursor != nil {
		t.Errorf("last page = %v next=%v, want [6] and no next cursor", got, last.NextCursor)
	}
}

// TestDagListCountersAndBulkBoundTheirLists pins a fixed bound on the lists
// the Dags list sends, which the page cap does not cover when it is unset:
// each DAG id costs a capped count per state, and each bulk entity a write.
func TestDagListCountersAndBulkBoundTheirLists(t *testing.T) {
	ids := make([]string, maxListItems+1)
	runIDs := make([]string, maxListItems+1)
	entities := make([]string, maxListItems+1)
	for i := range ids {
		ids[i] = "dag_ids=d" + strconv.Itoa(i)
		runIDs[i] = "dag_run_ids=" + strconv.Itoa(i)
		entities[i] = `{"dag_id":"d` + strconv.Itoa(i) + `","is_paused":true}`
	}
	srv := dagListCountsServer(nil, &fakeDagListCounts{})
	for _, path := range []string{
		"/ui/dags/run_state_counts?" + strings.Join(ids, "&"),
		"/ui/dags/recent_task_instance_state_counts?" + strings.Join(runIDs, "&"),
	} {
		if rec := authGet(srv, http.MethodGet, path, ""); rec.Code != http.StatusUnprocessableEntity {
			t.Errorf("%s...: status %d, want 422 above %d items", path[:40], rec.Code, maxListItems)
		}
	}
	bulk, _ := pauseServer("d0")
	body := `{"actions":[{"action":"update","entities":[` + strings.Join(entities, ",") + `]}]}`
	if rec := authGet(bulk, http.MethodPatch, "/api/v2/dags/bulk", body); rec.Code != http.StatusBadRequest {
		t.Errorf("bulk with %d entities: status %d, want 400", len(entities), rec.Code)
	}
}
