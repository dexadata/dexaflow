package api

import (
	"context"
	"net/http"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/domain"
)

// filteredAuditReader records the filter the handler asked for.
type filteredAuditReader struct {
	fakeAuditReader
	got      domain.AuditLogFilter
	gotAfter bool
}

func (f *filteredAuditReader) ListAuditLogsFiltered(_ context.Context, _ string, filter domain.AuditLogFilter, _, _ int) ([]domain.AuditLogEntry, int, error) {
	f.got = filter
	return f.entries, f.total, nil
}

func (f *filteredAuditReader) ListAuditLogsAfter(context.Context, string, string, domain.PageCursor, int) ([]domain.AuditLogEntry, int, error) {
	return nil, 0, nil
}

func (f *filteredAuditReader) ListAuditLogsFilteredAfter(_ context.Context, _ string, filter domain.AuditLogFilter, _ domain.PageCursor, _ int) ([]domain.AuditLogEntry, int, error) {
	f.got, f.gotAfter = filter, true
	return f.entries, f.total, nil
}

// The run and task instance Audit Log tabs ask with run_id, task_id,
// try_number and map_index; before #2911 only dag_id was read, so a run's tab
// listed every entry of its DAG.
func TestEventLogsReadAirflowFilters(t *testing.T) {
	reader := &filteredAuditReader{}
	srv := auditServer(reader)
	rec := authGet(srv, http.MethodGet, "/api/v2/eventLogs?dag_id=etl&run_id=r1&task_id=extract&try_number=2&map_index=-1"+
		"&owner=a@x&event=trigger_dag_run&included_events=patch_dag,taskinstance.clear&excluded_events=delete_dag_run"+
		"&before=2026-12-24T00:00:00Z&after=2026-12-23T00:00:00Z&event_pattern=dag_run&owner_pattern=x&run_id_prefix_pattern=manual__", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("eventLogs = %d (%s)", rec.Code, rec.Body.String())
	}
	f := reader.got
	if f.DagID != "etl" || f.RunID != "r1" || f.TaskID != "extract" || f.TryNumber == nil || *f.TryNumber != 2 || f.MapIndex == nil || *f.MapIndex != -1 || f.Owner != "a@x" {
		t.Errorf("scope filters = %+v", f)
	}
	if want := []string{"dagrun.manual.trigger", "trigger_dag_run"}; !reflect.DeepEqual(f.Events, want) {
		t.Errorf("event = %v, want the Airflow name with its Dexaflow events %v", f.Events, want)
	}
	if want := []string{"dag.pause", "dag.unpause", "patch_dag", "taskinstance.clear"}; !reflect.DeepEqual(f.IncludedEvents, want) {
		t.Errorf("included_events = %v, want %v", f.IncludedEvents, want)
	}
	if want := []string{"dagrun.delete", "delete_dag_run"}; !reflect.DeepEqual(f.ExcludedEvents, want) {
		t.Errorf("excluded_events = %v, want %v", f.ExcludedEvents, want)
	}
	if f.Before == nil || !f.Before.Equal(time.Date(2026, 12, 24, 0, 0, 0, 0, time.UTC)) || f.After == nil {
		t.Errorf("before/after = %v %v", f.Before, f.After)
	}
	// event_pattern=dag_run is a substring, and also every Airflow event with
	// it in its name (trigger_dag_run, patch_dag_run, ...) by its Dexaflow events.
	if len(f.EventPatterns) < 2 || f.EventPatterns[0] != "%dag_run%" || !slices.Contains(f.EventPatterns, "dagrun.manual.trigger") || !slices.Contains(f.EventPatterns, "dagrun.delete") {
		t.Errorf("event patterns = %v", f.EventPatterns)
	}
	if f.OwnerPattern != "x" || f.RunIDPrefix != "manual__" {
		t.Errorf("patterns = %+v", f)
	}

	// The cursor walk keeps the filters on every page.
	cur := encodeCursor(auditCursor(domain.AuditLogEntry{ID: 9, When: time.Now()}, 10))
	if rec := authGet(srv, http.MethodGet, "/api/v2/eventLogs?run_id=r1&cursor="+cur, ""); rec.Code != http.StatusOK || !reader.gotAfter || reader.got.RunID != "r1" {
		t.Errorf("cursor page = %d, filtered %v, run %q", rec.Code, reader.gotAfter, reader.got.RunID)
	}

	for _, bad := range []string{"try_number=x", "map_index=1.5", "before=yesterday"} {
		if rec := authGet(srv, http.MethodGet, "/api/v2/eventLogs?"+bad, ""); rec.Code != http.StatusUnprocessableEntity {
			t.Errorf("%s = %d, want 422", bad, rec.Code)
		}
	}
}
