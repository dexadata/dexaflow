package api

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/domain"
)

// tenantXComReader adds the cross-DAG list to the per task fake.
type tenantXComReader struct {
	fakeXComReader
	listed  []domain.XComListEntry
	gotFilt domain.XComListFilter
	calls   int
}

func (f *tenantXComReader) ListTenantXComEntries(_ context.Context, _ string, filter domain.XComListFilter) ([]domain.XComListEntry, int, error) {
	f.calls++
	f.gotFilt = filter
	return f.listed, len(f.listed), nil
}

// The XComs page reads every DAG's entries with "~" for the dag, the run and
// the task; it used to read "~" as names and show nothing (#2915).
func TestXComEntriesAcrossDags(t *testing.T) {
	logical := time.Date(2026, 12, 23, 10, 0, 0, 0, time.UTC)
	reader := &tenantXComReader{listed: []domain.XComListEntry{
		{XComEntryMeta: domain.XComEntryMeta{Key: "return_value", Timestamp: logical.Add(time.Minute), MapIndex: -1}, DagID: "etl", RunID: "r1", TaskID: "extract", LogicalDate: &logical},
		{XComEntryMeta: domain.XComEntryMeta{Key: "rows", Timestamp: logical, MapIndex: -1}, DagID: "report", RunID: "r9", TaskID: "load"},
	}}
	srv := xcomServer(reader)
	rec := authGet(srv, http.MethodGet, "/api/v2/dags/~/dagRuns/~/taskInstances/~/xcomEntries?xcom_key_pattern=ro&dag_display_name_pattern=e&run_id_pattern=r&task_id_pattern=l&limit=10&offset=0", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("xcoms across dags = %d (%s)", rec.Code, rec.Body.String())
	}
	var got xcomEntryCollectionDTO
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if got.TotalEntries != 2 || len(got.XComEntries) != 2 {
		t.Fatalf("got %+v, want both entries", got)
	}
	first := got.XComEntries[0]
	if first.DagID != "etl" || first.RunID != "r1" || first.TaskID != "extract" || first.LogicalDate == nil || !first.RunAfter.Equal(logical) || first.MapIndex != -1 {
		t.Errorf("first entry = %+v", first)
	}
	f := reader.gotFilt
	if f.DagID != "" || f.RunID != "" || f.TaskID != "" || f.KeyPattern != "ro" || f.DagIDPattern != "e" || f.RunIDPattern != "r" || f.TaskIDPattern != "l" || f.Limit != 10 {
		t.Errorf("filter = %+v", f)
	}

	// One wildcard is enough: a DAG's XComs across its runs and tasks.
	rec = authGet(srv, http.MethodGet, "/api/v2/dags/etl/dagRuns/~/taskInstances/~/xcomEntries?xcom_key=return_value", "")
	if rec.Code != http.StatusOK || reader.gotFilt.DagID != "etl" || reader.gotFilt.Key != "return_value" {
		t.Errorf("one dag = %d %+v", rec.Code, reader.gotFilt)
	}

	// A mapped index has no entries (Dexaflow XComs are unmapped).
	calls := reader.calls
	rec = authGet(srv, http.MethodGet, "/api/v2/dags/~/dagRuns/~/taskInstances/~/xcomEntries?map_index=2", "")
	if rec.Code != http.StatusOK || reader.calls != calls {
		t.Errorf("map_index=2 = %d, store called %d times", rec.Code, reader.calls-calls)
	}

	// A named task instance keeps the per task list.
	reader.entries = []domain.XComEntryMeta{{Key: "k", MapIndex: -1}}
	calls = reader.calls
	rec = authGet(srv, http.MethodGet, "/api/v2/dags/etl/dagRuns/r1/taskInstances/extract/xcomEntries", "")
	if rec.Code != http.StatusOK || reader.calls != calls {
		t.Errorf("named task instance = %d, cross list called", rec.Code)
	}
}
