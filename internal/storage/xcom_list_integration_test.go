//go:build integration

package storage_test

import (
	"testing"

	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/storage"
)

// The XComs page lists entries across DAGs, runs and tasks (#2915), only of
// the caller's tenant, with Airflow's filters.
func TestListTenantXComEntriesIntegration(t *testing.T) {
	f, _, ctx := newTenantPredicateFixture(t)
	reader := storage.NewXComReader(f.pg, nil)

	got, total, err := reader.ListTenantXComEntries(ctx, "default", domain.XComListFilter{DagIDPattern: f.dagIDTxt, Limit: 50})
	if err != nil || total != 1 || len(got) != 1 {
		t.Fatalf("owner list = %+v, total %d, %v; want the one entry", got, total, err)
	}
	e := got[0]
	if e.DagID != f.dagIDTxt || e.RunID != f.runID || e.TaskID != f.taskID || e.Key != f.xcomKey || e.MapIndex != -1 || e.LogicalDate == nil || e.Timestamp.IsZero() {
		t.Errorf("entry = %+v", e)
	}

	for name, filter := range map[string]domain.XComListFilter{
		"exact dag, run, task, key": {DagID: f.dagIDTxt, RunID: f.runID, TaskID: f.taskID, Key: f.xcomKey},
		"patterns, any case":        {DagIDPattern: f.dagIDTxt, KeyPattern: "RETURN", RunIDPattern: "r", TaskIDPattern: "TRAC"},
	} {
		filter.Limit = 50
		if got, total, err := reader.ListTenantXComEntries(ctx, "default", filter); err != nil || total != 1 || len(got) != 1 {
			t.Errorf("%s: = %d entries, total %d, %v; want 1", name, len(got), total, err)
		}
	}
	for name, filter := range map[string]domain.XComListFilter{
		"another key":  {DagID: f.dagIDTxt, Key: "other"},
		"another run":  {DagID: f.dagIDTxt, RunID: "r2"},
		"another task": {DagID: f.dagIDTxt, TaskIDPattern: "nope"},
	} {
		filter.Limit = 50
		if got, total, err := reader.ListTenantXComEntries(ctx, "default", filter); err != nil || total != 0 || len(got) != 0 {
			t.Errorf("%s: = %d entries, total %d, %v; want none", name, len(got), total, err)
		}
	}
	if got, total, err := reader.ListTenantXComEntries(ctx, f.otherNm, domain.XComListFilter{Limit: 50}); err != nil || total != 0 || len(got) != 0 {
		t.Errorf("another tenant = %d entries, total %d, %v; want none", len(got), total, err)
	}
	// A page past the end is empty but keeps the total.
	if got, total, err := reader.ListTenantXComEntries(ctx, "default", domain.XComListFilter{DagID: f.dagIDTxt, Limit: 50, Offset: 1}); err != nil || total != 1 || len(got) != 0 {
		t.Errorf("offset 1 = %d entries, total %d, %v; want none of 1", len(got), total, err)
	}
}
