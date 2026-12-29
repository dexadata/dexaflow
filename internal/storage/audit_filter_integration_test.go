//go:build integration

package storage_test

import (
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/storage"
)

// The Audit Log tabs of a run and a task instance, and the Event filter, read
// the entries with Airflow's filters (#2911): run, task, try and map index
// from the entry's metadata, events in or out of a list, patterns, an owner
// and a time window.
func TestListAuditLogsFilteredIntegration(t *testing.T) {
	repo, _, ctx := openRepo(t)
	pg, err := storage.NewPostgres(ctx, storage.DatabaseOptions{URL: os.Getenv("DATABASE_URL")})
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(pg.Close)
	dagID := fmt.Sprintf("audit_filter_%d", time.Now().UnixNano())
	tenant, err := pg.Queries.GetTenantByName(ctx, "default")
	if err != nil {
		t.Fatal(err)
	}
	seed := func(action, metadata string, at time.Time) {
		t.Helper()
		if _, err := pg.Pool.Exec(ctx, `INSERT INTO audit_log (tenant_id, action, resource_type, resource_id, metadata, occurred_at)
			VALUES ($1, $2, 'dag', $3, $4::jsonb, $5)`, tenant.ID, action, dagID, metadata, at); err != nil {
			t.Fatalf("seed %s: %v", action, err)
		}
	}
	base := time.Now().UTC().Add(-time.Hour).Truncate(time.Second)
	seed("dagrun.manual.trigger", `{"run_id":"manual__1"}`, base)
	seed("taskinstance.clear", `{"run_id":"manual__1","task_id":"extract","try_number":2}`, base.Add(time.Minute))
	seed("taskinstance.mark.failed", `{"run_id":"manual__1","task_id":"load","try_number":1,"map_index":3}`, base.Add(2*time.Minute))
	seed("dag.pause", `{"is_paused":true}`, base.Add(3*time.Minute))
	seed("dagrun.delete", `{"run_id":"manual__2"}`, base.Add(4*time.Minute))

	two, three, minusOne := 2, 3, -1
	after := base.Add(30 * time.Second)
	before := base.Add(150 * time.Second)
	cases := []struct {
		name string
		f    domain.AuditLogFilter
		want []string
	}{
		{"run tab", domain.AuditLogFilter{RunID: "manual__1"}, []string{"taskinstance.mark.failed", "taskinstance.clear", "dagrun.manual.trigger"}},
		{"task instance tab", domain.AuditLogFilter{RunID: "manual__1", TaskID: "extract", TryNumber: &two, MapIndex: &minusOne}, []string{"taskinstance.clear"}},
		{"mapped index", domain.AuditLogFilter{TaskID: "load", MapIndex: &three}, []string{"taskinstance.mark.failed"}},
		{"events", domain.AuditLogFilter{Events: []string{"dag.pause", "dag.unpause"}}, []string{"dag.pause"}},
		{"included and excluded", domain.AuditLogFilter{IncludedEvents: []string{"dagrun.delete", "dag.pause"}, ExcludedEvents: []string{"dag.pause"}}, []string{"dagrun.delete"}},
		{"excluded only", domain.AuditLogFilter{ExcludedEvents: []string{"taskinstance.clear", "taskinstance.mark.failed", "dagrun.manual.trigger"}}, []string{"dagrun.delete", "dag.pause"}},
		{"event pattern", domain.AuditLogFilter{EventPatterns: []string{"%MARK%", "dag.pause"}}, []string{"dag.pause", "taskinstance.mark.failed"}},
		{"run pattern and prefix", domain.AuditLogFilter{RunIDPattern: "AL__2", RunIDPrefix: "manual"}, []string{"dagrun.delete"}},
		{"time window", domain.AuditLogFilter{After: &after, Before: &before}, []string{"taskinstance.mark.failed", "taskinstance.clear"}},
		{"owner", domain.AuditLogFilter{Owner: "nobody@example.com"}, nil},
	}
	for _, tc := range cases {
		tc.f.DagID = dagID
		got, total, err := repo.ListAuditLogsFiltered(ctx, "default", tc.f, 50, 0)
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		var actions []string
		for _, e := range got {
			actions = append(actions, e.Action)
		}
		if fmt.Sprint(actions) != fmt.Sprint(tc.want) || total != len(tc.want) {
			t.Errorf("%s: = %v (total %d), want %v", tc.name, actions, total, tc.want)
		}
	}

	// The keyset form applies the same filters past the cursor.
	first, total, err := repo.ListAuditLogsFiltered(ctx, "default", domain.AuditLogFilter{DagID: dagID, RunID: "manual__1"}, 1, 0)
	if err != nil || len(first) != 1 || total != 3 {
		t.Fatalf("first page = %v, %d, %v", first, total, err)
	}
	rest, _, err := repo.ListAuditLogsFilteredAfter(ctx, "default", domain.AuditLogFilter{DagID: dagID, RunID: "manual__1"},
		domain.PageCursor{At: first[0].When, Key: fmt.Sprint(first[0].ID)}, 10)
	if err != nil || len(rest) != 2 || rest[0].Action != "taskinstance.clear" {
		t.Errorf("after the cursor = %+v, %v; want the two older entries of the run", rest, err)
	}

	// The unfiltered list still lists the DAG's entries (no event list is no filter).
	if all, total, err := repo.ListAuditLogs(ctx, "default", dagID, 50, 0); err != nil || len(all) != 5 || total != 5 {
		t.Errorf("unfiltered = %d entries, total %d, %v; want 5", len(all), total, err)
	}
}
