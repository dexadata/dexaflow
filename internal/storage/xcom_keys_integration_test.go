//go:build integration

package storage_test

import (
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgtype"

	"github.com/dexadata/dexaflow/internal/storage"
	"github.com/dexadata/dexaflow/internal/storage/queries"
)

// TestListXComKeysIntegration pins what the agent delivers to ti.xcom_pull
// with a key (#3110): each task's live keys in name order, complete for a task
// that succeeded, not complete for one that failed (its pushes were not
// stored), nothing for an expired key or a task with no instance, and nothing
// for another tenant.
func TestListXComKeysIntegration(t *testing.T) {
	f, _, ctx := newTenantPredicateFixture(t)
	idx := storage.NewXComIndex(f.pg)
	record := func(task, key string, ttl time.Duration) {
		t.Helper()
		if err := f.q.RecordXCom(ctx, queries.RecordXComParams{
			TenantID: f.owner, DagRunID: f.runUUID, TaskID: task, Key: key,
			RedisKey: "xcom:keys:" + f.dagIDTxt + ":" + task + ":" + key, SizeBytes: 2,
			ContentType: "application/json", ExpiresAt: pgtype.Timestamptz{Time: time.Now().Add(ttl), Valid: true},
		}); err != nil {
			t.Fatalf("record xcom %s/%s: %v", task, key, err)
		}
	}
	instance := func(task string, state queries.TaskState) {
		t.Helper()
		if _, err := f.q.CreateTaskInstance(ctx, queries.CreateTaskInstanceParams{
			TenantID: f.owner, DagRunID: f.runUUID, TaskID: task, Operator: "python",
			MaxTries: 1, State: state, PoolSlots: 1,
		}); err != nil {
			t.Fatalf("create task instance %s: %v", task, err)
		}
	}
	// The fixture's task is running with return_value; make it succeed.
	if _, err := f.pg.Pool.Exec(ctx, `UPDATE task_instances SET state = 'success', started_at = now() WHERE dag_run_id = $1 AND task_id = $2`, f.runUUID, f.taskID); err != nil {
		t.Fatal(err)
	}
	record(f.taskID, "extra", time.Hour)
	record(f.taskID, "gone", -time.Minute)
	instance("broken", queries.TaskStateFailed)
	if _, err := f.pg.Pool.Exec(ctx, `UPDATE task_instances SET started_at = now() WHERE dag_run_id = $1 AND task_id = 'broken'`, f.runUUID); err != nil {
		t.Fatal(err)
	}
	instance("never", queries.TaskStateUpstreamFailed)

	got, err := idx.ListXComKeys(ctx, uuidText(f.owner), uuidText(f.runUUID), []string{"never", f.taskID, "broken", "absent"})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 4 {
		t.Fatalf("got %d entries, want one per requested task: %+v", len(got), got)
	}
	check := func(i int, task string, keys []string, complete bool) {
		t.Helper()
		g := got[i]
		if g.TaskID != task || !slices.Equal(g.Keys, keys) || g.Complete != complete {
			t.Errorf("entry %d = %+v, want task %s keys %v complete %v", i, g, task, keys, complete)
		}
	}
	check(0, "never", nil, true)
	check(1, f.taskID, []string{"extra", "return_value"}, true)
	check(2, "broken", nil, false)
	check(3, "absent", nil, false)

	other, err := idx.ListXComKeys(ctx, uuidText(f.other), uuidText(f.runUUID), []string{f.taskID})
	if err != nil {
		t.Fatal(err)
	}
	if len(other) != 1 || len(other[0].Keys) != 0 || other[0].Complete {
		t.Errorf("another tenant = %+v, want no keys and not complete", other)
	}
}
