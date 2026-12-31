//go:build integration

package storage_test

// The counters and filters of the Airflow 3.4 Dags list.

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"sort"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/dexadata/dexaflow/internal/domain"
)

func TestDagListCountsIntegration(t *testing.T) {
	repo, _, ctx := openRepo(t)
	pool, err := pgxpool.New(ctx, os.Getenv("DATABASE_URL"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	prefix := fmt.Sprintf("cnt_%d", time.Now().UnixNano())
	busy, idle := prefix+"_busy", prefix+"_idle"
	for _, id := range []string{busy, idle} {
		registerSpec(t, repo, ctx, id, []domain.TaskSpec{{TaskID: "t", Type: domain.TaskTypePython}})
	}
	now := time.Now().UTC()
	run := func(dagID, runID string, state domain.DagRunState, at time.Time) {
		t.Helper()
		if _, err := repo.CreateDagRun(ctx, "default", dagID, domain.DagRun{
			RunID: runID, State: domain.DagRunStateRunning, RunType: "manual", LogicalDate: at,
		}); err != nil {
			t.Fatalf("create run %s: %v", runID, err)
		}
		if _, err := pool.Exec(ctx, `UPDATE dag_runs SET state=$3::dag_run_state
WHERE run_id=$2 AND dag_id=(SELECT id FROM dags WHERE dag_id=$1)`, dagID, runID, string(state)); err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(ctx, `DELETE FROM task_instances WHERE dag_run_id=(SELECT dr.id FROM dag_runs dr
JOIN dags d ON d.id=dr.dag_id WHERE d.dag_id=$1 AND dr.run_id=$2)`, dagID, runID); err != nil {
			t.Fatal(err)
		}
	}
	ti := func(dagID, runID, taskID, state string, try int) {
		t.Helper()
		if _, err := pool.Exec(ctx, `INSERT INTO task_instances (tenant_id, dag_run_id, task_id, state, try_number, operator)
SELECT dr.tenant_id, dr.id, $3, $4::task_state, $5, 'python' FROM dag_runs dr JOIN dags d ON d.id=dr.dag_id
WHERE d.dag_id=$1 AND dr.run_id=$2`, dagID, runID, taskID, state, try); err != nil {
			t.Fatal(err)
		}
	}
	run(busy, "old", domain.DagRunStateFailed, now.Add(-3*time.Hour))
	ti(busy, "old", "t", "failed", 1)
	run(busy, "r1", domain.DagRunStateRunning, now.Add(-2*time.Hour))
	ti(busy, "r1", "t", "failed", 1)
	ti(busy, "r1", "t", "running", 2) // the newest try is the one counted
	ti(busy, "r1", "u", "none", 1)
	run(busy, "r2", domain.DagRunStateRunning, now.Add(-time.Hour))
	ti(busy, "r2", "t", "success", 1)
	run(idle, "done", domain.DagRunStateSuccess, now)
	ti(idle, "done", "t", "success", 1)

	t.Run("run state counts", func(t *testing.T) {
		got, err := repo.DagRunStateCounts(ctx, "default", []string{busy, idle, prefix + "_ghost"}, 1)
		if err != nil {
			t.Fatal(err)
		}
		want := map[string]map[string]int{
			busy: {"queued": 0, "running": 1, "success": 0, "failed": 1},
			idle: {"queued": 0, "running": 0, "success": 1, "failed": 0},
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("capped at 1: got %v, want %v", got, want)
		}
		got, err = repo.DagRunStateCounts(ctx, "default", []string{busy}, 1000)
		if err != nil {
			t.Fatal(err)
		}
		if got[busy]["running"] != 2 {
			t.Errorf("uncapped running = %d, want 2", got[busy]["running"])
		}
	})

	t.Run("latest run per dag", func(t *testing.T) {
		latest, err := repo.LatestRunPerDag(ctx, "default")
		if err != nil {
			t.Fatal(err)
		}
		if latest[busy] != "r2" || latest[idle] != "done" {
			t.Errorf("latest = %q, %q, want r2, done", latest[busy], latest[idle])
		}
	})

	t.Run("recent task states", func(t *testing.T) {
		rows, err := repo.RecentRunTaskStates(ctx, "default", []string{busy, idle}, []string{busy + "/r2", idle + "/done"})
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		for _, r := range rows {
			got = append(got, fmt.Sprintf("%s/%s/%s/%s=%d", r.DagID[len(prefix):], r.RunID, r.RunState, r.TaskState, r.Count))
		}
		sort.Strings(got)
		want := []string{
			"_busy/r1/running/none=1",
			"_busy/r1/running/running=1",
			"_busy/r2/running/success=1",
			"_idle/done/success/success=1",
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("rows = %v, want %v", got, want)
		}
	})

	t.Run("timetable types and filter", func(t *testing.T) {
		types, err := repo.ListDagTimetableTypes(ctx, "default")
		if err != nil {
			t.Fatal(err)
		}
		found := false
		for _, ty := range types {
			found = found || ty == "NullTimetable"
		}
		if !found {
			t.Errorf("types %v lack NullTimetable for the unscheduled fixtures", types)
		}
		for _, tc := range []struct {
			types []string
			want  int
		}{{[]string{"NullTimetable"}, 2}, {[]string{"CronTriggerTimetable"}, 0}} {
			_, total, err := repo.ListDagsWithFilter(ctx, "default", domain.DagFilter{
				DagIDPrefixPattern: prefix, TimetableTypes: tc.types, Limit: 10,
			})
			if err != nil {
				t.Fatal(err)
			}
			if total != tc.want {
				t.Errorf("%v: total %d, want %d", tc.types, total, tc.want)
			}
		}
	})
}

// TestDagRunStateCountsReadOnlyMatchingRuns guards the cost of the Dags list
// counters, which the UI polls while runs are active: each (DAG, state) read
// must reach only that state's runs through idx_dag_runs_dag_state, not walk
// every run of the DAG and filter. Sequential and bitmap scans are disabled
// so the planner's choice on a small test table cannot hide the difference.
func TestDagRunStateCountsReadOnlyMatchingRuns(t *testing.T) {
	repo, _, ctx := openRepo(t)
	pool, err := pgxpool.New(ctx, os.Getenv("DATABASE_URL"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	dagID := fmt.Sprintf("cnt_cost_%d", time.Now().UnixNano())
	registerSpec(t, repo, ctx, dagID, []domain.TaskSpec{{TaskID: "t", Type: domain.TaskTypePython}})
	const success = 300
	if _, err := pool.Exec(ctx, `INSERT INTO dag_runs (tenant_id, dag_id, dag_version_id, run_id, logical_date, state, trigger)
SELECT d.tenant_id, d.id, v.id, 'r' || g, now() - g * interval '1 minute',
       CASE WHEN g = 1 THEN 'running' ELSE 'success' END::dag_run_state, 'manual'
FROM dags d JOIN LATERAL (SELECT id FROM dag_versions WHERE dag_id = d.id LIMIT 1) v ON true,
     generate_series(1, $2::int + 1) g
WHERE d.dag_id = $1`, dagID, success); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `ANALYZE dag_runs`); err != nil {
		t.Fatal(err)
	}
	var tenant string
	if err := pool.QueryRow(ctx, `SELECT tenant_id::text FROM dags WHERE dag_id = $1`, dagID).Scan(&tenant); err != nil {
		t.Fatal(err)
	}
	sql := readNamedQuery(t, "runs.sql", "DagRunStateCountsCapped")
	read := dagRunRowsVisited(t, ctx, pool, sql, []any{1000, tenant, []string{dagID}})
	if read > success+1 {
		t.Errorf("DagRunStateCountsCapped visited %d dag_runs rows for a DAG with %d runs, want at most one visit per run", read, success+1)
	}
}

// TestRecentRunTaskStatesReadOnlyTheAskedRuns guards the cost of the Dags
// list task counters, which the UI polls: the running runs come through
// idx_dag_runs_dag_state and each named run through dag_runs_unique, so a
// DAG with a long history is not walked run by run on every poll.
func TestRecentRunTaskStatesReadOnlyTheAskedRuns(t *testing.T) {
	repo, _, ctx := openRepo(t)
	pool, err := pgxpool.New(ctx, os.Getenv("DATABASE_URL"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	dagID := fmt.Sprintf("recent_cost_%d", time.Now().UnixNano())
	registerSpec(t, repo, ctx, dagID, []domain.TaskSpec{{TaskID: "t", Type: domain.TaskTypePython}})
	if _, err := pool.Exec(ctx, `INSERT INTO dag_runs (tenant_id, dag_id, dag_version_id, run_id, logical_date, state, trigger)
SELECT d.tenant_id, d.id, v.id, 'r' || g, now() - g * interval '1 minute',
       CASE WHEN g = 1 THEN 'running' ELSE 'success' END::dag_run_state, 'manual'
FROM dags d JOIN LATERAL (SELECT id FROM dag_versions WHERE dag_id = d.id LIMIT 1) v ON true,
     generate_series(1, 301) g
WHERE d.dag_id = $1`, dagID); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `ANALYZE dag_runs`); err != nil {
		t.Fatal(err)
	}
	var tenant string
	if err := pool.QueryRow(ctx, `SELECT tenant_id::text FROM dags WHERE dag_id = $1`, dagID).Scan(&tenant); err != nil {
		t.Fatal(err)
	}
	rows, err := repo.RecentRunTaskStates(ctx, "default", []string{dagID}, []string{dagID + "/r5"})
	if err != nil {
		t.Fatal(err)
	}
	runs := map[string]bool{}
	for _, r := range rows {
		runs[r.RunID] = true
	}
	if len(runs) != 2 || !runs["r1"] || !runs["r5"] {
		t.Fatalf("runs = %v, want the running r1 and the named r5", runs)
	}
	sql := readNamedQuery(t, "runs.sql", "RecentRunTaskStateCounts")
	if read := dagRunRowsVisited(t, ctx, pool, sql, []any{tenant, []string{dagID}, []string{dagID + "/r5"}}); read > 10 {
		t.Errorf("RecentRunTaskStateCounts visited %d dag_runs rows to read 2 runs of a DAG with 301, want only the runs it returns", read)
	}
}

// dagRunRowsVisited runs EXPLAIN ANALYZE on sql and returns how many dag_runs
// rows its scans touched, the rows a filter dropped included.
func dagRunRowsVisited(t *testing.T, ctx context.Context, pool *pgxpool.Pool, sql string, args []any) int {
	t.Helper()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `SET LOCAL enable_seqscan = off; SET LOCAL enable_bitmapscan = off`); err != nil {
		t.Fatal(err)
	}
	var out string
	if err := tx.QueryRow(ctx, "EXPLAIN (ANALYZE, FORMAT JSON) "+sql, args...).Scan(&out); err != nil {
		t.Fatalf("explain: %v", err)
	}
	var doc []struct {
		Plan map[string]any `json:"Plan"` //nolint:tagliatelle // Postgres EXPLAIN JSON key
	}
	if err := json.Unmarshal([]byte(out), &doc); err != nil || len(doc) == 0 {
		t.Fatalf("parse plan: %v", err)
	}
	var walk func(map[string]any) int
	walk = func(n map[string]any) int {
		total := 0
		if n["Relation Name"] == "dag_runs" {
			rows, _ := n["Actual Rows"].(float64)
			removed, _ := n["Rows Removed by Filter"].(float64)
			loops, _ := n["Actual Loops"].(float64)
			total += int((rows + removed) * loops)
		}
		children, _ := n["Plans"].([]any)
		for _, c := range children {
			if cm, ok := c.(map[string]any); ok {
				total += walk(cm)
			}
		}
		return total
	}
	return walk(doc[0].Plan)
}
