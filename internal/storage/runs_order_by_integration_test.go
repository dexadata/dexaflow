//go:build integration

package storage_test

// GET dagRuns?order_by=...: the per-DAG run list sorts as Airflow does.

import (
	"fmt"
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/domain"
)

func TestListDagRunsHonoursOrderBy(t *testing.T) {
	repo, _, ctx := openRepo(t)
	dagID := fmt.Sprintf("runs_order_by_%d", time.Now().UnixNano())
	registerSpec(t, repo, ctx, dagID, []domain.TaskSpec{{TaskID: "t", Type: domain.TaskTypePython}})
	t.Cleanup(func() { _ = repo.DeleteDag(ctx, "default", dagID) })

	base := time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)
	// Created late first, so neither insertion order nor run_id order alone
	// gives the logical date order.
	for _, r := range []struct {
		id  string
		day int
	}{{"b_late", 2}, {"a_early", 0}, {"c_middle", 1}} {
		if _, err := repo.CreateDagRun(ctx, "default", dagID, domain.DagRun{
			RunID: r.id, State: domain.DagRunStateSuccess, RunType: "manual",
			LogicalDate: base.AddDate(0, 0, r.day),
		}); err != nil {
			t.Fatalf("create %s: %v", r.id, err)
		}
	}

	for _, tc := range []struct {
		orderBy string
		want    []string
	}{
		{"", []string{"b_late", "c_middle", "a_early"}},
		{"logical_date", []string{"a_early", "c_middle", "b_late"}},
		{"-logical_date", []string{"b_late", "c_middle", "a_early"}},
		{"run_id", []string{"a_early", "b_late", "c_middle"}},
		{"-run_id", []string{"c_middle", "b_late", "a_early"}},
		{"id", []string{"b_late", "a_early", "c_middle"}},
		// Ties break on the id in the direction of the order, as Airflow
		// appends its primary key: every run here is success.
		{"state", []string{"b_late", "a_early", "c_middle"}},
		{"-state", []string{"c_middle", "a_early", "b_late"}},
	} {
		t.Run("order_by="+tc.orderBy, func(t *testing.T) {
			runs, total, err := repo.ListDagRunsWithFilter(ctx, "default", dagID, domain.DagRunFilter{
				OrderBy: tc.orderBy, Limit: 10,
			})
			if err != nil {
				t.Fatalf("list: %v", err)
			}
			got := make([]string, 0, len(runs))
			for _, r := range runs {
				got = append(got, r.RunID)
			}
			if total != 3 || fmt.Sprint(got) != fmt.Sprint(tc.want) {
				t.Errorf("got %v (total %d), want %v", got, total, tc.want)
			}
		})
	}
}
