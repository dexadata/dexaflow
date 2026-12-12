//go:build integration

package storage_test

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgtype"

	"github.com/dexadata/dexaflow/internal/config"
	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/storage"
	"github.com/dexadata/dexaflow/internal/storage/queries"
)

// TestRunsWithTheSameLogicalDateOrderByRunID (#1620, M-14): two runs of a DAG
// can share a logical date (manual triggers), and every newest-run lookup
// must pick the same one. Ordering by logical_date alone left the tie to the
// index's physical order, so the latest-run state, the DAG list filter, the
// dashboard counts and the runs pages could each name a different run. The
// tie-break is run_id DESC, the one the paged runs list already uses.
//
// The runs are inserted "a" (success) first and "b" (failed) second, so the
// physical order puts "a" first and only the run_id tie-break puts "b" first.
func TestRunsWithTheSameLogicalDateOrderByRunID(t *testing.T) {
	url := os.Getenv("DATABASE_URL")
	if url == "" {
		t.Skip("DATABASE_URL must point at a migrated database for integration tests")
	}
	ctx := context.Background()
	pg, err := storage.NewPostgres(ctx, config.DatabaseSection{URL: url})
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(pg.Close)
	repo := storage.NewRepository(pg)
	q := queries.New(pg.Pool)

	tenant := fmt.Sprintf("run_tiebreak_%d", time.Now().UnixNano())
	tid := insertTenant(t, ctx, pg.Pool, tenant)
	t.Cleanup(func() { _, _ = pg.Pool.Exec(context.Background(), `DELETE FROM tenants WHERE id = $1`, tid) })

	var dagUUID, versionUUID string
	if err := pg.Pool.QueryRow(ctx, `INSERT INTO dags (tenant_id, dag_id) VALUES ($1, 'tie') RETURNING id`, tid).Scan(&dagUUID); err != nil {
		t.Fatalf("insert dag: %v", err)
	}
	if err := pg.Pool.QueryRow(ctx, `
INSERT INTO dag_versions (dag_id, version, image_reference, spec, spec_hash)
VALUES ($1, 'v1', 'img:v1', '{}', 'h') RETURNING id`, dagUUID).Scan(&versionUUID); err != nil {
		t.Fatalf("insert version: %v", err)
	}
	at := time.Now().UTC().Add(-time.Hour).Truncate(time.Microsecond)
	for _, r := range []struct{ id, state string }{{"a", "success"}, {"b", "failed"}} {
		if _, err := pg.Pool.Exec(ctx, `
INSERT INTO dag_runs (tenant_id, dag_id, dag_version_id, run_id, logical_date, state, trigger)
VALUES ($1, $2, $3, $4, $5, $6, 'manual')`, tid, dagUUID, versionUUID, r.id, at, r.state); err != nil {
			t.Fatalf("insert run %s: %v", r.id, err)
		}
	}

	t.Run("LatestRunsForDags", func(t *testing.T) {
		got, err := repo.LatestRunsForDags(ctx, tenant, []string{"tie"}, 1)
		if err != nil {
			t.Fatal(err)
		}
		if runs := got["tie"]; len(runs) != 1 || runs[0].RunID != "b" {
			t.Fatalf("latest run = %+v, want run b", runs)
		}
		all, err := repo.LatestRunsForDags(ctx, tenant, []string{"tie"}, 2)
		if err != nil {
			t.Fatal(err)
		}
		if runs := all["tie"]; len(runs) != 2 || runs[0].RunID != "b" || runs[1].RunID != "a" {
			t.Fatalf("latest two runs = %+v, want b then a", runs)
		}
	})
	t.Run("ListDagsFiltered", func(t *testing.T) {
		dags, total, err := repo.ListDagsFiltered(ctx, tenant, "failed", nil, 10, 0)
		if err != nil {
			t.Fatal(err)
		}
		if total != 1 || len(dags) != 1 {
			t.Fatalf("failed filter matched %d (total %d), want the DAG whose newest run is b", len(dags), total)
		}
	})
	t.Run("ListDagsWithFilter", func(t *testing.T) {
		dags, total, err := repo.ListDagsWithFilter(ctx, tenant, domain.DagFilter{LastDagRunState: "failed", Limit: 10})
		if err != nil {
			t.Fatal(err)
		}
		if total != 1 || len(dags) != 1 {
			t.Fatalf("failed filter matched %d (total %d), want the DAG whose newest run is b", len(dags), total)
		}
	})
	t.Run("DagStats", func(t *testing.T) {
		stats, err := repo.DagStats(ctx, tenant)
		if err != nil {
			t.Fatal(err)
		}
		if stats.Failed != 1 {
			t.Fatalf("dashboard failed = %d, want 1 (newest run b failed)", stats.Failed)
		}
	})
	t.Run("ListDagRunsByDag", func(t *testing.T) {
		var tu, du pgtype.UUID
		if err := tu.Scan(tid); err != nil {
			t.Fatal(err)
		}
		if err := du.Scan(dagUUID); err != nil {
			t.Fatal(err)
		}
		var got []string
		for off := int32(0); off < 2; off++ {
			rows, err := q.ListDagRunsByDag(ctx, queries.ListDagRunsByDagParams{TenantID: tu, DagID: du, Limit: 1, Offset: off})
			if err != nil {
				t.Fatal(err)
			}
			for _, r := range rows {
				got = append(got, r.RunID)
			}
		}
		if len(got) != 2 || got[0] != "b" || got[1] != "a" {
			t.Fatalf("pages = %v, want [b a]", got)
		}
	})
}
