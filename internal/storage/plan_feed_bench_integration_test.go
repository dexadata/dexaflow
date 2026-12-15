//go:build integration

package storage_test

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/config"
	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/storage"
)

// BenchmarkPlanChangesTriggersOffIntegration measures what the plan_changes
// triggers of migration 068 cost a planner write with
// scheduler.incremental_tick off (ADR 0115): the switch is null, so each row
// trigger only reads it and returns. "settle" changes the state of one task
// instance per statement, as an outcome report does; "fan_out" changes the
// state of the 500 task instances of one run in one statement, as a fan-out
// admission does. It runs unchanged on a database without migration 068, to
// compare with an earlier release:
//
//	go test -tags integration ./internal/storage -run x -bench PlanChangesTriggersOff -count 10
func BenchmarkPlanChangesTriggersOffIntegration(b *testing.B) {
	url := os.Getenv("DATABASE_URL")
	if url == "" {
		b.Skip("DATABASE_URL must point at a migrated database")
	}
	ctx := context.Background()
	pg, err := storage.NewPostgres(ctx, config.DatabaseSection{URL: url})
	if err != nil {
		b.Fatalf("connect: %v", err)
	}
	b.Cleanup(pg.Close)
	if _, err := pg.Pool.Exec(ctx, `DO $$ BEGIN
		IF to_regclass('plan_changes_switch') IS NOT NULL THEN
			UPDATE plan_changes_switch SET enabled_until = NULL WHERE id;
		END IF;
	END $$`); err != nil {
		b.Fatalf("clearing the switch: %v", err)
	}
	runUUID := seedTriggerBenchRun(b, ctx, pg, 500)
	var one string
	if err := pg.Pool.QueryRow(ctx, `SELECT id::text FROM task_instances WHERE dag_run_id = $1::uuid ORDER BY task_id LIMIT 1`, runUUID).Scan(&one); err != nil {
		b.Fatal(err)
	}
	const flip = `UPDATE task_instances SET state = (CASE WHEN state = 'queued' THEN 'running' ELSE 'queued' END)::task_state `
	b.Run("settle", func(b *testing.B) {
		for b.Loop() {
			if _, err := pg.Pool.Exec(ctx, flip+`WHERE id = $1::uuid`, one); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("fan_out", func(b *testing.B) {
		for b.Loop() {
			if _, err := pg.Pool.Exec(ctx, flip+`WHERE dag_run_id = $1::uuid`, runUUID); err != nil {
				b.Fatal(err)
			}
		}
	})
}

// seedTriggerBenchRun creates, once per database, one running run of a DAG
// with tasks task instances, and returns the run's id.
func seedTriggerBenchRun(b *testing.B, ctx context.Context, pg *storage.Postgres, tasks int) string {
	b.Helper()
	const dagID = "bench_plan_changes_triggers"
	find := func() string {
		var id string
		err := pg.Pool.QueryRow(ctx, `SELECT r.id::text FROM dag_runs r JOIN dags d ON d.id = r.dag_id WHERE d.dag_id = $1 LIMIT 1`, dagID).Scan(&id)
		if err != nil {
			return ""
		}
		return id
	}
	if id := find(); id != "" {
		return id
	}
	repo := storage.NewRepository(pg)
	specs := make([]domain.TaskSpec, tasks)
	for i := range specs {
		specs[i] = domain.TaskSpec{TaskID: fmt.Sprintf("t%04d", i), Type: domain.TaskTypePython}
	}
	spec := domain.DAGSpec{SchemaVersion: "1.0", DagID: dagID, DagVersion: "v1", Image: "img:v1", Tasks: specs}
	hash, err := spec.CanonicalHash()
	if err != nil {
		b.Fatal(err)
	}
	if _, err := repo.RegisterDagVersion(ctx, "default", spec, hash); err != nil {
		b.Fatalf("register: %v", err)
	}
	if _, err := repo.CreateDagRun(ctx, "default", dagID, domain.DagRun{
		RunID: "bench", State: domain.DagRunStateRunning, RunType: "manual", LogicalDate: time.Now().UTC(),
	}); err != nil {
		b.Fatalf("CreateDagRun: %v", err)
	}
	id := find()
	if id == "" {
		b.Fatal("the seeded run is missing")
	}
	if err := storage.NewSchedulerStore(pg).MaterializeTasks(ctx, id, specs); err != nil {
		b.Fatalf("MaterializeTasks: %v", err)
	}
	if _, err := pg.Pool.Exec(ctx, `UPDATE task_instances SET state = 'queued' WHERE dag_run_id = $1::uuid`, id); err != nil {
		b.Fatal(err)
	}
	return id
}
