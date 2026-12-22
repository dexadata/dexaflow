package storage

import (
	"reflect"
	"testing"

	"github.com/jackc/pgx/v5/pgtype"

	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/storage/queries"
)

// TestTaskInstanceRowsCarryPoolSlots pins the batched rows MaterializeTasks
// writes: each task instance carries its task's EffectivePoolSlots (#1499), so
// PoolSlotUsage sums the same weights the admission gate charges (ADR 0066). An
// unset or non-positive size is one slot, never zero.
func TestTaskInstanceRowsCarryPoolSlots(t *testing.T) {
	tenant := pgtype.UUID{Bytes: [16]byte{1}, Valid: true}
	run := pgtype.UUID{Bytes: [16]byte{2}, Valid: true}
	two := 2
	tasks := []domain.TaskSpec{
		{TaskID: "big", Type: domain.TaskTypePython, Pool: "gpu", PoolSlots: 4, Retries: &two},
		{TaskID: "unset", Type: domain.TaskTypeBash},
		{TaskID: "zero", Type: domain.TaskTypePython, PoolSlots: 0},
	}
	got := taskInstanceRows(tenant, run, tasks)
	want := queries.CreateTaskInstancesParams{
		TenantID:  tenant,
		DagRunID:  run,
		TaskIds:   []string{"big", "unset", "zero"},
		Operators: []string{"PythonOperator", "BashOperator", "PythonOperator"}, // the class the UI shows (#2847)
		MaxTries:  []int32{3, 1, 1},
		Pools:     []string{"gpu", "", ""},
		PoolSlots: []int32{4, 1, 1},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("arguments = %+v, want %+v", got, want)
	}
}
