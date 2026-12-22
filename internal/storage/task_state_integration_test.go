//go:build integration

// Package storage_test: the task state store (ADR 0124, #2854) against a real
// Postgres. A value survives the task's retries, a write from an attempt that
// is not live is refused, a clear wipes the state, an expired key is neither
// read nor kept, and the REST reads and deletes find it by name.
package storage_test

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/auth"
	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/storage"
)

func attempt(runUUID string, try int) auth.AgentIdentity {
	return auth.AgentIdentity{TenantID: defaultTenantID(), RunID: runUUID, TaskID: "load", TryNumber: try}
}

func retryOnce(t *testing.T, sched *storage.SchedulerStore, runUUID string) {
	t.Helper()
	ctx := t.Context()
	for _, st := range []domain.TaskState{domain.TaskStateFailed, domain.TaskStateUpForRetry} {
		if err := sched.ApplyTransition(ctx, runUUID, "load", st); err != nil {
			t.Fatalf("ApplyTransition to %s: %v", st, err)
		}
	}
	if applied, err := sched.ResetForRetry(ctx, runUUID, "load"); err != nil || !applied {
		t.Fatalf("ResetForRetry applied=%v err=%v", applied, err)
	}
	for _, st := range []domain.TaskState{domain.TaskStateQueued, domain.TaskStateRunning} {
		if err := sched.ApplyTransition(ctx, runUUID, "load", st); err != nil {
			t.Fatalf("ApplyTransition to %s: %v", st, err)
		}
	}
}

func TestTaskStateSurvivesARetryIntegration(t *testing.T) {
	repo, sched, exec, ctx := openExec(t)
	dagID := fmt.Sprintf("state_retry_%d", time.Now().UnixNano())
	runUUID := seedRunningTask(t, repo, sched, ctx, dagID, "load")

	if err := exec.SetTaskState(ctx, attempt(runUUID, 1), "job", []byte(`{"id":"bq_1"}`), nil); err != nil {
		t.Fatalf("SetTaskState on try 1: %v", err)
	}
	retryOnce(t, sched, runUUID)

	v, found, err := exec.GetTaskState(ctx, attempt(runUUID, 2), "job")
	if err != nil || !found || string(v) != `{"id": "bq_1"}` {
		t.Fatalf("try 2 reads %q found=%v err=%v, want what try 1 kept", v, found, err)
	}
	// Try 1 is superseded: it may still read, but not write.
	if err := exec.SetTaskState(ctx, attempt(runUUID, 1), "job", []byte(`"zombie"`), nil); !errors.Is(err, domain.ErrTaskStateNotLive) {
		t.Fatalf("a write from the superseded try = %v, want ErrTaskStateNotLive", err)
	}
	if err := exec.ClearTaskState(ctx, attempt(runUUID, 1)); !errors.Is(err, domain.ErrTaskStateNotLive) {
		t.Fatalf("a clear from the superseded try = %v, want ErrTaskStateNotLive", err)
	}
	if err := exec.SetTaskState(ctx, attempt(runUUID, 2), "job", []byte(`"bq_2"`), nil); err != nil {
		t.Fatalf("the live try overwrites: %v", err)
	}
	if v, _, _ := exec.GetTaskState(ctx, attempt(runUUID, 2), "job"); string(v) != `"bq_2"` {
		t.Fatalf("after the overwrite: %q", v)
	}
}

func TestTaskStateRefusedOnceTheTaskSettledIntegration(t *testing.T) {
	repo, sched, exec, ctx := openExec(t)
	dagID := fmt.Sprintf("state_settled_%d", time.Now().UnixNano())
	runUUID := seedRunningTask(t, repo, sched, ctx, dagID, "load")
	if err := sched.ApplyTransition(ctx, runUUID, "load", domain.TaskStateSuccess); err != nil {
		t.Fatal(err)
	}
	if err := exec.SetTaskState(ctx, attempt(runUUID, 1), "k", []byte("1"), nil); !errors.Is(err, domain.ErrTaskStateNotLive) {
		t.Fatalf("a write after success = %v, want ErrTaskStateNotLive", err)
	}
}

func TestTaskStateClearWipesItIntegration(t *testing.T) {
	repo, sched, exec, ctx := openExec(t)
	dagID := fmt.Sprintf("state_clear_%d", time.Now().UnixNano())
	runUUID := seedRunningTask(t, repo, sched, ctx, dagID, "load")
	if err := exec.SetTaskState(ctx, attempt(runUUID, 1), "job", []byte(`"bq_1"`), nil); err != nil {
		t.Fatal(err)
	}
	if err := sched.ApplyTransition(ctx, runUUID, "load", domain.TaskStateFailed); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.ClearTaskInstances(ctx, "default", dagID, "r1", []string{"load"}, false, domain.ClearOptions{ResetDagRun: true}); err != nil {
		t.Fatalf("ClearTaskInstances: %v", err)
	}
	if _, found, err := exec.GetTaskState(ctx, attempt(runUUID, 1), "job"); err != nil || found {
		t.Fatalf("after the clear the key is found=%v err=%v, want it wiped", found, err)
	}
}

func TestTaskStateExpiryAndKeyCapIntegration(t *testing.T) {
	repo, sched, exec, ctx := openExec(t)
	dagID := fmt.Sprintf("state_expiry_%d", time.Now().UnixNano())
	runUUID := seedRunningTask(t, repo, sched, ctx, dagID, "load")
	id := attempt(runUUID, 1)

	past := time.Now().Add(-time.Minute)
	if err := exec.SetTaskState(ctx, id, "old", []byte("1"), &past); err != nil {
		t.Fatal(err)
	}
	if _, found, _ := exec.GetTaskState(ctx, id, "old"); found {
		t.Fatal("an expired key is read")
	}
	pg := openTaskStatePG(t)
	if err := storage.NewTaskStateRepo(pg).PurgeExpired(ctx); err != nil {
		t.Fatalf("PurgeExpired: %v", err)
	}

	for i := range domain.TaskStateMaxKeys {
		if err := exec.SetTaskState(ctx, id, fmt.Sprintf("k%03d", i), []byte("1"), nil); err != nil {
			t.Fatalf("key %d: %v", i, err)
		}
	}
	if err := exec.SetTaskState(ctx, id, "one_too_many", []byte("1"), nil); !errors.Is(err, domain.ErrTaskStateFull) {
		t.Fatalf("a key past the cap = %v, want ErrTaskStateFull", err)
	}
	// An existing key can still be overwritten at the cap.
	if err := exec.SetTaskState(ctx, id, "k000", []byte("2"), nil); err != nil {
		t.Fatalf("overwriting at the cap: %v", err)
	}
}

func TestTaskStateRESTReadsAndDeletesByNameIntegration(t *testing.T) {
	repo, sched, exec, ctx := openExec(t)
	dagID := fmt.Sprintf("state_rest_%d", time.Now().UnixNano())
	runUUID := seedRunningTask(t, repo, sched, ctx, dagID, "load")
	id := attempt(runUUID, 1)
	future := time.Now().Add(time.Hour).UTC().Truncate(time.Microsecond)
	if err := exec.SetTaskState(ctx, id, "b", []byte(`[1,2]`), &future); err != nil {
		t.Fatal(err)
	}
	if err := exec.SetTaskState(ctx, id, "a", []byte(`"x"`), nil); err != nil {
		t.Fatal(err)
	}
	r := storage.NewTaskStateRepo(openTaskStatePG(t))

	got, err := r.ListTaskState(ctx, "default", dagID, "r1", "load")
	if err != nil || len(got) != 2 || got[0].Key != "a" || got[1].Key != "b" {
		t.Fatalf("ListTaskState = %+v, %v", got, err)
	}
	if got[0].ExpiresAt != nil || got[1].ExpiresAt == nil || !got[1].ExpiresAt.Equal(future) {
		t.Errorf("expiries = %v, %v", got[0].ExpiresAt, got[1].ExpiresAt)
	}
	// Another tenant's name finds nothing.
	if other, err := r.ListTaskState(ctx, "someone_else", dagID, "r1", "load"); err != nil || len(other) != 0 {
		t.Fatalf("another tenant lists %+v, %v", other, err)
	}
	key := "a"
	if n, err := r.DeleteTaskState(ctx, "default", dagID, "r1", "load", &key); err != nil || n != 1 {
		t.Fatalf("delete one key = %d, %v", n, err)
	}
	if n, err := r.DeleteTaskState(ctx, "default", dagID, "r1", "load", nil); err != nil || n != 1 {
		t.Fatalf("delete all = %d, %v", n, err)
	}
	if left, _ := r.ListTaskState(ctx, "default", dagID, "r1", "load"); len(left) != 0 {
		t.Fatalf("left after delete all: %+v", left)
	}
}

func openTaskStatePG(t *testing.T) *storage.Postgres {
	t.Helper()
	pg, _, _, _, _ := openExecPG(t)
	return pg
}
