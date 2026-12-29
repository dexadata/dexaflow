//go:build integration

// A BashOperator's spec and do_xcom_push=False reach the agent (#2996): the
// register stores them in the version's dag.json and the agent spec carries
// them. Skips without DATABASE_URL.

package storage_test

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/auth"
	"github.com/dexadata/dexaflow/internal/domain"
)

func TestTaskSpecCarriesTheBashSpecIntegration(t *testing.T) {
	repo, sched, exec, ctx := openExec(t)

	dagID := fmt.Sprintf("bash_spec_%d", time.Now().UnixNano())
	empty := map[string]string{}
	off := false
	tasks := []domain.TaskSpec{
		{TaskID: "b", Type: domain.TaskTypeBash, Entrypoint: "echo hi", DoXComPush: &off,
			Bash: &domain.BashSpec{SkipOnExitCode: []int{99, 3}, Env: &empty, Cwd: "/w", OutputProcessor: "etl"}},
		{TaskID: "plain", Type: domain.TaskTypeBash, Entrypoint: "true"},
	}
	spec := domain.DAGSpec{SchemaVersion: "1.0", DagID: dagID, DagVersion: "v1", Image: "img:v1", Tasks: tasks}
	hash, err := spec.CanonicalHash()
	if err != nil {
		t.Fatal(err)
	}
	if created, rerr := repo.RegisterDagVersion(ctx, "default", spec, hash); rerr != nil || !created {
		t.Fatalf("register %s: created=%v err=%v", dagID, created, rerr)
	}
	if err := sched.CreateScheduledRun(ctx, defaultTenantID(), dagID, time.Now().UTC().Truncate(time.Second)); err != nil {
		t.Fatalf("CreateScheduledRun: %v", err)
	}
	runUUID := resolveRunUUID(t, sched, ctx, dagID)
	if err := sched.MaterializeTasks(ctx, runUUID, tasks); err != nil {
		t.Fatalf("MaterializeTasks: %v", err)
	}

	got, err := exec.TaskSpec(ctx, auth.AgentIdentity{TenantID: defaultTenantID(), RunID: runUUID, TaskID: "b", TryNumber: 1})
	if err != nil {
		t.Fatalf("TaskSpec: %v", err)
	}
	b := got.Bash
	if !got.NoXComPush || b == nil || !slices.Equal(b.SkipOnExitCode, []int{99, 3}) || b.Env == nil ||
		len(*b.Env) != 0 || b.Cwd != "/w" || b.OutputProcessor != "etl" {
		t.Fatalf("spec: no push %v, bash %+v", got.NoXComPush, b)
	}
	got, err = exec.TaskSpec(ctx, auth.AgentIdentity{TenantID: defaultTenantID(), RunID: runUUID, TaskID: "plain", TryNumber: 1})
	if err != nil {
		t.Fatalf("TaskSpec: %v", err)
	}
	if got.NoXComPush || got.Bash != nil {
		t.Fatalf("plain task: no push %v, bash %+v", got.NoXComPush, got.Bash)
	}
}
