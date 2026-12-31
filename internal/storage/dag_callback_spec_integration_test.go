//go:build integration

package storage_test

import (
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/dexadata/dexaflow/internal/auth"
	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/storage"
)

// The callback attempt's agent spec is synthetic (ADR 0113, section 2): the
// callback mode, the relevant task instance of section 4, every task of the
// DAG as a readable XCom source, the callback timeout and max_tries 1.
func TestCallbackAttemptSpecIntegration(t *testing.T) {
	f, ctx := newCallbackFixture(t, []string{domain.DagCallbackOnFailure})
	// Both tasks failed; "extract" ended last, so it is the relevant one.
	f.exec(t, `UPDATE task_instances SET started_at = now() - interval '3 minutes', ended_at = now() - interval '2 minutes' WHERE dag_run_id = $1 AND task_id = 'load'`, f.runRow)
	f.exec(t, `UPDATE task_instances SET started_at = now() - interval '2 minutes', ended_at = now() - interval '1 minute', try_number = 2 WHERE dag_run_id = $1 AND task_id = 'extract'`, f.runRow)
	f.settle(t, ctx, true)
	exec := storage.NewExecutionStore(f.pg)
	resolved, err := exec.ResolveTask(ctx, f.runUUID(), domain.DagCallbackTaskID)
	if err != nil {
		t.Fatalf("ResolveTask for the callback: %v", err)
	}
	if resolved.Image != "img:v1" || resolved.TryNumber != 1 {
		t.Fatalf("resolved = %+v; want the DAG image and try 1", resolved)
	}
	id := auth.AgentIdentity{TenantID: uuidText(f.tenant), RunID: f.runUUID(), TaskID: domain.DagCallbackTaskID, TryNumber: 1}
	spec, err := exec.TaskSpec(ctx, id)
	if err != nil {
		t.Fatalf("TaskSpec for the callback: %v", err)
	}
	if spec.Operator != string(domain.TaskTypeDagCallback) || spec.Entrypoint != "dag" || spec.DagCallback != domain.DagCallbackOnFailure {
		t.Fatalf("operator/entrypoint/kind = %q/%q/%q; want dag_callback/dag/on_failure", spec.Operator, spec.Entrypoint, spec.DagCallback)
	}
	if spec.MaxTries != 1 || spec.TimeoutSeconds != 30 || spec.RunState != "failed" || spec.RunEndDate == "" {
		t.Fatalf("max_tries/timeout/run state/end = %d/%d/%q/%q; want 1/30/failed/set", spec.MaxTries, spec.TimeoutSeconds, spec.RunState, spec.RunEndDate)
	}
	// The callback's context run_id is the run's Airflow run_id (#2839).
	if spec.AirflowRunID != f.runID {
		t.Fatalf("AirflowRunID = %q; want the run's run_id %q", spec.AirflowRunID, f.runID)
	}
	if !slices.Equal(spec.XComAncestors, []string{"extract", "load"}) || len(spec.DependsOn) != 0 || spec.XComSchema != nil {
		t.Fatalf("xcom ancestors/depends/schema = %v/%v/%v; want every task, none, none", spec.XComAncestors, spec.DependsOn, spec.XComSchema)
	}
	var ti struct {
		TaskID    string `json:"task_id"`
		MapIndex  int    `json:"map_index"`
		TryNumber int    `json:"try_number"`
		MaxTries  int    `json:"max_tries"`
		State     string `json:"state"`
		StartDate string `json:"start_date"`
		EndDate   string `json:"end_date"`
	}
	if err := json.Unmarshal([]byte(spec.DagCallbackTIJSON), &ti); err != nil {
		t.Fatalf("relevant task instance %q: %v", spec.DagCallbackTIJSON, err)
	}
	if ti.TaskID != "extract" || ti.TryNumber != 2 || ti.MaxTries != 1 || ti.State != "failed" || ti.MapIndex != -1 || ti.StartDate == "" || ti.EndDate == "" {
		t.Fatalf("relevant task instance = %+v; want extract, try 2 of 1, failed, map -1, both dates", ti)
	}
}

// A failed run with no failed task instance (all upstream failed, say) has no
// relevant task instance: the context is dag, run_id and reason only.
func TestCallbackAttemptSpecWithoutARelevantTaskIntegration(t *testing.T) {
	f, ctx := newCallbackFixture(t, []string{domain.DagCallbackOnFailure})
	f.exec(t, `UPDATE task_instances SET state = 'upstream_failed' WHERE dag_run_id = $1`, f.runRow)
	f.settle(t, ctx, true)
	exec := storage.NewExecutionStore(f.pg)
	spec, err := exec.TaskSpec(ctx, auth.AgentIdentity{TenantID: uuidText(f.tenant), RunID: f.runUUID(), TaskID: domain.DagCallbackTaskID, TryNumber: 1})
	if err != nil {
		t.Fatalf("TaskSpec: %v", err)
	}
	if spec.DagCallbackTIJSON != "" || spec.ParamsJSON != "" {
		t.Fatalf("relevant task/params = %q/%q; want none", spec.DagCallbackTIJSON, spec.ParamsJSON)
	}
}

// A run whose version declares no DAG callback has no callback task: the id
// stays unknown, as any id the version does not declare.
func TestCallbackSpecNeedsADeclaredCallbackIntegration(t *testing.T) {
	f, ctx := newCallbackFixture(t, nil)
	f.settle(t, ctx, false)
	exec := storage.NewExecutionStore(f.pg)
	_, err := exec.TaskSpec(ctx, auth.AgentIdentity{TenantID: uuidText(f.tenant), RunID: f.runUUID(), TaskID: domain.DagCallbackTaskID, TryNumber: 1})
	if !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("TaskSpec for an undeclared callback = %v; want not found", err)
	}
}

// The callback kind is fixed when the settle claims it (ADR 0113, section
// 7): a run the scheduler settled failed and a user then marked success
// still runs its on_failure callback, not the callback of the mark.
func TestCallbackKindIsFixedAtClaimIntegration(t *testing.T) {
	f, ctx := newCallbackFixture(t, []string{domain.DagCallbackOnFailure, domain.DagCallbackOnSuccess})
	f.settle(t, ctx, true)
	if err := f.repo.SetDagRunState(ctx, "default", f.dagID, f.runID, "success"); err != nil {
		t.Fatal(err)
	}
	exec := storage.NewExecutionStore(f.pg)
	spec, err := exec.TaskSpec(ctx, auth.AgentIdentity{TenantID: uuidText(f.tenant), RunID: f.runUUID(), TaskID: domain.DagCallbackTaskID, TryNumber: 1})
	if err != nil {
		t.Fatalf("TaskSpec after a mark success: %v", err)
	}
	if spec.DagCallback != domain.DagCallbackOnFailure {
		t.Fatalf("callback kind after a mark success = %q, want %q", spec.DagCallback, domain.DagCallbackOnFailure)
	}
	if spec.DagCallbackTIJSON == "" || !strings.Contains(spec.DagCallbackTIJSON, `"state":"failed"`) {
		t.Errorf("relevant task instance = %q, want a failed one", spec.DagCallbackTIJSON)
	}
}

// Two failed task instances that ended at the same instant: Airflow's max()
// keeps the first of them in the order it read the run's task instances,
// which is the order they were created. The one created first is relevant,
// whatever its task id (ADR 0113, section 4).
func TestRelevantTaskInstanceTieGoesToTheFirstCreatedIntegration(t *testing.T) {
	f, ctx := newCallbackFixture(t, []string{domain.DagCallbackOnFailure})
	// UUIDv7 keys order the rows by creation: make "load" the older one.
	f.exec(t, `UPDATE task_instances SET id = '00000000-0000-7000-8000-000000000001'::uuid WHERE dag_run_id = $1 AND task_id = 'load'`, f.runRow)
	f.exec(t, `UPDATE task_instances SET ended_at = '2026-01-01T00:00:00Z', started_at = '2025-12-31T23:00:00Z' WHERE dag_run_id = $1`, f.runRow)
	t.Cleanup(func() {
		f.exec(t, `DELETE FROM task_instances WHERE id = '00000000-0000-7000-8000-000000000001'::uuid`)
	})
	f.settle(t, ctx, true)
	exec := storage.NewExecutionStore(f.pg)
	spec, err := exec.TaskSpec(ctx, auth.AgentIdentity{TenantID: uuidText(f.tenant), RunID: f.runUUID(), TaskID: domain.DagCallbackTaskID, TryNumber: 1})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(spec.DagCallbackTIJSON, `"task_id":"load"`) {
		t.Fatalf("relevant task instance = %s; want load, the first created", spec.DagCallbackTIJSON)
	}
}

// A DAG callback of a declared-only version (ADR 0055, domain.SecretUseGate)
// carries the version's declared-only gates on its agent spec like any task
// of that version, so the secret RPCs hold it to its declared names.
func TestCallbackAttemptSpecCarriesTheDeclaredOnlyGatesIntegration(t *testing.T) {
	f, ctx := newCallbackFixture(t, []string{domain.DagCallbackOnFailure})
	f.exec(t, `UPDATE dag_versions SET spec = spec || '{"variables_declared_only": true, "connections_declared_only": true}'::jsonb
		WHERE dag_id = (SELECT dag_id FROM dag_runs WHERE id = $1)`, f.runRow)
	f.settle(t, ctx, true)
	exec := storage.NewExecutionStore(f.pg)
	spec, err := exec.TaskSpec(ctx, auth.AgentIdentity{TenantID: uuidText(f.tenant), RunID: f.runUUID(), TaskID: domain.DagCallbackTaskID, TryNumber: 1})
	if err != nil {
		t.Fatalf("TaskSpec for the callback: %v", err)
	}
	if !spec.VariablesDeclaredOnly || !spec.ConnectionsDeclaredOnly {
		t.Fatalf("callback declared-only gates = %v/%v; want the version's true/true", spec.VariablesDeclaredOnly, spec.ConnectionsDeclaredOnly)
	}
	task, err := exec.TaskSpec(ctx, auth.AgentIdentity{TenantID: uuidText(f.tenant), RunID: f.runUUID(), TaskID: "extract", TryNumber: 1})
	if err != nil {
		t.Fatalf("TaskSpec for a task: %v", err)
	}
	if !task.VariablesDeclaredOnly || !task.ConnectionsDeclaredOnly {
		t.Fatalf("task declared-only gates = %v/%v; want true/true (fixture check)", task.VariablesDeclaredOnly, task.ConnectionsDeclaredOnly)
	}
}
