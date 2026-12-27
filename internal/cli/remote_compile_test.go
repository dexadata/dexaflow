package cli

import (
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/dexadata/dexaflow/internal/domain"
)

// A dexaflow.yaml override that narrows a remote task's connections keeps
// the remote's own connection: the engine needs it to submit (ADR 0130 item
// 12), as a dbt task keeps its profile's.
func TestApplyTaskOverrideKeepsRemoteConnection(t *testing.T) {
	task := &domain.TaskSpec{
		TaskID: "load", Type: domain.TaskTypeRemote, Connections: []string{"warehouse"},
		Remote: &domain.RemoteSpec{ConnID: "warehouse", SQL: "select 1"},
	}
	applyTaskOverride(task, &domain.TaskConfig{Connections: []string{"audit"}})
	if !slices.Equal(task.Connections, []string{"audit", "warehouse"}) {
		t.Fatalf("connections = %v, want [audit warehouse]", task.Connections)
	}
	applyTaskOverride(task, &domain.TaskConfig{Connections: []string{"warehouse"}})
	if !slices.Equal(task.Connections, []string{"warehouse"}) {
		t.Fatalf("connections = %v, want the remote's connection once", task.Connections)
	}
}

// writeRemoteDAG writes a valid dag.json with one remote task.
func writeRemoteDAG(t *testing.T) string {
	t.Helper()
	spec := domain.DAGSpec{
		SchemaVersion: "1.0", DagID: "orchestrate", DagVersion: "v1", Image: "img:v1",
		Tasks: []domain.TaskSpec{{
			TaskID: "load", Type: domain.TaskTypeRemote, Connections: []string{"warehouse"},
			Remote: &domain.RemoteSpec{ConnID: "warehouse", SQL: "select 1"},
		}},
	}
	b, err := json.Marshal(spec)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "dag.json")
	if err := os.WriteFile(path, b, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// The compiler refuses an engine task unless DEXAFLOW_EXPERIMENTAL_ENGINE is
// set (ADR 0130 item 15), naming the task and the variable, and accepts it
// once it is.
func TestCompileGatesRemoteTasksOnTheEngineSwitch(t *testing.T) {
	path := writeRemoteDAG(t)
	for _, k := range []string{experimentalEngineEnv, legacyExperimentalEngineEnv} {
		t.Setenv(k, "")
	}
	err := validateDAGFile(path)
	if err == nil || !strings.Contains(err.Error(), `task "load" is a remote task`) ||
		!strings.Contains(err.Error(), experimentalEngineEnv+"=1") {
		t.Fatalf("validateDAGFile() with the engine off = %v, want the remote task refused naming %s", err, experimentalEngineEnv)
	}
	for _, v := range []string{"0", "false", "nonsense"} {
		t.Setenv(experimentalEngineEnv, v)
		if err := validateDAGFile(path); err == nil {
			t.Errorf("validateDAGFile() with %s=%s = nil, want the gate closed", experimentalEngineEnv, v)
		}
	}
	t.Setenv(experimentalEngineEnv, "1")
	if err := validateDAGFile(path); err != nil {
		t.Fatalf("validateDAGFile() with the engine on = %v, want nil", err)
	}
	t.Setenv(experimentalEngineEnv, "")
	t.Setenv(legacyExperimentalEngineEnv, "true")
	if err := validateDAGFile(path); err != nil {
		t.Fatalf("validateDAGFile() with the LEOFLOW_ alias on = %v, want nil", err)
	}
	t.Setenv(experimentalEngineEnv, "false")
	if err := validateDAGFile(path); err == nil {
		t.Fatal("validateDAGFile() with DEXAFLOW_ off and LEOFLOW_ on = nil, want the new name to win")
	}
}

// A DAG with no engine task compiles with the switch off.
func TestCompileWithoutEngineTasksIgnoresTheSwitch(t *testing.T) {
	t.Setenv(experimentalEngineEnv, "")
	t.Setenv(legacyExperimentalEngineEnv, "")
	spec := domain.DAGSpec{
		SchemaVersion: "1.0", DagID: "plain", DagVersion: "v1", Image: "img:v1",
		Tasks: []domain.TaskSpec{{TaskID: "a", Type: domain.TaskTypeBash, Entrypoint: "true"}},
	}
	b, err := json.Marshal(spec)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "dag.json")
	if err := os.WriteFile(path, b, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := validateDAGFile(path); err != nil {
		t.Fatalf("validateDAGFile() = %v, want nil", err)
	}
}

// An override that sets no connections leaves the compiled list alone.
func TestApplyTaskOverrideWithoutConnectionsKeepsThem(t *testing.T) {
	task := &domain.TaskSpec{TaskID: "a", Type: domain.TaskTypeBash, Connections: []string{"warehouse", "audit"}}
	applyTaskOverride(task, &domain.TaskConfig{})
	if !slices.Equal(task.Connections, []string{"warehouse", "audit"}) {
		t.Fatalf("connections = %v, want them unchanged", task.Connections)
	}
}

// The override's list is copied, so a task's appended connection never
// reaches another task that shares the same override.
func TestApplyTaskOverrideDoesNotShareTheList(t *testing.T) {
	shared := make([]string, 1, 4)
	shared[0] = "audit"
	o := &domain.TaskConfig{Connections: shared}
	first := &domain.TaskSpec{TaskID: "a", Type: domain.TaskTypeRemote, Remote: &domain.RemoteSpec{ConnID: "warehouse", SQL: "select 1"}}
	second := &domain.TaskSpec{TaskID: "b", Type: domain.TaskTypeRemote, Remote: &domain.RemoteSpec{ConnID: "lake", SQL: "select 1"}}
	applyTaskOverride(first, o)
	applyTaskOverride(second, o)
	if !slices.Equal(first.Connections, []string{"audit", "warehouse"}) || !slices.Equal(second.Connections, []string{"audit", "lake"}) {
		t.Fatalf("connections = %v and %v, want each task's own", first.Connections, second.Connections)
	}
}
