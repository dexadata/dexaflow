package domain

import (
	"strings"
	"testing"
	"time"

	yaml "go.yaml.in/yaml/v3"
)

// A DAG-level callback (ADR 0113) is recorded in the spec by kind, with the
// module the runtime imports to call it.
func TestDAGSpecWithDagCallbacksValidates(t *testing.T) {
	spec := validDAGSpec()
	spec.DagCallbacks = []string{DagCallbackOnFailure, DagCallbackOnSuccess}
	spec.DagModule = "dag"
	spec.Callbacks = &DagCallbackScope{Connections: []string{"slack"}, StartWithinSeconds: 60, TimeoutSeconds: 30}
	if err := spec.Validate(); err != nil {
		t.Fatalf("Validate() = %v", err)
	}
	if !spec.DeclaresCallback(DagCallbackOnFailure) || !spec.DeclaresCallback(DagCallbackOnSuccess) {
		t.Fatalf("DeclaresCallback = false for a declared kind")
	}
}

func TestDAGSpecRefusesAnUnknownDagCallback(t *testing.T) {
	spec := validDAGSpec()
	spec.DagCallbacks = []string{"on_retry"}
	spec.DagModule = "dag"
	if err := spec.Validate(); err == nil {
		t.Fatal("Validate() accepted dag_callbacks [on_retry]")
	}
}

func TestDAGSpecRefusesDagCallbacksWithoutModule(t *testing.T) {
	spec := validDAGSpec()
	spec.DagCallbacks = []string{DagCallbackOnFailure}
	err := spec.Validate()
	if err == nil || !strings.Contains(err.Error(), "dag_module") {
		t.Fatalf("Validate() = %v, want a dag_module error", err)
	}
}

// The callback attempt's task id is reserved: a hand-written dag.json with a
// task of that id is refused at registration, as the compiler refuses it.
func TestDAGSpecRefusesTheReservedCallbackTaskID(t *testing.T) {
	spec := validDAGSpec()
	spec.Tasks[0].TaskID = DagCallbackTaskID
	err := spec.Validate()
	if err == nil || !strings.Contains(err.Error(), "reserved") {
		t.Fatalf("Validate() = %v, want a reserved task id error", err)
	}
}

func TestDAGSpecCallbackDeadlinesDefault(t *testing.T) {
	spec := validDAGSpec()
	if got := spec.CallbackStartWithin(); got != 30*time.Minute {
		t.Errorf("CallbackStartWithin() = %v, want 30m", got)
	}
	if got := spec.CallbackTimeoutSeconds(); got != 600 {
		t.Errorf("CallbackTimeoutSeconds() = %d, want 600", got)
	}
	spec.Callbacks = &DagCallbackScope{StartWithinSeconds: 90, TimeoutSeconds: 45}
	if got := spec.CallbackStartWithin(); got != 90*time.Second {
		t.Errorf("CallbackStartWithin() = %v, want 90s", got)
	}
	if got := spec.CallbackTimeoutSeconds(); got != 45 {
		t.Errorf("CallbackTimeoutSeconds() = %d, want 45", got)
	}
	if spec.DeclaresCallback(DagCallbackOnFailure) {
		t.Error("DeclaresCallback(on_failure) = true for a DAG that declares none")
	}
}

// The callbacks: block of dexaflow.yaml scopes the callback's secrets and sets
// its two deadlines.
func TestCallbacksConfigUnmarshalsAndValidates(t *testing.T) {
	const y = `
dag_id: sales
callbacks:
  connections: [slack_alerts]
  variables: [oncall_channel]
  start_within: 45m
  timeout: 2m
`
	var c DexaflowConfig
	if err := yaml.Unmarshal([]byte(y), &c); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if err := c.Validate(); err != nil {
		t.Fatalf("Validate() = %v", err)
	}
	scope, err := c.Callbacks.Scope()
	if err != nil {
		t.Fatalf("Scope() = %v", err)
	}
	if scope.StartWithinSeconds != 2700 || scope.TimeoutSeconds != 120 {
		t.Errorf("scope deadlines = %d, %d; want 2700, 120", scope.StartWithinSeconds, scope.TimeoutSeconds)
	}
	if len(scope.Connections) != 1 || scope.Connections[0] != "slack_alerts" ||
		len(scope.Variables) != 1 || scope.Variables[0] != "oncall_channel" {
		t.Errorf("scope secrets = %+v", scope)
	}
}

func TestCallbacksConfigRefusesABadDuration(t *testing.T) {
	for _, v := range []string{"30 minutes", "0s", "-1m", "1d"} {
		c := &DexaflowConfig{DagID: "sales", Callbacks: &CallbacksConfig{Timeout: v}}
		if err := c.Validate(); err == nil {
			t.Errorf("Validate() accepted callbacks.timeout %q", v)
		}
	}
}
