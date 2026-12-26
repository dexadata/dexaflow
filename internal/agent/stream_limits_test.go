package agent

import (
	"context"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"

	agentv1 "github.com/dexadata/dexaflow/proto/agent/v1"
)

// runStreamWithAgentEnv runs the stream task of streamSpec with agentEnv as
// the agent's own environment and returns the engine double and the client.
func runStreamWithAgentEnv(t *testing.T, spec *agentv1.TaskSpec, agentEnv ...string) (*engineCmd, *fakeClient) {
	t.Helper()
	client := streamClient(spec)
	cmd := &engineCmd{writeResult: true, result: `{"marker":"m"}`}
	r := newRunner(client, &fakeCmd{}, &recordingSink{})
	r.Cmd = cmd
	r.Env = agentEnv
	r.ReturnPath = filepath.Join(t.TempDir(), "return_value.json")
	r.TmpDir = filepath.Join(t.TempDir(), "tmp")
	_ = r.Run(context.Background())
	return cmd, client
}

// taskFileLimits decodes the limits object of a task file; present reports
// whether the file carries one at all.
func taskFileLimits(t *testing.T, taskFile []byte) (limits map[string]any, present bool) {
	t.Helper()
	var f map[string]json.RawMessage
	if err := json.Unmarshal(taskFile, &f); err != nil {
		t.Fatalf("task file %s: %v", taskFile, err)
	}
	raw, ok := f["limits"]
	if !ok {
		return nil, false
	}
	if err := json.Unmarshal(raw, &limits); err != nil {
		t.Fatalf("limits %s: %v", raw, err)
	}
	return limits, true
}

// Where no pool bounds a connection (the Local edition), the agent's
// DEXAFLOW_ENGINE_MAX_CONNECTIONS reaches the engine as the task file's
// limits.max_connections, which the source connector holds every read under.
func TestRunnerPassesTheConnectionLimitToTheEngine(t *testing.T) {
	cmd, client := runStreamWithAgentEnv(t, streamSpec(), "DEXAFLOW_ENGINE_MAX_CONNECTIONS=3")
	if cmd.readErr != nil {
		t.Fatalf("reading the contract files: %v", cmd.readErr)
	}
	if last := client.states[len(client.states)-1]; last != agentv1.TaskState_TASK_STATE_SUCCESS {
		t.Fatalf("final state = %v, want success", last)
	}
	limits, ok := taskFileLimits(t, cmd.taskFile)
	if !ok {
		t.Fatalf("task file %s has no limits, want max_connections 3", cmd.taskFile)
	}
	if got, want := limits["max_connections"], float64(3); got != want || len(limits) != 1 {
		t.Errorf("limits = %v, want exactly max_connections %v", limits, want)
	}
	if v := taskFileVersion(t, cmd.taskFile); v != 2 {
		t.Errorf("task file version = %d with a limit, want 2 so an engine without limits refuses it", v)
	}
}

// taskFileVersion decodes the version of a task file.
func taskFileVersion(t *testing.T, taskFile []byte) int {
	t.Helper()
	var f struct {
		Version int `json:"version"`
	}
	if err := json.Unmarshal(taskFile, &f); err != nil {
		t.Fatalf("task file %s: %v", taskFile, err)
	}
	return f.Version
}

// Without the variable, or with it empty, the task file carries no limits object and stays at
// version 1, so the engine keeps its own default and an older engine reads the same file.
func TestStreamTaskFileHasNoLimitsWithoutTheVariable(t *testing.T) {
	for _, env := range [][]string{{"PATH=/usr/bin"}, {"DEXAFLOW_ENGINE_MAX_CONNECTIONS="}} {
		cmd, _ := runStreamWithAgentEnv(t, streamSpec(), env...)
		if cmd.readErr != nil {
			t.Fatalf("%v: reading the contract files: %v", env, cmd.readErr)
		}
		if limits, ok := taskFileLimits(t, cmd.taskFile); ok {
			t.Errorf("%v: task file limits = %v, want none", env, limits)
		}
		if v := taskFileVersion(t, cmd.taskFile); v != 1 {
			t.Errorf("%v: task file version = %d without a limit, want 1", env, v)
		}
	}
}

// The limit is the operator's: a DAG author who sets the same variable on
// the task does not raise it.
func TestStreamConnectionLimitIgnoresTheTaskEnvironment(t *testing.T) {
	spec := streamSpec()
	spec.Environment = map[string]string{"DEXAFLOW_ENGINE_MAX_CONNECTIONS": "64"}
	cmd, _ := runStreamWithAgentEnv(t, spec, "DEXAFLOW_ENGINE_MAX_CONNECTIONS=2")
	limits, ok := taskFileLimits(t, cmd.taskFile)
	if !ok || limits["max_connections"] != float64(2) {
		t.Errorf("limits = %v (present %v), want the agent's 2", limits, ok)
	}
	cmd, _ = runStreamWithAgentEnv(t, spec)
	if limits, ok := taskFileLimits(t, cmd.taskFile); ok {
		t.Errorf("limits = %v from the task environment alone, want none", limits)
	}
}

// The last assignment in the agent's environment wins, as exec does.
func TestStreamConnectionLimitTakesTheLastAssignment(t *testing.T) {
	cmd, _ := runStreamWithAgentEnv(t, streamSpec(),
		"DEXAFLOW_ENGINE_MAX_CONNECTIONS=9", "DEXAFLOW_ENGINE_MAX_CONNECTIONS=5")
	limits, _ := taskFileLimits(t, cmd.taskFile)
	if limits["max_connections"] != float64(5) {
		t.Errorf("limits = %v, want 5", limits)
	}
}

// A limit that is not a whole number from 1 to maxEngineConnections fails
// the task before the engine starts, naming the variable.
func TestRunnerFailsAStreamWithABadConnectionLimit(t *testing.T) {
	for _, v := range []string{"0", "-1", "two", "1.5", " 3", "1025", "99999999999999999999"} {
		t.Run(v, func(t *testing.T) {
			cmd, client := runStreamWithAgentEnv(t, streamSpec(), "DEXAFLOW_ENGINE_MAX_CONNECTIONS="+v)
			if cmd.argv != nil {
				t.Fatalf("engine ran with limit %q, want it never started", v)
			}
			last := client.reports[len(client.reports)-1]
			if last.GetState() != agentv1.TaskState_TASK_STATE_FAILED ||
				!strings.Contains(last.GetErrorMessage(), "DEXAFLOW_ENGINE_MAX_CONNECTIONS") {
				t.Fatalf("last report = %v %q, want failed naming the variable", last.GetState(), last.GetErrorMessage())
			}
		})
	}
}

// The bounds themselves are accepted.
func TestStreamConnectionLimitBounds(t *testing.T) {
	for _, v := range []string{"1", "1024"} {
		cmd, client := runStreamWithAgentEnv(t, streamSpec(), "DEXAFLOW_ENGINE_MAX_CONNECTIONS="+v)
		if last := client.states[len(client.states)-1]; last != agentv1.TaskState_TASK_STATE_SUCCESS {
			t.Fatalf("limit %s: final state = %v, want success", v, last)
		}
		limits, _ := taskFileLimits(t, cmd.taskFile)
		if got := limits["max_connections"]; got != mustFloat(t, v) {
			t.Errorf("limit %s: limits = %v", v, limits)
		}
	}
}

func mustFloat(t *testing.T, s string) float64 {
	t.Helper()
	var f float64
	if err := json.Unmarshal([]byte(s), &f); err != nil {
		t.Fatal(err)
	}
	return f
}
