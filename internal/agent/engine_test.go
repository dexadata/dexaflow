package agent

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"testing"

	agentv1 "github.com/dexadata/dexaflow/proto/agent/v1"
)

// fakeEngine writes an executable file standing in for the engine binary and
// returns its path.
func fakeEngine(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "dexaflow-engine")
	if err := os.WriteFile(path, []byte("#!/bin/sh\nexit 0\n"), 0o700); err != nil { //nolint:gosec // test fixture must be executable
		t.Fatal(err)
	}
	return path
}

func TestEngineBashEnabledReadsTheFlag(t *testing.T) {
	for _, tc := range []struct {
		env  []string
		want bool
	}{
		{nil, false},
		{[]string{"DEXAFLOW_ENGINE_BASH="}, false},
		{[]string{"DEXAFLOW_ENGINE_BASH=0"}, false},
		{[]string{"DEXAFLOW_ENGINE_BASH=false"}, false},
		{[]string{"DEXAFLOW_ENGINE_BASH=yes-please"}, false},
		{[]string{"DEXAFLOW_ENGINE_BASH=1"}, true},
		{[]string{"DEXAFLOW_ENGINE_BASH=true"}, true},
		{[]string{"DEXAFLOW_ENGINE_BASH=1", "DEXAFLOW_ENGINE_BASH=0"}, false},
		{[]string{"OTHER=1"}, false},
	} {
		if got := engineBashEnabled(tc.env); got != tc.want {
			t.Errorf("engineBashEnabled(%v) = %v, want %v", tc.env, got, tc.want)
		}
	}
}

func TestEngineBinaryDefaultsToThePathName(t *testing.T) {
	if got := engineBinary(nil); got != "dexaflow-engine" {
		t.Errorf("engineBinary(nil) = %q, want dexaflow-engine", got)
	}
	if got := engineBinary([]string{"DEXAFLOW_ENGINE_BINARY=/opt/e"}); got != "/opt/e" {
		t.Errorf("engineBinary = %q, want /opt/e", got)
	}
	if got := engineBinary([]string{"DEXAFLOW_ENGINE_BINARY="}); got != "dexaflow-engine" {
		t.Errorf("an empty DEXAFLOW_ENGINE_BINARY must keep the default, got %q", got)
	}
}

func TestBashViaEngineKeepsTheCommandAndPassesTheRuntimeAsFallback(t *testing.T) {
	plain := []string{"bash", "-c", "echo hi"}
	if got, want := bashViaEngine("/e", "echo hi", plain), []string{"/e", "bash", "echo hi"}; !slices.Equal(got, want) {
		t.Errorf("plain: argv = %v, want %v", got, want)
	}
	templated, err := BuildCommand("bash", "echo {{ ds }}", "")
	if err != nil {
		t.Fatal(err)
	}
	want := append([]string{"/e", "bash", "echo {{ ds }}", "--fallback"}, templated...)
	if got := bashViaEngine("/e", "echo {{ ds }}", templated); !slices.Equal(got, want) {
		t.Errorf("templated: argv = %v, want %v", got, want)
	}
}

func TestEngineCommandLeavesEverythingAloneWhenTheFlagIsOff(t *testing.T) {
	engine := fakeEngine(t)
	for _, env := range [][]string{nil, {"DEXAFLOW_ENGINE_BINARY=" + engine}, {"DEXAFLOW_ENGINE_BASH=0", "DEXAFLOW_ENGINE_BINARY=" + engine}} {
		spec := &agentv1.TaskSpec{Operator: "bash", Entrypoint: "echo hi"}
		argv := []string{"bash", "-c", "echo hi"}
		if got := engineCommand(env, spec, argv); !slices.Equal(got, argv) {
			t.Errorf("env %v: argv = %v, want it unchanged", env, got)
		}
	}
}

func TestEngineCommandOnlyTakesBashTasks(t *testing.T) {
	env := []string{"DEXAFLOW_ENGINE_BASH=1", "DEXAFLOW_ENGINE_BINARY=" + fakeEngine(t)}
	for _, op := range []string{"python", "airflow_operator", "dag_callback"} {
		spec := &agentv1.TaskSpec{Operator: op, Entrypoint: "m:f"}
		argv := []string{"python", "-u", "-m", "leoflow_runtime", "m:f"}
		if got := engineCommand(env, spec, argv); !slices.Equal(got, argv) {
			t.Errorf("%s: argv = %v, want it unchanged", op, got)
		}
	}
}

func TestEngineCommandKeepsTodaysPathWhenTheBinaryIsMissing(t *testing.T) {
	env := []string{"DEXAFLOW_ENGINE_BASH=1", "DEXAFLOW_ENGINE_BINARY=" + filepath.Join(t.TempDir(), "absent")}
	spec := &agentv1.TaskSpec{Operator: "bash", Entrypoint: "echo hi"}
	argv := []string{"bash", "-c", "echo hi"}
	if got := engineCommand(env, spec, argv); !slices.Equal(got, argv) {
		t.Errorf("argv = %v, want today's command when the engine is not installed", got)
	}
}

func TestEngineCommandRoutesABashTaskThroughTheEngine(t *testing.T) {
	engine := fakeEngine(t)
	env := []string{"DEXAFLOW_ENGINE_BASH=1", "DEXAFLOW_ENGINE_BINARY=" + engine}
	spec := &agentv1.TaskSpec{Operator: "bash", Entrypoint: "echo hi"}
	got := engineCommand(env, spec, []string{"bash", "-c", "echo hi"})
	if want := []string{engine, "bash", "echo hi"}; !slices.Equal(got, want) {
		t.Errorf("argv = %v, want %v", got, want)
	}
}

// The runner itself must route through the engine: a correct helper the
// runner never calls proves nothing.
func TestRunnerRunsABashTaskThroughTheEngineWhenTheFlagIsOn(t *testing.T) {
	engine := fakeEngine(t)
	client := &fakeClient{spec: &agentv1.TaskSpec{Operator: "bash", Entrypoint: "echo {{ ds }}"}}
	cmd := &fakeCmd{}
	r := newRunner(client, cmd, &recordingSink{})
	r.Env = []string{"DEXAFLOW_ENGINE_BASH=1", "DEXAFLOW_ENGINE_BINARY=" + engine}
	if err := r.Run(context.Background()); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if len(cmd.argv) < 4 || cmd.argv[0] != engine || cmd.argv[1] != "bash" || cmd.argv[2] != "echo {{ ds }}" || cmd.argv[3] != "--fallback" {
		t.Errorf("argv = %v, want the engine with the runtime as fallback", cmd.argv)
	}
}

func TestRunnerRunsABashTaskAsTodayWhenTheFlagIsOff(t *testing.T) {
	client := &fakeClient{spec: &agentv1.TaskSpec{Operator: "bash", Entrypoint: "echo hi"}}
	cmd := &fakeCmd{}
	r := newRunner(client, cmd, &recordingSink{})
	r.Env = []string{"DEXAFLOW_ENGINE_BINARY=" + fakeEngine(t)}
	if err := r.Run(context.Background()); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if want := []string{"bash", "-c", "echo hi"}; !slices.Equal(cmd.argv, want) {
		t.Errorf("argv = %v, want %v", cmd.argv, want)
	}
}
