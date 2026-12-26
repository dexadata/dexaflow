package agent

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	agentv1 "github.com/dexadata/dexaflow/proto/agent/v1"
)

// TestStreamEngineContract drives the real agent runner against the real
// engine binary (ADR 0126 item 6): the agent writes the task and connections
// files, the engine reads them, names the stream on its log and exits 4,
// since no connector is compiled in yet, with no credential anywhere in the
// log. The connection limit the Local edition sets reaches the engine. It runs when DEXAFLOW_ENGINE_CONTRACT_BINARY names a built
// dexaflow-engine (the Engine workflow builds one); otherwise it skips.
func TestStreamEngineContract(t *testing.T) {
	bin := os.Getenv("DEXAFLOW_ENGINE_CONTRACT_BINARY")
	if bin == "" {
		t.Skip("DEXAFLOW_ENGINE_CONTRACT_BINARY is not set")
	}
	abs, err := filepath.Abs(bin)
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv(engineBinaryEnv, abs)
	client := streamClient(streamSpec())
	sink := &recordingSink{}
	r := newRunner(client, &fakeCmd{}, sink)
	r.Cmd = NewExecRunner()
	r.Env = append(os.Environ(), engineMaxConnectionsEnv+"=2")
	r.ReturnPath = filepath.Join(t.TempDir(), "return_value.json")
	r.TmpDir = filepath.Join(t.TempDir(), "tmp")

	_ = r.Run(context.Background())

	last := client.reports[len(client.reports)-1]
	if last.GetState() != agentv1.TaskState_TASK_STATE_FAILED || last.GetExitCode() != 4 {
		t.Fatalf("last report = %v exit %d, want failed with the engine's exit 4; log:\n%s",
			last.GetState(), last.GetExitCode(), strings.Join(sink.lines, "\n"))
	}
	log := strings.Join(sink.lines, "\n")
	for _, want := range []string{
		"stream orders: data task orders.data, try 2.3",
		"source pg_main (postgres) to sink lake (aws)",
		"stream orders: at most 2 connections to the source",
		"no source connector for conn_type postgres",
	} {
		if !strings.Contains(log, want) {
			t.Errorf("log lacks %q:\n%s", want, log)
		}
	}
	if strings.Contains(log, streamTestSecret) {
		t.Errorf("log carries a credential:\n%s", log)
	}
	entries, err := os.ReadDir(r.TmpDir)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), "dexaflow-stream-") {
			t.Errorf("%s left behind after the run", e.Name())
		}
	}
}
