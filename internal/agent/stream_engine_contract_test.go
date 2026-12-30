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
// files, the engine reads them, logs the attempt with its keys and refuses
// the source connection before it dials, since sslmode require does not
// verify the server: exit 3, a failure a retry repeats, with no credential
// anywhere in the log. It runs when DEXAFLOW_ENGINE_CONTRACT_BINARY names a built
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
	r.ReturnPath = filepath.Join(t.TempDir(), "return_value.json")
	r.TmpDir = filepath.Join(t.TempDir(), "tmp")

	_ = r.Run(context.Background())

	last := client.reports[len(client.reports)-1]
	if last.GetState() != agentv1.TaskState_TASK_STATE_FAILED || last.GetExitCode() != 3 {
		t.Fatalf("last report = %v exit %d, want failed with the engine's exit 3; log:\n%s",
			last.GetState(), last.GetExitCode(), strings.Join(sink.lines, "\n"))
	}
	log := strings.Join(sink.lines, "\n")
	for _, want := range []string{
		`"stream":"orders"`,
		`"task_id":"orders.data"`,
		`"try_number":2`,
		`"attempt_epoch":3`,
		`"source_conn_id":"pg_main","source_conn_type":"postgres"`,
		`"sink_conn_id":"lake","sink_conn_type":"aws"`,
		`connection pg_main: invalid stream: sslmode \"require\" is not supported`,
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
