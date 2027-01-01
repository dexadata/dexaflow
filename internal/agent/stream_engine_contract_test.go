package agent

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/streams"
	agentv1 "github.com/dexadata/dexaflow/proto/agent/v1"
)

// TestStreamEngineContract drives the real agent runner against the real
// engine binary (ADR 0126 item 6): the agent writes the task and connections
// files, the engine reads them, logs the attempt with its keys and the
// connection limit the Local edition sets, and refuses the source connection
// before it dials, since sslmode require does not verify the server: exit 3,
// a failure a retry repeats, with no credential anywhere in the log. It runs
// when DEXAFLOW_ENGINE_CONTRACT_BINARY names a built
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
	r.FinalFailurePath = filepath.Join(t.TempDir(), "final_failure.txt")
	r.TmpDir = filepath.Join(t.TempDir(), "tmp")

	_ = r.Run(context.Background())

	last := client.reports[len(client.reports)-1]
	if last.GetState() != agentv1.TaskState_TASK_STATE_FAILED || last.GetExitCode() != 3 {
		t.Fatalf("last report = %v exit %d, want failed with the engine's exit 3; log:\n%s",
			last.GetState(), last.GetExitCode(), strings.Join(sink.lines, "\n"))
	}
	// A retry reads the same files and fails the same way, so the engine
	// marks the failure final and the task's retries are not spent (#3144).
	if !last.GetFinal() {
		t.Errorf("the engine's exit 3 was reported with final=false; the scheduler would retry it")
	}
	log := strings.Join(sink.lines, "\n")
	for _, want := range []string{
		`"stream":"orders"`,
		`"task_id":"orders.data"`,
		`"try_number":2`,
		`"attempt_epoch":3`,
		`"source_conn_id":"pg_main","source_conn_type":"postgres"`,
		`"sink_conn_id":"lake","sink_conn_type":"aws"`,
		`"max_connections":2`,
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

// TestStreamEngineContractFanOut hands the real engine a data task of a
// stream with three data tasks, its spec built by the compiler and the DAG
// the way the server builds it: the engine takes the index and the count and
// goes on to the source connection, which it refuses for its sslmode, not
// the task file.
func TestStreamEngineContractFanOut(t *testing.T) {
	bin := os.Getenv("DEXAFLOW_ENGINE_CONTRACT_BINARY")
	if bin == "" {
		t.Skip("DEXAFLOW_ENGINE_CONTRACT_BINARY is not set")
	}
	abs, err := filepath.Abs(bin)
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv(engineBinaryEnv, abs)
	cfg := &domain.StreamConfig{
		Source:    domain.StreamSourceConfig{Connection: "pg_main", Table: "public.orders"},
		Sink:      domain.StreamSinkConfig{Connection: "lake", Path: "raw/orders"},
		DataTasks: 3,
	}
	tasks, _, def := streams.Render(streams.Input{Name: "orders", Config: cfg})
	dag := &domain.DAGSpec{Streams: map[string]domain.StreamSpec{"orders": def}}
	raw, err := dag.TaskStreamJSON(tasks[3])
	if err != nil {
		t.Fatal(err)
	}
	spec := streamSpec()
	spec.TaskId, spec.StreamJson = tasks[3].TaskID, string(raw)
	client := streamClient(spec)
	sink := &recordingSink{}
	r := newRunner(client, &fakeCmd{}, sink)
	r.Cmd = NewExecRunner()
	r.ReturnPath = filepath.Join(t.TempDir(), "return_value.json")
	r.TmpDir = filepath.Join(t.TempDir(), "tmp")

	_ = r.Run(context.Background())

	last := client.reports[len(client.reports)-1]
	log := strings.Join(sink.lines, "\n")
	if last.GetExitCode() != 3 || !strings.Contains(log, `"task_id":"orders.data_2"`) ||
		!strings.Contains(log, `connection pg_main: invalid stream: sslmode \"require\" is not supported`) {
		t.Fatalf("last report = %v exit %d, want orders.data_2 to reach the source connection; log:\n%s",
			last.GetState(), last.GetExitCode(), log)
	}
}
