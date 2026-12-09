package agent

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	agentv1 "github.com/dexadata/dexaflow/proto/agent/v1"
)

// callbackFailingCmd stands in for a task that fails and whose
// on_failure_callback then raises: the runtime records the callback in the
// file the agent names, and the process exits non-zero.
type callbackFailingCmd struct{ env []string }

func (c *callbackFailingCmd) Run(_ context.Context, _, env []string, _, _ io.Writer) (int, error) {
	c.env = env
	for _, kv := range env {
		path, ok := strings.CutPrefix(kv, "LEOFLOW_CALLBACK_ERROR_PATH=")
		if !ok {
			continue
		}
		// The runtime appends, so a stale record would survive if the agent
		// did not clear it first.
		f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
		if err != nil {
			return 0, err
		}
		_, werr := f.WriteString("on_failure_callback alert raised KeyError: 'slack_webhook'\n")
		if cerr := f.Close(); werr == nil {
			werr = cerr
		}
		if werr != nil {
			return 0, werr
		}
	}
	return 1, nil
}

// TestFailureReportNamesAFailingCallback: the failure the agent reports
// carries the callback that raised, so an alert that was never sent shows on
// the task instead of only in its log (#2565).
func TestFailureReportNamesAFailingCallback(t *testing.T) {
	client := &fakeClient{spec: &agentv1.TaskSpec{
		Operator: "python", Entrypoint: "dag:f",
		LogUrl: "https://dexaflow.example/dags/d/runs/r/tasks/t?try_number=1",
	}}
	cmd := &callbackFailingCmd{}
	r := withFakeClock(&Runner{Client: client, Cmd: cmd, Sink: &recordingSink{}, Hostname: "pod-1", Version: "test"})
	r.CallbackErrorPath = filepath.Join(t.TempDir(), "callback_error.txt")
	// A record left by an earlier attempt on a warm worker must not leak in.
	if err := os.WriteFile(r.CallbackErrorPath, []byte("stale\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	if err := r.Run(context.Background()); err == nil {
		t.Fatal("a task that exits 1 must fail")
	}
	got := client.reports[len(client.reports)-1].GetErrorMessage()
	want := "task exited non-zero; on_failure_callback alert raised KeyError: 'slack_webhook' (its alert was not sent)"
	if got != want {
		t.Errorf("error message = %q, want %q", got, want)
	}
	env := strings.Join(cmd.env, "\n")
	if !strings.Contains(env, "LEOFLOW_LOG_URL=https://dexaflow.example/dags/d/runs/r/tasks/t?try_number=1") {
		t.Errorf("env has no LEOFLOW_LOG_URL; got %v", cmd.env)
	}
}

// TestCallbackErrorsWithoutAFile: no file (no callback raised, or none ran)
// adds nothing to the failure.
func TestCallbackErrorsWithoutAFile(t *testing.T) {
	r := &Runner{CallbackErrorPath: filepath.Join(t.TempDir(), "absent.txt")}
	if got := r.callbackErrors(); got != "" {
		t.Errorf("callbackErrors() = %q, want empty", got)
	}
	if got := (&Runner{}).callbackErrors(); got != "" {
		t.Errorf("callbackErrors() without a path = %q, want empty", got)
	}
}
