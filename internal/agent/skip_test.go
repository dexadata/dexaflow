package agent

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dexadata/dexaflow/internal/taskoutcome"
	agentv1 "github.com/dexadata/dexaflow/proto/agent/v1"
)

// A task that raised AirflowSkipException exits with skipExitCode and leaves
// its reason in SkipPath: the agent reports it skipped and
// writes a skipped outcome record first (#2347).
func TestRunnerReportsASkip(t *testing.T) {
	dir := t.TempDir()
	sp := filepath.Join(dir, "skip.txt")
	// A file left by an earlier attempt is cleared before the task runs.
	if err := os.WriteFile(sp, []byte("stale"), 0o600); err != nil {
		t.Fatal(err)
	}
	logPath := filepath.Join(dir, "termination-log")
	client := &fakeClient{spec: &agentv1.TaskSpec{Operator: "python", Entrypoint: "dag:t"}}
	r := newRunner(client, &fakeCmd{exitCode: skipExitCode}, &recordingSink{})
	r.Cmd = skippingCmd{t: t, reason: "no new file today\n"}
	r.SkipPath = sp
	r.TerminationLogPath = logPath
	r.ReturnPath = writeReturnValue(t)

	if err := r.Run(context.Background()); err != nil {
		t.Fatalf("Run: a skip must not surface as an error: %v", err)
	}
	last := client.reports[len(client.reports)-1]
	if last.GetState() != agentv1.TaskState_TASK_STATE_SKIPPED {
		t.Fatalf("final state = %v, want SKIPPED", last.GetState())
	}
	if last.GetErrorMessage() != "" {
		t.Errorf("a skip carries no error message, got %q", last.GetErrorMessage())
	}
	if rec := readOutcome(t, logPath); rec.Outcome != taskoutcome.Skipped {
		t.Errorf("outcome record = %q, want skipped", rec.Outcome)
	}
	if len(client.pushed) != 0 {
		t.Errorf("a skipped task delivers no outputs, pushed %d", len(client.pushed))
	}
}

// skippingCmd is the runtime of a task that raised AirflowSkipException: it
// writes the reason where LEOFLOW_SKIP_PATH says and exits with skipExitCode.
type skippingCmd struct {
	t      *testing.T
	reason string
}

func (c skippingCmd) Run(_ context.Context, _, env []string, _, _ io.Writer) (int, error) {
	for _, kv := range env {
		if path, ok := strings.CutPrefix(kv, "LEOFLOW_SKIP_PATH="); ok {
			if data, err := os.ReadFile(path); err == nil {
				c.t.Errorf("the skip file of an earlier attempt was not cleared: %q", data)
			}
			if err := os.WriteFile(path, []byte(c.reason), 0o600); err != nil {
				return 1, err
			}
			return skipExitCode, nil
		}
	}
	c.t.Error("LEOFLOW_SKIP_PATH not in the task's environment")
	return 1, nil
}

// Exit 99 without the skip file is an ordinary failure, and the env tells
// the runtime where to write it, after clearing an earlier attempt's file.
func TestRunnerExit99WithoutFileFails(t *testing.T) {
	client := &fakeClient{spec: &agentv1.TaskSpec{Operator: "python", Entrypoint: "dag:t"}}
	r := newRunner(client, &fakeCmd{exitCode: skipExitCode}, &recordingSink{})
	r.SkipPath = filepath.Join(t.TempDir(), "skip.txt")
	if err := r.Run(context.Background()); err == nil {
		t.Fatal("exit 99 with no skip file must fail")
	}
	if got := client.reports[len(client.reports)-1].GetState(); got != agentv1.TaskState_TASK_STATE_FAILED {
		t.Errorf("final state = %v, want FAILED", got)
	}
}
