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

// A task that raised AirflowFailException, or a sensor that raised
// AirflowSensorTimeout, exits non-zero and leaves the final failure file: the
// agent reports the FAILED as final, so no retry follows, as on Airflow, and
// the durable record says so too.
func TestRunnerReportsAFinalFailure(t *testing.T) {
	dir := t.TempDir()
	fp := filepath.Join(dir, "final_failure.txt")
	// A file left by an earlier attempt is cleared before the task runs.
	if err := os.WriteFile(fp, []byte("stale"), 0o600); err != nil {
		t.Fatal(err)
	}
	logPath := filepath.Join(dir, "termination-log")
	client := &fakeClient{spec: &agentv1.TaskSpec{Operator: "python", Entrypoint: "dag:t"}}
	r := newRunner(client, nil, &recordingSink{})
	r.Cmd = finalFailingCmd{t: t, mark: true, exitCode: 1}
	r.FinalFailurePath = fp
	r.TerminationLogPath = logPath

	if err := r.Run(context.Background()); err == nil {
		t.Fatal("Run: a final failure is still a failure")
	}
	last := client.reports[len(client.reports)-1]
	if last.GetState() != agentv1.TaskState_TASK_STATE_FAILED || !last.GetFinal() {
		t.Fatalf("last report = %v final=%v, want a final FAILED", last.GetState(), last.GetFinal())
	}
	if last.GetExitCode() != 1 {
		t.Errorf("exit code = %d, want the task's own 1", last.GetExitCode())
	}
	if rec := readOutcome(t, logPath); !rec.Final {
		t.Errorf("outcome record %+v is not final", rec)
	}
}

// The same exit without the file is an ordinary failure, which keeps the
// task's retries.
func TestRunnerOrdinaryFailureIsNotFinal(t *testing.T) {
	dir := t.TempDir()
	logPath := filepath.Join(dir, "termination-log")
	client := &fakeClient{spec: &agentv1.TaskSpec{Operator: "python", Entrypoint: "dag:t"}}
	r := newRunner(client, nil, &recordingSink{})
	r.Cmd = finalFailingCmd{t: t, exitCode: 1}
	r.FinalFailurePath = filepath.Join(dir, "final_failure.txt")
	r.TerminationLogPath = logPath

	if err := r.Run(context.Background()); err == nil {
		t.Fatal("Run: want a failure")
	}
	last := client.reports[len(client.reports)-1]
	if last.GetState() != agentv1.TaskState_TASK_STATE_FAILED || last.GetFinal() {
		t.Fatalf("last report = %v final=%v, want an ordinary FAILED", last.GetState(), last.GetFinal())
	}
	if rec := readOutcome(t, logPath); rec.Final {
		t.Errorf("outcome record %+v is final", rec)
	}
}

// A task that wrote the file and still exited 0 succeeded: the mark only
// qualifies a failure.
func TestRunnerFinalMarkOnSuccessIsIgnored(t *testing.T) {
	dir := t.TempDir()
	client := &fakeClient{spec: &agentv1.TaskSpec{Operator: "python", Entrypoint: "dag:t"}}
	r := newRunner(client, nil, &recordingSink{})
	r.Cmd = finalFailingCmd{t: t, mark: true, exitCode: 0}
	r.FinalFailurePath = filepath.Join(dir, "final_failure.txt")
	r.ReturnPath = writeReturnValue(t)

	if err := r.Run(context.Background()); err != nil {
		t.Fatalf("Run: %v", err)
	}
	last := client.reports[len(client.reports)-1]
	if last.GetState() != agentv1.TaskState_TASK_STATE_SUCCESS || last.GetFinal() {
		t.Fatalf("last report = %v final=%v, want a plain SUCCESS", last.GetState(), last.GetFinal())
	}
}

// keepUnlanded carries the final flag onto a warm worker's held outcome.
func TestKeepUnlandedCarriesFinal(t *testing.T) {
	r := &Runner{warmAttempt: true, holdable: true}
	r.keepUnlanded(&agentv1.ReportStateRequest{State: agentv1.TaskState_TASK_STATE_FAILED, ExitCode: 1, Final: true})
	if got := r.unlandedOutcome(); got == nil || !got.GetFinal() {
		t.Fatalf("held outcome = %v, want final", got)
	}
}

// finalFailingCmd is the runtime of a task that failed: with mark set it
// writes the final failure file where LEOFLOW_FINAL_FAILURE_PATH says, as a
// task raising AirflowFailException or AirflowSensorTimeout does, and exits
// with exitCode.
type finalFailingCmd struct {
	t        *testing.T
	mark     bool
	exitCode int
}

func (c finalFailingCmd) Run(_ context.Context, _, env []string, _, _ io.Writer) (int, error) {
	for _, kv := range env {
		path, ok := strings.CutPrefix(kv, "LEOFLOW_FINAL_FAILURE_PATH=")
		if !ok {
			continue
		}
		if data, err := os.ReadFile(path); err == nil {
			c.t.Errorf("the final failure file of an earlier attempt was not cleared: %q", data)
		}
		if c.mark {
			if err := os.WriteFile(path, []byte("AirflowSensorTimeout"), 0o600); err != nil {
				return 1, err
			}
		}
		return c.exitCode, nil
	}
	c.t.Error("LEOFLOW_FINAL_FAILURE_PATH not in the task's environment")
	return 1, nil
}
