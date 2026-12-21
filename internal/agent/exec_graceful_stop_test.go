package agent

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// The graceful stop of #2854: when the agent stops a task (pod deletion or
// Spot preemption, execution_timeout, mark failed, a clear), the task's
// process gets SIGTERM first, so the runtime can call the operator's on_kill
// and cancel the job it started elsewhere, and the whole group is killed only
// once the grace has passed. Airflow sends SIGTERM the same way.

// stopAfter runs script under a runner with the given stop grace and cancels
// the run once the script has written ready, returning how long the run took
// from the cancel.
func stopAfter(t *testing.T, grace time.Duration, script, ready string) time.Duration {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		for i := 0; i < 500; i++ {
			if _, err := os.Stat(ready); err == nil {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		cancel()
	}()
	var out bytes.Buffer
	r := WithStopGrace(execRunner{waitDelay: time.Second}, grace)
	begin := time.Now()
	if _, err := r.Run(ctx, []string{"sh", "-c", script}, nil, &out, &out); err != nil {
		t.Fatalf("Run: %v (output %q)", err, out.String())
	}
	return time.Since(begin)
}

func TestStopSendsSIGTERMFirst(t *testing.T) {
	dir := t.TempDir()
	ready, termed := filepath.Join(dir, "ready"), filepath.Join(dir, "termed")
	script := "trap 'touch " + termed + "; exit 3' TERM; touch " + ready + "; while :; do sleep 0.05; done"
	took := stopAfter(t, 5*time.Second, script, ready)
	if _, err := os.Stat(termed); err != nil {
		t.Fatalf("the task never saw SIGTERM before it was stopped: %v", err)
	}
	if took > 4*time.Second {
		t.Errorf("a task that exits on SIGTERM must not wait out the grace, took %v", took)
	}
}

func TestStopKillsTheGroupOnceTheGracePasses(t *testing.T) {
	dir := t.TempDir()
	ready := filepath.Join(dir, "ready")
	script := "trap '' TERM; touch " + ready + "; while :; do sleep 0.05; done"
	took := stopAfter(t, 300*time.Millisecond, script, ready)
	if took > 5*time.Second {
		t.Errorf("a task that ignores SIGTERM must be killed once the grace passes, took %v", took)
	}
}

func TestStopSignalsOnlyTheTaskProcess(t *testing.T) {
	// A descendant in the group is not sent SIGTERM: the runtime forwards it
	// where it needs to (dbt), and a second signal would reach it twice.
	dir := t.TempDir()
	ready, childTermed := filepath.Join(dir, "ready"), filepath.Join(dir, "child-termed")
	script := "sh -c \"trap 'touch " + childTermed + "' TERM; while :; do sleep 0.05; done\" & " +
		"trap 'exit 3' TERM; touch " + ready + "; while :; do sleep 0.05; done"
	stopAfter(t, 2*time.Second, script, ready)
	time.Sleep(200 * time.Millisecond)
	if _, err := os.Stat(childTermed); err == nil {
		t.Error("a descendant of the task was sent SIGTERM too")
	}
}

func TestNoGraceKillsAtOnce(t *testing.T) {
	dir := t.TempDir()
	ready, termed := filepath.Join(dir, "ready"), filepath.Join(dir, "termed")
	script := "trap 'touch " + termed + "; exit 3' TERM; touch " + ready + "; while :; do sleep 0.05; done"
	stopAfter(t, 0, script, ready)
	if _, err := os.Stat(termed); err == nil {
		t.Error("with no grace the task must be killed, not sent SIGTERM")
	}
}

func TestTaskStopGraceFromEnv(t *testing.T) {
	cases := map[string]time.Duration{
		"":     DefaultTaskStopGrace,
		"0":    0,
		"25":   25 * time.Second,
		"-3":   0,
		"x":    DefaultTaskStopGrace,
		"9999": MaxTaskStopGrace,
	}
	for v, want := range cases {
		t.Setenv(TaskStopGraceEnv, v)
		if got := TaskStopGraceFromEnv(); got != want {
			t.Errorf("%s=%q: grace %v, want %v", TaskStopGraceEnv, v, got, want)
		}
	}
}

func TestTheLeadersExitEndsTheGraceForItsGroup(t *testing.T) {
	// A shell that does not forward SIGTERM dies on it and leaves its child
	// running with the output pipe open. The child must be killed when the
	// leader exits, not when the grace or the pipe wait passes.
	if !leaderExitObservable {
		t.Skip("waitid with WNOWAIT is Linux only")
	}
	dir := t.TempDir()
	ready := filepath.Join(dir, "ready")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		for i := 0; i < 500; i++ {
			if _, err := os.Stat(ready); err == nil {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		cancel()
	}()
	script := "sh -c 'trap \"\" TERM; while :; do sleep 0.05; done' & touch " + ready + "; wait"
	var out bytes.Buffer
	r := WithStopGrace(execRunner{waitDelay: 8 * time.Second}, 20*time.Second)
	begin := time.Now()
	_, _ = r.Run(ctx, []string{"sh", "-c", script}, nil, &out, &out) //nolint:errcheck // the exit status of a stopped task is not the point
	if took := time.Since(begin); took > 4*time.Second {
		t.Errorf("the group outlived its leader by %v", took)
	}
}
