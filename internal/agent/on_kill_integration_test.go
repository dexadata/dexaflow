//go:build integration

package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// TestStoppedOperatorTaskCallsOnKill drives the whole stop path of #2854 with
// the real runtime: the agent's exec runner, with its stop grace, runs
// `python -m leoflow_runtime --operator`, and the context ends while the
// operator's execute polls its job. The runtime must call on_kill before the
// group is killed, as Airflow's task runner does, so the external job is
// cancelled. Skips when python3 or the runtime package is not importable.
func TestStoppedOperatorTaskCallsOnKill(t *testing.T) {
	py, err := exec.LookPath("python3")
	if err != nil {
		t.Skipf("python3 not on PATH: %v", err)
	}
	runtimeSrc, err := filepath.Abs("../../runtime/python")
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	ops := "class Job:\n" +
		"    template_fields = ()\n" +
		"    def __init__(self, task_id, marker, **_):\n" +
		"        self.marker = marker\n" +
		"    def render_template_fields(self, context, jinja_env=None):\n" +
		"        pass\n" +
		"    def execute(self, context):\n" +
		"        import time\n" +
		"        open(self.marker + '.started', 'w').close()\n" +
		"        while True:\n" +
		"            time.sleep(0.05)\n" +
		"    def on_kill(self):\n" +
		"        open(self.marker + '.cancelled', 'w').close()\n"
	if err := os.WriteFile(filepath.Join(dir, "jobops.py"), []byte(ops), 0o600); err != nil {
		t.Fatal(err)
	}
	marker := filepath.Join(dir, "job")
	args, _ := json.Marshal(map[string]string{"marker": marker})
	env := append(os.Environ(),
		"PYTHONPATH="+dir+string(os.PathListSeparator)+runtimeSrc,
		"PYTHONUNBUFFERED=1",
		"LEOFLOW_RETURN_VALUE_PATH="+filepath.Join(dir, "rv.json"),
		"LEOFLOW_TASK_ID=t",
		"LEOFLOW_OPERATOR_ARGS="+string(args),
	)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		for i := 0; i < 600; i++ {
			if _, err := os.Stat(marker + ".started"); err == nil {
				break
			}
			time.Sleep(50 * time.Millisecond)
		}
		cancel()
	}()
	var out bytes.Buffer
	runner := WithStopGrace(NewExecRunner(), 10*time.Second)
	code, err := runner.Run(ctx, []string{py, "-u", "-m", "leoflow_runtime", "--operator", "jobops.Job"}, env, &out, &out)
	if err != nil {
		t.Fatalf("Run: %v\n%s", err, out.String())
	}
	if _, err := os.Stat(marker + ".started"); err != nil {
		t.Fatalf("the operator never started: %s", out.String())
	}
	if _, err := os.Stat(marker + ".cancelled"); err != nil {
		t.Fatalf("on_kill did not run before the task was stopped (exit %d):\n%s", code, out.String())
	}
	if code == 0 || !strings.Contains(out.String(), "SIGTERM") {
		t.Errorf("a stopped task must fail and say why: exit %d\n%s", code, out.String())
	}
}
