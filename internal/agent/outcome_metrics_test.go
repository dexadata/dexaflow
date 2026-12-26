package agent

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	agentv1 "github.com/dexadata/dexaflow/proto/agent/v1"
	"google.golang.org/protobuf/proto"
)

// metricsCmd is a task process that writes the outcome metrics file where
// DEXAFLOW_TASK_METRICS_PATH says (when body is set) and exits with exitCode.
// It records the environment it was given.
type metricsCmd struct {
	t        *testing.T
	body     string
	exitCode int
	env      *[]string
}

func (c metricsCmd) Run(_ context.Context, _, env []string, _, _ io.Writer) (int, error) {
	if c.env != nil {
		*c.env = env
	}
	path, ok := lookupEnv(env, metricsPathEnv)
	if !ok {
		c.t.Errorf("%s not in the task's environment", metricsPathEnv)
		return 1, nil
	}
	if data, err := os.ReadFile(path); err == nil {
		c.t.Errorf("the metrics file of an earlier attempt was not cleared: %q", data)
	}
	if c.body != "" {
		if err := os.WriteFile(path, []byte(c.body), 0o600); err != nil {
			return 1, err
		}
	}
	return c.exitCode, nil
}

// lookupEnv is the value of name in env and whether it is set.
func lookupEnv(env []string, name string) (string, bool) {
	var v string
	var found bool
	for _, kv := range env {
		if val, ok := strings.CutPrefix(kv, name+"="); ok {
			v, found = val, true
		}
	}
	return v, found
}

func metricsRunner(t *testing.T, spec *agentv1.TaskSpec, cmd metricsCmd) (*Runner, *fakeClient) {
	t.Helper()
	dir := t.TempDir()
	client := &fakeClient{spec: spec}
	r := newRunner(client, nil, &recordingSink{})
	r.Cmd = cmd
	r.MetricsPath = filepath.Join(dir, "outcome_metrics.json")
	// A file left by an earlier attempt of a warm worker.
	if err := os.WriteFile(r.MetricsPath, []byte(`{"rows_read": 999}`), 0o600); err != nil {
		t.Fatal(err)
	}
	return r, client
}

func ptr[T any](v T) *T { return &v }

// A task process that measured its work reports it on the success: the agent
// reads the file after the process exits and sends it with the terminal report.
func TestRunnerReportsTheOutcomeMetricsTheTaskWrote(t *testing.T) {
	body := `{"rows_read": 120000000, "rows_written": 0, "bytes_read": 19000000000,
		"bytes_written": 2270000000, "cpu_seconds": 147.25, "peak_memory_bytes": 249561088,
		"a_field_of_a_later_engine": 1}`
	r, client := metricsRunner(t, &agentv1.TaskSpec{Operator: "bash", Entrypoint: "true"},
		metricsCmd{t: t, body: body})

	if err := r.Run(context.Background()); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if got := client.reports[0].GetMetrics(); got != nil {
		t.Errorf("the RUNNING report carries metrics %v; only an ended attempt has them", got)
	}
	last := client.reports[len(client.reports)-1]
	if last.GetState() != agentv1.TaskState_TASK_STATE_SUCCESS {
		t.Fatalf("last report = %v, want SUCCESS", last.GetState())
	}
	want := &agentv1.TaskOutcomeMetrics{
		RowsRead: ptr[int64](120000000), RowsWritten: ptr[int64](0),
		BytesRead: ptr[int64](19000000000), BytesWritten: ptr[int64](2270000000),
		CpuSeconds: ptr(147.25), PeakMemoryBytes: ptr[int64](249561088),
	}
	if !proto.Equal(last.GetMetrics(), want) {
		t.Errorf("metrics = %v, want %v", last.GetMetrics(), want)
	}
	if last.GetMetrics().RowsWritten == nil {
		t.Error("rows_written 0 was reported as not measured; zero rows is a measurement")
	}
}

// A failure carries the metrics too: a load that read half its source and
// then failed still spent that CPU.
func TestRunnerReportsOutcomeMetricsOnAFailure(t *testing.T) {
	r, client := metricsRunner(t, &agentv1.TaskSpec{Operator: "bash", Entrypoint: "false"},
		metricsCmd{t: t, body: `{"rows_read": 7, "cpu_seconds": 0.5}`, exitCode: 3})

	if err := r.Run(context.Background()); err == nil {
		t.Fatal("Run: want a failure")
	}
	last := client.reports[len(client.reports)-1]
	if last.GetState() != agentv1.TaskState_TASK_STATE_FAILED {
		t.Fatalf("last report = %v, want FAILED", last.GetState())
	}
	want := &agentv1.TaskOutcomeMetrics{RowsRead: ptr[int64](7), CpuSeconds: ptr(0.5)}
	if !proto.Equal(last.GetMetrics(), want) {
		t.Errorf("metrics = %v, want %v", last.GetMetrics(), want)
	}
}

// Python and Bash tasks write no file: with a runner that measures nothing
// (the exec runner measures, see process_usage_test.go) their reports carry
// no metrics.
func TestRunnerWithoutAMetricsFileReportsNone(t *testing.T) {
	for _, spec := range []*agentv1.TaskSpec{
		{Operator: "python", Entrypoint: "dag:t"},
		{Operator: "bash", Entrypoint: "echo hi"},
	} {
		t.Run(spec.GetOperator(), func(t *testing.T) {
			r, client := metricsRunner(t, spec, metricsCmd{t: t})
			if spec.GetOperator() == "python" {
				r.ReturnPath = writeReturnValue(t)
			}
			if err := r.Run(context.Background()); err != nil {
				t.Fatalf("Run: %v", err)
			}
			for _, rep := range client.reports {
				if rep.GetMetrics() != nil {
					t.Errorf("%v report carries metrics %v", rep.GetState(), rep.GetMetrics())
				}
			}
		})
	}
}

// A file the agent cannot trust is dropped whole, and the task's own outcome
// stands: metrics never fail or change a task.
func TestRunnerDropsAnInvalidMetricsFile(t *testing.T) {
	big := `{"rows_read": 1, "pad": "` + strings.Repeat("x", maxMetricsFileBytes) + `"}`
	for name, body := range map[string]string{
		"not json":          `rows=5`,
		"negative count":    `{"rows_read": -1, "cpu_seconds": 1}`,
		"negative cpu":      `{"cpu_seconds": -0.1}`,
		"fractional count":  `{"rows_written": 1.5}`,
		"count as a string": `{"bytes_read": "12"}`,
		"cpu as a string":   `{"cpu_seconds": "1"}`,
		"overflowing count": `{"bytes_written": 9223372036854775808}`,
		"not an object":     `[1, 2]`,
		"trailing data":     `{"rows_read": 1} {"rows_read": 2}`,
		"too large":         big,
	} {
		t.Run(name, func(t *testing.T) {
			r, client := metricsRunner(t, &agentv1.TaskSpec{Operator: "bash", Entrypoint: "true"},
				metricsCmd{t: t, body: body})
			if err := r.Run(context.Background()); err != nil {
				t.Fatalf("Run: %v (an invalid metrics file must not fail the task)", err)
			}
			last := client.reports[len(client.reports)-1]
			if last.GetState() != agentv1.TaskState_TASK_STATE_SUCCESS {
				t.Fatalf("last report = %v, want SUCCESS", last.GetState())
			}
			if last.GetMetrics() != nil {
				t.Errorf("metrics = %v, want none from an invalid file", last.GetMetrics())
			}
		})
	}
}

// An empty object measured nothing: no metrics message is sent.
func TestRunnerSendsNoMetricsForAnEmptyObject(t *testing.T) {
	r, client := metricsRunner(t, &agentv1.TaskSpec{Operator: "bash", Entrypoint: "true"},
		metricsCmd{t: t, body: `{}`})
	if err := r.Run(context.Background()); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if got := client.reports[len(client.reports)-1].GetMetrics(); got != nil {
		t.Errorf("metrics = %v, want none", got)
	}
}

// The task process learns its attempt epoch (ADR 0127 item 3: staging is
// scoped by try and epoch), and the epoch 0 of a token minted before epochs
// existed is exported too.
func TestRunnerExportsTheAttemptEpoch(t *testing.T) {
	for _, epoch := range []int64{0, 3} {
		var env []string
		r, _ := metricsRunner(t, &agentv1.TaskSpec{Operator: "bash", Entrypoint: "true", TryNumber: 2, AttemptEpoch: epoch},
			metricsCmd{t: t, env: &env})
		if err := r.Run(context.Background()); err != nil {
			t.Fatalf("Run: %v", err)
		}
		got, ok := lookupEnv(env, attemptEpochEnv)
		if want := map[int64]string{0: "0", 3: "3"}[epoch]; !ok || got != want {
			t.Errorf("epoch %d: %s = %q (set %v), want %q", epoch, attemptEpochEnv, got, ok, want)
		}
	}
}

// Without a configured path the agent exports none and reads none.
func TestRunnerWithoutAMetricsPathExportsNone(t *testing.T) {
	var env []string
	client := &fakeClient{spec: &agentv1.TaskSpec{Operator: "bash", Entrypoint: "true"}}
	r := newRunner(client, nil, &recordingSink{})
	r.Cmd = recordEnvCmd{env: &env}
	if err := r.Run(context.Background()); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if v, ok := lookupEnv(env, metricsPathEnv); ok {
		t.Errorf("%s = %q exported with no path configured", metricsPathEnv, v)
	}
	if got := client.reports[len(client.reports)-1].GetMetrics(); got != nil {
		t.Errorf("metrics = %v, want none", got)
	}
}

type recordEnvCmd struct{ env *[]string }

func (c recordEnvCmd) Run(_ context.Context, _, env []string, _, _ io.Writer) (int, error) {
	*c.env = env
	return 0, nil
}

// A reschedule poke is its own attempt with its own pod, so it carries what
// the process measured too.
func TestRunnerReportsOutcomeMetricsOnAReschedule(t *testing.T) {
	dir := t.TempDir()
	rp := filepath.Join(dir, "reschedule.txt")
	r, client := metricsRunner(t, &agentv1.TaskSpec{Operator: "python", Entrypoint: "dag:t"},
		metricsCmd{t: t, body: `{"cpu_seconds": 0.01}`, exitCode: rescheduleExitCode})
	r.ReschedulePath = rp
	if err := os.WriteFile(rp, []byte("2030-01-02T03:04:05Z"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := r.Run(context.Background()); err != nil {
		t.Fatalf("Run: %v", err)
	}
	last := client.reports[len(client.reports)-1]
	if last.GetState() != agentv1.TaskState_TASK_STATE_UP_FOR_RESCHEDULE {
		t.Fatalf("last report = %v, want UP_FOR_RESCHEDULE", last.GetState())
	}
	if !proto.Equal(last.GetMetrics(), &agentv1.TaskOutcomeMetrics{CpuSeconds: ptr(0.01)}) {
		t.Errorf("metrics = %v", last.GetMetrics())
	}
}

// The size limit is inclusive: a file of exactly maxMetricsFileBytes is read,
// one byte more is not.
func TestReadOutcomeMetricsSizeLimit(t *testing.T) {
	for _, tc := range []struct {
		size int
		ok   bool
	}{{maxMetricsFileBytes, true}, {maxMetricsFileBytes + 1, false}} {
		head := `{"rows_read": 1, "pad": "`
		body := head + strings.Repeat("x", tc.size-len(head)-2) + `"}`
		path := filepath.Join(t.TempDir(), "m.json")
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		m, err := readOutcomeMetrics(path)
		if got := err == nil && m.GetRowsRead() == 1; got != tc.ok {
			t.Errorf("size %d: metrics %v, err %v; want read %v", tc.size, m, err, tc.ok)
		}
	}
}

// Zero CPU seconds is a measurement, kept as such.
func TestParseOutcomeMetricsKeepsZeroCPU(t *testing.T) {
	m, err := parseOutcomeMetrics([]byte(`{"cpu_seconds": 0}`))
	if err != nil || m.CpuSeconds == nil || *m.CpuSeconds != 0 {
		t.Fatalf("metrics %v, err %v; want cpu_seconds 0", m, err)
	}
}

// A warm worker runs many attempts on one Runner: an attempt that fails
// before its process starts must not report the metrics of the attempt
// before it.
func TestRunnerDoesNotCarryMetricsToTheNextAttempt(t *testing.T) {
	r, client := metricsRunner(t, &agentv1.TaskSpec{Operator: "bash", Entrypoint: "true"},
		metricsCmd{t: t, body: `{"rows_read": 5}`})
	if err := r.Run(context.Background()); err != nil {
		t.Fatalf("first attempt: %v", err)
	}
	if client.reports[len(client.reports)-1].GetMetrics() == nil {
		t.Fatal("first attempt reported no metrics")
	}

	client.reports = nil
	client.spec = &agentv1.TaskSpec{Operator: "bash", Entrypoint: "true",
		XcomInputMapping: map[string]*agentv1.XComUpstreams{"x": {TaskIds: []string{"up"}}}}
	client.fetchXComErr = errors.New("permission denied")
	if err := r.runOneAttempt(context.Background()); err == nil {
		t.Fatal("second attempt: want the environment failure")
	}
	last := client.reports[len(client.reports)-1]
	if last.GetState() != agentv1.TaskState_TASK_STATE_FAILED {
		t.Fatalf("second attempt reported %v, want FAILED", last.GetState())
	}
	if last.GetMetrics() != nil {
		t.Errorf("second attempt carries the first attempt's metrics %v", last.GetMetrics())
	}
}
