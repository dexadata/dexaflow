package agent

import (
	"context"
	"io"
	"os/exec"
	"testing"
	"time"

	agentv1 "github.com/dexadata/dexaflow/proto/agent/v1"
	"google.golang.org/protobuf/proto"
)

// The exec runner measures the CPU time and peak memory of the process it
// ran, the descendants it waited for included: dd below is a child of sh and
// allocates its 64 MiB block, and the shell loop spends the CPU.
func TestExecRunnerMeasuresTheProcessAndItsWaitedDescendants(t *testing.T) {
	if _, err := exec.LookPath("dd"); err != nil {
		t.Skip("dd not available")
	}
	for name, r := range map[string]CommandRunner{
		"immediate kill": NewExecRunner(),
		"stop grace":     WithStopGrace(NewExecRunner(), time.Second),
	} {
		t.Run(name, func(t *testing.T) {
			var u *processUsage
			code, err := r.Run(withUsageSink(context.Background(), &u),
				[]string{"sh", "-c", `dd if=/dev/zero of=/dev/null bs=64M count=1 2>/dev/null; i=0; while [ $i -lt 100000 ]; do i=$((i+1)); done`},
				nil, io.Discard, io.Discard)
			if err != nil || code != 0 {
				t.Fatalf("Run = %d, %v", code, err)
			}
			if u == nil {
				t.Fatal("no usage recorded")
			}
			if u.cpuSeconds <= 0 {
				t.Errorf("cpu = %v, want the time the loop spent", u.cpuSeconds)
			}
			if u.peakMemoryBytes < 64<<20 {
				t.Errorf("peak = %d bytes, want at least dd's 64 MiB block", u.peakMemoryBytes)
			}
		})
	}
}

// A process that fails, or that the agent kills, still spent what it spent.
func TestExecRunnerMeasuresAKilledProcess(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	var u *processUsage
	_, _ = NewExecRunner().Run(withUsageSink(ctx, &u), []string{"sh", "-c", "while :; do :; done"}, nil, io.Discard, io.Discard) //nolint:errcheck // the kill is the point
	if u == nil || u.cpuSeconds <= 0 || u.peakMemoryBytes <= 0 {
		t.Fatalf("usage of a killed process = %+v, want what it spent", u)
	}
}

// Without a sink in the context nothing is recorded and nothing breaks.
func TestRecordProcessUsageWithoutASink(t *testing.T) {
	recordProcessUsage(context.Background(), processUsage{cpuSeconds: 1})
	recordProcessState(context.Background(), nil)
}

// measuringCmd is metricsCmd for a runner that measured the process, as the
// exec runner does.
type measuringCmd struct {
	metricsCmd
	usage processUsage
}

func (c measuringCmd) Run(ctx context.Context, argv, env []string, stdout, stderr io.Writer) (int, error) {
	code, err := c.metricsCmd.Run(ctx, argv, env, stdout, stderr)
	recordProcessUsage(ctx, c.usage)
	return code, err
}

// Every task kind reports its CPU time and peak memory, measured by the
// agent: a Python or Bash task that writes no file still has them.
func TestRunnerReportsMeasuredUsageForEveryTask(t *testing.T) {
	for _, spec := range []*agentv1.TaskSpec{
		{Operator: "python", Entrypoint: "dag:t"},
		{Operator: "bash", Entrypoint: "echo hi"},
	} {
		t.Run(spec.GetOperator(), func(t *testing.T) {
			r, client := metricsRunner(t, spec, metricsCmd{})
			r.Cmd = measuringCmd{metricsCmd: metricsCmd{t: t}, usage: processUsage{cpuSeconds: 0.75, peakMemoryBytes: 52 << 20}}
			if spec.GetOperator() == "python" {
				r.ReturnPath = writeReturnValue(t)
			}
			if err := r.Run(context.Background()); err != nil {
				t.Fatalf("Run: %v", err)
			}
			want := &agentv1.TaskOutcomeMetrics{CpuSeconds: ptr(0.75), PeakMemoryBytes: ptr[int64](52 << 20)}
			if got := client.reports[len(client.reports)-1].GetMetrics(); !proto.Equal(got, want) {
				t.Errorf("metrics = %v, want only the measured %v", got, want)
			}
			if got := client.reports[0].GetMetrics(); got != nil {
				t.Errorf("RUNNING carries %v", got)
			}
		})
	}
}

// The agent's measurement wins over the CPU and memory a process wrote; its
// rows and bytes are kept.
func TestRunnerMeasuredUsageWinsOverTheFile(t *testing.T) {
	r, client := metricsRunner(t, &agentv1.TaskSpec{Operator: "bash", Entrypoint: "true"}, metricsCmd{})
	r.Cmd = measuringCmd{
		metricsCmd: metricsCmd{t: t, body: `{"rows_read": 9, "bytes_written": 10, "cpu_seconds": 999, "peak_memory_bytes": 1}`},
		usage:      processUsage{cpuSeconds: 2, peakMemoryBytes: 3 << 20},
	}
	if err := r.Run(context.Background()); err != nil {
		t.Fatalf("Run: %v", err)
	}
	want := &agentv1.TaskOutcomeMetrics{RowsRead: ptr[int64](9), BytesWritten: ptr[int64](10), CpuSeconds: ptr(2.0), PeakMemoryBytes: ptr[int64](3 << 20)}
	if got := client.reports[len(client.reports)-1].GetMetrics(); !proto.Equal(got, want) {
		t.Errorf("metrics = %v, want %v", got, want)
	}
}

// A warm worker reuses the per-attempt paths: the metrics file attempt N
// wrote, here before it was killed, is gone before attempt N+1 starts, so an
// attempt that writes nothing never reports attempt N's numbers.
func TestWarmReuseClearsTheMetricsFileOfAKilledAttempt(t *testing.T) {
	r, client := metricsRunner(t, &agentv1.TaskSpec{Operator: "bash", Entrypoint: "sleep 60"}, metricsCmd{})
	r.Cmd = killedAfterWritingCmd{t: t}
	if err := r.runOneAttempt(context.Background()); err == nil {
		t.Fatal("attempt N: want the kill to fail it")
	}
	if got := client.reports[len(client.reports)-1].GetMetrics(); got.GetRowsRead() != 77 {
		t.Fatalf("attempt N reported %v, want its own rows", got)
	}

	client.reports = nil
	r.Cmd = metricsCmd{t: t} // fails the test if the file is still there
	if err := r.runOneAttempt(context.Background()); err != nil {
		t.Fatalf("attempt N+1: %v", err)
	}
	if got := client.reports[len(client.reports)-1].GetMetrics(); got != nil {
		t.Errorf("attempt N+1 reported %v, which attempt N wrote", got)
	}
}

// killedAfterWritingCmd writes the metrics file and then dies of a signal,
// the way an attempt the agent or the node killed ends.
type killedAfterWritingCmd struct{ t *testing.T }

func (c killedAfterWritingCmd) Run(ctx context.Context, argv, env []string, stdout, stderr io.Writer) (int, error) {
	path, _ := lookupEnv(env, metricsPathEnv)
	return execRunner{}.Run(ctx, []string{"sh", "-c", `printf '{"rows_read": 77}' > "$0"; kill -9 $$`, path}, env, stdout, stderr)
}
