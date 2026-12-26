package agent

import (
	"context"
	"os"
	"syscall"

	agentv1 "github.com/dexadata/dexaflow/proto/agent/v1"
)

// processUsage is what the kernel accounted to a task's process once the
// agent waited for it: its user plus system CPU time and its peak resident
// memory. Both cover the process and the descendants it waited for, and the
// peak is that of the largest single one of them, not their sum (wait4's
// rusage). A descendant that was not waited for, or that left the process
// group, is not counted.
type processUsage struct {
	cpuSeconds      float64
	peakMemoryBytes int64
}

// usageSinkKey carries, in the context handed to CommandRunner.Run, where the
// exec runner puts the usage of the process it ran. A runner that measures
// nothing (a test fake) leaves it empty.
type usageSinkKey struct{}

// withUsageSink returns a context whose runner stores the process usage in
// *dst. dst stays nil when nothing was measured.
func withUsageSink(ctx context.Context, dst **processUsage) context.Context {
	return context.WithValue(ctx, usageSinkKey{}, dst)
}

// recordProcessUsage stores u in the context's sink, if there is one.
func recordProcessUsage(ctx context.Context, u processUsage) {
	if dst, ok := ctx.Value(usageSinkKey{}).(**processUsage); ok && dst != nil {
		*dst = &u
	}
}

// recordProcessState records the usage of a process the exec runner waited
// for. Nothing is recorded when the process never ran or the platform gives
// no rusage.
func recordProcessState(ctx context.Context, ps *os.ProcessState) {
	if ps == nil {
		return
	}
	ru, ok := ps.SysUsage().(*syscall.Rusage)
	if !ok || ru == nil {
		return
	}
	recordProcessUsage(ctx, processUsage{
		cpuSeconds:      ps.UserTime().Seconds() + ps.SystemTime().Seconds(),
		peakMemoryBytes: maxRSSBytes(ru),
	})
}

// withMeasuredUsage returns the metrics the attempt reports: what the process
// wrote, with the CPU time and peak memory the agent measured in place of its
// own, which are used only when the agent measured nothing. nil when there is
// neither.
func withMeasuredUsage(file *agentv1.TaskOutcomeMetrics, u *processUsage) *agentv1.TaskOutcomeMetrics {
	if u == nil {
		return file
	}
	m := &agentv1.TaskOutcomeMetrics{}
	if file != nil {
		m.RowsRead, m.RowsWritten = file.RowsRead, file.RowsWritten
		m.BytesRead, m.BytesWritten = file.BytesRead, file.BytesWritten
	}
	cpu, peak := u.cpuSeconds, u.peakMemoryBytes
	m.CpuSeconds, m.PeakMemoryBytes = &cpu, &peak
	return m
}
