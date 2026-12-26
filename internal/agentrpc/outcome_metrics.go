package agentrpc

import (
	"context"
	"errors"
	"log/slog"

	"github.com/dexadata/dexaflow/internal/auth"
	"github.com/dexadata/dexaflow/internal/domain"
	agentv1 "github.com/dexadata/dexaflow/proto/agent/v1"
)

// OutcomeMetricsRecorder keeps what a task's process measured about one
// attempt (ADR 0126), keyed by the attempt of the agent's token. It is called
// before the report's state write, so the usage event that write produces
// (ADR 0096) carries the metrics. A write for an attempt that is no longer
// active returns ErrStaleReport. A store that is not one drops the metrics.
type OutcomeMetricsRecorder interface {
	RecordOutcomeMetrics(ctx context.Context, id auth.AgentIdentity, m domain.TaskOutcomeMetrics) error
}

// recordOutcomeMetrics stores the metrics of a report that ends an attempt.
// Metrics never decide an outcome: values no process could have measured are
// dropped whole, and a failure to store them is logged and the report goes
// on to its state write.
func (s *Server) recordOutcomeMetrics(ctx context.Context, id *auth.AgentIdentity, req *agentv1.ReportStateRequest) {
	if req.GetState() == agentv1.TaskState_TASK_STATE_RUNNING {
		return
	}
	m := outcomeMetricsFromProto(req.GetMetrics())
	if m.IsZero() {
		return
	}
	rec, ok := s.store.(OutcomeMetricsRecorder)
	if !ok {
		return
	}
	if err := m.Validate(); err != nil {
		slog.Warn("dropping a task's outcome metrics", append(attemptAttrs(id), "error", err)...)
		return
	}
	if err := rec.RecordOutcomeMetrics(ctx, *id, m); err != nil {
		if errors.Is(err, ErrStaleReport) {
			// The state write that follows gets the same answer and tells the
			// agent to stop; nothing to add here.
			return
		}
		slog.Warn("could not store a task's outcome metrics", append(attemptAttrs(id), "error", err)...)
	}
}

// outcomeMetricsFromProto keeps the fields the agent set and leaves the
// others nil; a nil message is the zero value.
func outcomeMetricsFromProto(p *agentv1.TaskOutcomeMetrics) domain.TaskOutcomeMetrics {
	if p == nil {
		return domain.TaskOutcomeMetrics{}
	}
	return domain.TaskOutcomeMetrics{
		RowsRead: p.RowsRead, RowsWritten: p.RowsWritten,
		BytesRead: p.BytesRead, BytesWritten: p.BytesWritten,
		CPUSeconds: p.CpuSeconds, PeakMemoryBytes: p.PeakMemoryBytes,
	}
}
