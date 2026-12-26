package storage

import (
	"context"
	"fmt"

	"github.com/dexadata/dexaflow/internal/agentrpc"
	"github.com/dexadata/dexaflow/internal/auth"
	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/storage/queries"
)

// RecordOutcomeMetrics keeps what the task's process measured about the
// token's attempt (ADR 0126), for the usage event of the state write that
// follows (migration 076). The write is guarded on the attempt like
// ReportState: a superseded or settled attempt writes nothing and returns
// agentrpc.ErrStaleReport. It implements agentrpc.OutcomeMetricsRecorder.
func (s *ExecutionStore) RecordOutcomeMetrics(ctx context.Context, id auth.AgentIdentity, m domain.TaskOutcomeMetrics) error {
	if err := m.Validate(); err != nil {
		return err
	}
	tid, rid, err := agentAttemptRef(id)
	if err != nil {
		return err
	}
	n, err := s.q.RecordTaskAttemptMetrics(ctx, queries.RecordTaskAttemptMetricsParams{
		RowsRead: m.RowsRead, RowsWritten: m.RowsWritten,
		BytesRead: m.BytesRead, BytesWritten: m.BytesWritten,
		CpuSeconds: m.CPUSeconds, PeakMemoryBytes: m.PeakMemoryBytes,
		DagRunID: rid, TaskID: id.TaskID, TenantID: tid,
		TryNumber: toInt32(id.TryNumber), AttemptEpoch: attemptEpochArg(id),
	})
	if err != nil {
		return fmt.Errorf("recording task outcome metrics: %w", err)
	}
	if n == 0 {
		return agentrpc.ErrStaleReport
	}
	return nil
}
