package storage

import (
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/jackc/pgx/v5/pgtype"

	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/scheduler"
	"github.com/dexadata/dexaflow/internal/storage/queries"
)

// CreateMissedRuns records the slots of the DAG dagID that the scheduler
// skipped as failed runs carrying note (#2631). They are inserted as they
// end, so they never start and the tenant's daily run limit does not count
// them. A slot whose run exists is left as it is. It returns the runs it
// created, oldest first, each with the on-failure alert rules of the version
// it was recorded against.
func (s *SchedulerStore) CreateMissedRuns(ctx context.Context, tenantID, dagID string, slots []time.Time, note string) ([]scheduler.RunState, error) {
	tid, err := parseUUID(tenantID)
	if err != nil {
		return nil, fmt.Errorf("missed run tenant id %q: %w", tenantID, err)
	}
	runIDs := make([]string, len(slots))
	stamps := make([]pgtype.Timestamptz, len(slots))
	for i, slot := range slots {
		runIDs[i] = "scheduled__" + slot.UTC().Format(time.RFC3339)
		stamps[i] = pgtype.Timestamptz{Time: slot, Valid: true}
	}
	rows, err := s.q.CreateMissedScheduledRuns(ctx, queries.CreateMissedScheduledRunsParams{
		Note: note, RunIds: runIDs, Slots: stamps, TenantID: tid, DagID: dagID,
	})
	if err != nil {
		return nil, fmt.Errorf("recording missed runs: %w", err)
	}
	slices.SortFunc(rows, func(a, b queries.CreateMissedScheduledRunsRow) int {
		return a.LogicalDate.Time.Compare(b.LogicalDate.Time)
	})
	out := make([]scheduler.RunState, 0, len(rows))
	for _, r := range rows {
		run := scheduler.RunState{
			RunID:        uuidToString(r.ID),
			DisplayRunID: r.RunID,
			LogicalDate:  rfc3339OrEmpty(r.LogicalDate),
			DagID:        dagID,
			DagVersionID: uuidToString(r.DagVersionID),
			TenantID:     tenantID,
			State:        domain.DagRunStateFailed,
		}
		// The alert rules only: a spec that cannot be read leaves the run
		// recorded, without its alert.
		if _, spec, err := s.specs.get(ctx, s.q, r.DagVersionID); err == nil {
			run.Alerts = spec.Alerts
		}
		out = append(out, run)
	}
	return out, nil
}
