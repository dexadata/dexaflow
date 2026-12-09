package scheduler

import (
	"context"
	"fmt"
	"time"

	"github.com/robfig/cron/v3"

	"github.com/dexadata/dexaflow/internal/domain"
)

// maxMissedRunsPerGap bounds how many skipped slots one gap records as runs
// (#2631). A scheduler down for a day under a schedule of every minute skipped
// 1440 slots; the first ones make the gap plain in the grid, and the note of
// each says how many there were in all, so the rest need no row.
const maxMissedRunsPerGap = 100

// missedSlotsCountLimit bounds the walk that counts the skipped slots beyond
// the ones recorded, so a gap of years under a schedule of every minute costs
// the same as one of a day. A count that reaches it is reported as "at least".
const missedSlotsCountLimit = 100_000

// missedSlots returns the slots of a DAG with catchup off that the scheduler
// skipped before next, the slot it is about to create (#2631): those after the
// DAG's latest run, after the time the scheduler started answering for the
// DAG's slots (TrackedSince) and not before its start_date, oldest first, at
// most limit of them. total counts every such slot, up to
// missedSlotsCountLimit. A DAG with catchup on backfills every slot, and one
// that never ran starts at its latest slot by design, so neither has any.
func missedSlots(d ScheduledDAG, next time.Time, limit int) (slots []time.Time, total int) {
	if d.Catchup || d.LastLogical == nil || d.TrackedSince == nil {
		return nil, 0
	}
	schedule, err := domain.ParseCronIn(d.Schedule, d.Timezone)
	if err != nil {
		return nil, 0
	}
	last := d.LastLogical.UTC()
	since := d.TrackedSince.UTC()
	next = next.UTC()
	cursor, ok := missedSlotsStart(schedule, last, since)
	if !ok {
		return nil, 0
	}
	for total < missedSlotsCountLimit {
		cursor = schedule.Next(cursor)
		if cursor.IsZero() || !cursor.Before(next) {
			break
		}
		if !cursor.After(since) || !cursor.After(last) || (d.StartDate != nil && cursor.Before(*d.StartDate)) {
			continue
		}
		total++
		if len(slots) < limit {
			slots = append(slots, cursor)
		}
	}
	return slots, total
}

// missedSlotsStart is where the walk for skipped slots starts: the latest
// run, or since when that is later. A cron slot sits on the wall clock, so the
// walk may start at since. An @every slot is a step of the interval after the
// latest run, the grid latestEverySlot reads, so the walk starts at the last
// step at or before since rather than walking the steps before it. ok is false
// for an interval that never steps.
func missedSlotsStart(schedule cron.Schedule, last, since time.Time) (cursor time.Time, ok bool) {
	if !since.After(last) {
		return last, true
	}
	if every, isEvery := schedule.(cron.ConstantDelaySchedule); isEvery {
		if every.Delay <= 0 {
			return time.Time{}, false
		}
		gap := since.Sub(last)
		return last.Add(gap - gap%every.Delay), true
	}
	return since, true
}

// missedRunNote is the note a recorded missed run carries: what happened, and
// what to do about it. Every run of one gap carries the same note.
func missedRunNote(slots []time.Time, total int, next time.Time) string {
	count := fmt.Sprintf("%d", total)
	if total >= missedSlotsCountLimit {
		count = fmt.Sprintf("at least %d", total)
	}
	note := fmt.Sprintf("Missed schedule slot: the scheduler did not create this run while its slot was due "+
		"(the scheduler was down or behind, or max_active_runs or a tenant limit held it back). "+
		"The DAG has catchup off, so only the latest due slot, %s, ran. "+
		"%s slot(s) were skipped between %s and %s",
		next.UTC().Format(time.RFC3339), count,
		slots[0].UTC().Format(time.RFC3339), slots[len(slots)-1].UTC().Format(time.RFC3339))
	if total > len(slots) {
		note += fmt.Sprintf("; the first %d are recorded as runs", len(slots))
	}
	return note + ". Clear this run to run its slot now."
}

// recordMissedSlots records the slots a DAG with catchup off skipped before
// next, the first of the due slots, as failed runs, so a skipped slot is a red run in the UI with a note
// rather than a hole in the grid (#2631). Late is acceptable; silently skipped
// is not. It logs a warning, counts each slot in the scheduler metric and
// fires the DAG's on-failure alerts once for the gap, on its latest recorded
// run. ok is false on a store error, which is logged and metered: the caller
// then leaves the slot next for a later tick, since the run of next moving
// the DAG's latest run past the gap would hide it for good.
func (s *Scheduler) recordMissedSlots(ctx context.Context, d ScheduledDAG, due []time.Time) (ok bool) {
	if len(due) == 0 {
		return true
	}
	next := due[0]
	slots, total := missedSlots(d, next, maxMissedRunsPerGap)
	if len(slots) == 0 {
		return true
	}
	runs, err := s.store.CreateMissedRuns(ctx, d.TenantID, d.DagID, slots, missedRunNote(slots, total, next))
	if err != nil {
		s.logger.Error("recording skipped schedule slots as failed runs",
			"tenant", d.TenantID, "dag", d.DagID, "slots", total, "error", err)
		s.record("missed_slot_error")
		return false
	}
	if len(runs) == 0 {
		return true
	}
	for range runs {
		s.record("missed_slot")
	}
	s.logger.Warn("schedule slots were skipped and are recorded as failed runs; the DAG has catchup off, so only the latest due slot runs",
		"tenant", d.TenantID, "dag", d.DagID, "skipped", total, "recorded", len(runs),
		"first", slots[0], "last", slots[len(slots)-1], "running", next)
	// The store returns the runs oldest first: alert on the latest one.
	s.maybeAlertFailure(ctx, domain.DagRunStateFailed, runs[len(runs)-1])
	return true
}
