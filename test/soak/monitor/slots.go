package main

import (
	"context"
	"fmt"
	"sort"
	"time"
)

// Slot reconciliation: some delay is acceptable, a scheduled run that never
// happens is not. The cadence check counts runs in a rolling window and steps
// aside inside a fault window, so one missing run (a leader handover that lost
// the tick that should have created it) can pass both it and the punctuality
// check. This check lists every instant each soak DAG's schedule was due and
// asks the database for the run of each one, inside fault windows too, because
// that is where a lost run is most likely.
//
// Every soak DAG is catchup=False with max_active_runs=1, so there is exactly
// one way a slot may legitimately have no run: the DAG's previous run was still
// active when the slot came due, and the scheduler moved on to a later slot
// once it finished. That skip is reported (overrun_skips on the sample), not
// counted as a violation, because the scheduler did what the DAG asked. A slot
// with no run and no active run before it is missed_slot, and fails the soak.

// slotJudgeLag is how long after a slot came due the check waits before it
// calls the slot missed (--slot-judge-lag). Lateness has its own check; this
// one only asks whether the run exists, so it waits long enough that a late run
// is not mistaken for a missing one.
const slotJudgeLag = 20 * time.Minute

// slotLookback bounds each reconciliation to the recent past. Slots older than
// this were judged by earlier samples.
const slotLookback = 3 * time.Hour

// slotBootGrace skips the slots due while the harness was still bringing the
// control plane up: a run cannot be created by a scheduler that does not exist
// yet (--slot-boot-grace).
const slotBootGrace = 10 * time.Minute

// slotFinding is one due instant with no scheduled run.
type slotFinding struct {
	DagID string    `json:"dag_id"`
	Due   time.Time `json:"due"`
	// Overrun names the run that was still active when the slot came due, for a
	// skip that max_active_runs=1 explains. Empty for a missed slot.
	Overrun string `json:"overrun_run,omitempty"`
}

// runSpan is what reconciliation needs from a scheduled run.
type runSpan struct {
	RunID   string
	Logical time.Time
	Queued  time.Time
	Ended   time.Time // zero while the run is active
}

// dueSlots returns every instant in [from, to] at which a "*/period * * * *"
// schedule fires (period 60 is "0 * * * *"). A step of `period` minutes is not
// the same thing: */7 fires at :56 and then at :00, four minutes later.
func dueSlots(periodMin int, from, to time.Time) []time.Time {
	if periodMin <= 0 || !from.Before(to) {
		return nil
	}
	var out []time.Time
	t := from.UTC().Truncate(time.Minute)
	if t.Before(from) {
		t = t.Add(time.Minute)
	}
	for ; !t.After(to); t = t.Add(time.Minute) {
		m := t.Minute()
		if (periodMin >= 60 && m == 0) || (periodMin < 60 && m%periodMin == 0) {
			out = append(out, t)
		}
	}
	return out
}

// reconcileSlots compares the due slots of one DAG with its scheduled runs and
// returns the slots that have no run. runs must hold every scheduled run whose
// logical date falls in the window, plus the run just before it if any.
func reconcileSlots(dagID string, slots []time.Time, runs []runSpan) []slotFinding {
	have := make(map[int64]bool, len(runs))
	for _, r := range runs {
		have[r.Logical.UTC().Truncate(time.Minute).Unix()] = true
	}
	sorted := append([]runSpan(nil), runs...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].Logical.Before(sorted[j].Logical) })
	var out []slotFinding
	for _, due := range slots {
		if have[due.Unix()] {
			continue
		}
		f := slotFinding{DagID: dagID, Due: due}
		// The run that was active at `due`, if any: queued at or before it and
		// not yet ended. max_active_runs=1 means at most one.
		for _, r := range sorted {
			if !r.Logical.Before(due) || r.Queued.After(due) {
				continue
			}
			if r.Ended.IsZero() || r.Ended.After(due) {
				f.Overrun = r.RunID
			}
		}
		out = append(out, f)
	}
	return out
}

// slots reconciles every soak DAG over [max(started+grace, now-lookback),
// now-lag] and fills s.SlotFindings. The checker deduplicates across samples.
func (c *collector) slots(ctx context.Context, s *sample, started time.Time) error {
	now := s.At
	from := started.Add(c.o.slotBootGrace)
	if lb := now.Add(-slotLookback); lb.After(from) {
		from = lb
	}
	to := now.Add(-c.o.slotJudgeLag)
	if !from.Before(to) {
		return nil
	}
	const q = `
SELECT r.run_id, r.logical_date, r.queued_at, r.ended_at
FROM dag_runs r JOIN dags d ON d.id = r.dag_id
WHERE d.dag_id = $1 AND r.trigger = 'scheduled'
  AND r.logical_date >= $2 AND r.logical_date <= $3
ORDER BY r.logical_date`
	for dagID, period := range cadenceExpectations {
		// One period of history before the window, so the run that may have
		// overrun into the first slot is in the set.
		rows, err := c.pool.Query(ctx, q, dagID, from.Add(-time.Duration(period)*time.Minute-time.Minute), to)
		if err != nil {
			return fmt.Errorf("slots %s: %w", dagID, err)
		}
		var runs []runSpan
		for rows.Next() {
			var r runSpan
			var ended *time.Time
			if err := rows.Scan(&r.RunID, &r.Logical, &r.Queued, &ended); err != nil {
				rows.Close()
				return fmt.Errorf("slots %s scan: %w", dagID, err)
			}
			if ended != nil {
				r.Ended = *ended
			}
			runs = append(runs, r)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return fmt.Errorf("slots %s: %w", dagID, err)
		}
		s.SlotFindings = append(s.SlotFindings, reconcileSlots(dagID, dueSlots(period, from, to), runs)...)
	}
	sort.Slice(s.SlotFindings, func(i, j int) bool { return s.SlotFindings[i].Due.Before(s.SlotFindings[j].Due) })
	return nil
}

// checkSlots reports each slot once: missed_slot for a slot with no run and no
// active run to explain it, and an overrun skip on the sample otherwise. It
// runs inside fault windows too. A fault may delay a run; it may not lose one.
func (c *checker) checkSlots(s *sample, add addFunc) {
	for _, f := range s.SlotFindings {
		key := f.DagID + "@" + f.Due.UTC().Format(time.RFC3339)
		if c.slotsSeen[key] {
			continue
		}
		c.slotsSeen[key] = true
		if f.Overrun != "" {
			s.OverrunSkips = append(s.OverrunSkips, f)
			c.overrunSkips++
			continue
		}
		add("missed_slot",
			fmt.Sprintf("%s was due at %s and no scheduled run exists for it, and no earlier run was still active to explain the skip; a scheduled run was lost silently",
				f.DagID, f.Due.UTC().Format(time.RFC3339)), 1, 0)
	}
}

// OverrunSkips returns how many slots max_active_runs=1 explained over the run.
func (c *checker) OverrunSkips() int { return c.overrunSkips }
