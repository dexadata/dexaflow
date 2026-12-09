package scheduler

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/domain"
)

func at(s string) time.Time {
	t, err := time.Parse(time.RFC3339, s)
	if err != nil {
		panic(err)
	}
	return t
}

func ptr(t time.Time) *time.Time { return &t }

// hourlyDAG is an hourly DAG with catchup off whose latest run is 09:00 and
// whose slots the scheduler answers for since 08:30.
func hourlyDAG() ScheduledDAG {
	return ScheduledDAG{
		TenantID: "t1", DagID: "hourly", Schedule: "0 * * * *", MaxActiveRuns: 16,
		LastLogical:  ptr(at("2026-12-02T09:00:00Z")),
		TrackedSince: ptr(at("2026-12-02T08:30:00Z")),
	}
}

func TestMissedSlots(t *testing.T) {
	next := at("2026-12-02T13:00:00Z")
	cases := []struct {
		name  string
		edit  func(*ScheduledDAG)
		want  []string
		total int
	}{
		{name: "a gap after the latest run", want: []string{"10:00", "11:00", "12:00"}, total: 3},
		{name: "catchup on backfills instead", edit: func(d *ScheduledDAG) { d.Catchup = true }},
		{name: "a DAG that never ran starts at its latest slot", edit: func(d *ScheduledDAG) { d.LastLogical = nil }},
		{name: "nothing tracked records nothing", edit: func(d *ScheduledDAG) { d.TrackedSince = nil }},
		{
			name: "slots before an unpause or a schedule change are not missed",
			edit: func(d *ScheduledDAG) { d.TrackedSince = ptr(at("2026-12-02T11:00:00Z")) },
			want: []string{"12:00"}, total: 1,
		},
		{
			name: "slots before the start_date are not missed",
			edit: func(d *ScheduledDAG) { d.StartDate = ptr(at("2026-12-02T10:30:00Z")) },
			want: []string{"11:00", "12:00"}, total: 2,
		},
		{
			name: "the slot right after the latest run is not missed",
			edit: func(d *ScheduledDAG) { d.LastLogical = ptr(at("2026-12-02T12:00:00Z")) },
		},
		{name: "an unparseable schedule records nothing", edit: func(d *ScheduledDAG) { d.Schedule = "61 * * *" }},
		{
			name: "an @every schedule steps from the latest run",
			edit: func(d *ScheduledDAG) {
				d.Schedule = "@every 90m"
				d.LastLogical = ptr(at("2026-12-02T08:15:00Z"))
				d.TrackedSince = ptr(at("2026-12-02T09:50:00Z"))
			},
			want: []string{"11:15", "12:45"}, total: 2,
		},
		{
			// Minute 0 in India (UTC+05:30) is minute 30 in UTC.
			name: "the time zone of the schedule",
			edit: func(d *ScheduledDAG) { d.Timezone = "Asia/Kolkata" },
			want: []string{"09:30", "10:30", "11:30", "12:30"}, total: 4,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			d := hourlyDAG()
			if tc.edit != nil {
				tc.edit(&d)
			}
			slots, total := missedSlots(d, next, 10)
			got := make([]string, 0, len(slots))
			for _, s := range slots {
				got = append(got, s.UTC().Format("15:04"))
			}
			if strings.Join(got, ",") != strings.Join(tc.want, ",") || total != tc.total {
				t.Fatalf("missedSlots = %v (%d), want %v (%d)", got, total, tc.want, tc.total)
			}
		})
	}
}

func TestMissedSlotsCapsWhatItRecords(t *testing.T) {
	d := hourlyDAG()
	d.Schedule = "* * * * *"
	slots, total := missedSlots(d, at("2026-12-03T09:00:00Z"), maxMissedRunsPerGap)
	if len(slots) != maxMissedRunsPerGap || total != 24*60-1 {
		t.Fatalf("recorded %d of %d, want %d of %d", len(slots), total, maxMissedRunsPerGap, 24*60-1)
	}
	if !slots[0].Equal(at("2026-12-02T09:01:00Z")) {
		t.Fatalf("first recorded slot %s, want the oldest", slots[0])
	}
	note := missedRunNote(slots, total, at("2026-12-03T09:00:00Z"))
	for _, want := range []string{"1439 slot(s) were skipped", "the first 100 are recorded", "2026-12-03T09:00:00Z", "Clear this run"} {
		if !strings.Contains(note, want) {
			t.Errorf("note %q lacks %q", note, want)
		}
	}
}

func TestMissedSlotsCountIsBounded(t *testing.T) {
	d := hourlyDAG()
	d.Schedule = "* * * * *"
	_, total := missedSlots(d, at("2027-12-02T09:00:00Z"), 1)
	if total != missedSlotsCountLimit {
		t.Fatalf("total %d, want the bound %d", total, missedSlotsCountLimit)
	}
	if note := missedRunNote([]time.Time{at("2026-12-02T09:01:00Z")}, total, at("2027-12-02T09:00:00Z")); !strings.Contains(note, "at least 100000") {
		t.Fatalf("note %q does not say the count is a floor", note)
	}
}

// A tick that finds a gap records it before the latest slot runs, and alerts
// once for the gap (#2631).
func TestStepRecordsSkippedSlotsAsFailedRuns(t *testing.T) {
	now := time.Now().UTC()
	last := now.Add(-4 * time.Hour).Truncate(time.Hour)
	d := hourlyDAG()
	d.LastLogical = &last
	d.TrackedSince = ptr(last.Add(-time.Minute))
	store := newFakeStore()
	store.scheduled = []ScheduledDAG{d}
	store.missedAlerts = &domain.AlertsConfig{OnFailure: []domain.AlertRule{{Type: "slack", Conn: "slack"}}}
	al := &recordingAlerter{ch: make(chan RunState, 8)}
	s := newScheduler(store)
	s.SetAlerter(al)
	if err := s.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(store.missed) != 1 {
		t.Fatalf("CreateMissedRuns calls = %d, want 1", len(store.missed))
	}
	got := store.missed[0]
	latest := now.Truncate(time.Hour)
	if len(got.slots) != 3 || !got.slots[0].Equal(last.Add(time.Hour)) || !got.slots[2].Equal(latest.Add(-time.Hour)) {
		t.Fatalf("missed slots = %v, want the 3 hours between %s and %s", got.slots, last, latest)
	}
	if !strings.Contains(got.note, "catchup off") {
		t.Errorf("note %q does not say why", got.note)
	}
	if len(store.createdLogical) != 1 || !store.createdLogical[0].Equal(latest) {
		t.Fatalf("created = %v, want only the latest slot %s", store.createdLogical, latest)
	}
	select {
	case run := <-al.ch:
		if want := "scheduled__" + latest.Add(-time.Hour).Format(time.RFC3339); run.DisplayRunID != want {
			t.Errorf("alerted run %s, want the latest missed one %s", run.DisplayRunID, want)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("no on-failure alert for the gap")
	}
	select {
	case run := <-al.ch:
		t.Fatalf("a second alert for the same gap: %s", run.DisplayRunID)
	case <-time.After(100 * time.Millisecond):
	}
}

// A gap the store cannot record holds the latest slot back, so the latest run
// does not move past the gap and hide it.
func TestStepHoldsTheLatestSlotWhenTheGapCannotBeRecorded(t *testing.T) {
	last := time.Now().UTC().Add(-4 * time.Hour).Truncate(time.Hour)
	d := hourlyDAG()
	d.LastLogical = &last
	d.TrackedSince = ptr(last)
	store := newFakeStore()
	store.scheduled = []ScheduledDAG{d}
	store.missedErr = errors.New("database is down")
	if err := newScheduler(store).Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(store.createdLogical) != 0 {
		t.Fatalf("created %v while the gap was not recorded", store.createdLogical)
	}
	if _, stored := store.nextRuns[dagRef{"t1", "hourly"}]; stored {
		t.Fatal("the DAG was settled, so the next tick would not retry it")
	}
}

// A paused-then-unpaused DAG: every slot of the pause is before TrackedSince,
// so nothing is recorded and only the latest slot runs.
func TestStepRecordsNothingForSlotsBeforeAnUnpause(t *testing.T) {
	now := time.Now().UTC()
	last := now.Add(-4 * time.Hour).Truncate(time.Hour)
	d := hourlyDAG()
	d.LastLogical = &last
	d.TrackedSince = ptr(now.Add(-time.Second))
	store := newFakeStore()
	store.scheduled = []ScheduledDAG{d}
	if err := newScheduler(store).Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(store.missed) != 0 {
		t.Fatalf("recorded %v for a pause", store.missed)
	}
	if len(store.createdLogical) != 1 {
		t.Fatalf("created %v, want the latest slot", store.createdLogical)
	}
}
