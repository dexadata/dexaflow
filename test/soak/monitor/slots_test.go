package main

import (
	"testing"
	"time"
)

func mustTime(t *testing.T, s string) time.Time {
	t.Helper()
	v, err := time.Parse(time.RFC3339, s)
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func TestDueSlotsFollowsTheCronMinuteNotAStep(t *testing.T) {
	from := mustTime(t, "2026-12-02T10:50:00Z")
	to := mustTime(t, "2026-12-02T11:10:00Z")
	got := dueSlots(7, from, to)
	want := []string{"10:56", "11:00", "11:07"}
	if len(got) != len(want) {
		t.Fatalf("*/7 between 10:50 and 11:10: got %v, want %v", got, want)
	}
	for i, w := range want {
		if got[i].Format("15:04") != w {
			t.Fatalf("slot %d: got %s, want %s", i, got[i].Format("15:04"), w)
		}
	}
	if n := len(dueSlots(60, from, to)); n != 1 {
		t.Fatalf("hourly between 10:50 and 11:10: got %d slots, want 1 (11:00)", n)
	}
	if n := len(dueSlots(5, from.Add(30*time.Second), from.Add(30*time.Second))); n != 0 {
		t.Fatalf("an empty window has no slots, got %d", n)
	}
}

func TestReconcileSlotsTellsALostRunFromAnOverrun(t *testing.T) {
	at := func(s string) time.Time { return mustTime(t, "2026-12-02T"+s+":00Z") }
	slots := dueSlots(5, at("10:00"), at("10:20"))
	runs := []runSpan{
		{RunID: "r1000", Logical: at("10:00"), Queued: at("10:00"), Ended: at("10:02")},
		// 10:05 has no run and nothing was active: a lost run.
		// 10:10 ran long, past 10:15, so 10:15 is an explained skip.
		{RunID: "r1010", Logical: at("10:10"), Queued: at("10:10"), Ended: at("10:17")},
		{RunID: "r1020", Logical: at("10:20"), Queued: at("10:20")},
	}
	got := reconcileSlots("soak_ingest", slots, runs)
	if len(got) != 2 {
		t.Fatalf("got %d findings, want 2: %+v", len(got), got)
	}
	if !got[0].Due.Equal(at("10:05")) || got[0].Overrun != "" {
		t.Fatalf("10:05 must be a missed slot with no explanation, got %+v", got[0])
	}
	if !got[1].Due.Equal(at("10:15")) || got[1].Overrun != "r1010" {
		t.Fatalf("10:15 must be explained by r1010 still running, got %+v", got[1])
	}
}

func TestCheckSlotsFailsOnlyOnALostRunAndReportsEachSlotOnce(t *testing.T) {
	c := newChecker(options{})
	due := mustTime(t, "2026-12-02T10:05:00Z")
	s := sample{SlotFindings: []slotFinding{
		{DagID: "soak_ingest", Due: due},
		{DagID: "soak_long", Due: due, Overrun: "r1"},
	}}
	var names []string
	add := func(name, _ string, _, _ float64) { names = append(names, name) }
	c.checkSlots(&s, add)
	if len(names) != 1 || names[0] != "missed_slot" {
		t.Fatalf("want exactly one missed_slot, got %v", names)
	}
	if len(s.OverrunSkips) != 1 || c.OverrunSkips() != 1 {
		t.Fatalf("the overrun skip must be recorded once on the sample, got %d / %d", len(s.OverrunSkips), c.OverrunSkips())
	}
	s2 := sample{SlotFindings: s.SlotFindings}
	names = nil
	c.checkSlots(&s2, add)
	if len(names) != 0 || len(s2.OverrunSkips) != 0 {
		t.Fatalf("a slot already judged must not be reported again, got %v and %d skips", names, len(s2.OverrunSkips))
	}
}

func TestMissedSlotFiresInsideAFaultWindow(t *testing.T) {
	c := newChecker(options{})
	s := sample{
		At: mustTime(t, "2026-12-02T10:30:00Z"), APIReachable: false,
		SlotFindings: []slotFinding{{DagID: "soak_chain", Due: mustTime(t, "2026-12-02T10:03:00Z")}},
	}
	ws := []faultWindow{{Kind: "restart", Start: s.At.Add(-time.Minute), End: s.At.Add(time.Minute)}}
	vs := c.CheckInWindows(&s, ws)
	found := false
	for _, v := range vs {
		if v.Check == "missed_slot" {
			found = true
		}
	}
	if !found {
		t.Fatalf("a run lost during a fault, with the API down, must still be missed_slot; got %+v", vs)
	}
}
