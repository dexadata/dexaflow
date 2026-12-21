package api

import (
	"testing"
	"time"
)

type fakeLocalScheduler struct {
	leading bool
	healthy bool
	last    time.Time
	stalled bool
}

func (f *fakeLocalScheduler) Heartbeat() (bool, time.Time) { return f.healthy, f.last }
func (f *fakeLocalScheduler) IsLeading() bool              { return f.leading }
func (f *fakeLocalScheduler) StalledFor(time.Duration) (bool, time.Time) {
	return f.stalled, f.last
}

type fakeShared struct{ held bool }

func (f *fakeShared) Heartbeat() (bool, time.Time) { return f.held, time.Now() }

func newTestLeaderAware(local *fakeLocalScheduler, shared *fakeShared, clock *time.Time) *leaderAwareHeartbeat {
	h := LeaderAwareHeartbeat(local, shared, LeaderGrace).(*leaderAwareHeartbeat)
	h.now = func() time.Time { return *clock }
	h.lastSeen.Store(clock.UnixNano())
	return h
}

func TestLeaderAwareHeartbeatLeaderAnswersFromItsTick(t *testing.T) {
	clock := time.Unix(1000, 0)
	tick := clock.Add(-time.Second)
	local := &fakeLocalScheduler{leading: true, healthy: false, last: tick}
	h := newTestLeaderAware(local, &fakeShared{held: true}, &clock)
	if ok, last := h.Heartbeat(); ok || !last.Equal(tick) {
		t.Fatalf("a stalled leader reported %v at %v", ok, last)
	}
	local.healthy = true
	if ok, _ := h.Heartbeat(); !ok {
		t.Fatal("a ticking leader reported unhealthy")
	}
}

func TestLeaderAwareHeartbeatFollowerWithALeaderElsewhereIsHealthy(t *testing.T) {
	clock := time.Unix(1000, 0)
	h := newTestLeaderAware(&fakeLocalScheduler{}, &fakeShared{held: true}, &clock)
	clock = clock.Add(10 * time.Minute)
	if ok, last := h.Heartbeat(); !ok || !last.Equal(clock.UTC()) {
		t.Fatalf("follower with a live leader reported %v at %v", ok, last)
	}
}

func TestLeaderAwareHeartbeatNoLeaderGoesUnhealthyAfterTheGrace(t *testing.T) {
	clock := time.Unix(1000, 0)
	start := clock
	shared := &fakeShared{}
	h := newTestLeaderAware(&fakeLocalScheduler{}, shared, &clock)
	clock = clock.Add(LeaderGrace)
	if ok, _ := h.Heartbeat(); !ok {
		t.Fatal("unhealthy inside the startup grace")
	}
	clock = clock.Add(time.Second)
	ok, last := h.Heartbeat()
	if ok {
		t.Fatal("healthy with no leader past the grace")
	}
	if !last.Equal(start.UTC()) {
		t.Fatalf("last heartbeat %v, want the last sighting %v", last, start)
	}
	// A leader shows up again: healthy at once, and the grace restarts.
	shared.held = true
	if ok, _ := h.Heartbeat(); !ok {
		t.Fatal("unhealthy with a leader back")
	}
	shared.held = false
	clock = clock.Add(LeaderGrace / 2)
	if ok, _ := h.Heartbeat(); !ok {
		t.Fatal("a failover inside the grace flashed red")
	}
}

func TestLeaderAwareHeartbeatLosingLeadershipStartsTheGrace(t *testing.T) {
	clock := time.Unix(1000, 0)
	local := &fakeLocalScheduler{leading: true, healthy: true, last: clock}
	h := newTestLeaderAware(local, &fakeShared{}, &clock)
	clock = clock.Add(time.Hour)
	if ok, _ := h.Heartbeat(); !ok {
		t.Fatal("leader unhealthy")
	}
	local.leading = false
	clock = clock.Add(LeaderGrace - time.Second)
	if ok, _ := h.Heartbeat(); !ok {
		t.Fatal("unhealthy right after stepping down")
	}
	clock = clock.Add(2 * time.Second)
	if ok, _ := h.Heartbeat(); ok {
		t.Fatal("healthy with no leader past the grace after stepping down")
	}
}

func TestLeaderAwareHeartbeatForwardsTheLocalStallAndLeadership(t *testing.T) {
	clock := time.Unix(1000, 0)
	local := &fakeLocalScheduler{leading: true, stalled: true, last: clock}
	h := newTestLeaderAware(local, &fakeShared{}, &clock)
	if !h.IsLeading() {
		t.Fatal("leadership not forwarded")
	}
	if stalled, last := h.StalledFor(time.Minute); !stalled || !last.Equal(clock) {
		t.Fatalf("stall not forwarded: %v %v", stalled, last)
	}
}
