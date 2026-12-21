package api

import (
	"sync/atomic"
	"time"
)

// LocalScheduler is the in-process scheduler as the monitor sees it: its own
// tick heartbeat, whether it leads, and its stall report for the liveness
// check.
type LocalScheduler interface {
	Heartbeater
	IsLeading() bool
	StalledFor(limit time.Duration) (bool, time.Time)
}

// LeaderGrace is how long a replica that does not lead keeps reporting the
// scheduler healthy after it last saw a leader, here or through the shared
// lock, so a normal failover (followers retry every few seconds) does not
// flash red. A process that just started counts its start as a sighting.
const LeaderGrace = 30 * time.Second

// leaderAwareHeartbeat answers for the scheduler on a replica that runs one
// (#2770). The leader answers from its own tick, which also catches a stalled
// loop. A follower asks shared whether any live session holds the leadership
// lock, as the split api role does, instead of reporting healthy on its own
// say: an install where no replica leads schedules nothing.
type leaderAwareHeartbeat struct {
	local    LocalScheduler
	shared   Heartbeater
	grace    time.Duration
	now      func() time.Time
	lastSeen atomic.Int64
}

// LeaderAwareHeartbeat wraps the in-process scheduler with shared, the
// cross-process leadership probe, for the monitor and the liveness check.
func LeaderAwareHeartbeat(local LocalScheduler, shared Heartbeater, grace time.Duration) LocalScheduler {
	h := &leaderAwareHeartbeat{local: local, shared: shared, grace: grace, now: time.Now}
	h.lastSeen.Store(h.now().UnixNano())
	return h
}

// Heartbeat implements Heartbeater.
func (h *leaderAwareHeartbeat) Heartbeat() (bool, time.Time) {
	now := h.now()
	if h.local.IsLeading() {
		h.lastSeen.Store(now.UnixNano())
		return h.local.Heartbeat()
	}
	if ok, _ := h.shared.Heartbeat(); ok {
		h.lastSeen.Store(now.UnixNano())
		return true, now.UTC()
	}
	last := time.Unix(0, h.lastSeen.Load()).UTC()
	return now.Sub(last) <= h.grace, last
}

// IsLeading implements LocalScheduler.
func (h *leaderAwareHeartbeat) IsLeading() bool { return h.local.IsLeading() }

// StalledFor implements LocalScheduler: only the local loop can stall here.
func (h *leaderAwareHeartbeat) StalledFor(limit time.Duration) (bool, time.Time) {
	return h.local.StalledFor(limit)
}
