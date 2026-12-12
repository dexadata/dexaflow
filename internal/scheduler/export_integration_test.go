//go:build integration

package scheduler

import "time"

// TryLeadership and WatchLeadership let the external integration tests drive
// the campaign attempt and the leadership watchdog against a real session.
// Those tests open the leader pool through internal/storage, which imports
// this package, so they cannot live in it.
var (
	TryLeadership   = tryLeadership
	WatchLeadership = watchLeadership
)

// SetClock replaces the tick's wall clock, so an external integration test
// can move a schedule slot into an outage without waiting for it.
func SetClock(s *Scheduler, clock func() time.Time) { s.clock = clock }
