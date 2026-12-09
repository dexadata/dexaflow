package executor

import (
	"context"
	"errors"
	"testing"
	"time"
)

// clockedHeartbeatStore is a fakeHeartbeatStore that can read the database's
// clock.
type clockedHeartbeatStore struct {
	fakeHeartbeatStore
	dbNow    time.Time
	clockErr error
}

func (s *clockedHeartbeatStore) DatabaseNow(context.Context) (time.Time, error) {
	return s.dbNow, s.clockErr
}

// A scheduler node 120 s ahead of the database (found on the 0.6.0-rc.2
// cluster validation) saw every live heartbeat as older than the 90 s
// threshold and reaped healthy tasks. Heartbeat ages are measured on the
// database's clock, which wrote them.
func TestReapAgentLost_MeasuresOnTheDatabaseClock(t *testing.T) {
	db := time.Date(2026, 12, 3, 15, 55, 0, 0, time.UTC)
	cases := map[string]struct {
		skew      time.Duration
		clockErr  error
		wantFail  []string
		wantSkew  int
		wantError int
	}{
		"leader 120 s ahead reaps only the silent agent":   {skew: 120 * time.Second, wantFail: []string{"silent"}, wantSkew: 1},
		"leader 120 s behind still reaps the silent agent": {skew: -120 * time.Second, wantFail: []string{"silent"}, wantSkew: 1},
		"clocks agree":                     {skew: 0, wantFail: []string{"silent"}},
		"database clock unreadable, local": {skew: 0, clockErr: errors.New("down"), wantFail: []string{"silent"}, wantError: 1},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			store := &clockedHeartbeatStore{
				fakeHeartbeatStore: fakeHeartbeatStore{candidates: []AgentLostCandidate{
					{TaskInstanceID: "live", LastHeartbeat: db.Add(-10 * time.Second)},
					{TaskInstanceID: "silent", LastHeartbeat: db.Add(-5 * time.Minute)},
				}},
				dbNow:    db,
				clockErr: tc.clockErr,
			}
			rec := &capturingRecorder{}
			r := newAgentLostReaper(store, reapTestLogger(), 90*time.Second, rec)
			r.clock = func() time.Time { return db.Add(tc.skew) }

			if err := r.run(context.Background()); err != nil {
				t.Fatalf("run err = %v", err)
			}
			if len(store.failed) != len(tc.wantFail) || (len(store.failed) > 0 && store.failed[0] != tc.wantFail[0]) {
				t.Errorf("failed = %v, want %v", store.failed, tc.wantFail)
			}
			if got := rec.count("agent_lost_clock_skew"); got != tc.wantSkew {
				t.Errorf("agent_lost_clock_skew = %d, want %d", got, tc.wantSkew)
			}
			if got := rec.count("agent_lost_database_clock_error"); got != tc.wantError {
				t.Errorf("agent_lost_database_clock_error = %d, want %d", got, tc.wantError)
			}
		})
	}
}
