package serverapp

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"
)

type fakeLapser struct {
	calls int
	done  []bool
}

func (f *fakeLapser) Lapse(context.Context) (bool, error) {
	f.calls++
	d := true
	if len(f.done) > 0 {
		d, f.done = f.done[0], f.done[1:]
	}
	return d, nil
}

// A leader in incremental_tick off clears the feed once per leadership, and
// again only while the last pass left rows: a steady off costs nothing.
func TestPlanFeedJanitorRunsOncePerLeadershipInOff(t *testing.T) {
	l := &fakeLapser{done: []bool{false, true}}
	since := time.Unix(100, 0)
	j := newPlanFeedJanitor(l, func() time.Time { return since }, slog.New(slog.NewTextHandler(io.Discard, nil)))
	for range 4 {
		j.cycle(context.Background())
	}
	if l.calls != 2 {
		t.Fatalf("lapse passes = %d in one leadership, want 2 (the first left rows)", l.calls)
	}
	since = time.Unix(200, 0)
	j.cycle(context.Background())
	j.cycle(context.Background())
	if l.calls != 3 {
		t.Errorf("lapse passes = %d after a new leadership, want 3", l.calls)
	}
}
