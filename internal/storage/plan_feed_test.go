package storage

import (
	"testing"
	"time"
)

func TestParseFeedSnapshot(t *testing.T) {
	cases := map[string]FeedSnapshot{
		"10:20:":         {Xmin: 10, Xmax: 20},
		"10:20:10,15,18": {Xmin: 10, Xmax: 20, Xip: []uint64{10, 15, 18}},
	}
	for in, want := range cases {
		got, err := ParseFeedSnapshot(in)
		if err != nil {
			t.Fatalf("ParseFeedSnapshot(%q): %v", in, err)
		}
		if got.Xmin != want.Xmin || got.Xmax != want.Xmax || len(got.Xip) != len(want.Xip) {
			t.Fatalf("ParseFeedSnapshot(%q) = %+v, want %+v", in, got, want)
		}
		for i := range want.Xip {
			if got.Xip[i] != want.Xip[i] {
				t.Fatalf("ParseFeedSnapshot(%q) = %+v, want %+v", in, got, want)
			}
		}
		if back := got.String(); back != in {
			t.Errorf("String() = %q, want %q", back, in)
		}
	}
	for _, bad := range []string{"", "1:2", "a:2:", "1:b:", "1:2:x", "3:2:"} {
		if _, err := ParseFeedSnapshot(bad); err == nil {
			t.Errorf("ParseFeedSnapshot(%q) accepted a malformed snapshot", bad)
		}
	}
}

// The xid counter going backwards is the failover signal (ADR 0115 section
// 2): promoting an asynchronous replica can lose the last commits.
func TestFeedWatermarkDetectsTheCounterGoingBack(t *testing.T) {
	now := time.Unix(1000, 0)
	var w FeedWatermark
	if w.Advance(FeedSnapshot{Xmin: 10, Xmax: 20}, now) {
		t.Fatal("the first snapshot is not a failover")
	}
	if w.Advance(FeedSnapshot{Xmin: 12, Xmax: 25}, now) {
		t.Fatal("a counter moving forward is not a failover")
	}
	if !w.Advance(FeedSnapshot{Xmin: 11, Xmax: 24}, now) {
		t.Fatal("xmax going backwards must report a failover")
	}
	if got := w.Snapshot().Xmax; got != 24 {
		t.Errorf("after a failover the watermark is %d, want the new snapshot's 24", got)
	}
}

// The xmin age is how long the watermark's xmin has not moved: a stuck
// transaction holds it, and the alert reads it.
func TestFeedWatermarkXminAge(t *testing.T) {
	t0 := time.Unix(1000, 0)
	var w FeedWatermark
	if got := w.XminAge(t0); got != 0 {
		t.Fatalf("age before any snapshot = %v, want 0", got)
	}
	w.Advance(FeedSnapshot{Xmin: 10, Xmax: 20}, t0)
	w.Advance(FeedSnapshot{Xmin: 10, Xmax: 30}, t0.Add(time.Minute))
	if got := w.XminAge(t0.Add(2 * time.Minute)); got != 2*time.Minute {
		t.Errorf("age of an xmin held for two minutes = %v", got)
	}
	w.Advance(FeedSnapshot{Xmin: 25, Xmax: 31}, t0.Add(3*time.Minute))
	if got := w.XminAge(t0.Add(3 * time.Minute)); got != 0 {
		t.Errorf("age right after xmin moved = %v, want 0", got)
	}
}
