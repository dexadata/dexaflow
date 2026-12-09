package agent

import (
	"context"
	"strings"
	"testing"
	"time"

	agentv1 "github.com/dexadata/dexaflow/proto/agent/v1"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestClockOffsetTakesTheServerReadingHalfwayThroughTheCall(t *testing.T) {
	sent := time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)
	received := sent.Add(2 * time.Second)
	// The server read 12:00:01 halfway through; this node read 12:02:01 then.
	server := timestamppb.New(sent.Add(time.Second - 2*time.Minute))
	if got := clockOffset(sent, received, server); got != 2*time.Minute {
		t.Errorf("clockOffset = %v, want 2m (the node runs ahead)", got)
	}
	if got := clockOffset(sent, received, nil); got != 0 {
		t.Errorf("clockOffset with no server time = %v, want 0", got)
	}
	if got := clockOffset(sent, received, &timestamppb.Timestamp{}); got != 0 {
		t.Errorf("clockOffset with a zero server time = %v, want 0", got)
	}
}

func TestOnNodeClockMovesTheTimeByTheOffset(t *testing.T) {
	const first = "2026-12-09T12:00:00Z"
	cases := []struct {
		name   string
		v      string
		offset time.Duration
		want   string
	}{
		{"node ahead", first, 2 * time.Minute, "2026-12-09T12:02:00Z"},
		{"node behind", first, -90 * time.Second, "2026-12-09T11:58:30Z"},
		{"under a second", first, 400 * time.Millisecond, first},
		{"no offset", first, 0, first},
		{"unparseable", "not a time", time.Hour, "not a time"},
	}
	for _, c := range cases {
		if got := onNodeClock(c.v, c.offset); got != c.want {
			t.Errorf("%s: onNodeClock(%q, %v) = %q, want %q", c.name, c.v, c.offset, got, c.want)
		}
	}
}

// A reschedule sensor re-dispatched onto a node whose clock runs two minutes
// ahead measures its run duration from a first reschedule time on that node's
// clock, so the skew is not added to it (#2649).
func TestRunnerDeliversTheFirstRescheduleTimeOnTheNodeClock(t *testing.T) {
	const first = "2026-12-09T12:00:00Z"
	client := &fakeClient{
		spec: &agentv1.TaskSpec{
			Operator: "python", Entrypoint: "dag:wait", FirstRescheduleAt: first,
		},
		// The control plane answers Register two minutes behind this node.
		serverTime: timestamppb.New(time.Now().Add(-2 * time.Minute)),
	}
	cmd := &fakeCmd{}
	r := newRunner(client, cmd, &recordingSink{})
	if err := r.Run(context.Background()); err != nil {
		t.Fatalf("Run: %v", err)
	}
	var got string
	for _, kv := range cmd.env {
		if v, ok := strings.CutPrefix(kv, "LEOFLOW_FIRST_RESCHEDULE_AT="); ok {
			got = v
		}
	}
	at, err := time.Parse(time.RFC3339, got)
	if err != nil {
		t.Fatalf("LEOFLOW_FIRST_RESCHEDULE_AT = %q: %v", got, err)
	}
	firstAt, _ := time.Parse(time.RFC3339, first)
	if shift := at.Sub(firstAt); shift < 2*time.Minute-2*time.Second || shift > 2*time.Minute+2*time.Second {
		t.Errorf("first reschedule time moved by %v, want about 2m onto the node clock", shift)
	}
}

// Without a server time (an older control plane) the time passes unchanged.
func TestRunnerKeepsTheFirstRescheduleTimeWithoutAServerTime(t *testing.T) {
	const first = "2026-12-09T12:00:00Z"
	client := &fakeClient{spec: &agentv1.TaskSpec{
		Operator: "python", Entrypoint: "dag:wait", FirstRescheduleAt: first,
	}}
	cmd := &fakeCmd{}
	if err := newRunner(client, cmd, &recordingSink{}).Run(context.Background()); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if !strings.Contains(strings.Join(cmd.env, "\n"), "LEOFLOW_FIRST_RESCHEDULE_AT="+first) {
		t.Errorf("env lacks the unchanged first reschedule time: %v", cmd.env)
	}
}
