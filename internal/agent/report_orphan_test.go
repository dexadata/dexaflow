package agent

import (
	"context"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	agentv1 "github.com/dexadata/dexaflow/proto/agent/v1"
	"google.golang.org/grpc/codes"
)

// orphanRunner is instantRunner with a clock that each backoff advances by
// its delay, and a ParentGone the test flips.
func orphanRunner(t *testing.T, client *fakeClient, gone *bool) *Runner {
	t.Helper()
	now := time.Unix(1_700_000_000, 0)
	tries := 0
	r := &Runner{
		Client:     client,
		Hostname:   "pod-1",
		Version:    "test",
		ParentGone: func() bool { return *gone },
	}
	r.now = func() time.Time { return now }
	r.afterFunc = func(d time.Duration) <-chan time.Time {
		if tries++; tries > 100_000 {
			t.Fatal("report still retrying after 100000 backoffs")
		}
		now = now.Add(d)
		ch := make(chan time.Time, 1)
		ch <- now
		return ch
	}
	return r
}

// TestTerminalReportGivesUpOnceTheParentIsLongGone: on Lite the agent's parent
// is the server. Once it is gone and does not come back (#2630), the terminal
// report stops after orphanedReportBudget instead of retrying until the
// attempt credential's 24 h ceiling.
func TestTerminalReportGivesUpOnceTheParentIsLongGone(t *testing.T) {
	client := &fakeClient{reportFailCode: codes.Unavailable, reportFailTimes: 1 << 30}
	gone := true
	r := orphanRunner(t, client, &gone)
	start := r.clock()

	err := r.report(context.Background(), agentv1.TaskState_TASK_STATE_SUCCESS, 0, "")
	if err == nil || !strings.Contains(err.Error(), "server that started this agent") {
		t.Fatalf("report error = %v, want the orphaned stop", err)
	}
	spent := r.clock().Sub(start)
	if spent < orphanedReportBudget || spent > orphanedReportBudget+2*DefaultHeartbeatInterval {
		t.Errorf("gave up after %s, want about %s", spent, orphanedReportBudget)
	}
}

// TestTerminalReportKeepsRetryingWhileTheParentLives: the bound applies only
// to an orphan. With the server alive (a restart in place, a partition) the
// terminal report keeps its unbounded retry, so a succeeded task is not lost.
func TestTerminalReportKeepsRetryingWhileTheParentLives(t *testing.T) {
	outage := int(3*orphanedReportBudget/DefaultHeartbeatInterval) + 10
	client := &fakeClient{reportFailCode: codes.Unavailable, reportFailTimes: outage}
	gone := false
	r := orphanRunner(t, client, &gone)

	if err := r.report(context.Background(), agentv1.TaskState_TASK_STATE_SUCCESS, 0, ""); err != nil {
		t.Fatalf("report must land once the control plane returns, got %v", err)
	}
	if client.reportAttempts != outage+1 {
		t.Errorf("attempts = %d, want %d", client.reportAttempts, outage+1)
	}
}

// TestOrphanBudgetCountsFromWhenTheParentWentAway: time spent retrying while
// the parent was still there does not count, so a server that exits late in a
// long outage still leaves the agent the whole budget for a restarted one.
func TestOrphanBudgetCountsFromWhenTheParentWentAway(t *testing.T) {
	client := &fakeClient{reportFailCode: codes.Unavailable, reportFailTimes: 1 << 30}
	gone := false
	r := orphanRunner(t, client, &gone)
	var wentAway time.Time
	base := r.afterFunc
	tries := 0
	r.afterFunc = func(d time.Duration) <-chan time.Time {
		tries++
		if tries == 100 {
			gone = true
			wentAway = r.clock()
		}
		return base(d)
	}

	if err := r.report(context.Background(), agentv1.TaskState_TASK_STATE_FAILED, 1, "boom"); err == nil {
		t.Fatal("report must give up once the parent is long gone")
	}
	if spent := r.clock().Sub(wentAway); spent < orphanedReportBudget {
		t.Errorf("gave up %s after the parent left, want at least %s", spent, orphanedReportBudget)
	}
}

// TestParentWatcher: the watcher reads gone once the process's parent is no
// longer the pid the server passed, and stays off when the agent was not
// started by that pid at all (a wrapper in between).
func TestParentWatcher(t *testing.T) {
	ppid := 4242
	getppid := func() int { return ppid }
	gone, ok := parentWatcher(4242, getppid)
	if !ok || gone() {
		t.Fatal("watcher must start and read the parent as present")
	}
	ppid = 1
	if !gone() {
		t.Error("re-parented agent must read its parent as gone")
	}
	if _, ok := parentWatcher(7, func() int { return 4242 }); ok {
		t.Error("an agent whose parent is not the named pid must not watch")
	}
	if _, ok := parentWatcher(0, getppid); ok {
		t.Error("no pid must not watch")
	}
}

// TestParentWatcherFromEnv: the agent binary watches only the pid the server
// named, and only when that pid is really its parent.
func TestParentWatcherFromEnv(t *testing.T) {
	env := map[string]string{}
	getenv := func(k string) string { return env[k] }
	if ParentWatcherFromEnv(getenv) != nil {
		t.Error("no pid named: no watcher")
	}
	env[ParentPIDEnv] = "not-a-pid"
	if ParentWatcherFromEnv(getenv) != nil {
		t.Error("malformed pid: no watcher")
	}
	env[ParentPIDEnv] = strconv.Itoa(os.Getppid())
	gone := ParentWatcherFromEnv(getenv)
	if gone == nil || gone() {
		t.Fatal("the real parent named: watcher reading present")
	}
}
