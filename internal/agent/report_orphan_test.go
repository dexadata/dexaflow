package agent

import (
	"context"
	"net"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	agentv1 "github.com/dexadata/dexaflow/proto/agent/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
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
		tries++
		if tries > 100_000 {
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
	if err == nil || !strings.Contains(err.Error(), "no server has answered") {
		t.Fatalf("report error = %v, want the orphaned stop", err)
	}
	spent := r.clock().Sub(start)
	if spent < orphanedReportBudget || spent > orphanedReportBudget+2*reportRetryMaxDelay {
		t.Errorf("gave up after %s, want about %s", spent, orphanedReportBudget)
	}
}

// TestTerminalReportKeepsRetryingWhileTheParentLives: the bound applies only
// to an orphan. With the server alive (a restart in place, a partition) the
// terminal report keeps its unbounded retry, so a succeeded task is not lost.
func TestTerminalReportKeepsRetryingWhileTheParentLives(t *testing.T) {
	outage := int(3*orphanedReportBudget/reportRetryMaxDelay) + 10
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

// flakyReportServer answers ReportState with Unavailable for the first failN
// calls (a restarted Lite whose database is paused), then ok.
type flakyReportServer struct {
	agentv1.UnimplementedAgentServiceServer
	failN int32
	calls atomic.Int32
}

func (s *flakyReportServer) ReportState(context.Context, *agentv1.ReportStateRequest) (*agentv1.ReportStateResponse, error) {
	if s.calls.Add(1) <= s.failN {
		return nil, status.Error(codes.Unavailable, "store unavailable")
	}
	return &agentv1.ReportStateResponse{Acknowledged: true}, nil
}

// realOrphanRunner is orphanRunner over the production Dial to addr.
func realOrphanRunner(t *testing.T, addr string) *Runner {
	t.Helper()
	client, conn, _, err := Dial(addr, "token", true, "")
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	gone := true
	r := orphanRunner(t, nil, &gone)
	r.Client = client
	return r
}

// TestOrphanKeepsRetryingWhileAServerAnswers: the parent is gone, but a
// restarted server is up and answering Unavailable for longer than the
// budget. An answer is not silence, so the report keeps retrying and lands.
func TestOrphanKeepsRetryingWhileAServerAnswers(t *testing.T) {
	srv := &flakyReportServer{failN: int32(3*orphanedReportBudget/reportRetryMaxDelay) + 5}
	gs := grpc.NewServer()
	agentv1.RegisterAgentServiceServer(gs, srv)
	var lc net.ListenConfig
	lis, err := lc.Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = gs.Serve(lis) }()
	t.Cleanup(gs.Stop)
	r := realOrphanRunner(t, lis.Addr().String())

	if err := r.report(context.Background(), agentv1.TaskState_TASK_STATE_SUCCESS, 0, ""); err != nil {
		t.Fatalf("report must land while a server answers, got %v", err)
	}
	if got, want := srv.calls.Load(), srv.failN+1; got != want {
		t.Errorf("calls = %d, want %d", got, want)
	}
}

// TestOrphanGivesUpWhenNothingListens: the parent is gone and nothing listens
// at the address, the soak's case. The report stops after the budget.
func TestOrphanGivesUpWhenNothingListens(t *testing.T) {
	var lc net.ListenConfig
	lis, err := lc.Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := lis.Addr().String()
	_ = lis.Close()
	r := realOrphanRunner(t, addr)
	start := r.clock()

	err = r.report(context.Background(), agentv1.TaskState_TASK_STATE_FAILED, 1, "boom")
	if err == nil || !strings.Contains(err.Error(), "no server has answered") {
		t.Fatalf("report error = %v, want the orphaned stop", err)
	}
	if spent := r.clock().Sub(start); spent < orphanedReportBudget {
		t.Errorf("gave up after %s, want at least %s", spent, orphanedReportBudget)
	}
}

// TestOrphanBoundsTheRunningReport: on Lite the RUNNING pre-flight report has
// no pod deadline behind it, and no user code has run yet, so it stops too.
func TestOrphanBoundsTheRunningReport(t *testing.T) {
	client := &fakeClient{reportFailCode: codes.Unavailable, reportFailTimes: 1 << 30}
	gone := true
	r := orphanRunner(t, client, &gone)

	err := r.report(context.Background(), agentv1.TaskState_TASK_STATE_RUNNING, 0, "")
	if err == nil || !strings.Contains(err.Error(), "no server has answered") {
		t.Fatalf("RUNNING report error = %v, want the orphaned stop", err)
	}
}
