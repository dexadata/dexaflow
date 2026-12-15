package agent

import (
	"context"
	"io"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	agentv1 "github.com/dexadata/dexaflow/proto/agent/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func heldRef(epoch int64) *agentv1.AttemptRef {
	return &agentv1.AttemptRef{DagRunId: "run", TaskId: "t", TryNumber: 1, AttemptEpoch: epoch}
}

func heldSuccess(epoch int64) *agentv1.PendingOutcome {
	return &agentv1.PendingOutcome{Attempt: heldRef(epoch), State: agentv1.TaskState_TASK_STATE_SUCCESS}
}

func ackOf(epoch int64, kind agentv1.OutcomeAckKind) []*agentv1.OutcomeAck {
	return []*agentv1.OutcomeAck{{Attempt: heldRef(epoch), Kind: kind}}
}

// TestOutcomeHoldDropsOnAnAcknowledgement: APPLIED and DROPPED drop the
// outcome; NOT_SETTLED keeps it.
func TestOutcomeHoldDropsOnAnAcknowledgement(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	h := newOutcomeHold(0)
	h.keep(heldSuccess(1), now)
	h.keep(heldSuccess(2), now)
	h.acknowledge(ackOf(1, agentv1.OutcomeAckKind_OUTCOME_ACK_KIND_APPLIED), now)
	h.acknowledge(ackOf(2, agentv1.OutcomeAckKind_OUTCOME_ACK_KIND_NOT_SETTLED), now)
	if p := h.pending(); len(p) != 1 || p[0].GetAttempt().GetAttemptEpoch() != 2 {
		t.Fatalf("pending = %v, want only epoch 2", p)
	}
	h.acknowledge(ackOf(2, agentv1.OutcomeAckKind_OUTCOME_ACK_KIND_DROPPED), now)
	if h.holding() {
		t.Fatal("a dropped outcome is no longer held")
	}
}

// TestOutcomeHoldRelativeClock: the relative clock starts at the first
// heartbeat carrying the outcome on a stream a leader accepted, not at the
// keep, and a not-settled notice restarts it.
func TestOutcomeHoldRelativeClock(t *testing.T) {
	t0 := time.Unix(1_700_000_000, 0)
	h := newOutcomeHold(0)
	h.keep(heldSuccess(1), t0)
	h.expire(t0.Add(holdRelativeWait + time.Minute))
	if !h.holding() {
		t.Fatal("the relative clock must not start at the keep")
	}
	carried := t0.Add(holdRelativeWait + time.Minute)
	h.carried(carried)
	h.acknowledge(ackOf(1, agentv1.OutcomeAckKind_OUTCOME_ACK_KIND_NOT_SETTLED), carried.Add(time.Minute))
	h.expire(carried.Add(holdRelativeWait + 30*time.Second))
	if !h.holding() {
		t.Fatal("a not-settled notice must restart the relative clock")
	}
	h.expire(carried.Add(time.Minute + holdRelativeWait + time.Second))
	if h.holding() {
		t.Fatal("the outcome must drop once the relative clock ran out")
	}
}

// TestOutcomeHoldAbsoluteCap: the absolute cap is measured from the keep and
// is the worker's MaxLifetime, never less than the mass-silence valve plus
// the relative wait.
func TestOutcomeHoldAbsoluteCap(t *testing.T) {
	if c := newOutcomeHold(time.Minute).absCap; c != massSilenceValve+holdRelativeWait {
		t.Fatalf("cap with a short MaxLifetime = %v, want %v", c, massSilenceValve+holdRelativeWait)
	}
	if c := newOutcomeHold(time.Hour).absCap; c != time.Hour {
		t.Fatalf("cap with a long MaxLifetime = %v, want 1h", c)
	}
	t0 := time.Unix(1_700_000_000, 0)
	h := newOutcomeHold(0)
	h.keep(heldSuccess(1), t0)
	for at := t0; at.Before(t0.Add(h.absCap)); at = at.Add(time.Minute) {
		h.carried(at)
		h.acknowledge(ackOf(1, agentv1.OutcomeAckKind_OUTCOME_ACK_KIND_NOT_SETTLED), at)
	}
	h.expire(t0.Add(h.absCap + time.Second))
	if h.holding() {
		t.Fatal("the absolute cap must drop an outcome however often it is not settled")
	}
}

// TestOutcomeHoldCaps: the hold is full at 16 outcomes or 64 KiB, and a
// failure reason is cut to 4 KiB.
func TestOutcomeHoldCaps(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	h := newOutcomeHold(0)
	for i := range maxHeldOutcomes {
		if h.full() {
			t.Fatalf("full after %d outcomes", i)
		}
		h.keep(heldSuccess(int64(i)), now)
	}
	if !h.full() {
		t.Fatal("16 outcomes must fill the hold")
	}
	big := newOutcomeHold(0)
	big.limit = 100 // the byte cap alone
	for i := range maxHeldOutcomes {
		o := heldSuccess(int64(i))
		o.State = agentv1.TaskState_TASK_STATE_FAILED
		o.ErrorMessage = strings.Repeat("x", 10_000)
		big.keep(o, now)
		if got := len(big.pending()[i].GetErrorMessage()); got != maxHeldReasonBytes {
			t.Fatalf("reason kept at %d bytes, want %d", got, maxHeldReasonBytes)
		}
	}
	if !big.full() {
		t.Fatal("64 KiB of outcomes must fill the hold")
	}
}

// holdStream is an assignment stream the test drives: Recv returns what the
// test pushes, and every Send is recorded under a lock.
type holdStream struct {
	ctx    context.Context
	recv   chan recvResult
	mu     sync.Mutex
	sent   []*agentv1.WorkerMessage
	header metadata.MD
}

type recvResult struct {
	a   *agentv1.WorkAssignment
	err error
}

func newHoldStream() *holdStream {
	return &holdStream{ctx: context.Background(), recv: make(chan recvResult, 16),
		header: metadata.Pairs(warmRegisteredHeader, "true")}
}

func (s *holdStream) Send(m *agentv1.WorkerMessage) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sent = append(s.sent, m)
	return nil
}

func (s *holdStream) Recv() (*agentv1.WorkAssignment, error) {
	r := <-s.recv
	return r.a, r.err
}

func (s *holdStream) messages() []*agentv1.WorkerMessage {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]*agentv1.WorkerMessage(nil), s.sent...)
}

func (s *holdStream) Header() (metadata.MD, error) { return s.header, nil }
func (s *holdStream) Trailer() metadata.MD         { return nil }
func (s *holdStream) CloseSend() error             { return nil }
func (s *holdStream) Context() context.Context     { return s.ctx }
func (s *holdStream) SendMsg(any) error            { return nil }
func (s *holdStream) RecvMsg(any) error            { return nil }

// holdClient hands out the streams in order.
type holdClient struct {
	*fakeClient
	mu      sync.Mutex
	streams []*holdStream
	calls   int
}

func (c *holdClient) AwaitAssignment(context.Context, ...grpc.CallOption) (grpc.BidiStreamingClient[agentv1.WorkerMessage, agentv1.WorkAssignment], error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	s := c.streams[c.calls]
	c.calls++
	return s, nil
}

func (c *holdClient) opened() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.calls
}

func holdAssignment() *agentv1.WorkAssignment {
	return &agentv1.WorkAssignment{AssignmentId: "asg", AttemptToken: "tok", DagRunId: "run", TaskId: "t", TryNumber: 1, AttemptEpoch: 2}
}

func ackMessage(kind agentv1.OutcomeAckKind) *agentv1.WorkAssignment {
	return &agentv1.WorkAssignment{OutcomeAcks: ackOf(2, kind)}
}

// holdWorker is a warm worker whose SUCCESS reports never land, over streams.
func holdWorker(t *testing.T, streams ...*holdStream) (*WarmRunner, *holdClient) {
	t.Helper()
	client := &holdClient{streams: streams, fakeClient: &fakeClient{
		spec:            holdSpec(),
		failReportState: agentv1.TaskState_TASK_STATE_SUCCESS, failReportCode: codes.PermissionDenied,
	}}
	w := &WarmRunner{
		StreamClient: client, WorkClient: client, AttemptTokens: NewTokenSource("bootstrap"),
		Cmd: &fakeCmd{}, Hostname: "w", Version: "t", ScratchDir: filepath.Join(t.TempDir(), "scratch"),
		PodName: "warm-pod-1", StreamHeartbeat: 5 * time.Millisecond,
		ReconnectBackoff: time.Microsecond, ReconnectMaxBackoff: time.Millisecond, MaxReconnects: 1,
		Redial: func() (agentv1.AgentServiceClient, *TokenSource, io.Closer, error) {
			return client, nil, noopCloser{}, nil
		},
		harden: func() error { return nil }, sweepProcs: func() error { return nil },
	}
	return w, client
}

// runAsync runs w and returns the channel its result arrives on.
func runAsync(w *WarmRunner) <-chan error {
	done := make(chan error, 1)
	go func() { done <- w.Run(context.Background(), "dagver-1") }()
	return done
}

// waitFor polls cond for up to two seconds.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

// carriesOutcome reports whether a register message of s carries the
// attempt's held outcome.
func carriesOutcome(s *holdStream) bool {
	for _, m := range s.messages() {
		for _, p := range m.GetRegister().GetPendingOutcomes() {
			if p.GetAttempt().GetAttemptEpoch() == 2 && p.GetState() == agentv1.TaskState_TASK_STATE_SUCCESS {
				return true
			}
		}
	}
	return false
}

// TestWarmWorkerResendsAHeldOutcomeUntilAcknowledged (ADR 0116): a SUCCESS
// whose report did not land rides every heartbeat, with the capability flag
// and a growing sequence, until an APPLIED acknowledgement drops it; the
// worker then exits on the closed stream.
func TestWarmWorkerResendsAHeldOutcomeUntilAcknowledged(t *testing.T) {
	s := newHoldStream()
	w, _ := holdWorker(t, s)
	done := runAsync(w)
	s.recv <- recvResult{a: holdAssignment()}
	waitFor(t, "the held outcome on a heartbeat", func() bool { return carriesOutcome(s) })
	var last uint64
	for _, m := range s.messages() {
		if r := m.GetRegister(); r != nil {
			if !r.GetOutcomeHold() {
				t.Fatal("every registration must set outcome_hold")
			}
			if r.GetSequence() < last {
				t.Fatalf("sequence went back from %d to %d", last, r.GetSequence())
			}
			last = r.GetSequence()
		}
	}
	s.recv <- recvResult{a: ackMessage(agentv1.OutcomeAckKind_OUTCOME_ACK_KIND_APPLIED)}
	s.recv <- recvResult{err: io.EOF}
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run = %v, want a clean exit once nothing is held", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the worker did not exit after its outcome was acknowledged")
	}
}

// TestWarmWorkerHoldingOutcomesReconnectsOnUnavailable: while it holds an
// outcome the worker reconnects on Unavailable and on a closed stream,
// without spending MaxReconnects, and re-sends the outcome in the new
// registration.
func TestWarmWorkerHoldingOutcomesReconnectsOnUnavailable(t *testing.T) {
	first, second, third := newHoldStream(), newHoldStream(), newHoldStream()
	w, client := holdWorker(t, first, second, third)
	done := runAsync(w)
	first.recv <- recvResult{a: holdAssignment()}
	waitFor(t, "the held outcome", func() bool { return carriesOutcome(first) })
	first.recv <- recvResult{err: status.Error(codes.Unavailable, "control plane down")}
	waitFor(t, "the second stream", func() bool { return client.opened() == 2 })
	second.recv <- recvResult{err: io.EOF}
	waitFor(t, "the third stream", func() bool { return client.opened() == 3 })
	waitFor(t, "the outcome in the new registration", func() bool { return carriesOutcome(third) })
	third.recv <- recvResult{a: ackMessage(agentv1.OutcomeAckKind_OUTCOME_ACK_KIND_APPLIED)}
	third.recv <- recvResult{err: io.EOF}
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run = %v, want nil", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the worker did not exit")
	}
}

// TestWarmWorkerHoldingOutcomesDoesNotIdleRecycle: the idle recycle waits
// while an outcome is held, and happens once it is acknowledged.
func TestWarmWorkerHoldingOutcomesDoesNotIdleRecycle(t *testing.T) {
	s := newHoldStream()
	w, _ := holdWorker(t, s)
	w.IdleTTL = 20 * time.Millisecond
	done := runAsync(w)
	s.recv <- recvResult{a: holdAssignment()}
	waitFor(t, "the held outcome", func() bool { return carriesOutcome(s) })
	select {
	case err := <-done:
		t.Fatalf("the worker idle-recycled while holding an outcome: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	s.recv <- recvResult{a: ackMessage(agentv1.OutcomeAckKind_OUTCOME_ACK_KIND_APPLIED)}
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run = %v, want an idle recycle", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the worker did not idle-recycle once nothing was held")
	}
}

// TestWarmWorkerAcknowledgementKeepsTheIdleDeadline: a message with only
// acknowledgements is not work and does not hold off an idle recycle.
func TestWarmWorkerAcknowledgementKeepsTheIdleDeadline(t *testing.T) {
	s := newHoldStream()
	w, _ := holdWorker(t, s)
	w.IdleTTL = 60 * time.Millisecond
	done := runAsync(w)
	stop := time.After(time.Second)
	for {
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("Run = %v, want an idle recycle", err)
			}
			return
		case <-stop:
			t.Fatal("acknowledgements held off the idle recycle")
		case <-time.After(10 * time.Millisecond):
			s.recv <- recvResult{a: ackMessage(agentv1.OutcomeAckKind_OUTCOME_ACK_KIND_DROPPED)}
		}
	}
}

// slotFrees counts the SlotFree messages of s.
func slotFrees(s *holdStream) int {
	n := 0
	for _, m := range s.messages() {
		if m.GetSlotFree() != nil {
			n++
		}
	}
	return n
}

// TestWarmWorkerAtTheCapWithholdsSlotFree: a worker whose hold is full sends
// no SlotFree, so it takes no new work, until an acknowledgement makes room.
func TestWarmWorkerAtTheCapWithholdsSlotFree(t *testing.T) {
	s := newHoldStream()
	w, _ := holdWorker(t, s)
	w.holdLimit = 1
	done := runAsync(w)
	s.recv <- recvResult{a: holdAssignment()}
	waitFor(t, "the held outcome", func() bool { return carriesOutcome(s) })
	if n := slotFrees(s); n != 0 {
		t.Fatalf("a full hold sent %d SlotFree", n)
	}
	s.recv <- recvResult{a: ackMessage(agentv1.OutcomeAckKind_OUTCOME_ACK_KIND_APPLIED)}
	waitFor(t, "SlotFree once there is room", func() bool { return slotFrees(s) == 1 })
	s.recv <- recvResult{err: io.EOF}
	<-done
}

// namesEpoch reports whether reg names the attempt of epoch in either list.
func namesEpoch(reg *agentv1.WorkerRegister, epoch int64) bool {
	for _, r := range reg.GetRunningAttempts() {
		if r.GetAttemptEpoch() == epoch {
			return true
		}
	}
	for _, p := range reg.GetPendingOutcomes() {
		if p.GetAttempt().GetAttemptEpoch() == epoch {
			return true
		}
	}
	return false
}

// TestWarmHeartbeatNeverMissesAnAttemptBetweenKeepAndEnd: a heartbeat built
// while the serve loop keeps an attempt's outcome and clears it as running
// names the attempt in one of its two lists. Read under two locks, a
// heartbeat could see the hold before the keep and the running attempt after
// it ended, name the attempt in neither, and confirm its mark.
func TestWarmHeartbeatNeverMissesAnAttemptBetweenKeepAndEnd(t *testing.T) {
	w := &WarmRunner{PodName: "warm-pod-1"}
	h := w.outcomes()
	now := time.Unix(1_700_000_000, 0)
	var live atomic.Int64
	live.Store(-1)
	stop := make(chan struct{})
	missed := make(chan int64, 1)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			before := live.Load()
			reg := w.registerMessage("dagver-1").GetRegister()
			if after := live.Load(); before >= 0 && before == after && !namesEpoch(reg, before) {
				select {
				case missed <- before:
				default:
				}
				return
			}
		}
	}()
	for i := int64(0); i < 200_000; i++ {
		h.setRunning(heldRef(i))
		live.Store(i)
		h.keep(heldSuccess(i), now)
		h.setRunning(nil)
		runtime.Gosched()
		live.Store(-1)
		h.acknowledge(ackOf(i, agentv1.OutcomeAckKind_OUTCOME_ACK_KIND_APPLIED), now)
		if len(missed) > 0 {
			break
		}
	}
	close(stop)
	wg.Wait()
	select {
	case e := <-missed:
		t.Fatalf("a heartbeat named attempt %d in neither list while it was held or running", e)
	default:
	}
}

// TestWarmWorkerHoldingOutcomesReconnectsOnAlreadyExists: a reconnect that
// reaches the leader before its previous stream has aged out of the
// registry is refused AlreadyExists. While it holds an outcome the worker
// backs off and reconnects, as on Unavailable, instead of exiting and
// losing the outcome; a broken transport reconnects the same way.
func TestWarmWorkerHoldingOutcomesReconnectsOnAlreadyExists(t *testing.T) {
	first, second, third, fourth := newHoldStream(), newHoldStream(), newHoldStream(), newHoldStream()
	w, client := holdWorker(t, first, second, third, fourth)
	done := runAsync(w)
	first.recv <- recvResult{a: holdAssignment()}
	waitFor(t, "the held outcome", func() bool { return carriesOutcome(first) })
	first.recv <- recvResult{err: status.Error(codes.Unavailable, "error reading from server: connection reset by peer")}
	waitFor(t, "the second stream", func() bool { return client.opened() == 2 })
	second.recv <- recvResult{err: status.Error(codes.AlreadyExists, "worker identity already has a live registration")}
	waitFor(t, "the third stream", func() bool { return client.opened() == 3 })
	third.recv <- recvResult{err: status.Error(codes.Internal, "transport is closing")}
	waitFor(t, "the fourth stream", func() bool { return client.opened() == 4 })
	waitFor(t, "the outcome in the new registration", func() bool { return carriesOutcome(fourth) })
	fourth.recv <- recvResult{a: ackMessage(agentv1.OutcomeAckKind_OUTCOME_ACK_KIND_APPLIED)}
	fourth.recv <- recvResult{err: io.EOF}
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run = %v, want nil", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the worker did not exit")
	}
}

// TestWarmWorkerHoldingNothingExitsOnAlreadyExists: with nothing held an
// AlreadyExists refusal ends the worker as before.
func TestWarmWorkerHoldingNothingExitsOnAlreadyExists(t *testing.T) {
	s := newHoldStream()
	w, _ := holdWorker(t, s)
	done := runAsync(w)
	s.recv <- recvResult{err: status.Error(codes.AlreadyExists, "worker identity already has a live registration")}
	select {
	case err := <-done:
		if status.Code(err) != codes.AlreadyExists {
			t.Fatalf("Run = %v, want the AlreadyExists refusal", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the worker did not exit")
	}
}

// slowHeaderStream is a holdStream whose Header answers only once released.
type slowHeaderStream struct {
	*holdStream
	release chan struct{}
}

func (s *slowHeaderStream) Header() (metadata.MD, error) {
	<-s.release
	return s.holdStream.Header()
}

// TestWarmAcceptanceOfAnOldStreamDoesNotMarkTheNewOne: the header of a
// previous stream that a leader accepted, read late, must not mark the
// current stream as accepted, or a heartbeat on a stream a follower refused
// would start the relative clocks of the held outcomes.
func TestWarmAcceptanceOfAnOldStreamDoesNotMarkTheNewOne(t *testing.T) {
	w := &WarmRunner{}
	old := &slowHeaderStream{holdStream: newHoldStream(), release: make(chan struct{})}
	w.watchAcceptance(old)
	refused := newHoldStream()
	refused.header = nil
	w.watchAcceptance(refused)
	close(old.release)
	time.Sleep(50 * time.Millisecond)
	if w.streamAccepted.Load() {
		t.Fatal("the old stream's header marked the new stream as accepted")
	}
}

// TestWarmWorkerKeepsAnOutcomeWhileTheLeaderCannotWriteIt: under a mass
// silence hold the leader sees the outcome but cannot write it, and answers
// NOT_SETTLED on every heartbeat. Each notice restarts the relative clock,
// so the worker keeps the outcome for many relative waits, for a mark the
// reaper writes once the hold ends; once the notices stop it drops the
// outcome after one relative wait.
func TestWarmWorkerKeepsAnOutcomeWhileTheLeaderCannotWriteIt(t *testing.T) {
	s := newHoldStream()
	w, _ := holdWorker(t, s)
	w.holdWait = 40 * time.Millisecond
	done := runAsync(w)
	s.recv <- recvResult{a: holdAssignment()}
	waitFor(t, "the held outcome", func() bool { return carriesOutcome(s) })
	until := time.Now().Add(10 * w.holdWait)
	for time.Now().Before(until) {
		s.recv <- recvResult{a: ackMessage(agentv1.OutcomeAckKind_OUTCOME_ACK_KIND_NOT_SETTLED)}
		time.Sleep(5 * time.Millisecond)
		if !w.outcomes().holding() {
			t.Fatal("the outcome was dropped while the leader kept answering NOT_SETTLED")
		}
	}
	waitFor(t, "the outcome to drop once the notices stop", func() bool { return !w.outcomes().holding() })
	s.recv <- recvResult{err: io.EOF}
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run = %v, want nil", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the worker did not exit")
	}
}
