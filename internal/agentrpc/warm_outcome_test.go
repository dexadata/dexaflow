package agentrpc

import (
	"context"
	"errors"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/dexadata/dexaflow/internal/domain"
	agentv1 "github.com/dexadata/dexaflow/proto/agent/v1"
)

// outcomeStore is a fakeStore that also applies held warm outcomes (ADR
// 0116). Every apply is recorded; result and err answer it, and gate, when
// set, holds each apply until the test releases it.
type outcomeStore struct {
	fakeStore
	mu      sync.Mutex
	applied []WarmOutcome
	result  WarmOutcomeResult
	err     error
	gate    chan struct{}
}

func (s *outcomeStore) ApplyWarmOutcome(ctx context.Context, o WarmOutcome) (WarmOutcomeResult, error) {
	s.mu.Lock()
	s.applied = append(s.applied, o)
	gate := s.gate
	s.mu.Unlock()
	if gate != nil {
		select {
		case <-gate:
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
	// As the real store: the judge runs only for a row the guards passed.
	if s.result == WarmOutcomeApplied && s.err == nil && o.Judge != nil {
		if _, err := o.Judge(ctx, o); errors.Is(err, ErrWarmOutcomeGone) {
			return WarmOutcomeDropped, nil
		} else if err != nil {
			return 0, err
		}
	}
	return s.result, s.err
}

func (s *outcomeStore) appliedCalls() []WarmOutcome {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]WarmOutcome(nil), s.applied...)
}

// holdMsg is a heartbeat of a worker that holds outcomes.
func holdMsg(seq uint64, outcomes ...*agentv1.PendingOutcome) *agentv1.WorkerMessage {
	return &agentv1.WorkerMessage{Msg: &agentv1.WorkerMessage_Register{Register: &agentv1.WorkerRegister{
		DagVersionId: "dagver-1", PodName: "warm-pod-1", OutcomeHold: true,
		PendingOutcomes: outcomes, Sequence: seq,
		RunningAttempts: []*agentv1.AttemptRef{{DagRunId: "run-2", TaskId: "b", TryNumber: 1, AttemptEpoch: 1}},
	}}}
}

func successOutcome() *agentv1.PendingOutcome {
	return &agentv1.PendingOutcome{
		Attempt: &agentv1.AttemptRef{DagRunId: "run-1", TaskId: "a", TryNumber: 2, AttemptEpoch: 5},
		State:   agentv1.TaskState_TASK_STATE_SUCCESS,
	}
}

// startOutcomeStream opens an assignment stream for a worker whose first
// registration is first, and returns it with the registry.
func startOutcomeStream(t *testing.T, store *outcomeStore, first *agentv1.WorkerMessage) (*fakeAwaitStream, *WorkerRegistry) {
	t.Helper()
	srv, a := newServer(store)
	reg := NewWorkerRegistry(nil)
	srv.SetWarmPools(reg)
	stream := newFakeAwaitStream(ctxWithWarmToken(t, a))
	stream.pushMsg(first)
	done := make(chan struct{})
	go func() { _ = srv.AwaitAssignment(stream); close(done) }()
	t.Cleanup(func() {
		stream.pushErr(io.EOF)
		<-done
	})
	awaitEventually(t, func() bool { return reg.registered("ti-1") })
	return stream, reg
}

// nextAcks waits for the next message the stream sent and returns its acks,
// failing when it carries an assignment.
func nextAcks(t *testing.T, stream *fakeAwaitStream) []*agentv1.OutcomeAck {
	t.Helper()
	select {
	case m := <-stream.sent:
		if m.GetAssignmentId() != "" {
			t.Fatalf("an acknowledgement must come in a message with no assignment, got %q", m.GetAssignmentId())
		}
		return m.GetOutcomeAcks()
	case <-time.After(2 * time.Second):
		t.Fatal("no acknowledgement sent")
		return nil
	}
}

// TestHeldOutcomeIsAppliedUnderTheStreamsIdentityAndAcked: a pending outcome
// on a heartbeat is applied with the token's tenant, identity and pool and the
// registered pod name, then acknowledged as applied, keyed by its attempt.
func TestHeldOutcomeIsAppliedUnderTheStreamsIdentityAndAcked(t *testing.T) {
	store := &outcomeStore{result: WarmOutcomeApplied}
	stream, _ := startOutcomeStream(t, store, holdMsg(0, successOutcome()))
	acks := nextAcks(t, stream)
	if len(acks) != 1 || acks[0].GetKind() != agentv1.OutcomeAckKind_OUTCOME_ACK_KIND_APPLIED ||
		acks[0].GetAttempt().GetDagRunId() != "run-1" || acks[0].GetAttempt().GetAttemptEpoch() != 5 {
		t.Fatalf("acks = %v, want one APPLIED for run-1 epoch 5", acks)
	}
	got := store.appliedCalls()[0]
	want := WarmOutcome{
		Attempt:  AttemptKey{RunID: "run-1", TaskID: "a", TryNumber: 2, AttemptEpoch: 5},
		TenantID: "acme", WorkerID: "ti-1", PodName: "warm-pod-1", DagVersionID: "dagver-1",
		State: domain.TaskStateSuccess,
	}
	if got.Attempt != want.Attempt || got.TenantID != want.TenantID || got.WorkerID != want.WorkerID ||
		got.PodName != want.PodName || got.DagVersionID != want.DagVersionID || got.State != want.State {
		t.Fatalf("applied %+v, want %+v", got, want)
	}
}

// TestHeldOutcomeAckKinds: a refused outcome is acknowledged as dropped, and
// a store error answers with a not-settled notice, so the worker keeps it.
func TestHeldOutcomeAckKinds(t *testing.T) {
	cases := map[string]struct {
		store *outcomeStore
		want  agentv1.OutcomeAckKind
	}{
		"moved on":    {&outcomeStore{result: WarmOutcomeDropped}, agentv1.OutcomeAckKind_OUTCOME_ACK_KIND_DROPPED},
		"store error": {&outcomeStore{err: errors.New("db down")}, agentv1.OutcomeAckKind_OUTCOME_ACK_KIND_NOT_SETTLED},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			stream, _ := startOutcomeStream(t, tc.store, holdMsg(0, successOutcome()))
			if acks := nextAcks(t, stream); len(acks) != 1 || acks[0].GetKind() != tc.want {
				t.Fatalf("acks = %v, want one %v", acks, tc.want)
			}
		})
	}
}

// TestHeldOutcomeHasOneWriteInFlight: a copy of an outcome whose write is
// still in flight is ignored, so a slow store sees one write per attempt.
func TestHeldOutcomeHasOneWriteInFlight(t *testing.T) {
	store := &outcomeStore{result: WarmOutcomeApplied, gate: make(chan struct{})}
	stream, _ := startOutcomeStream(t, store, holdMsg(0, successOutcome()))
	awaitEventually(t, func() bool { return len(store.appliedCalls()) == 1 })
	stream.pushMsg(holdMsg(1, successOutcome()))
	stream.pushMsg(holdMsg(2, successOutcome()))
	time.Sleep(50 * time.Millisecond)
	if n := len(store.appliedCalls()); n != 1 {
		t.Fatalf("writes = %d while the first is in flight, want 1", n)
	}
	close(store.gate)
	nextAcks(t, stream)
	stream.pushMsg(holdMsg(3, successOutcome()))
	awaitEventually(t, func() bool { return len(store.appliedCalls()) == 2 })
}

// TestHeldOutcomeGuardsTheWire: only SUCCESS and FAILED outcomes naming an
// attempt are applied, and a failure reason is cut to 4 KiB.
func TestHeldOutcomeGuardsTheWire(t *testing.T) {
	store := &outcomeStore{result: WarmOutcomeApplied}
	running := successOutcome()
	running.State = agentv1.TaskState_TASK_STATE_RUNNING
	noAttempt := &agentv1.PendingOutcome{State: agentv1.TaskState_TASK_STATE_SUCCESS}
	failed := successOutcome()
	failed.State = agentv1.TaskState_TASK_STATE_FAILED
	failed.ExitCode = 2
	failed.ErrorMessage = strings.Repeat("x", 10_000)
	stream, _ := startOutcomeStream(t, store, holdMsg(0, running, noAttempt, failed))
	nextAcks(t, stream)
	calls := store.appliedCalls()
	if len(calls) != 1 || calls[0].State != domain.TaskStateFailed || calls[0].ExitCode != 2 {
		t.Fatalf("applied %+v, want only the FAILED outcome", calls)
	}
	if n := len(calls[0].ErrorMessage); n > maxOutcomeReasonBytes {
		t.Fatalf("reason length = %d, want at most %d", n, maxOutcomeReasonBytes)
	}
}

// TestOlderWorkerOutcomesAreIgnored: a worker that did not set outcome_hold
// has nothing applied and is never sent an acknowledgement.
func TestOlderWorkerOutcomesAreIgnored(t *testing.T) {
	store := &outcomeStore{result: WarmOutcomeApplied}
	first := holdMsg(0, successOutcome())
	first.GetRegister().OutcomeHold = false
	stream, _ := startOutcomeStream(t, store, first)
	time.Sleep(50 * time.Millisecond)
	if n := len(store.appliedCalls()); n != 0 {
		t.Fatalf("an older worker's outcomes were applied %d times", n)
	}
	select {
	case m := <-stream.sent:
		t.Fatalf("an older worker was sent %v", m)
	default:
	}
}

// TestAcknowledgementsDoNotTakeTheAssignmentSlot: acks travel in their own
// queue, so an assignment is still handed out while acks wait to be sent.
func TestAcknowledgementsDoNotTakeTheAssignmentSlot(t *testing.T) {
	store := &outcomeStore{result: WarmOutcomeApplied}
	stream, reg := startOutcomeStream(t, store, holdMsg(0, successOutcome()))
	awaitEventually(t, func() bool { return len(store.appliedCalls()) == 1 })
	if !reg.Assign("dagver-1", &agentv1.WorkAssignment{AssignmentId: "as-1", LeaseSeconds: 3600}) {
		t.Fatal("an assignment must not be refused for a pending acknowledgement")
	}
	seen := map[bool]bool{}
	for range 2 {
		select {
		case m := <-stream.sent:
			seen[m.GetAssignmentId() != ""] = true
		case <-time.After(2 * time.Second):
			t.Fatal("the stream did not send both the ack and the assignment")
		}
	}
	if !seen[true] || !seen[false] {
		t.Fatalf("sent kinds = %v, want an ack and an assignment", seen)
	}
}

// TestRegistryRecordsTheLastHeartbeatByPod: the registry keeps each pod's
// last heartbeat (sequence, capability flag, lists) for the confirmation
// pass, also after the worker's stream ended.
func TestRegistryRecordsTheLastHeartbeatByPod(t *testing.T) {
	store := &outcomeStore{result: WarmOutcomeApplied, gate: make(chan struct{})}
	defer close(store.gate)
	stream, reg := startOutcomeStream(t, store, holdMsg(0))
	stream.pushMsg(holdMsg(7, successOutcome()))
	awaitEventually(t, func() bool { hb, ok := reg.LastHeartbeat("ti-1", "warm-pod-1"); return ok && hb.Sequence == 7 })
	hb, _ := reg.LastHeartbeat("ti-1", "warm-pod-1")
	if !hb.OutcomeHold || len(hb.Pending) != 1 || hb.Pending[0].RunID != "run-1" ||
		len(hb.Running) != 1 || hb.Running[0].TaskID != "b" || hb.Received == 0 {
		t.Fatalf("last heartbeat = %+v", hb)
	}
	if _, ok := reg.LastHeartbeat("ti-1", "other-pod"); ok {
		t.Fatal("a pod that never registered has no heartbeat")
	}
}

// TestHeldOutcomeGuardsComeBeforeTheSpec: a held SUCCESS whose row the store
// refuses (another tenant, a missing run, a moved-on row) is dropped without
// reading the task's spec, so a spec that cannot be read does not answer
// NOT_SETTLED forever.
func TestHeldOutcomeGuardsComeBeforeTheSpec(t *testing.T) {
	store := &outcomeStore{result: WarmOutcomeDropped}
	store.specErr = errors.New("loading run: no rows in result set")
	stream, _ := startOutcomeStream(t, store, holdMsg(0, successOutcome()))
	if acks := nextAcks(t, stream); len(acks) != 1 || acks[0].GetKind() != agentv1.OutcomeAckKind_OUTCOME_ACK_KIND_DROPPED {
		t.Fatalf("acks = %v, want one DROPPED", acks)
	}
}

// TestHeldOutcomeOfATaskGoneFromItsSpecIsDropped: a held SUCCESS of a task
// its run's spec no longer declares is dropped, not left NOT_SETTLED.
func TestHeldOutcomeOfATaskGoneFromItsSpecIsDropped(t *testing.T) {
	store := &outcomeStore{result: WarmOutcomeApplied}
	store.specErr = domain.Safef(domain.ErrNotFound, "task %q not found in run %q", "a", "run-1")
	stream, _ := startOutcomeStream(t, store, holdMsg(0, successOutcome()))
	if acks := nextAcks(t, stream); len(acks) != 1 || acks[0].GetKind() != agentv1.OutcomeAckKind_OUTCOME_ACK_KIND_DROPPED {
		t.Fatalf("acks = %v, want one DROPPED", acks)
	}
}

// TestRegistryKeysHeartbeatsByIdentityAndPod: pod_name is not a credential,
// so a heartbeat is recorded under the stream's authenticated identity with
// it. A worker that claims another's pod name records its own heartbeat and
// cannot stand in for the other's, so it cannot confirm the other's marks.
func TestRegistryKeysHeartbeatsByIdentityAndPod(t *testing.T) {
	reg := NewWorkerRegistry(nil)
	reg.RecordHeartbeat("id-a", "warm-pod-1", holdMsg(3, successOutcome()).GetRegister())
	reg.RecordHeartbeat("id-b", "warm-pod-1", holdMsg(9).GetRegister())
	hb, ok := reg.LastHeartbeat("id-a", "warm-pod-1")
	if !ok || hb.Sequence != 3 || len(hb.Pending) != 1 {
		t.Fatalf("id-a's heartbeat = %+v, %v; want its own, sequence 3 with the held outcome", hb, ok)
	}
	if _, ok := reg.LastHeartbeat("id-c", "warm-pod-1"); ok {
		t.Fatal("an identity that sent nothing has no heartbeat")
	}
}

// TestExchangeWarmWorkerRegistersUnderItsOwnPod: under the token exchange a
// warm worker's identity is its pod name, so a registration that names
// another pod is refused.
func TestExchangeWarmWorkerRegistersUnderItsOwnPod(t *testing.T) {
	srv, a := newServer(&outcomeStore{result: WarmOutcomeApplied})
	srv.SetWarmPools(NewWorkerRegistry(nil))
	srv.SetTokenExchange(&fakeReviewer{pod: reviewedPod()}, &fakeResolver{id: testIdentity()}, a, time.Hour, true)
	stream := newFakeAwaitStream(ctxWithWarmToken(t, a))
	stream.pushMsg(holdMsg(0))
	if err := srv.AwaitAssignment(stream); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("AwaitAssignment = %v, want PermissionDenied for a pod name that is not the identity", err)
	}
}

// TestRegistryForgetsHeartbeatsOfAPreviousLeaderTerm: a replica that lost
// leadership and won it back starts its term with no heartbeats, as a new
// leader would, so a pod's record from the previous term never stands for
// what the pod holds now.
func TestRegistryForgetsHeartbeatsOfAPreviousLeaderTerm(t *testing.T) {
	reg := NewWorkerRegistry(nil)
	term := time.Unix(1_700_000_000, 0)
	reg.SetLeaderTerm(func() time.Time { return term })
	reg.RecordHeartbeat("id-a", "warm-pod-1", holdMsg(3).GetRegister())
	if _, ok := reg.LastHeartbeat("id-a", "warm-pod-1"); !ok {
		t.Fatal("a heartbeat of the current term must be kept")
	}
	term = term.Add(time.Hour)
	if _, ok := reg.LastHeartbeat("id-a", "warm-pod-1"); ok {
		t.Fatal("a heartbeat of the previous term must be forgotten")
	}
	if n := reg.HeartbeatsReceived(); n != 0 {
		t.Fatalf("HeartbeatsReceived = %d in a new term, want 0", n)
	}
	reg.RecordHeartbeat("id-a", "warm-pod-1", holdMsg(4).GetRegister())
	if hb, ok := reg.LastHeartbeat("id-a", "warm-pod-1"); !ok || hb.Sequence != 4 || hb.Received != 1 {
		t.Fatalf("heartbeat = %+v, %v; want sequence 4, received 1", hb, ok)
	}
}
