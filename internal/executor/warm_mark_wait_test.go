package executor

import (
	"context"
	"errors"
	"testing"
	"time"

	"k8s.io/client-go/kubernetes/fake"
)

// fakeBeats is the worker registry's last heartbeat of one warm pod.
type fakeBeats struct {
	beat     WarmWorkerBeat
	has      bool
	received uint64
}

func (f *fakeBeats) WarmWorkerBeat(identity, pod string, _ Attempt) (WarmWorkerBeat, bool) {
	if identity != "id-1" || pod != "warm-pod-1" {
		return WarmWorkerBeat{}, false
	}
	return f.beat, f.has
}

func (f *fakeBeats) WarmBeatsReceived() uint64 { return f.received }

// beat records a new heartbeat of warm-pod-1 with sequence seq that names the
// mark's attempt when names is set.
func (f *fakeBeats) send(seq uint64, hold, names bool) {
	f.received++
	f.has = true
	f.beat = WarmWorkerBeat{Sequence: seq, OutcomeHold: hold, Names: names, Received: f.received}
}

// fakeWarmFleet lists the live warm pods.
type fakeWarmFleet struct {
	pods []WarmPodInfo
	err  error
}

func (f *fakeWarmFleet) ListWarmPods(context.Context) ([]WarmPodInfo, error) { return f.pods, f.err }

// warmMarkRig is a reconciler whose confirmation pass reads one warm-bound
// mark of warm-pod-1, with its registry, fleet and leader term.
type warmMarkRig struct {
	r     *Reconciler
	c     *fakeConfirmer
	beats *fakeBeats
	fleet *fakeWarmFleet
	term  time.Time
}

func newWarmMarkRig() *warmMarkRig {
	row := provisionalRow()
	row.WarmWorkerID = "warm-pod-1"
	row.WarmWorkerIdentity = "id-1"
	g := &warmMarkRig{
		c:     &fakeConfirmer{rows: []ProvisionalInfraFailure{row}},
		beats: &fakeBeats{},
		fleet: &fakeWarmFleet{pods: []WarmPodInfo{{Name: "warm-pod-1"}}},
		term:  time.Unix(1_700_000_000, 0),
	}
	g.r = NewReconciler(fake.NewClientset(), "leoflow", &fakeReporter{})
	g.r.SetInfraConfirmer(g.c)
	g.r.SetWarmMarkEvidence(g.beats, g.fleet, func() time.Time { return g.term })
	return g
}

func (g *warmMarkRig) sweep() { g.r.confirmInfraMarks(context.Background(), nil) }

func (g *warmMarkRig) confirmed() bool { return len(g.c.confirmed) > 0 }

// TestWarmMarkOfAnOlderWorkerIsConfirmedAtOnce: a worker that never set
// outcome_hold keeps today's no-evidence rule.
func TestWarmMarkOfAnOlderWorkerIsConfirmedAtOnce(t *testing.T) {
	g := newWarmMarkRig()
	g.beats.send(0, false, false)
	g.sweep()
	if !g.confirmed() {
		t.Fatal("an older worker's mark must be confirmed on the first sweep")
	}
}

// TestWarmMarkWaitsWhileTheWorkerHoldsTheAttempt: a heartbeat that names the
// attempt (running, or its outcome held) keeps the mark pending.
func TestWarmMarkWaitsWhileTheWorkerHoldsTheAttempt(t *testing.T) {
	g := newWarmMarkRig()
	g.beats.send(3, true, true)
	g.sweep()
	g.beats.send(4, true, true)
	g.sweep()
	if g.confirmed() {
		t.Fatal("a mark whose worker holds the attempt must stay pending")
	}
}

// TestWarmMarkIsConfirmedByALaterHeartbeatWithoutTheAttempt: the first sweep
// records the worker's sequence as the baseline; a heartbeat with the same
// sequence (sent before the mark could be seen) never confirms, a later one
// that names the attempt nowhere does.
func TestWarmMarkIsConfirmedByALaterHeartbeatWithoutTheAttempt(t *testing.T) {
	g := newWarmMarkRig()
	g.beats.send(5, true, false)
	g.sweep()
	if g.confirmed() {
		t.Fatal("the baseline heartbeat must not confirm the mark")
	}
	g.sweep()
	if g.confirmed() {
		t.Fatal("no heartbeat after the baseline: the mark must stay pending")
	}
	g.beats.send(6, true, false)
	g.sweep()
	if !g.confirmed() {
		t.Fatal("a later heartbeat without the attempt must confirm the mark")
	}
}

// TestWarmMarkIsConfirmedWhenThePodIsGone: a worker no longer in the live warm
// set holds nothing.
func TestWarmMarkIsConfirmedWhenThePodIsGone(t *testing.T) {
	g := newWarmMarkRig()
	g.beats.send(1, true, true)
	g.fleet.pods = []WarmPodInfo{{Name: "warm-pod-1", Terminal: true}}
	g.sweep()
	if !g.confirmed() {
		t.Fatal("a mark whose worker pod is gone must be confirmed")
	}
}

// TestWarmMarkWaitsWhenTheFleetCannotBeListed: a list error is not a gone
// pod; the planner's valve bounds the wait.
func TestWarmMarkWaitsWhenTheFleetCannotBeListed(t *testing.T) {
	g := newWarmMarkRig()
	g.beats.send(1, false, false)
	g.fleet.err = errors.New("apiserver down")
	g.sweep()
	if g.confirmed() {
		t.Fatal("a mark must not be confirmed while the fleet cannot be listed")
	}
}

// TestWarmMarkAfterALeaderChangeWaitsForTheFirstHeartbeat: a leader with no
// heartbeat of the pod has no baseline, and any heartbeat it receives after
// the first sweep decides.
func TestWarmMarkAfterALeaderChangeWaitsForTheFirstHeartbeat(t *testing.T) {
	g := newWarmMarkRig()
	g.sweep()
	if g.confirmed() {
		t.Fatal("with no heartbeat yet the mark must stay pending")
	}
	g.beats.send(0, true, false)
	g.sweep()
	if !g.confirmed() {
		t.Fatal("the first heartbeat after the baseline, without the attempt, must confirm")
	}
}

// TestWarmMarkBaselinesBelongToTheLeaderTerm: a new term records the
// baseline again, so a heartbeat counted under the previous term does not
// confirm.
func TestWarmMarkBaselinesBelongToTheLeaderTerm(t *testing.T) {
	g := newWarmMarkRig()
	g.beats.send(5, true, false)
	g.sweep()
	g.beats.send(6, true, false)
	g.term = g.term.Add(time.Hour)
	g.sweep()
	if g.confirmed() {
		t.Fatal("the first sweep of a new term must record a fresh baseline")
	}
	g.beats.send(7, true, false)
	g.sweep()
	if !g.confirmed() {
		t.Fatal("a later heartbeat in the new term must confirm")
	}
}

// TestWarmMarkWithoutABindingIdentityIsConfirmedAtOnce: an attempt bound
// with no worker identity (bound before the upgrade) can never take a held
// outcome, so its mark follows today's no-evidence rule.
func TestWarmMarkWithoutABindingIdentityIsConfirmedAtOnce(t *testing.T) {
	g := newWarmMarkRig()
	g.c.rows[0].WarmWorkerIdentity = ""
	g.beats.send(3, true, true)
	g.sweep()
	if !g.confirmed() {
		t.Fatal("a mark bound without an identity must be confirmed on the first sweep")
	}
}
