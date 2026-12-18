package executor

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
)

// countingReporter counts every settle call it receives, by task instance,
// and fails the settles named in fail.
type countingReporter struct {
	mu    sync.Mutex
	calls map[string]int
	fail  map[string]bool
}

func (c *countingReporter) count(id string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.calls == nil {
		c.calls = map[string]int{}
	}
	c.calls[id]++
	if c.fail[id] {
		return errors.New("database unavailable")
	}
	return nil
}

func (c *countingReporter) callsFor(id string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.calls[id]
}

func (c *countingReporter) FailTask(_ context.Context, id string, _, _ int, _ string) error {
	return c.count(id)
}

func (c *countingReporter) FailTaskInfra(_ context.Context, id string, _, _ int, _ string) error {
	return c.count(id)
}

func (c *countingReporter) SucceedTask(_ context.Context, id string, _, _ int) error {
	return c.count(id)
}

func (c *countingReporter) RescheduleTask(_ context.Context, id string, _, _ int, _ time.Time) error {
	return c.count(id)
}

// withUID gives a test pod the UID and creation time the apiserver would
// have assigned, so it is young enough to stay through the sweeps.
func withUID(pod *corev1.Pod, uid string) *corev1.Pod {
	pod.UID = types.UID(uid)
	pod.CreationTimestamp = metav1.Now()
	return pod
}

func createPod(cs *fake.Clientset, pod *corev1.Pod) error {
	_, err := cs.CoreV1().Pods(pod.Namespace).Create(context.Background(), pod, metav1.CreateOptions{})
	return err
}

func sweep(t *testing.T, r *Reconciler) {
	t.Helper()
	if err := r.Reconcile(context.Background()); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
}

// A terminal pod the sweep settled is not settled again by the next sweep
// (#1610): the second settle was a guarded no-op, one or two round trips per
// pod and sweep for the ten minutes the pod is kept.
func TestSweepSkipsAPodItAlreadySettled(t *testing.T) {
	cs := fake.NewClientset(withUID(managedPod("p-fail", "ti-fail", corev1.PodFailed), "uid-1"))
	reporter := &countingReporter{}
	r := NewReconciler(cs, "leoflow", reporter)
	sweep(t, r)
	sweep(t, r)
	sweep(t, r)
	if got := reporter.callsFor("ti-fail"); got != 1 {
		t.Errorf("settle calls = %d over three sweeps, want 1", got)
	}
}

// A failed settle is not remembered, so the next sweep retries it as before.
func TestSweepRetriesAFailedSettle(t *testing.T) {
	cs := fake.NewClientset(withUID(managedPod("p-fail", "ti-fail", corev1.PodFailed), "uid-1"))
	reporter := &countingReporter{fail: map[string]bool{"ti-fail": true}}
	r := NewReconciler(cs, "leoflow", reporter)
	sweep(t, r)
	sweep(t, r)
	if got := reporter.callsFor("ti-fail"); got != 2 {
		t.Errorf("settle calls = %d over two sweeps of a failing settle, want 2", got)
	}
}

// A UID names one pod: a pod of a redispatched attempt, with the same name
// and a new UID, is settled even though the earlier one was remembered.
func TestSweepSettlesANewPodUnderAnOldName(t *testing.T) {
	cs := fake.NewClientset(withUID(managedPod("p-fail", "ti-fail", corev1.PodFailed), "uid-1"))
	reporter := &countingReporter{}
	r := NewReconciler(cs, "leoflow", reporter)
	sweep(t, r)
	if err := cs.CoreV1().Pods("leoflow").Delete(context.Background(), "p-fail", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := createPod(cs, withUID(managedPod("p-fail", "ti-fail", corev1.PodFailed), "uid-2")); err != nil {
		t.Fatal(err)
	}
	sweep(t, r)
	if got := reporter.callsFor("ti-fail"); got != 2 {
		t.Errorf("settle calls = %d, want 2: the pod with a new UID is another attempt", got)
	}
}

// A pod with no UID (a hand-made object) is never remembered.
func TestSweepNeverRemembersAPodWithoutUID(t *testing.T) {
	pod := withUID(managedPod("p-fail", "ti-fail", corev1.PodFailed), "")
	cs := fake.NewClientset(pod)
	reporter := &countingReporter{}
	r := NewReconciler(cs, "leoflow", reporter)
	sweep(t, r)
	sweep(t, r)
	if got := reporter.callsFor("ti-fail"); got != 2 {
		t.Errorf("settle calls = %d, want 2 for a pod without a UID", got)
	}
}

// Skipping the settle skips only the database call: the pod still ages out
// and is collected, and right before the delete it is settled once more,
// whatever the memory says. A failover the scheduler did not detect (with
// incremental_tick off nothing clears the memory) can have lost the settle
// the memory holds, and the pod is the only signal left of its outcome.
func TestSweepSettlesARememberedPodOnceMoreBeforeTheAgedDelete(t *testing.T) {
	pod := withUID(managedPod("p-fail", "ti-fail", corev1.PodFailed), "uid-1")
	cs := fake.NewClientset(pod)
	reporter := &countingReporter{}
	r := NewReconciler(cs, "leoflow", reporter)
	sweep(t, r)
	sweep(t, r)
	if got := reporter.callsFor("ti-fail"); got != 1 {
		t.Fatalf("settle calls = %d before the pod aged, want 1", got)
	}
	r.now = func() time.Time { return time.Now().Add(podGCGracePeriod + time.Minute) }
	sweep(t, r)
	if !podGone(t, cs, "p-fail") {
		t.Error("a remembered pod past the grace period must still be collected")
	}
	if got := reporter.callsFor("ti-fail"); got != 2 {
		t.Errorf("settle calls = %d, want 2: once, then once more before the delete", got)
	}
}

// A remembered pod whose last settle fails is kept: deleting it would lose
// the only signal of its outcome.
func TestSweepKeepsARememberedPodWhoseLastSettleFails(t *testing.T) {
	pod := withUID(managedPod("p-fail", "ti-fail", corev1.PodFailed), "uid-1")
	cs := fake.NewClientset(pod)
	reporter := &countingReporter{}
	r := NewReconciler(cs, "leoflow", reporter)
	sweep(t, r)
	reporter.fail = map[string]bool{"ti-fail": true}
	r.now = func() time.Time { return time.Now().Add(podGCGracePeriod + time.Minute) }
	sweep(t, r)
	if podGone(t, cs, "p-fail") {
		t.Error("a pod whose last settle failed was collected")
	}
}

// The settled-run collection settles every remembered pod of the run once
// more before its DeleteCollection, and leaves the run when one fails.
func TestSettledRunCollectionSettlesRememberedPodsOnceMore(t *testing.T) {
	for _, failLast := range []bool{false, true} {
		t.Run(fmt.Sprintf("last settle fails=%v", failLast), func(t *testing.T) {
			cs := fake.NewClientset(runPod("a1", "run-1", corev1.PodFailed, settleNow), runPod("a2", "run-1", corev1.PodFailed, settleNow))
			reporter := &countingReporter{}
			r := NewReconciler(cs, "leoflow", reporter)
			r.now = func() time.Time { return settleNow }
			runs := &fakeSettledRuns{settled: map[string]bool{}}
			r.SetSettledRunCollection(runs)
			sweep(t, r)
			if n := len(actionsOf(cs, "delete-collection")); n != 0 {
				t.Fatalf("delete-collection calls = %d before the run settled", n)
			}
			runs.settled["run-1"] = true
			if failLast {
				reporter.fail = map[string]bool{"ti-a2": true}
			}
			sweep(t, r)
			for _, id := range []string{"ti-a1", "ti-a2"} {
				if got := reporter.callsFor(id); got != 2 {
					t.Errorf("%s settle calls = %d, want 2: once, then once more before the collection", id, got)
				}
			}
			want := 1
			if failLast {
				want = 0
			}
			if n := len(actionsOf(cs, "delete-collection")); n != want {
				t.Errorf("delete-collection calls = %d, want %d", n, want)
			}
		})
	}
}

// The memory forgets a pod once the sweep no longer sees it, so it does not
// grow with every pod ever settled.
func TestSettledMemoryForgetsGonePods(t *testing.T) {
	cs := fake.NewClientset(withUID(managedPod("p-fail", "ti-fail", corev1.PodFailed), "uid-1"))
	r := NewReconciler(cs, "leoflow", &countingReporter{})
	sweep(t, r)
	if got := r.settled.size(); got != 1 {
		t.Fatalf("remembered = %d after the settle, want 1", got)
	}
	if err := cs.CoreV1().Pods("leoflow").Delete(context.Background(), "p-fail", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	sweep(t, r)
	if got := r.settled.size(); got != 0 {
		t.Errorf("remembered = %d after the pod is gone, want 0", got)
	}
}

// SettleFromEvent and the sweep share the memory: a pod an event settled is
// not settled again by the sweep, and the other way round.
func TestEventAndSweepShareTheMemory(t *testing.T) {
	pod := withUID(managedPod("p-fail", "ti-fail", corev1.PodFailed), "uid-1")
	cs := fake.NewClientset(pod)
	reporter := &countingReporter{}
	r := NewReconciler(cs, "leoflow", reporter)
	if _, err := r.SettleFromEvent(context.Background(), pod, true); err != nil {
		t.Fatalf("SettleFromEvent: %v", err)
	}
	sweep(t, r)
	if _, err := r.SettleFromEvent(context.Background(), pod, true); err != nil {
		t.Fatalf("SettleFromEvent: %v", err)
	}
	if got := reporter.callsFor("ti-fail"); got != 1 {
		t.Errorf("settle calls = %d, want 1", got)
	}
}

// A Pending bound whose attempt started since the snapshot is not
// remembered: the attempt is live (PendingStarted), and the pod's real end
// must still be settled when it comes.
func TestSweepDoesNotRememberAStartedAttempt(t *testing.T) {
	pod := withUID(unschedulablePod("p1", "ti1", pendingNow.Add(-16*time.Minute)), "uid-1")
	cs := fake.NewClientset(pod)
	reporter := &pendingReporter{started: map[string]bool{"ti1": true}}
	r := NewReconciler(cs, "leoflow", reporter)
	r.SetPendingTimeout(15 * time.Minute)
	prime(t, r)
	r.now = func() time.Time { return pendingNow }
	sweep(t, r)
	if got := r.settled.size(); got != 0 {
		t.Errorf("remembered = %d, want 0 for an attempt that started since the snapshot", got)
	}
}

// A new leadership starts with an empty memory: the settles the previous
// term remembered may be among commits a failover lost.
func TestSettledMemoryClearsOnLeadershipChange(t *testing.T) {
	cs := fake.NewClientset(withUID(managedPod("p-fail", "ti-fail", corev1.PodFailed), "uid-1"))
	reporter := &countingReporter{}
	r := NewReconciler(cs, "leoflow", reporter)
	since := time.Unix(1000, 0)
	var mu sync.Mutex
	r.SetLeaderSince(func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return since
	})
	sweep(t, r)
	sweep(t, r)
	if got := reporter.callsFor("ti-fail"); got != 1 {
		t.Fatalf("settle calls = %d within one leadership, want 1", got)
	}
	mu.Lock()
	since = time.Time{} // leadership lost
	mu.Unlock()
	if got := r.settled.size(); got != 0 {
		t.Errorf("remembered = %d after leadership was lost, want 0", got)
	}
	mu.Lock()
	since = time.Unix(2000, 0) // leadership acquired again
	mu.Unlock()
	sweep(t, r)
	if got := reporter.callsFor("ti-fail"); got != 2 {
		t.Errorf("settle calls = %d, want 2: a new leadership settles again", got)
	}
}

// ForgetSettledPods empties the memory at once, for a failover the scheduler
// detects (ADR 0115 §2).
func TestForgetSettledPods(t *testing.T) {
	cs := fake.NewClientset(withUID(managedPod("p-fail", "ti-fail", corev1.PodFailed), "uid-1"))
	reporter := &countingReporter{}
	r := NewReconciler(cs, "leoflow", reporter)
	sweep(t, r)
	r.ForgetSettledPods()
	sweep(t, r)
	if got := reporter.callsFor("ti-fail"); got != 2 {
		t.Errorf("settle calls = %d, want 2 after ForgetSettledPods", got)
	}
}
