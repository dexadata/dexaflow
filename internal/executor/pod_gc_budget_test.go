package executor

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"
)

// agedPods returns n succeeded task pods past the grace period, the first
// one the oldest.
func agedPods(n int, now time.Time) []runtime.Object {
	out := make([]runtime.Object, 0, n)
	for i := range n {
		pod := runPod(fmt.Sprintf("old-%02d", i), fmt.Sprintf("run-%02d", i), corev1.PodSucceeded, now)
		pod.CreationTimestamp = metav1.NewTime(now.Add(-time.Hour + time.Duration(i)*time.Second))
		out = append(out, pod)
	}
	return out
}

func deletedNames(cs *fake.Clientset) []string {
	var out []string
	for _, a := range actionsOf(cs, "delete") {
		if d, ok := a.(ktesting.DeleteAction); ok {
			out = append(out, d.GetName())
		}
	}
	return out
}

// Without a budget (the zero value), every pod past the grace period is
// collected in the sweep, as before.
func TestAgeCollectionIsUnboundedWithoutABudget(t *testing.T) {
	cs := fake.NewClientset(agedPods(5, settleNow)...)
	r := settleCollectReconciler(cs, settleNow, nil)
	sweep(t, r)
	if got := len(deletedNames(cs)); got != 5 {
		t.Errorf("deletes = %d, want 5", got)
	}
}

// The age based collection stops at the sweep's budget, oldest pods first,
// and the rest wait for the next sweep (ADR 0115 section 6).
func TestAgeCollectionStopsAtTheBudget(t *testing.T) {
	cs := fake.NewClientset(agedPods(5, settleNow)...)
	r := settleCollectReconciler(cs, settleNow, nil)
	r.SetPodGC(2, 1)
	sweep(t, r)
	got := deletedNames(cs)
	if len(got) != 2 {
		t.Fatalf("deletes = %v, want 2 within the budget", got)
	}
	want := map[string]bool{"old-00": true, "old-01": true}
	for _, name := range got {
		if !want[name] {
			t.Errorf("deleted %s, want the oldest pods first (%v)", name, want)
		}
	}
	cs.ClearActions()
	sweep(t, r)
	if got := len(deletedNames(cs)); got != 2 {
		t.Errorf("deletes = %d on the next sweep, want 2 more", got)
	}
}

// The one by one deletes of the 403 fallback count against the same budget.
func TestForbiddenFallbackCountsAgainstTheBudget(t *testing.T) {
	objs := agedPods(2, settleNow)
	for i := range 4 {
		objs = append(objs, runPod(fmt.Sprintf("young-%d", i), "run-y", corev1.PodSucceeded, settleNow))
	}
	cs := fake.NewClientset(objs...)
	cs.PrependReactor("delete-collection", "pods", func(ktesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewForbidden(schema.GroupResource{Resource: "pods"}, "", errors.New("no deletecollection"))
	})
	r := settleCollectReconciler(cs, settleNow, &fakeSettledRuns{settled: map[string]bool{"run-y": true}})
	r.SetPodGC(3, 1)
	sweep(t, r)
	if got := deletedNames(cs); len(got) != 3 {
		t.Errorf("deletes = %v, want 3: two aged pods and one fallback delete", got)
	}
}

// The age based deletes run on the worker pool, concurrently. The fake
// clientset serializes its reactors, so this runs against a fake apiserver.
func TestAgeCollectionRunsOnTheWorkerPool(t *testing.T) {
	api := newFakePodAPI(t, agedPodList(8, settleNow), 20*time.Millisecond)
	r := NewReconciler(api.clientset(t, 1000, 1000), "leoflow", &fakeReporter{})
	r.now = func() time.Time { return settleNow }
	r.SetPodGC(0, 4)
	sweep(t, r)
	if got := api.deletes.Load(); got != 8 {
		t.Fatalf("deletes = %d, want 8", got)
	}
	if p := api.peak.Load(); p < 2 || p > 4 {
		t.Errorf("peak concurrent deletes = %d, want between 2 and the 4 workers", p)
	}
}

// finishedPodsGauge records the last value the sweep reported.
type finishedPodsGauge struct{ n atomic.Int64 }

func (g *finishedPodsGauge) SetExecutorFinishedPods(n int) { g.n.Store(int64(n)) }

// Every sweep reports the finished pods it saw, collected or not, so a
// backlog the budget leaves behind is visible.
func TestSweepReportsTheFinishedPods(t *testing.T) {
	objs := agedPods(3, settleNow)
	objs = append(objs, runPod("live", "run-l", corev1.PodRunning, settleNow), runPod("young", "run-l", corev1.PodSucceeded, settleNow))
	cs := fake.NewClientset(objs...)
	r := settleCollectReconciler(cs, settleNow, nil)
	g := &finishedPodsGauge{}
	r.SetFinishedPodsRecorder(g)
	r.SetPodGC(1, 1)
	sweep(t, r)
	if got := g.n.Load(); got != 4 {
		t.Errorf("finished pods = %d, want 4 (three aged and one young, not the running one)", got)
	}
	sweep(t, r)
	if got := g.n.Load(); got != 3 {
		t.Errorf("finished pods = %d after one more delete, want 3", got)
	}
}

// A sweep whose context ends stops handing deletes to the workers.
func TestAgeCollectionStopsWhenTheSweepIsCanceled(t *testing.T) {
	cs := fake.NewClientset(agedPods(4, settleNow)...)
	r := settleCollectReconciler(cs, settleNow, nil)
	r.SetPodGC(0, 1)
	ctx, cancel := context.WithCancel(context.Background())
	cs.PrependReactor("delete", "pods", func(ktesting.Action) (bool, runtime.Object, error) {
		cancel()
		return false, nil, nil
	})
	if err := r.Reconcile(ctx); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if got := len(deletedNames(cs)); got != 1 {
		t.Errorf("deletes = %d after the sweep was canceled, want 1", got)
	}
}
