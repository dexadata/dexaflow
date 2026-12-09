package executor

import (
	"context"
	"testing"

	"github.com/dexadata/dexaflow/internal/taskoutcome"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/kubernetes/fake"
)

// skipReporter is a fakeReporter that can also settle a skip.
type skipReporter struct{ fakeReporter }

func (f *skipReporter) SkipTaskIfActive(_ context.Context, id string, tryNumber, _ int) (bool, error) {
	f.put(id, settledOutcome{kind: settleSkipped, tryNumber: tryNumber})
	return true, nil
}

// A skipped record, from a task whose code raised AirflowSkipException and
// whose report was lost, settles the task skipped, never failed, even on a
// pod whose phase says Failed (it exited 99) (#2347).
func TestReconcileSkippedRecordSettlesSkipped(t *testing.T) {
	cs := fake.NewClientset(withRecord(managedPod("p-skip", "ti-skip", corev1.PodFailed), taskoutcome.SkippedByTask()))
	reporter := &skipReporter{}
	r := NewReconciler(cs, "leoflow", reporter)
	if err := r.Reconcile(context.Background()); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if got := reporter.settled["ti-skip"]; got.kind != settleSkipped {
		t.Errorf("a skipped record must settle skipped, got %+v", got)
	}
}

// A reporter that cannot settle a skip leaves the attempt to the reapers
// rather than settle it as anything else.
func TestReconcileSkippedRecordWithoutSkipReporter(t *testing.T) {
	cs := fake.NewClientset(withRecord(managedPod("p-skip", "ti-skip", corev1.PodFailed), taskoutcome.SkippedByTask()))
	reporter := &fakeReporter{}
	r := NewReconciler(cs, "leoflow", reporter)
	if err := r.Reconcile(context.Background()); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if got, ok := reporter.settled["ti-skip"]; ok {
		t.Errorf("nothing must be settled, got %+v", got)
	}
}
