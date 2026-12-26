package executor

import (
	"context"
	"testing"

	corev1 "k8s.io/api/core/v1"

	"github.com/dexadata/dexaflow/internal/taskoutcome"
)

// finalReporter is a fakeReporter that also settles final failures.
type finalReporter struct {
	fakeReporter
	finals []string
}

func (f *finalReporter) FailTaskFinal(_ context.Context, id string, _, _ int, _ string) error {
	f.finals = append(f.finals, id)
	return nil
}

// A recovered failure record marked final (AirflowFailException, a sensor's
// AirflowSensorTimeout) settles through FailTaskFinal, which spends the retry
// budget; an unmarked one through FailTask, which keeps it.
func TestFinalFailureRecordSettlesFinal(t *testing.T) {
	for _, final := range []bool{true, false} {
		rec := taskoutcome.FailedWith(1)
		if final {
			rec = rec.AsFinal()
		}
		v := classifyPod(withRecord(managedPod("p", "ti-1", corev1.PodFailed), rec))
		if v.settle != settleFailed || v.final != final {
			t.Fatalf("final=%v: verdict = %+v, want settleFailed with final %v", final, v, final)
		}
		rep := &finalReporter{}
		r := &Reconciler{reporter: rep}
		if err := r.recordOutcome(context.Background(), "ti-1", 1, 0, v); err != nil {
			t.Fatal(err)
		}
		_, plain := rep.settled["ti-1"]
		if final && (len(rep.finals) != 1 || plain) {
			t.Errorf("a final record settled finals=%v plain=%v, want FailTaskFinal only", rep.finals, plain)
		}
		if !final && (len(rep.finals) != 0 || !plain) {
			t.Errorf("an ordinary record settled finals=%v plain=%v, want FailTask only", rep.finals, plain)
		}
	}
}

// A reporter that cannot spend the budget settles a final record as an
// ordinary failure.
func TestFinalFailureRecordOnAPlainReporter(t *testing.T) {
	v := classifyPod(withRecord(managedPod("p", "ti-1", corev1.PodFailed), taskoutcome.FailedWith(1).AsFinal()))
	rep := &fakeReporter{}
	r := &Reconciler{reporter: rep}
	if err := r.recordOutcome(context.Background(), "ti-1", 1, 0, v); err != nil {
		t.Fatal(err)
	}
	if got, ok := rep.settled["ti-1"]; !ok || got.kind != settleFailed {
		t.Fatalf("settled = %+v, want a plain failure", rep.settled)
	}
}
