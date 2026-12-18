package executor

import (
	"context"
	"fmt"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// The defaults of ADR 0115 section 6, as internal/config/server_defaults.go
// and the serverapp wiring set them: a maintenance client of 100 QPS and a
// burst of 200, a 0.6 share of what it refills in one 30 s sweep (1800
// deletes), four delete workers.
const (
	benchMaintenanceQPS   = 100
	benchMaintenanceBurst = 200
	benchSweepInterval    = 30 * time.Second
	benchGCBudget         = 1800
	benchGCWorkers        = 4
	benchFinishedPerSec   = 50
	benchAPIRoundTrip     = 220 * time.Microsecond
)

// BenchmarkSweepFinishedPodsAtDefaults is the acceptance benchmark of ADR
// 0115 section 6: each iteration is one sweep that finds one interval's
// worth of finished pods past the grace period (50 per second for 30 s) and
// collects them through the real client-go rate limiter of the maintenance
// client, against a fake apiserver with a 220 us round trip. It fails when
// the sweep leaves a backlog or takes longer than the sweep interval, and
// reports the sweep's seconds and the pods left. Run it on its own: one
// iteration takes about 13 s of wall time, the rate limiter's.
func BenchmarkSweepFinishedPodsAtDefaults(b *testing.B) {
	perSweep := int(benchFinishedPerSec * benchSweepInterval.Seconds())
	now := time.Now()
	api := newFakePodAPI(b, nil, benchAPIRoundTrip)
	cs := api.clientset(b, benchMaintenanceQPS, benchMaintenanceBurst)
	r := NewReconciler(cs, "leoflow", &fakeReporter{})
	r.now = func() time.Time { return now }
	r.SetPodGC(benchGCBudget, benchGCWorkers)
	var worst time.Duration
	round := 0
	for b.Loop() {
		b.StopTimer()
		api.add(finishedPods(round, perSweep, now)...)
		round++
		b.StartTimer()
		start := time.Now()
		if err := r.Reconcile(context.Background()); err != nil {
			b.Fatal(err)
		}
		worst = max(worst, time.Since(start))
		if left := api.size(); left > 0 {
			b.Fatalf("sweep %d left %d of %d finished pods: the backlog grows", round, left, perSweep)
		}
	}
	if worst > benchSweepInterval {
		b.Fatalf("a sweep took %v, over the %v interval", worst, benchSweepInterval)
	}
	b.ReportMetric(worst.Seconds(), "worst-sweep-s")
	b.ReportMetric(float64(api.size()), "backlog-pods")
}

// finishedPods returns n succeeded task pods past the grace period.
func finishedPods(round, n int, now time.Time) []corev1.Pod {
	out := make([]corev1.Pod, 0, n)
	for i := range n {
		pod := runPod(fmt.Sprintf("done-%d-%05d", round, i), fmt.Sprintf("run-%d-%05d", round, i), corev1.PodSucceeded, now)
		pod.CreationTimestamp = metav1.NewTime(now.Add(-podGCGracePeriod - time.Minute))
		out = append(out, *pod)
	}
	return out
}
