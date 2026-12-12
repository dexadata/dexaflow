package executor

import (
	"context"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
)

// warmStartClock is a settable clock for the start-deadline and backoff tests.
type warmStartClock struct{ t time.Time }

func (c *warmStartClock) now() time.Time { return c.t }

func newStartReconciler(pods *fakeWarmPods, minIdle int, clock *warmStartClock) *WarmPoolReconciler {
	r := NewWarmPoolReconciler(
		&fakeWarmTargets{targets: []WarmTarget{{DagVersionID: "dv1", EffectiveMinIdle: minIdle, MaxPoolSize: 5}}},
		pods, busySet(), 0, nil, nil)
	r.now = clock.now
	return r
}

// TestPendingWarmPodPastStartDeadlineIsReplaced is the #1622 reproduction: a
// warm pod stuck in ImagePullBackOff for hours used to count as idle forever,
// so min_idle looked satisfied and every task went to a dedicated pod. Past
// the start deadline it is deleted and no longer counts.
func TestPendingWarmPodPastStartDeadlineIsReplaced(t *testing.T) {
	clock := &warmStartClock{t: time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)}
	pods := &fakeWarmPods{existing: []WarmPodInfo{{
		Name: "stuck", DagVersionID: "dv1",
		CreatedUnix: clock.t.Add(-6 * time.Hour).Unix(), Waiting: WarmWaitFailing,
	}}}
	r := newStartReconciler(pods, 1, clock)
	if err := r.Reconcile(context.Background()); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if len(pods.deleted) != 1 || pods.deleted[0] != "stuck" {
		t.Errorf("deleted %v, want the stuck pod", pods.deleted)
	}
}

// TestPendingWarmPodWithinStartDeadlineCountsAsIdle keeps a pod that is still
// starting counted toward min_idle, so a normal image pull does not make the
// reconciler create a second worker for the same slot.
func TestPendingWarmPodWithinStartDeadlineCountsAsIdle(t *testing.T) {
	clock := &warmStartClock{t: time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)}
	pods := &fakeWarmPods{existing: []WarmPodInfo{{
		Name: "pulling", DagVersionID: "dv1", CreatedUnix: clock.t.Add(-time.Minute).Unix(), Waiting: WarmWaitStarting,
	}}}
	r := newStartReconciler(pods, 1, clock)
	if err := r.Reconcile(context.Background()); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if len(pods.created) != 0 || len(pods.deleted) != 0 {
		t.Errorf("created %d, deleted %v; a starting pod within the deadline must count as idle", len(pods.created), pods.deleted)
	}
}

// TestTerminatingWarmPodDoesNotCountAsIdle: a pod being deleted (on a lost
// node it can stay Terminating for a long time) can never take an attempt, so
// it is not idle and the pool gets a replacement. It is not deleted again.
func TestTerminatingWarmPodDoesNotCountAsIdle(t *testing.T) {
	clock := &warmStartClock{t: time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)}
	pods := &fakeWarmPods{existing: []WarmPodInfo{{
		Name: "going", DagVersionID: "dv1", CreatedUnix: clock.t.Add(-time.Hour).Unix(), StartedUnix: clock.t.Add(-time.Hour).Unix(), Deleting: true,
	}}}
	r := newStartReconciler(pods, 1, clock)
	if err := r.Reconcile(context.Background()); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if len(pods.created) != 1 {
		t.Errorf("created %d, want 1 replacement for the terminating pod", len(pods.created))
	}
	if len(pods.deleted) != 0 {
		t.Errorf("deleted %v, a pod already being deleted is left alone", pods.deleted)
	}
}

// TestWarmPoolBacksOffAfterStartFailures is the second half of #1622: a warm
// image that crashes on start was recreated on every 30 s tick. Each start
// failure doubles the wait before the next create, and a worker that starts
// and stays up clears it.
func TestWarmPoolBacksOffAfterStartFailures(t *testing.T) {
	start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clock := &warmStartClock{t: start}
	crashed := func(name string) WarmPodInfo {
		return WarmPodInfo{Name: name, DagVersionID: "dv1", Terminal: true, FailedOnStart: true, TerminationReason: "Error", CreatedUnix: clock.t.Add(-20 * time.Second).Unix()}
	}
	pods := &fakeWarmPods{existing: []WarmPodInfo{crashed("c1")}}
	r := newStartReconciler(pods, 1, clock)
	tick := func() {
		t.Helper()
		pods.created = nil
		if err := r.Reconcile(context.Background()); err != nil {
			t.Fatalf("Reconcile: %v", err)
		}
	}

	tick() // reaps c1: first failure, wait 30 s
	if len(pods.created) != 0 {
		t.Fatalf("created %d right after a start failure, want 0 (backoff)", len(pods.created))
	}
	pods.existing = nil
	clock.t = start.Add(29 * time.Second)
	tick()
	if len(pods.created) != 0 {
		t.Fatalf("created %d inside the 30 s backoff, want 0", len(pods.created))
	}
	clock.t = start.Add(31 * time.Second)
	tick()
	if len(pods.created) != 1 {
		t.Fatalf("created %d after the 30 s backoff, want 1", len(pods.created))
	}

	// The retry crashes too: the wait doubles to 60 s.
	pods.existing = []WarmPodInfo{crashed("c2")}
	failedAt := clock.t
	tick()
	pods.existing = nil
	clock.t = failedAt.Add(59 * time.Second)
	tick()
	if len(pods.created) != 0 {
		t.Fatalf("created %d inside the doubled 60 s backoff, want 0", len(pods.created))
	}
	clock.t = failedAt.Add(61 * time.Second)
	tick()
	if len(pods.created) != 1 {
		t.Fatalf("created %d after the 60 s backoff, want 1", len(pods.created))
	}

	// A worker that started and stayed up past the grace clears the backoff:
	// the next crash waits 30 s again, not 120 s.
	pods.existing = []WarmPodInfo{{Name: "ok", DagVersionID: "dv1", CreatedUnix: clock.t.Add(-5 * time.Minute).Unix(), StartedUnix: clock.t.Add(-5 * time.Minute).Unix()}}
	tick()
	pods.existing = []WarmPodInfo{crashed("c3")}
	failedAt = clock.t
	tick()
	pods.existing = nil
	clock.t = failedAt.Add(31 * time.Second)
	tick()
	if len(pods.created) != 1 {
		t.Fatalf("created %d 31 s after a crash that followed a healthy worker, want 1 (backoff reset)", len(pods.created))
	}
}

// TestWarmStartBackoffIsCapped keeps the wait bounded, so a fixed image starts
// its pool within the cap.
func TestWarmStartBackoffIsCapped(t *testing.T) {
	if got := warmStartBackoff(1); got != 30*time.Second {
		t.Errorf("backoff(1) = %v, want 30s", got)
	}
	if got := warmStartBackoff(3); got != 2*time.Minute {
		t.Errorf("backoff(3) = %v, want 2m", got)
	}
	if got := warmStartBackoff(40); got != warmStartBackoffMax {
		t.Errorf("backoff(40) = %v, want the cap %v", got, warmStartBackoffMax)
	}
}

// TestKubernetesWarmPodsListReadsStartState proves the client reads what the
// start deadline and the backoff need off the pod: its creation time, when
// the worker container started running, why it waits (a container reason, or
// Unschedulable from the scheduler), whether it is being deleted, and whether
// it failed on start.
func TestKubernetesWarmPodsListReadsStartState(t *testing.T) {
	created := time.Date(2026, 12, 12, 11, 0, 0, 0, time.UTC)
	ran := created.Add(10 * time.Second)
	labels := map[string]string{warmWorkerLabelKey: warmWorkerLabelVal, warmDagVersionLabelKey: "dv1"}
	meta := func(name string) metav1.ObjectMeta {
		return metav1.ObjectMeta{Name: name, Namespace: "leoflow", Labels: labels, CreationTimestamp: metav1.NewTime(created)}
	}
	worker := func(s corev1.ContainerState) []corev1.ContainerStatus {
		return []corev1.ContainerStatus{{Name: warmContainerName, State: s}}
	}
	deleting := meta("deleting")
	now := metav1.NewTime(created.Add(time.Hour))
	deleting.DeletionTimestamp = &now
	cs := fake.NewSimpleClientset(
		&corev1.Pod{ObjectMeta: meta("running"), Status: corev1.PodStatus{Phase: corev1.PodRunning,
			ContainerStatuses: worker(corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(ran)}})}},
		&corev1.Pod{ObjectMeta: meta("pull"), Status: corev1.PodStatus{Phase: corev1.PodPending,
			ContainerStatuses: worker(corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ImagePullBackOff"}})}},
		&corev1.Pod{ObjectMeta: meta("unsched"), Status: corev1.PodStatus{Phase: corev1.PodPending,
			Conditions: []corev1.PodCondition{{Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: "Unschedulable"}}}},
		&corev1.Pod{ObjectMeta: deleting, Status: corev1.PodStatus{Phase: corev1.PodRunning}},
		&corev1.Pod{ObjectMeta: meta("crash"), Status: corev1.PodStatus{Phase: corev1.PodFailed,
			ContainerStatuses: worker(corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
				Reason: "Error", ExitCode: 1, StartedAt: metav1.NewTime(ran), FinishedAt: metav1.NewTime(ran.Add(3 * time.Second))}})}},
		&corev1.Pod{ObjectMeta: meta("oldoom"), Status: corev1.PodStatus{Phase: corev1.PodFailed,
			ContainerStatuses: worker(corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
				Reason: "OOMKilled", ExitCode: 137, StartedAt: metav1.NewTime(ran), FinishedAt: metav1.NewTime(ran.Add(2 * time.Hour))}})}},
		&corev1.Pod{ObjectMeta: meta("done"), Status: corev1.PodStatus{Phase: corev1.PodSucceeded,
			ContainerStatuses: worker(corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
				StartedAt: metav1.NewTime(ran), FinishedAt: metav1.NewTime(ran.Add(time.Second))}})}},
	)
	got, err := NewKubernetesWarmPods(cs, "leoflow", nil).ListWarmPods(context.Background())
	if err != nil {
		t.Fatalf("ListWarmPods: %v", err)
	}
	by := map[string]WarmPodInfo{}
	for _, p := range got {
		by[p.Name] = p
	}
	if p := by["running"]; p.CreatedUnix != created.Unix() || p.StartedUnix != ran.Unix() || p.Waiting != WarmWaitNone {
		t.Errorf("running = %+v, want created %v, started %v, no waiting reason", p, created, ran)
	}
	if p := by["pull"]; p.StartedUnix != 0 || p.Waiting != WarmWaitFailing {
		t.Errorf("pull = %+v, want not started, waiting ImagePullBackOff", p)
	}
	if p := by["unsched"]; p.Waiting != WarmWaitUnschedulable {
		t.Errorf("unsched waiting = %v, want Unschedulable", p.Waiting)
	}
	if !by["deleting"].Deleting || by["running"].Deleting {
		t.Errorf("Deleting: deleting=%v running=%v, want true and false", by["deleting"].Deleting, by["running"].Deleting)
	}
	if !by["crash"].FailedOnStart {
		t.Errorf("a worker that failed 3 s after starting is not flagged FailedOnStart")
	}
	if by["oldoom"].FailedOnStart {
		t.Errorf("a worker that ran 2 h before it failed is flagged FailedOnStart")
	}
	if by["done"].FailedOnStart {
		t.Errorf("a Succeeded worker is flagged FailedOnStart")
	}
}

// TestStartDeadlineDependsOnWhyThePodWaits: a pod whose image cannot be pulled
// is replaced after warmFailingDeadline, while one still creating its
// container (a node the autoscaler adds, a large image) gets
// warmStartDeadline.
func TestStartDeadlineDependsOnWhyThePodWaits(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	age := func(d time.Duration, w WarmWaitReason) WarmPodInfo {
		return WarmPodInfo{Name: "p", CreatedUnix: now.Add(-d).Unix(), Waiting: w}
	}
	for _, tc := range []struct {
		p    WarmPodInfo
		want bool
	}{
		{age(6*time.Minute, WarmWaitFailing), true},
		{age(4*time.Minute, WarmWaitFailing), false},
		{age(15*time.Minute, WarmWaitStarting), false},
		{age(15*time.Minute, WarmWaitUnschedulable), false},
		{age(21*time.Minute, WarmWaitUnschedulable), true},
		{WarmPodInfo{Name: "unknown-age", Waiting: WarmWaitFailing}, false},
		{WarmPodInfo{Name: "started", CreatedUnix: now.Add(-time.Hour).Unix(), StartedUnix: now.Add(-time.Hour).Unix()}, false},
	} {
		if got := tc.p.stuck(now); got != tc.want {
			t.Errorf("%+v stuck = %v, want %v", tc.p, got, tc.want)
		}
	}
}

// TestTrimKeepsServingWorkersOverTerminatingOnes: with more pods than the
// idle target, the trim deletes from the workers that can serve by the same
// rule the count used, so a Terminating pod never stands in for a deleted
// healthy one.
func TestTrimKeepsServingWorkersOverTerminatingOnes(t *testing.T) {
	clock := &warmStartClock{t: time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)}
	up := clock.t.Add(-time.Hour).Unix()
	pods := &fakeWarmPods{existing: []WarmPodInfo{
		{Name: "going", DagVersionID: "dv1", CreatedUnix: up, StartedUnix: up, Deleting: true},
		{Name: "a", DagVersionID: "dv1", CreatedUnix: up, StartedUnix: up},
		{Name: "b", DagVersionID: "dv1", CreatedUnix: up, StartedUnix: up},
	}}
	r := newStartReconciler(pods, 1, clock)
	if err := r.Reconcile(context.Background()); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if len(pods.deleted) != 1 || pods.deleted[0] != "b" || len(pods.created) != 0 {
		t.Errorf("deleted %v, created %d; want only b deleted (a stays idle, going is left to finish)", pods.deleted, len(pods.created))
	}
}

// TestTerminalPodBeingDeletedCountsOneFailure: a Failed pod the informer still
// shows on the next tick, or one stuck Terminating on a lost node, carries a
// deletion timestamp; it is neither deleted nor counted again, so one crash
// is one failure.
func TestTerminalPodBeingDeletedCountsOneFailure(t *testing.T) {
	clock := &warmStartClock{t: time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)}
	dead := WarmPodInfo{Name: "dead", DagVersionID: "dv1", Terminal: true, FailedOnStart: true}
	pods := &fakeWarmPods{existing: []WarmPodInfo{dead}}
	r := newStartReconciler(pods, 1, clock)
	_ = r.Reconcile(context.Background())
	dead.Deleting = true
	pods.existing = []WarmPodInfo{dead}
	for i := 0; i < 3; i++ {
		_ = r.Reconcile(context.Background())
	}
	if len(pods.deleted) != 1 {
		t.Errorf("deleted %v, want one delete of the dead pod", pods.deleted)
	}
	if s := r.starts["dv1"]; s == nil || s.failures != 1 {
		t.Errorf("start failures = %+v, want 1", s)
	}
}

// TestTenantCapDoesNotCountTerminatingPodsAsIdle: under a per-tenant cap the
// allowance is rationed from the idle count, which must leave out a pod being
// deleted, or the version gets no allowance for its replacement.
func TestTenantCapDoesNotCountTerminatingPodsAsIdle(t *testing.T) {
	clock := &warmStartClock{t: time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)}
	up := clock.t.Add(-time.Hour).Unix()
	pods := &fakeWarmPods{existing: []WarmPodInfo{
		{Name: "going", DagVersionID: "dv1", TenantID: "t1", CreatedUnix: up, StartedUnix: up, Deleting: true},
	}}
	r := NewWarmPoolReconciler(
		&fakeWarmTargets{targets: []WarmTarget{{DagVersionID: "dv1", TenantID: "t1", EffectiveMinIdle: 1, MaxPoolSize: 5}}},
		pods, busySet(), 10, nil, nil)
	r.now = clock.now
	if err := r.Reconcile(context.Background()); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if len(pods.created) != 1 {
		t.Errorf("created %d, want 1 replacement under the tenant cap", len(pods.created))
	}
}

// TestDrainingVersionDropsItsStartBackoff: a version that is no longer kept
// creates nothing, so its backoff state is dropped instead of kept forever.
func TestDrainingVersionDropsItsStartBackoff(t *testing.T) {
	clock := &warmStartClock{t: time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)}
	pods := &fakeWarmPods{existing: []WarmPodInfo{{Name: "dead", DagVersionID: "old", Terminal: true, FailedOnStart: true}}}
	r := newStartReconciler(pods, 1, clock)
	_ = r.Reconcile(context.Background())
	if _, ok := r.starts["old"]; ok {
		t.Errorf("the draining version old still holds backoff state")
	}
}

// TestTerminatingPodDoesNotBlockItsReplacementUnderTightLimits: a pod stuck
// Terminating on a lost node used to count toward MaxPoolSize and the tenant
// cap in the ration, so with no headroom left it blocked its own replacement.
func TestTerminatingPodDoesNotBlockItsReplacementUnderTightLimits(t *testing.T) {
	clock := &warmStartClock{t: time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)}
	up := clock.t.Add(-time.Hour).Unix()
	pods := &fakeWarmPods{existing: []WarmPodInfo{
		{Name: "going", DagVersionID: "dv1", TenantID: "t1", CreatedUnix: up, StartedUnix: up, Deleting: true},
	}}
	r := NewWarmPoolReconciler(
		&fakeWarmTargets{targets: []WarmTarget{{DagVersionID: "dv1", TenantID: "t1", EffectiveMinIdle: 1, MaxPoolSize: 1}}},
		pods, busySet(), 1, nil, nil)
	r.now = clock.now
	if err := r.Reconcile(context.Background()); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if len(pods.created) != 1 {
		t.Errorf("created %d with MaxPoolSize 1 and a tenant cap of 1, want 1 replacement", len(pods.created))
	}
}

// TestBusyHealthyWorkerClearsTheBackoff: on a pool whose healthy workers are
// all busy, the image is proven too, so the backoff clears.
func TestBusyHealthyWorkerClearsTheBackoff(t *testing.T) {
	clock := &warmStartClock{t: time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)}
	pods := &fakeWarmPods{existing: []WarmPodInfo{{Name: "dead", DagVersionID: "dv1", Terminal: true, FailedOnStart: true}}}
	r := NewWarmPoolReconciler(
		&fakeWarmTargets{targets: []WarmTarget{{DagVersionID: "dv1", EffectiveMinIdle: 1, MaxPoolSize: 5}}},
		pods, busySet("busy"), 0, nil, nil)
	r.now = clock.now
	_ = r.Reconcile(context.Background())
	up := clock.t.Add(-time.Hour).Unix()
	pods.existing = []WarmPodInfo{{Name: "busy", DagVersionID: "dv1", CreatedUnix: up, StartedUnix: up}}
	_ = r.Reconcile(context.Background())
	if _, ok := r.starts["dv1"]; ok {
		t.Errorf("a busy worker running for an hour did not clear the backoff")
	}
}

// TestYoungWorkerDoesNotClearTheBackoff: a worker that started seconds ago
// may still crash; only one that ran for warmStartGrace clears the wait.
func TestYoungWorkerDoesNotClearTheBackoff(t *testing.T) {
	clock := &warmStartClock{t: time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)}
	pods := &fakeWarmPods{existing: []WarmPodInfo{{Name: "dead", DagVersionID: "dv1", Terminal: true, FailedOnStart: true}}}
	r := newStartReconciler(pods, 1, clock)
	_ = r.Reconcile(context.Background())
	young := clock.t.Add(-10 * time.Second).Unix()
	pods.existing = []WarmPodInfo{{Name: "young", DagVersionID: "dv1", CreatedUnix: young, StartedUnix: young}}
	_ = r.Reconcile(context.Background())
	if _, ok := r.starts["dv1"]; !ok {
		t.Errorf("a worker running for 10 s cleared the backoff")
	}
}

// TestSamePodCountsOneStartFailure: a lagging cache can show a reaped pod
// again before it carries its deletion timestamp; it is one failure.
func TestSamePodCountsOneStartFailure(t *testing.T) {
	clock := &warmStartClock{t: time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)}
	pods := &fakeWarmPods{existing: []WarmPodInfo{{Name: "dead", DagVersionID: "dv1", Terminal: true, FailedOnStart: true}}}
	r := newStartReconciler(pods, 1, clock)
	_ = r.Reconcile(context.Background())
	_ = r.Reconcile(context.Background())
	if s := r.starts["dv1"]; s == nil || s.failures != 1 {
		t.Errorf("start failures = %+v, want 1 for one pod seen twice", s)
	}
}

// TestOldFailureStartsANewBackoffRun: a failure long after the previous one
// waits the base 30 s again, so occasional failures never add up to the
// longest wait.
func TestOldFailureStartsANewBackoffRun(t *testing.T) {
	start := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	clock := &warmStartClock{t: start}
	pods := &fakeWarmPods{existing: []WarmPodInfo{{Name: "d1", DagVersionID: "dv1", Terminal: true, FailedOnStart: true}}}
	r := newStartReconciler(pods, 1, clock)
	_ = r.Reconcile(context.Background())
	clock.t = start.Add(time.Hour)
	pods.existing = []WarmPodInfo{{Name: "d2", DagVersionID: "dv1", Terminal: true, FailedOnStart: true}}
	_ = r.Reconcile(context.Background())
	if s := r.starts["dv1"]; s == nil || s.failures != 1 || !s.until.Equal(clock.t.Add(warmStartBackoffBase)) {
		t.Errorf("state after a failure an hour later = %+v, want a new run of 1 waiting 30 s", s)
	}
}

// TestNodeLossIsNotAStartFailure: a pod the PodGC failed after its node was
// lost keeps a stale Running state, and an evicted or disrupted pod failed
// for the cluster's reasons; neither says anything about the image.
func TestNodeLossIsNotAStartFailure(t *testing.T) {
	long := metav1.NewTime(time.Date(2026, 12, 10, 0, 0, 0, 0, time.UTC))
	running := []corev1.ContainerStatus{{Name: warmContainerName, State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: long}}}}
	for name, pod := range map[string]*corev1.Pod{
		"stale running": {Status: corev1.PodStatus{Phase: corev1.PodFailed, ContainerStatuses: running}},
		"evicted":       {Status: corev1.PodStatus{Phase: corev1.PodFailed, Reason: "Evicted"}},
		"disrupted": {Status: corev1.PodStatus{Phase: corev1.PodFailed,
			Conditions: []corev1.PodCondition{{Type: corev1.DisruptionTarget, Status: corev1.ConditionTrue}}}},
	} {
		if warmFailedOnStart(pod) {
			t.Errorf("%s: flagged as a start failure", name)
		}
	}
	never := &corev1.Pod{Status: corev1.PodStatus{Phase: corev1.PodFailed,
		ContainerStatuses: []corev1.ContainerStatus{{Name: warmContainerName, State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CreateContainerError"}}}}}}
	if !warmFailedOnStart(never) {
		t.Errorf("a Failed pod whose worker never ran is not a start failure")
	}
}

// TestWarmWaitingReasons maps each waiting reason the deadline tells apart,
// an init container's included.
func TestWarmWaitingReasons(t *testing.T) {
	waiting := func(r string) corev1.ContainerState {
		return corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: r}}
	}
	for _, r := range []string{"ErrImagePull", "ImagePullBackOff", "InvalidImageName", "CreateContainerConfigError", "CreateContainerError"} {
		p := &corev1.Pod{Status: corev1.PodStatus{Phase: corev1.PodPending, ContainerStatuses: []corev1.ContainerStatus{{Name: warmContainerName, State: waiting(r)}}}}
		if got := warmWaiting(p); got != WarmWaitFailing {
			t.Errorf("%s: %v, want failing", r, got)
		}
	}
	initFails := &corev1.Pod{Status: corev1.PodStatus{Phase: corev1.PodPending,
		InitContainerStatuses: []corev1.ContainerStatus{{Name: "init", State: waiting("ImagePullBackOff")}},
		ContainerStatuses:     []corev1.ContainerStatus{{Name: warmContainerName, State: waiting("PodInitializing")}}}}
	if got := warmWaiting(initFails); got != WarmWaitFailing {
		t.Errorf("an init container in ImagePullBackOff: %v, want failing", got)
	}
	creating := &corev1.Pod{Status: corev1.PodStatus{Phase: corev1.PodPending, ContainerStatuses: []corev1.ContainerStatus{{Name: warmContainerName, State: waiting("ContainerCreating")}}}}
	if got := warmWaiting(creating); got != WarmWaitStarting {
		t.Errorf("ContainerCreating: %v, want starting", got)
	}
}
