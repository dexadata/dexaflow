package scheduler

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/observability"
)

// fanOutRun builds a run with one succeeded root and n children that all depend
// on it, every child in childState. It is the shape that stresses the tick most:
// a wide dbt or mapped fan-out where every task becomes eligible at once.
func fanOutRun(id string, n int, childState domain.TaskState) RunState {
	tasks := make([]domain.TaskSpec, 0, n+1)
	states := make(map[string]domain.TaskState, n+1)
	tasks = append(tasks, domain.TaskSpec{TaskID: "root", Type: "python"})
	states["root"] = domain.TaskStateSuccess
	for i := 0; i < n; i++ {
		tid := fmt.Sprintf("t%05d", i)
		tasks = append(tasks, domain.TaskSpec{TaskID: tid, Type: "python", DependsOn: []string{"root"}})
		states[tid] = childState
	}
	return RunState{RunID: id, DagID: "d", State: domain.DagRunStateRunning, Tasks: tasks, States: states, Now: time.Now()}
}

// BenchmarkPlanRunFanOut measures planning one run whose children are all ready
// to be scheduled.
func BenchmarkPlanRunFanOut(b *testing.B) {
	for _, n := range []int{100, 1000, 5000} {
		run := fanOutRun("r", n, domain.TaskStateNone)
		b.Run(fmt.Sprintf("tasks=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				_ = PlanRun(run)
			}
		})
	}
}

// BenchmarkStepSteadyState measures a tick over many active runs with nothing to
// do (every task running): the floor cost the scheduler pays every interval.
// The store is in memory, so database time is excluded.
func BenchmarkStepSteadyState(b *testing.B) {
	for _, c := range []struct{ runs, tasks int }{{100, 20}, {1000, 20}, {200, 500}} {
		runs := make([]RunState, c.runs)
		for i := range runs {
			runs[i] = fanOutRun(fmt.Sprintf("r%d", i), c.tasks, domain.TaskStateRunning)
		}
		b.Run(fmt.Sprintf("runs=%d/tasks=%d", c.runs, c.tasks), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				s := newScheduler(newFakeStore(runs...))
				_ = s.Step(context.Background())
			}
		})
	}
}

// BenchmarkStepQueueFanOut measures one tick that promotes and dispatches every
// task of a wide fan-out.
func BenchmarkStepQueueFanOut(b *testing.B) {
	for _, n := range []int{1000, 5000} {
		run := fanOutRun("r", n, domain.TaskStateScheduled)
		b.Run(fmt.Sprintf("tasks=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				s := newScheduler(newFakeStore(run))
				s.SetDispatcher(&fakeDispatcher{})
				_ = s.Step(context.Background())
			}
		})
	}
}

// BenchmarkStepDagCallbacks measures the steady-state tick with DAG callbacks
// wired (ADR 0113): with none waiting, the gate read and the empty list the
// tick pays every interval; with a full batch waiting, their dispatch too.
func BenchmarkStepDagCallbacks(b *testing.B) {
	runs := make([]RunState, 1000)
	for i := range runs {
		runs[i] = fanOutRun(fmt.Sprintf("r%d", i), 20, domain.TaskStateRunning)
	}
	spec := domain.DAGSpec{DagID: "d", DagCallbacks: []string{domain.DagCallbackOnFailure}, DagModule: "dag"}
	for _, waiting := range []int{0, maxDagCallbacksPerTick} {
		cbs := make([]DagCallbackAttempt, waiting)
		for i := range cbs {
			cbs[i] = DagCallbackAttempt{
				RunID: fmt.Sprintf("cb%d", i), TenantID: "t1", DagID: "d", State: domain.TaskStateScheduled,
				TryNumber: 1, ClaimedAt: time.Now(), StartWithin: time.Hour, Task: spec.CallbackTask(),
			}
		}
		b.Run(fmt.Sprintf("waiting=%d", waiting), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				s := newScheduler(newFakeStore(runs...))
				s.SetDispatcher(&fakeDispatcher{})
				s.SetDagCallbacks(&fakeCallbacks{open: true, dispatchable: cbs}, &fakeCallbacks{open: true})
				_ = s.Step(context.Background())
			}
		})
	}
}

// BenchmarkTickWithMetrics measures one leader tick through the loop's entry
// point with the real Prometheus recorder attached, so the cost of the
// per-tick observability (loop duration, decisions, transitions) is included.
func BenchmarkTickWithMetrics(b *testing.B) {
	for _, c := range []struct{ runs, tasks int }{{100, 20}, {1000, 20}} {
		runs := make([]RunState, c.runs)
		for i := range runs {
			runs[i] = fanOutRun(fmt.Sprintf("r%d", i), c.tasks, domain.TaskStateRunning)
		}
		b.Run(fmt.Sprintf("runs=%d/tasks=%d", c.runs, c.tasks), func(b *testing.B) {
			m := observability.NewMetrics(prometheus.NewRegistry())
			b.ReportAllocs()
			for b.Loop() {
				s := newScheduler(newFakeStore(runs...))
				s.SetRecorder(m)
				s.tick(context.Background())
			}
		})
	}
}

// benchSource is a ViewSource over a fixed set of runs with no changes: the
// steady state of a feed that names nothing, with every run re-read in full
// when the tick asks (shadow).
type benchSource struct{ runs []RunState }

func (s benchSource) Load(context.Context) ([]RunState, error) { return s.runs, nil }

func (s benchSource) Changes(_ context.Context, req ChangeRequest) (ChangeSet, error) {
	if req.Full {
		return ChangeSet{Full: s.runs}, nil
	}
	return ChangeSet{}, nil
}

func (benchSource) Prune(context.Context) error { return nil }

// BenchmarkStepSteadyStateIncremental measures the steady-state tick of one
// leader across ticks in each scheduler.incremental_tick mode (ADR 0115):
// off reads and plans every run, shadow also plans the kept view's selection
// and compares, on plans only what the feed or a timer names. The store and
// the source are in memory, so database time is excluded; the resync is
// never due.
func BenchmarkStepSteadyStateIncremental(b *testing.B) {
	for _, c := range []struct{ runs, tasks int }{{100, 20}, {1000, 20}, {200, 500}} {
		runs := make([]RunState, c.runs)
		for i := range runs {
			runs[i] = fanOutRun(fmt.Sprintf("r%d", i), c.tasks, domain.TaskStateRunning)
		}
		for _, mode := range []IncrementalMode{IncrementalOff, IncrementalShadow, IncrementalOn} {
			b.Run(fmt.Sprintf("runs=%d/tasks=%d/mode=%s", c.runs, c.tasks, mode), func(b *testing.B) {
				s := newScheduler(newFakeStore(runs...))
				s.SetIncrementalTick(mode, benchSource{runs: runs})
				s.SetResyncInterval(24 * time.Hour)
				_ = s.Step(context.Background())
				b.ReportAllocs()
				for b.Loop() {
					_ = s.Step(context.Background())
				}
			})
		}
	}
}
