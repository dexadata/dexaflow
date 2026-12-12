//go:build integration

package scheduler_test

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/url"
	"os"
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/config"
	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/faultproxy"
	"github.com/dexadata/dexaflow/internal/scheduler"
	"github.com/dexadata/dexaflow/internal/storage"
)

// oneDAGStore is the real scheduler store narrowed to one DAG, so a scheduler
// whose clock a test moves ahead never creates runs for the DAGs of other
// tests sharing the database.
type oneDAGStore struct {
	*storage.SchedulerStore
	dagID string
}

func (s oneDAGStore) ActiveRuns(ctx context.Context) ([]scheduler.RunState, error) {
	runs, err := s.SchedulerStore.ActiveRuns(ctx)
	if err != nil {
		return nil, err
	}
	var mine []scheduler.RunState
	for _, r := range runs {
		if r.DagID == s.dagID {
			mine = append(mine, r)
		}
	}
	return mine, nil
}

func (s oneDAGStore) ScheduledDAGs(ctx context.Context, now time.Time) ([]scheduler.ScheduledDAG, error) {
	dags, err := s.SchedulerStore.ScheduledDAGs(ctx, now)
	if err != nil {
		return nil, err
	}
	var mine []scheduler.ScheduledDAG
	for _, d := range dags {
		if d.DagID == s.dagID {
			mine = append(mine, d)
		}
	}
	return mine, nil
}

// outageScheduler is a leading scheduler whose every database call goes
// through a fault proxy, over one every-minute DAG, and a repository on a
// direct connection to read what it did.
type outageScheduler struct {
	sched *scheduler.Scheduler
	proxy *faultproxy.Proxy
	repo  *storage.Repository
	dagID string
	now   time.Time
}

func newOutageScheduler(t *testing.T, prefix string) *outageScheduler {
	t.Helper()
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		t.Skip("DATABASE_URL must point at a migrated database for integration tests")
	}
	u, err := url.Parse(dsn)
	if err != nil || u.Host == "" {
		t.Skipf("DATABASE_URL is not a URL with a TCP host: %v", err)
	}
	ctx := context.Background()
	direct, err := storage.NewPostgres(ctx, config.DatabaseSection{URL: dsn})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(direct.Close)
	repo := storage.NewRepository(direct)

	proxy, err := faultproxy.Start(u.Host)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = proxy.Close() })
	u.Host = proxy.Addr()
	through, err := storage.NewPostgres(ctx, config.DatabaseSection{URL: u.String()})
	if err != nil {
		t.Fatal(err)
	}
	// Closing a pool whose connections a pause holds can block, so it is
	// closed after the proxy is (cleanups run last in, first out).
	t.Cleanup(through.Close)

	dagID := fmt.Sprintf("%s_%d", prefix, time.Now().UnixNano())
	schedule := "* * * * *"
	spec := domain.DAGSpec{
		SchemaVersion: "1.0", DagID: dagID, DagVersion: "v1", Image: "img:v1", Schedule: &schedule,
		Tasks: []domain.TaskSpec{{TaskID: "a", Type: domain.TaskTypePython, Entrypoint: "dag:a"}},
	}
	hash, err := spec.CanonicalHash()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := repo.RegisterDagVersion(ctx, "default", spec, hash); err != nil {
		t.Fatalf("register: %v", err)
	}

	o := &outageScheduler{proxy: proxy, repo: repo, dagID: dagID, now: time.Now().UTC()}
	o.sched = scheduler.NewScheduler(oneDAGStore{storage.NewSchedulerStore(through), dagID},
		slog.New(slog.NewTextHandler(io.Discard, nil)), time.Second)
	o.sched.SetLeading(true)
	scheduler.SetClock(o.sched, func() time.Time { return o.now })
	return o
}

// step runs one tick bounded like the scheduler loop bounds it.
func (o *outageScheduler) step() error {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	return o.sched.Step(ctx)
}

// stepUntilHealthy ticks until a tick succeeds, as the loop would after the
// database came back.
func (o *outageScheduler) stepUntilHealthy(t *testing.T) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		err := o.step()
		if err == nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the scheduler did not recover once the database was back: %v", err)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func (o *outageScheduler) runs(t *testing.T) []domain.DagRun {
	t.Helper()
	runs, _, err := o.repo.ListDagRuns(context.Background(), "default", o.dagID, 50, 0)
	if err != nil {
		t.Fatal(err)
	}
	return runs
}

// A schedule slot that comes due while Postgres is unavailable runs late once
// it is back, and is never skipped or recorded as missed. The cluster
// validation of 0.6.0 judged the same thing over 45 s pauses (pgpause) and a
// 60 s stop (pgdown) of the metadatabase: some delay is acceptable, a slot
// without a run is not.
func TestScheduledSlotRunsLateAfterAPostgresOutage(t *testing.T) {
	for name, fault := range map[string]func(*faultproxy.Proxy){
		"paused":  (*faultproxy.Proxy).Pause,
		"stopped": (*faultproxy.Proxy).Down,
	} {
		t.Run(name, func(t *testing.T) {
			o := newOutageScheduler(t, "pgoutage_"+name)
			// The first tick creates the run of the newest slot.
			o.stepUntilHealthy(t)
			first := o.runs(t)
			if len(first) != 1 {
				t.Fatalf("runs after the first tick = %d, want 1", len(first))
			}
			slot := first[0].LogicalDate.UTC().Add(time.Minute)

			fault(o.proxy)
			o.now = slot.Add(time.Second)
			start := time.Now()
			if err := o.step(); err == nil {
				t.Fatal("a tick succeeded with the database unavailable")
			}
			if took := time.Since(start); took > 5*time.Second {
				t.Errorf("a tick during the outage took %s, want it bounded by its 2 s timeout", took)
			}
			if n := len(o.runs(t)); n != 1 {
				t.Fatalf("runs during the outage = %d, want 1", n)
			}

			// The database comes back 45 s after the slot, as after a pgpause.
			o.proxy.Resume()
			o.now = slot.Add(45 * time.Second)
			o.stepUntilHealthy(t)

			runs := o.runs(t)
			if len(runs) != 2 {
				t.Fatalf("runs after the outage = %d, want 2 (the slot ran late, once)", len(runs))
			}
			var late *domain.DagRun
			for i := range runs {
				if runs[i].LogicalDate.Equal(slot) {
					late = &runs[i]
				}
			}
			if late == nil {
				t.Fatalf("no run for the slot %s that came due during the outage: %+v", slot, runs)
			}
			if late.State == domain.DagRunStateFailed || late.Note != "" {
				t.Errorf("the slot's run is %s with note %q; want it to run, not be recorded as missed", late.State, late.Note)
			}
		})
	}
}
