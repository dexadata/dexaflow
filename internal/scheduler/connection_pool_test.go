package scheduler

import (
	"context"
	"testing"

	"github.com/dexadata/dexaflow/internal/domain"
)

// The read limit of a connection is the pool named for it (ADR 0128 item 4):
// every stream task that reads the connection draws on that pool, and a data
// task takes as many slots as the connections it opens.

// streamReaders are the data tasks of one stream reading pg_main, each
// opening conns connections.
func streamReaders(stream string, n, conns int) []domain.TaskSpec {
	tasks := make([]domain.TaskSpec, n)
	for i := range tasks {
		tasks[i] = domain.TaskSpec{
			TaskID: stream + ".data_" + string(rune('a'+i)), Type: domain.TaskTypeStream,
			Pool: domain.ConnectionPoolName("pg_main"), PoolSlots: conns,
			Stream: &domain.TaskStream{Name: stream, Role: domain.StreamRoleData},
		}
	}
	return tasks
}

func readerRun(id string, tasks []domain.TaskSpec) RunState {
	tries, maxTries := map[string]int{}, map[string]int{}
	for _, t := range tasks {
		tries[t.TaskID], maxTries[t.TaskID] = 0, 1
	}
	return RunState{
		RunID: id, DagID: "etl-" + id, TenantID: testTenant, State: domain.DagRunStateRunning,
		Tasks: tasks, States: scheduledStates(tasks), Tries: tries, MaxTries: maxTries,
	}
}

// TestTwoStreamsOnOneSourceNeverExceedTheLimit is the issue's done criterion:
// two streams of two DAGs read pg_main, whose pool allows 5 connections.
// Each data task opens 2, so the tick admits two of the four (4 of 5
// connections), and with one already running only one more fits.
func TestTwoStreamsOnOneSourceNeverExceedTheLimit(t *testing.T) {
	limit := map[string]int{PoolKey(testTenant, domain.ConnectionPoolName("pg_main")): 5}
	step := func(t *testing.T, runs ...RunState) []string {
		t.Helper()
		store := newFakeStore(runs...)
		store.poolBudgets = limit
		d := &fakeDispatcher{}
		s := newScheduler(store)
		s.SetDispatcher(d)
		s.EnablePools()
		if err := s.Step(context.Background()); err != nil {
			t.Fatal(err)
		}
		return d.dispatched
	}

	if got := step(t, readerRun("r1", streamReaders("orders", 2, 2)), readerRun("r2", streamReaders("items", 2, 2))); len(got) != 2 {
		t.Errorf("dispatched %v, want 2 data tasks (4 of the 5 connections)", got)
	}

	busy := readerRun("r1", streamReaders("orders", 2, 2))
	busy.States[busy.Tasks[0].TaskID] = domain.TaskStateRunning
	if got := step(t, busy, readerRun("r2", streamReaders("items", 2, 2))); len(got) != 1 {
		t.Errorf("dispatched %v with 2 connections in use, want 1 more data task", got)
	}
}

// TestUndefinedConnectionPoolDrawsOnDefaultPool: a connection pool the tenant
// has not defined never runs unlimited, even without confine: its readers are
// charged to default_pool, as a confined undefined pool is. Any other
// undefined pool keeps failing open (ADR 0053).
func TestUndefinedConnectionPoolDrawsOnDefaultPool(t *testing.T) {
	budgets := map[string]int{PoolKey(testTenant, defaultPoolName): 1}
	if got := countQueued(PlanRun(poolRun(streamReaders("orders", 3, 1), budgets, nil))); got != 1 {
		t.Errorf("promoted %d readers of an undefined connection pool, want 1 (the default_pool budget)", got)
	}
	if got := countQueued(PlanRun(poolRun(pooledTasks(3, "made-up"), budgets, nil))); got != 3 {
		t.Errorf("promoted %d tasks of an undefined pool, want 3 (fail open)", got)
	}
}

// TestActivePoolCountsChargesUndefinedConnectionPoolToDefaultPool: occupancy
// follows the same key, so running readers of an undefined connection pool
// fill default_pool.
func TestActivePoolCountsChargesUndefinedConnectionPoolToDefaultPool(t *testing.T) {
	tasks := streamReaders("orders", 2, 3)
	runs := []RunState{{
		TenantID: testTenant, Tasks: tasks,
		States: map[string]domain.TaskState{tasks[0].TaskID: domain.TaskStateRunning, tasks[1].TaskID: domain.TaskStateQueued},
	}}
	budgets := map[string]int{PoolKey(testTenant, defaultPoolName): 8}
	if got := activePoolCounts(runs, budgets, false)[PoolKey(testTenant, defaultPoolName)]; got != 6 {
		t.Errorf("default_pool occupancy = %d, want 6 (two readers of 3 connections)", got)
	}
	defined := map[string]int{PoolKey(testTenant, domain.ConnectionPoolName("pg_main")): 8}
	if got := activePoolCounts(runs, defined, false)[PoolKey(testTenant, domain.ConnectionPoolName("pg_main"))]; got != 6 {
		t.Errorf("connection pool occupancy = %d, want 6 once the pool is defined", got)
	}
}

// TestPoolsNotNamedForAConnectionBehaveAsBefore: only a name with the prefix
// and an id after it is confined. A defined pool keeps its own budget, and an
// undefined one, including names that only look like a connection pool,
// still fails open without confine (ADR 0053).
func TestPoolsNotNamedForAConnectionBehaveAsBefore(t *testing.T) {
	budgets := map[string]int{PoolKey(testTenant, defaultPoolName): 1, PoolKey(testTenant, "batch"): 3}
	for name, want := range map[string]int{
		"batch":         3,
		"made-up":       5,
		"connection":    5,
		"connection:":   5,
		"connections:x": 5,
		"Connection:pg": 5,
		"":              1,
	} {
		if got := countQueued(PlanRun(poolRun(pooledTasks(5, name), budgets, nil))); got != want {
			t.Errorf("pool %q promoted %d, want %d", name, got, want)
		}
	}
}

// TestAFanOutSharesItsSourceLimit: the data tasks of one stream's static fan
// out (#2961) each take their connections in the source's pool, so a pool of
// 5 runs two data tasks of 2 connections from a fan out of 4 at once, and the
// others wait for a slot rather than piling onto the source.
func TestAFanOutSharesItsSourceLimit(t *testing.T) {
	budgets := map[string]int{PoolKey(testTenant, domain.ConnectionPoolName("pg_main")): 5}
	if got := countQueued(PlanRun(poolRun(streamReaders("orders", 4, 2), budgets, nil))); got != 2 {
		t.Errorf("promoted %d of a fan out of 4 data tasks, want 2 (4 of 5 connections)", got)
	}
}
