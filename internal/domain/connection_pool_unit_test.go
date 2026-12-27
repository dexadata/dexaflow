package domain

import (
	"strings"
	"testing"
)

// In a pool named for a connection a slot is a source connection, not
// compute (ADR 0066 amendment for ADR 0128 item 4): under executor.unit the
// task is sized, checked and placed as size 1, and its pool_slots weigh only
// the pool.

func readerTask(slots int, res *Resources) TaskSpec {
	return TaskSpec{TaskID: "orders__data", Pool: ConnectionPoolName("pg_main"), PoolSlots: slots, Resources: res}
}

func TestComputeSize(t *testing.T) {
	cases := map[string]struct {
		task TaskSpec
		want int
	}{
		"connection pool, 2 slots":             {readerTask(2, nil), 1},
		"connection pool, slots unset":         {readerTask(0, nil), 1},
		"compute pool, 2 slots":                {TaskSpec{Pool: "analytics", PoolSlots: 2}, 2},
		"no pool, 3 slots":                     {TaskSpec{PoolSlots: 3}, 3},
		"bare prefix is not a connection pool": {TaskSpec{Pool: ConnectionPoolPrefix, PoolSlots: 2}, 2},
		"python task sharing the pool":         {TaskSpec{TaskID: "py", Type: TaskTypePython, Pool: ConnectionPoolName("pg_main"), PoolSlots: 3}, 1},
	}
	for name, c := range cases {
		if got := c.task.ComputeSize(); got != c.want {
			t.Errorf("%s: ComputeSize = %d, want %d", name, got, c.want)
		}
		if got, want := c.task.EffectivePoolSlots(), max(c.task.PoolSlots, 1); got != want {
			t.Errorf("%s: EffectivePoolSlots = %d, want %d (the pool weight is unchanged)", name, got, want)
		}
	}
}

func TestResourceUnitApplySizesAConnectionPoolTaskAsOneUnit(t *testing.T) {
	u := mustUnit(t)
	got := u.Apply(readerTask(2, nil))
	if got.Requests.CPU != "250m" || got.Limits.CPU != "250m" || got.Requests.Memory != "512Mi" || got.Limits.Memory != "512Mi" {
		t.Errorf("reader with 2 connections: Apply = %+v / %+v, want 1 unit", got.Requests, got.Limits)
	}
	got = u.Apply(TaskSpec{TaskID: "py", Pool: "analytics", PoolSlots: 2})
	if got.Limits.CPU != "500m" || got.Limits.Memory != "1Gi" {
		t.Errorf("compute task of size 2: Apply limits = %+v, want 2 units", got.Limits)
	}
}

func TestResourceUnitCheckAConnectionPoolTaskFitsInOneUnit(t *testing.T) {
	oneUnit := &Resources{Limits: &ResourceQuantity{CPU: "250m", Memory: "512Mi"}}
	twoUnits := &Resources{Limits: &ResourceQuantity{CPU: "500m"}}
	if w, r := mustUnit(t).Check(readerTask(2, oneUnit)); w != nil || r != nil {
		t.Errorf("reader declaring 1 unit: Check = %v, %v; want it to fit", w, r)
	}
	r := refusedBy(mustUnit(t), readerTask(2, twoUnits))
	if r == nil {
		t.Fatal("reader with 2 connections declaring 2 units of CPU must not fit: its pod is 1 unit")
	}
	msg := r.Error()
	for _, want := range []string{`"orders__data"`, `"connection:pg_main"`, "connections", "250m", "512Mi", "need 2 units", "lower its resources"} {
		if !strings.Contains(msg, want) {
			t.Errorf("misfit %q should contain %q", msg, want)
		}
	}
	for _, never := range []string{"size:", "pool_slots"} {
		if strings.Contains(msg, never) {
			t.Errorf("misfit %q must not tell the author to raise %q: that raises its connections", msg, never)
		}
	}
	warned, refused := unitWith(t, ResourceUnitConfig{Enforce: UnitEnforceWarn}).Check(readerTask(2, twoUnits))
	if warned == nil || refused != nil {
		t.Errorf("under warn: Check = %v, %v; want a warning, not a refusal", warned, refused)
	}
}

func TestResourceUnitMaxSizeIgnoresConnections(t *testing.T) {
	u := unitWith(t, ResourceUnitConfig{MaxSize: 2})
	if err := refusedBy(u, readerTask(3, nil)); err != nil {
		t.Errorf("reader with 3 connections under max_size 2: refused %v; its pod is 1 unit", err)
	}
	if err := refusedBy(u, TaskSpec{TaskID: "py", Pool: "analytics", PoolSlots: 3}); err == nil {
		t.Error("compute task of size 3 under max_size 2 must stay refused")
	}
}

func TestResourceUnitWarmPlacementOfAConnectionPoolTask(t *testing.T) {
	unit := mustUnit(t)
	policy := WarmPolicy{Enabled: true, Unit: unit}
	small := &Resources{Limits: &ResourceQuantity{CPU: "100m"}}
	cases := []struct {
		name string
		task TaskSpec
		want string
	}{
		{"reader, 2 connections", readerTask(2, nil), ""},
		{"reader, own resources", readerTask(2, small), "resources set (a warm pod is 1 unit)"},
		{"compute task, size 2", TaskSpec{Pool: "analytics", PoolSlots: 2}, "size 2 is above the warm pod's 1 unit"},
	}
	for _, c := range cases {
		if got := policy.DedicatedReason(WarmVersion{Image: "etl:v1"}, c.task); got != c.want {
			t.Errorf("%s: DedicatedReason = %q, want %q", c.name, got, c.want)
		}
		if got := unit.WarmEligible(c.task); got != (c.want == "") {
			t.Errorf("%s: WarmEligible = %v, want %v", c.name, got, c.want == "")
		}
	}
}

// The tenant limit weighs the pool, so a reader's connections still count, and
// the refusal names them as connections (an undefined connection pool falls to
// default_pool, where those slots must fit).
func TestCheckTaskPoolSlotsNamesConnections(t *testing.T) {
	spec := DAGSpec{DagID: "etl", Tasks: []TaskSpec{readerTask(2, nil)}}
	err := CheckTaskPoolSlots(spec, 1)
	if err == nil {
		t.Fatal("a reader with 2 connections must not pass max_task_pool_slots 1")
	}
	if !strings.Contains(err.Error(), "opens 2 connections (pool_slots)") {
		t.Errorf("error %q should name the connections", err)
	}
	if err := CheckTaskPoolSlots(spec, 2); err != nil {
		t.Errorf("max_task_pool_slots 2: %v", err)
	}
	compute := DAGSpec{DagID: "etl", Tasks: []TaskSpec{{TaskID: "py", PoolSlots: 2}}}
	if err := CheckTaskPoolSlots(compute, 1); err == nil || !strings.Contains(err.Error(), "is size 2 (pool_slots)") {
		t.Errorf("compute task message changed: %v", err)
	}
}

// A Python task that names a connection pool by hand to share a source's limit
// is sized by the same rule: its pool_slots there are connections, so they buy
// it no compute. It runs in one unit and its resources must fit in one.
func TestResourceUnitSizesAPythonTaskInAConnectionPoolAsOneUnit(t *testing.T) {
	u := mustUnit(t)
	py := TaskSpec{TaskID: "extract", Type: TaskTypePython, Entrypoint: "dag:extract", Pool: ConnectionPoolName("pg_main"), PoolSlots: 3}
	if got := u.Apply(py); got.Limits.CPU != "250m" || got.Limits.Memory != "512Mi" {
		t.Errorf("Apply limits = %+v, want 1 unit whatever its 3 slots", got.Limits)
	}
	py.Resources = &Resources{Limits: &ResourceQuantity{CPU: "750m"}}
	r := refusedBy(u, py)
	if r == nil || !strings.Contains(r.Error(), "lower its resources to one unit") || strings.Contains(r.Error(), "size:") {
		t.Errorf("python task declaring 3 units in a connection pool: refused %v, want the lower resources message", r)
	}
}
