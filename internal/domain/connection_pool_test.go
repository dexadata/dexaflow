package domain

import (
	"slices"
	"strings"
	"testing"
)

// The pool of a connection is the connection id under a fixed prefix (ADR
// 0128 item 4), and only such a name is a connection pool.
func TestConnectionPoolName(t *testing.T) {
	if got := ConnectionPoolName("pg_main"); got != "connection:pg_main" {
		t.Fatalf("ConnectionPoolName = %q, want connection:pg_main", got)
	}
	for name, want := range map[string]bool{
		"connection:pg_main": true,
		"connection:":        false, // the prefix alone names no connection
		"connection":         false,
		"pg_main":            false,
		"default_pool":       false,
		"":                   false,
		"xconnection:pg":     false,
	} {
		if got := IsConnectionPool(name); got != want {
			t.Errorf("IsConnectionPool(%q) = %v, want %v", name, got, want)
		}
	}
}

// AssignConnectionPools puts every task that reads the source (plan and data)
// in its source connection's pool, and leaves the commit task, a task that
// already names that pool and every other task alone.
func TestAssignConnectionPools(t *testing.T) {
	tasks := streamTasks()
	second := tasks[1]
	second.TaskID, second.Pool = "orders.data_2", "connection:pg_main"
	other := TaskSpec{TaskID: "notify", Type: TaskTypePython, Entrypoint: "dag:notify", Pool: "alerts"}
	spec := streamDAG(append(tasks, second, other)...)

	spec.AssignConnectionPools()

	want := map[string]string{
		"orders.plan":   "connection:pg_main",
		"orders.data":   "connection:pg_main",
		"orders.data_2": "connection:pg_main",
		"orders.commit": "",
		"notify":        "alerts",
	}
	for _, task := range spec.Tasks {
		if task.Pool != want[task.TaskID] {
			t.Errorf("task %s pool = %q, want %q", task.TaskID, task.Pool, want[task.TaskID])
		}
	}
	if err := spec.Validate(); err != nil {
		t.Fatalf("Validate() after AssignConnectionPools = %v, want nil", err)
	}
}

// AssignConnectionPools assigns nothing that validation must refuse instead:
// a reader naming another pool keeps it, and a task naming an unknown stream,
// a stream with no source connection, or carrying a stream without being a
// stream task gets no pool. Validation then reports the real fault.
func TestAssignConnectionPoolsLeavesFaultsToValidation(t *testing.T) {
	cases := map[string]func(*DAGSpec){
		"other pool":     func(d *DAGSpec) { d.Tasks[1].Pool = "default_pool" },
		"unknown stream": func(d *DAGSpec) { d.Tasks[1].Stream = &TaskStream{Name: "missing", Role: StreamRoleData} },
		"unknown role":   func(d *DAGSpec) { d.Tasks[1].Stream = &TaskStream{Name: "orders", Role: "extract"} },
		"no source connection": func(d *DAGSpec) {
			s := d.Streams["orders"]
			s.Source.ConnID = ""
			d.Streams["orders"] = s
		},
		"not a stream task": func(d *DAGSpec) { d.Tasks[1].Type, d.Tasks[1].Entrypoint = TaskTypePython, "dag:data" },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			spec := streamDAG(streamTasks()...)
			mutate(spec)
			before := spec.Tasks[1].Pool
			spec.AssignConnectionPools()
			if spec.Tasks[1].Pool != before {
				t.Errorf("pool = %q, want %q kept", spec.Tasks[1].Pool, before)
			}
			if err := spec.Validate(); err == nil {
				t.Error("Validate() = nil, want the fault reported")
			}
		})
	}
}

// Two streams reading one connection share its pool; ConnectionPools lists
// each pool once, sorted, and only for tasks that read.
func TestConnectionPoolsAreDistinctAndSorted(t *testing.T) {
	spec := streamDAG(streamTasks()...)
	other := ordersStream()
	other.Source.ConnID = "mysql_crm"
	spec.Streams["customers"] = other
	third := ordersStream()
	spec.Streams["items"] = third // same source as orders
	for _, name := range []string{"customers", "items"} {
		for _, role := range []StreamRole{StreamRolePlan, StreamRoleData, StreamRoleCommit} {
			spec.Tasks = append(spec.Tasks, TaskSpec{
				TaskID: name + "." + string(role), Type: TaskTypeStream,
				Stream: &TaskStream{Name: name, Role: role},
			})
		}
	}
	// Every stream writes to "lake", which no task reads: no pool for it.
	spec.AssignConnectionPools()
	got := spec.ConnectionPools()
	want := []string{"connection:mysql_crm", "connection:pg_main"}
	if !slices.Equal(got, want) {
		t.Fatalf("ConnectionPools = %v, want %v", got, want)
	}
	if got := streamDAG(TaskSpec{TaskID: "a", Type: TaskTypePython}).ConnectionPools(); got != nil {
		t.Fatalf("ConnectionPools of a DAG without streams = %v, want nil", got)
	}
}

// A reading task that names any other pool would escape its connection's
// limit, so validation refuses it, naming the pool it must use. The commit
// task may name any pool.
func TestStreamReaderPoolIsTheConnectionPool(t *testing.T) {
	for _, role := range []StreamRole{StreamRolePlan, StreamRoleData} {
		t.Run(string(role), func(t *testing.T) {
			tasks := streamTasks()
			for i := range tasks {
				if tasks[i].Stream.Role == role {
					tasks[i].Pool = "default_pool"
				}
			}
			err := streamDAG(tasks...).Validate()
			if err == nil {
				t.Fatal("Validate() = nil, want a refusal for a reader outside its connection pool")
			}
			for _, part := range []string{`"orders.` + string(role) + `"`, `"default_pool"`, `"connection:pg_main"`} {
				if !strings.Contains(err.Error(), part) {
					t.Errorf("error %q does not name %s", err, part)
				}
			}
		})
	}
	tasks := streamTasks()
	tasks[2].Pool = "lake_writes"
	if err := streamDAG(tasks...).Validate(); err != nil {
		t.Fatalf("Validate() with a commit task in its own pool = %v, want nil", err)
	}
}

// A slot of a connection pool is a connection (ADR 0128 item 4): a data task
// that sets no pool_slots opens DefaultStreamDataConnections (a snapshot
// holder plus one reader), the plan task opens one, and a size the author or
// the compiler set is kept. The commit task is left alone.
func TestAssignConnectionPoolsSizesReadersInConnections(t *testing.T) {
	tasks := streamTasks()
	sized := tasks[1]
	sized.TaskID, sized.PoolSlots = "orders.data_2", 6
	spec := streamDAG(append(tasks, sized)...)
	spec.AssignConnectionPools()
	want := map[string]int{"orders.plan": 0, "orders.data": DefaultStreamDataConnections, "orders.data_2": 6, "orders.commit": 0}
	for _, task := range spec.Tasks {
		if task.PoolSlots != want[task.TaskID] {
			t.Errorf("task %s pool_slots = %d, want %d", task.TaskID, task.PoolSlots, want[task.TaskID])
		}
	}
	if DefaultStreamDataConnections != 2 {
		t.Errorf("DefaultStreamDataConnections = %d, want 2 (a snapshot holder plus one reader)", DefaultStreamDataConnections)
	}
	if spec.Tasks[0].EffectivePoolSlots() != 1 {
		t.Errorf("plan task takes %d slots, want 1", spec.Tasks[0].EffectivePoolSlots())
	}
}

// The pool name is derived from the connection id alone and keeps it whole:
// an id at the schema's 250 character limit, or with characters a pool name
// of its own would rarely hold, maps to one pool and back.
func TestConnectionPoolNameKeepsTheWholeID(t *testing.T) {
	for _, id := range []string{strings.Repeat("a", 250), "pg.main-01_x", "a:b", "ünï code", "conn%2Fx"} {
		pool := ConnectionPoolName(id)
		if !IsConnectionPool(pool) || strings.TrimPrefix(pool, ConnectionPoolPrefix) != id {
			t.Errorf("ConnectionPoolName(%q) = %q, not a connection pool for that id", id, pool)
		}
	}
}

// A stream compiled to N data tasks (static fan out, #2961: data_0 to
// data_N-1 between plan and commit) puts every one of them in the source
// connection's pool at the default connection count, not only the first; a
// size the compiler copied from a tasks: override is kept on each.
func TestAssignConnectionPoolsCoversEveryDataTaskOfAFanOut(t *testing.T) {
	tasks := streamTasks()
	plan, commit := tasks[0], tasks[2]
	fan := make([]TaskSpec, 0, 6)
	fan = append(fan, plan)
	ids := make([]string, 0, 4)
	for i := range 4 {
		d := tasks[1]
		d.TaskID = "orders.data_" + string(rune('0'+i))
		ids = append(ids, d.TaskID)
		fan = append(fan, d)
	}
	commit.DependsOn = ids
	fan = append(fan, commit)
	spec := streamDAG(slices.Clone(fan)...)
	spec.AssignConnectionPools()
	for _, task := range spec.Tasks[1:5] {
		if task.Pool != "connection:pg_main" || task.PoolSlots != DefaultStreamDataConnections {
			t.Errorf("fan out task %s = pool %q, %d slots; want connection:pg_main, %d", task.TaskID, task.Pool, task.PoolSlots, DefaultStreamDataConnections)
		}
	}
	if err := spec.Validate(); err != nil {
		t.Fatalf("Validate() = %v", err)
	}

	sized := streamDAG(slices.Clone(fan)...)
	for i := 1; i <= 4; i++ {
		sized.Tasks[i].PoolSlots = 3
	}
	sized.AssignConnectionPools()
	for _, task := range sized.Tasks[1:5] {
		if task.PoolSlots != 3 {
			t.Errorf("fan out task %s pool_slots = %d, want the override's 3", task.TaskID, task.PoolSlots)
		}
	}
}
