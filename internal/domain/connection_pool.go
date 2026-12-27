package domain

import (
	"fmt"
	"slices"
	"strings"
)

// ConnectionPoolPrefix starts the name of the pool that limits the reads of
// one connection (ADR 0128 item 4). The name is the prefix followed by the
// whole connection id, so two connections never share a pool, and a pool an
// operator names without the prefix is never taken for one.
const ConnectionPoolPrefix = "connection:"

// DefaultStreamDataConnections is how many connections a data task that sets
// no pool_slots opens to its source, and so the slots it takes in the
// connection's pool: a snapshot holder plus one reader. The plan task opens
// one. The engine is handed the task's pool_slots as its connection limit.
const DefaultStreamDataConnections = 2

// ConnectionPoolName is the pool that limits the concurrent reads of the
// connection connID: every stream task that reads it draws on this pool, and
// a data task takes as many slots as the connections it opens.
func ConnectionPoolName(connID string) string { return ConnectionPoolPrefix + connID }

// IsConnectionPool reports whether pool is the pool of a connection. The
// scheduler never lets such a pool run unlimited when the tenant has not
// defined it.
func IsConnectionPool(pool string) bool {
	return len(pool) > len(ConnectionPoolPrefix) && strings.HasPrefix(pool, ConnectionPoolPrefix)
}

// readsSource reports whether a stream task opens connections to its
// stream's source: the plan fixes the view and the splits there, and each
// data task reads its splits. The commit task only touches the sink.
func (t TaskSpec) readsSource() bool {
	return t.Stream != nil && (t.Stream.Role == StreamRolePlan || t.Stream.Role == StreamRoleData)
}

// sourcePool is the connection pool a reading stream task must draw on, and
// false for a task that reads no source or names a stream d does not define.
func (d *DAGSpec) sourcePool(t TaskSpec) (string, bool) {
	if !t.IsEngineTask() || !t.readsSource() {
		return "", false
	}
	stream, ok := d.Streams[t.Stream.Name]
	if !ok || stream.Source.ConnID == "" {
		return "", false
	}
	return ConnectionPoolName(stream.Source.ConnID), true
}

// AssignConnectionPools puts every stream task that reads a source and names
// no pool in its source connection's pool, and sizes it in connections (ADR
// 0128 item 4): a data task that sets no pool_slots takes
// DefaultStreamDataConnections, the plan task keeps its default of one. The
// register calls it before hashing, so a version's spec names the pool and
// the slots each reader draws on; the compiler may call it too and gets the
// same spec. A task that names a pool or a size keeps it, and Validate
// refuses a pool that is not the connection's. It runs in O(tasks).
func (d *DAGSpec) AssignConnectionPools() {
	for i := range d.Tasks {
		t := &d.Tasks[i]
		pool, ok := d.sourcePool(*t)
		if !ok {
			continue
		}
		if t.Pool == "" {
			t.Pool = pool
		}
		if t.PoolSlots == 0 && t.Stream.Role == StreamRoleData {
			t.PoolSlots = DefaultStreamDataConnections
		}
	}
}

// ConnectionPools lists, once each and sorted, the connection pools d's
// stream tasks read through, nil when none does. The register creates the
// ones the tenant lacks.
func (d *DAGSpec) ConnectionPools() []string {
	var pools []string
	for _, t := range d.Tasks {
		if pool, ok := d.sourcePool(t); ok && !slices.Contains(pools, pool) {
			pools = append(pools, pool)
		}
	}
	slices.Sort(pools)
	return pools
}

// validateReaderPool refuses a reading stream task that names a pool other
// than its source connection's: it would read outside the connection's limit.
// An empty pool is left to AssignConnectionPools.
func (d *DAGSpec) validateReaderPool(t TaskSpec) error {
	want, ok := d.sourcePool(t)
	if !ok || t.Pool == "" || t.Pool == want {
		return nil
	}
	return fmt.Errorf("stream task %q reads its source through pool %q; a %s task draws on the pool of its source connection, %q (ADR 0128): remove its pool",
		t.TaskID, t.Pool, t.Stream.Role, want)
}

// ComputeSize is the task's size in executor units (ADR 0066 §3): its
// EffectivePoolSlots, except in a pool named for a connection, where a slot is
// a source connection and not compute (ADR 0128 item 4). Such a task is size 1
// whatever its pool_slots: it gets one unit, must fit in one unit, is outside
// executor.unit.max_size and may use a warm worker. Its pool_slots still weigh
// the pool and the tenant's max_task_pool_slots.
func (t TaskSpec) ComputeSize() int {
	if IsConnectionPool(t.Pool) {
		return 1
	}
	return t.EffectivePoolSlots()
}
