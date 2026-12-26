package domain

import (
	"fmt"
	"slices"
	"strings"
)

// ConnectionPoolPrefix starts the name of the pool that limits the reads of
// one connection (ADR 0128 item 4). A connection id never holds a colon, so
// the pool of a connection cannot collide with another connection's, and a
// pool an operator names without the prefix is never taken for one.
const ConnectionPoolPrefix = "connection:"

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
// no pool in its source connection's pool (ADR 0128 item 4). The register
// calls it before hashing, so a version's spec names the pool each reader
// draws on; the compiler may call it too and gets the same spec. A task that
// names a pool keeps it, and Validate refuses it when it is not the
// connection's. It runs in O(tasks).
func (d *DAGSpec) AssignConnectionPools() {
	for i := range d.Tasks {
		if d.Tasks[i].Pool != "" {
			continue
		}
		if pool, ok := d.sourcePool(d.Tasks[i]); ok {
			d.Tasks[i].Pool = pool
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
