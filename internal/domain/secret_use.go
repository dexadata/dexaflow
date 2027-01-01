package domain

import (
	"fmt"
	"slices"
	"sort"
	"strings"
)

// Secret kinds, as the scoping policy and the use permissions name them.
const (
	SecretKindVariables   = "variables"
	SecretKindConnections = "connections"
)

// Secret scoping policies (auth.secret_scoping, ADR 0055 D9), as SecretReach
// reads them. An empty or unknown policy reads as permissive, as delivery does.
const (
	secretScopingEnforce    = "enforce"
	secretScopingPermissive = "permissive"
	secretScopingOff        = "off"
)

// SecretReach is what the tasks of a DAG version receive of one secret kind
// under a scoping policy: the whole tenant vault (All), or the named secrets.
type SecretReach struct {
	All   bool
	Names []string
}

// covers reports whether r reaches every secret other reaches.
func (r SecretReach) covers(other SecretReach) bool {
	if r.All {
		return true
	}
	if other.All {
		return false
	}
	for _, n := range other.Names {
		if !slices.Contains(r.Names, n) {
			return false
		}
	}
	return true
}

// missing lists the names other reaches that r does not, sorted.
func (r SecretReach) missing(other SecretReach) []string {
	var out []string
	for _, n := range other.Names {
		if !slices.Contains(r.Names, n) {
			out = append(out, n)
		}
	}
	sort.Strings(out)
	return out
}

// SecretReach is what this version's tasks receive of kind
// (SecretKindVariables or SecretKindConnections) under policy, mirroring the
// agent's delivery: off delivers the whole vault; permissive delivers it to a
// task that declares nothing of the kind, unless the version is marked
// declared-only for it; enforce delivers only declared names. A task's own
// declaration wins over the DAG's, which it inherits when it declares none.
// The DAG-level declaration counts as reached too: a privileged deploy
// declared it for the DAG, so a task may take it up later.
func (d *DAGSpec) SecretReach(kind, policy string) SecretReach {
	if policy == secretScopingOff {
		return SecretReach{All: true}
	}
	dagLevel, declaredOnly := d.Variables, d.VariablesDeclaredOnly
	if kind == SecretKindConnections {
		dagLevel, declaredOnly = d.Connections, d.ConnectionsDeclaredOnly
	}
	permissive := policy != secretScopingEnforce && !declaredOnly
	seen := map[string]struct{}{}
	add := func(names []string) {
		for _, n := range names {
			seen[n] = struct{}{}
		}
	}
	add(dagLevel)
	for i := range d.Tasks {
		declared := d.Tasks[i].Variables
		if kind == SecretKindConnections {
			declared = d.Tasks[i].Connections
		}
		if len(declared) == 0 {
			declared = dagLevel
		}
		if len(declared) == 0 && permissive {
			return SecretReach{All: true}
		}
		add(declared)
	}
	names := make([]string, 0, len(seen))
	for n := range seen {
		names = append(names, n)
	}
	sort.Strings(names)
	return SecretReach{Names: names}
}

// UndeclaredTasks lists, in spec order, the tasks of this version that
// declare no secret of kind (SecretKindVariables or SecretKindConnections),
// on their own or through the DAG's declaration, in a version not already
// declared-only for kind. Under permissive they receive the whole tenant
// vault of that kind and under enforce none of it, so they are what the move
// to enforce takes something from (#3070); a task among them that reads no
// secret of the kind loses nothing.
func (d *DAGSpec) UndeclaredTasks(kind string) []string {
	dagLevel, declaredOnly := d.Variables, d.VariablesDeclaredOnly
	if kind == SecretKindConnections {
		dagLevel, declaredOnly = d.Connections, d.ConnectionsDeclaredOnly
	}
	if declaredOnly || len(dagLevel) > 0 {
		return nil
	}
	var out []string
	for i := range d.Tasks {
		declared := d.Tasks[i].Variables
		if kind == SecretKindConnections {
			declared = d.Tasks[i].Connections
		}
		if len(declared) == 0 {
			out = append(out, d.Tasks[i].TaskID)
		}
	}
	return out
}

// setDeclaredOnly marks the version declared-only for kind.
func (d *DAGSpec) setDeclaredOnly(kind string) {
	if kind == SecretKindConnections {
		d.ConnectionsDeclaredOnly = true
		return
	}
	d.VariablesDeclaredOnly = true
}

// ClearServerStamps drops what only the server may set on a spec, so a
// client cannot send it.
func (d *DAGSpec) ClearServerStamps() {
	d.VariablesDeclaredOnly, d.ConnectionsDeclaredOnly = false, false
}

// SecretUseGate keeps a principal that may deploy but not use secrets
// (use:variable, use:connection) from widening what a DAG's tasks receive:
// a version it registers, or makes current, may reach only the secrets the
// DAG's current version already reaches. Deploying runs the author's code
// with the DAG's secrets, so without it a deploy-only principal reads every
// secret of the tenant by deploying a DAG that prints its environment.
type SecretUseGate struct {
	// Policy is the server's auth.secret_scoping. Under off every task
	// receives the whole vault, so the gate has nothing to hold and lets
	// everything through.
	Policy string
	// MayUseVariables and MayUseConnections say the principal holds
	// use:variable and use:connection, which lift the gate for that kind.
	MayUseVariables   bool
	MayUseConnections bool
}

// Open reports whether the gate lets everything through.
func (g SecretUseGate) Open() bool {
	return g.Policy == secretScopingOff || (g.MayUseVariables && g.MayUseConnections)
}

// Stamp admits next as a new version of a DAG whose current version is
// current (nil for a new DAG). Under permissive, a version that would
// receive the whole vault of a kind its current version does not is marked
// declared-only for that kind instead of refused, so a deploy-only principal
// can still push a DAG that uses no secrets. A version that declares a name
// its current version does not reach is refused with ErrSecretUseDenied.
func (g SecretUseGate) Stamp(current *DAGSpec, next *DAGSpec) error {
	if g.Open() {
		return nil
	}
	for _, kind := range g.gatedKinds() {
		// The mark is decided as under permissive whatever the policy is
		// now: a version admitted unmarked under enforce would otherwise
		// receive the whole vault the day the operator turns permissive on.
		if next.SecretReach(kind, secretScopingPermissive).All && !reachOf(current, kind, secretScopingPermissive).All {
			next.setDeclaredOnly(kind)
		}
	}
	return g.Check(current, *next)
}

// Marked reports whether the gate marked next declared-only for a kind the
// spec did not already carry, for the register to warn about it.
func Marked(before, after DAGSpec) []string {
	var kinds []string
	if after.VariablesDeclaredOnly && !before.VariablesDeclaredOnly {
		kinds = append(kinds, SecretKindVariables)
	}
	if after.ConnectionsDeclaredOnly && !before.ConnectionsDeclaredOnly {
		kinds = append(kinds, SecretKindConnections)
	}
	return kinds
}

// Check admits target, an already registered version, as the DAG's current
// version in place of current: it may reach only what current reaches.
func (g SecretUseGate) Check(current *DAGSpec, target DAGSpec) error {
	if g.Open() {
		return nil
	}
	var refused []string
	for _, kind := range g.gatedKinds() {
		// Under the policy in force, and under permissive too, so a version
		// that reaches more only once the operator turns permissive on is
		// refused now rather than then.
		approved := reachOf(current, kind, g.Policy)
		reach := target.SecretReach(kind, g.Policy)
		if approved.covers(reach) && reachOf(current, kind, secretScopingPermissive).covers(target.SecretReach(kind, secretScopingPermissive)) {
			continue
		}
		if !reach.All && approved.covers(reach) {
			reach = target.SecretReach(kind, secretScopingPermissive)
		}
		perm := "use:variable"
		if kind == SecretKindConnections {
			perm = "use:connection"
		}
		if reach.All {
			refused = append(refused, fmt.Sprintf("every %s of the tenant (needs %s)", strings.TrimSuffix(kind, "s"), perm))
			continue
		}
		refused = append(refused, fmt.Sprintf("%s %s (needs %s)", kind, strings.Join(approved.missing(reach), ", "), perm))
	}
	if len(refused) == 0 {
		return nil
	}
	return Safef(ErrSecretUseDenied,
		"dag %q would receive %s that its current version does not; a principal with that permission must deploy it first",
		target.DagID, strings.Join(refused, " and "))
}

// gatedKinds lists the kinds the principal may not use.
func (g SecretUseGate) gatedKinds() []string {
	var kinds []string
	if !g.MayUseVariables {
		kinds = append(kinds, SecretKindVariables)
	}
	if !g.MayUseConnections {
		kinds = append(kinds, SecretKindConnections)
	}
	return kinds
}

// reachOf is current's reach of kind, nothing when there is no current
// version.
func reachOf(current *DAGSpec, kind, policy string) SecretReach {
	if current == nil {
		return SecretReach{}
	}
	return current.SecretReach(kind, policy)
}
