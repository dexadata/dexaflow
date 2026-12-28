package domain

import "sort"

// ParamNames returns the names of the DAG's Params in their declared order:
// ParamOrder first (skipping a name Params does not have, or one listed
// twice), then any param ParamOrder leaves out, by name. Without ParamOrder
// it is name order, as before the compiler recorded the order.
func (d *DAGSpec) ParamNames() []string {
	names := make([]string, 0, len(d.Params))
	seen := make(map[string]bool, len(d.Params))
	for _, name := range d.ParamOrder {
		if _, ok := d.Params[name]; ok && !seen[name] {
			seen[name] = true
			names = append(names, name)
		}
	}
	rest := make([]string, 0, len(d.Params)-len(names))
	for name := range d.Params {
		if !seen[name] {
			rest = append(rest, name)
		}
	}
	sort.Strings(rest)
	return append(names, rest...)
}
