package domain

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
)

// DefaultMaxMapLength is the default cap on the instances of one expansion of
// a mapped task (ADR 0131 item 6), Airflow's core.max_map_length. The parser
// refuses a literal product above it; the server's scheduler.max_map_length
// may lower it.
const DefaultMaxMapLength = 1024

// MaxMapLengthCeiling is the highest value scheduler.max_map_length accepts
// (ADR 0131 item 6), until the tick benchmark at the per run cap has
// measured more.
const MaxMapLengthCeiling = 4096

// ErrTaskMappingNotRunnable refuses a mapped task at validation while the
// scheduler does not run mapped tasks yet (Spec 0001 step 1): a DAG version
// with one would run the task once, with its mapped argument missing.
var ErrTaskMappingNotRunnable = errors.New("dynamic task mapping (ADR 0131) is experimental and this release does not run mapped tasks yet")

// TaskMapping is the compiled form of @task .expand() and .partial().expand()
// (ADR 0131): the task runs as one instance per item of the cartesian product
// of its mapped arguments.
type TaskMapping struct {
	// Expand lists the mapped arguments in the order the call named them; the
	// last varies fastest, as in itertools.product.
	Expand []MappedArg `json:"expand"`
}

// MappedArg is one mapped argument: a literal list, or the whole return
// value of an upstream task. Exactly one of Values and FromTask is set.
type MappedArg struct {
	// Param is the function parameter that receives one item.
	Param string `json:"param"`
	// Values is a literal list of JSON values, kept raw so an item is sliced
	// byte for byte as the parser wrote it.
	Values []json.RawMessage `json:"values,omitempty"`
	// FromTask is the upstream task whose return value is mapped over: a list
	// by element, a dict by [key, value] pair.
	FromTask string `json:"from_task,omitempty"`
}

// validateTaskMappings checks the mapped tasks' shapes, then refuses any
// mapped task: the scheduler does not expand them yet (Spec 0001 step 1).
func (d *DAGSpec) validateTaskMappings() error {
	if err := d.validateTaskMappingShapes(); err != nil {
		return err
	}
	for _, t := range d.Tasks {
		if t.Mapping != nil {
			return fmt.Errorf("task %q is mapped with expand(): %w", t.TaskID, ErrTaskMappingNotRunnable)
		}
	}
	return nil
}

// validateTaskMappingShapes refuses the mappings the scheduler could not
// expand (Spec 0001, "Compiled form"): a mapping on a task that is not
// python, no or a repeated parameter, an entry with both sources or none, a
// source outside depends_on or itself mapped, a parameter also passed whole,
// and a literal product above DefaultMaxMapLength.
func (d *DAGSpec) validateTaskMappingShapes() error {
	mapped := make(map[string]bool, len(d.Tasks))
	for _, t := range d.Tasks {
		if t.Mapping != nil {
			mapped[t.TaskID] = true
		}
	}
	for i := range d.Tasks {
		if t := &d.Tasks[i]; t.Mapping != nil {
			if err := t.validateMapping(mapped); err != nil {
				return err
			}
		}
	}
	return nil
}

// validateMapping checks one mapped task; mapped names every mapped task of
// its DAG.
func (t *TaskSpec) validateMapping(mapped map[string]bool) error {
	if t.Type != TaskTypePython {
		return fmt.Errorf("task %q declares mapping on a %s task: only a python task can be mapped (@task .expand())", t.TaskID, t.Type)
	}
	if len(t.Mapping.Expand) == 0 {
		return fmt.Errorf("task %q declares mapping but maps no argument", t.TaskID)
	}
	seen := make(map[string]bool, len(t.Mapping.Expand))
	lengths := make([]int, 0, len(t.Mapping.Expand))
	for _, a := range t.Mapping.Expand {
		if err := t.validateMappedArg(a, seen, mapped); err != nil {
			return err
		}
		if a.FromTask == "" {
			lengths = append(lengths, len(a.Values))
		}
	}
	if n, ok := cappedProduct(lengths, DefaultMaxMapLength); !ok {
		return fmt.Errorf("task %q expands its literal lists into %s instances, above the cap of %d", t.TaskID, instancesText(n), DefaultMaxMapLength)
	}
	return nil
}

// validateMappedArg checks one mapped argument of t and records its name in
// seen.
func (t *TaskSpec) validateMappedArg(a MappedArg, seen, mapped map[string]bool) error {
	switch {
	case a.Param == "":
		return fmt.Errorf("task %q maps a parameter with no name", t.TaskID)
	case seen[a.Param]:
		return fmt.Errorf("task %q maps parameter %q twice", t.TaskID, a.Param)
	case a.FromTask != "" && len(a.Values) > 0:
		return fmt.Errorf("task %q maps parameter %q with both values and from_task", t.TaskID, a.Param)
	case a.FromTask == "" && len(a.Values) == 0:
		return fmt.Errorf("task %q maps parameter %q with neither values nor from_task", t.TaskID, a.Param)
	}
	seen[a.Param] = true
	if _, ok := t.CallArgs[a.Param]; ok {
		return fmt.Errorf("task %q maps parameter %q that is also a call_args literal", t.TaskID, a.Param)
	}
	if _, ok := t.XComInput[a.Param]; ok {
		return fmt.Errorf("task %q maps parameter %q that is also an xcom_input", t.TaskID, a.Param)
	}
	if a.FromTask == "" {
		return nil
	}
	if !slices.Contains(t.DependsOn, a.FromTask) {
		return fmt.Errorf("task %q maps parameter %q over task %q, which is not one of its depends_on", t.TaskID, a.Param, a.FromTask)
	}
	if mapped[a.FromTask] {
		return fmt.Errorf("task %q maps parameter %q over the output of mapped task %q, which is not supported yet (ADR 0131)", t.TaskID, a.Param, a.FromTask)
	}
	return nil
}

// cappedProduct multiplies lengths and reports whether the product is at
// most limit. A zero length makes the product zero whatever follows. A
// multiplication that would overflow int stops the fold and returns -1, so
// lengths that wrap around to a small number are still refused.
func cappedProduct(lengths []int, limit int) (int, bool) {
	if slices.Contains(lengths, 0) {
		return 0, true
	}
	product := 1
	for _, n := range lengths {
		if product > math.MaxInt/n {
			return -1, false
		}
		product *= n
	}
	return product, product <= limit
}

// instancesText names a product for an error: the number, or "more than
// int" when the fold stopped on an overflow.
func instancesText(n int) string {
	if n < 0 {
		return "more than " + strconv.Itoa(math.MaxInt)
	}
	return strconv.Itoa(n)
}

// MapItemIndexes turns the map index of an instance into the index of its item
// in each mapped argument, lengths being the arguments' lengths in expand
// order. It is a mixed radix decomposition with the last argument fastest,
// so 0..N-1 walk the cartesian product in itertools.product order (ADR 0131
// item 2). An index outside [0, N) or a length below 1 is an error.
func MapItemIndexes(mapIndex int, lengths []int) ([]int, error) {
	if len(lengths) == 0 {
		return nil, errors.New("map item indexes: no mapped argument")
	}
	total := 1
	for _, n := range lengths {
		if n < 1 {
			return nil, fmt.Errorf("map item indexes: length %d, want at least 1", n)
		}
		if total > math.MaxInt/n {
			return nil, fmt.Errorf("map item indexes: product of %v overflows", lengths)
		}
		total *= n
	}
	if mapIndex < 0 || mapIndex >= total {
		return nil, fmt.Errorf("map item indexes: map index %d outside [0, %d)", mapIndex, total)
	}
	out := make([]int, len(lengths))
	for k := len(lengths) - 1; k >= 0; k-- {
		out[k] = mapIndex % lengths[k]
		mapIndex /= lengths[k]
	}
	return out, nil
}

// MapSourceKind is the kind of value a mapping's source task returned, which
// the server records with its length when the value is written (ADR 0131
// item 5).
type MapSourceKind string

// Kinds of a mapping source's return value.
const (
	// MapSourceList is a JSON array, mapped over by element.
	MapSourceList MapSourceKind = "list"
	// MapSourceDict is a JSON object, mapped over by [key, value] pair.
	MapSourceDict MapSourceKind = "dict"
	// MapSourceOther is any other JSON value, which cannot be mapped over.
	MapSourceOther MapSourceKind = "other"
)

// MapLength is the record of one mapping source's return value: its kind
// and, for a list or a dict, its number of items.
type MapLength struct {
	Kind   MapSourceKind
	Length int
}
