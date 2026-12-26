package scheduler

import (
	"fmt"
	"math"

	"github.com/dexadata/dexaflow/internal/domain"
)

// Expansion is the decision for a mapped task whose placeholder the trigger
// rule moved out of none (ADR 0131 items 4 to 6): expand into Length
// instances, settle as skipped when Length is zero, or fail without retry
// with Failure as the note.
type Expansion struct {
	Length  int
	Failure string
}

// PlanExpansion decides one expansion of mapping from the lengths the server
// recorded for its sources (task id to record), capped at maxLength: zero or
// less means domain.DefaultMaxMapLength, and a value above
// domain.MaxMapLengthCeiling is the ceiling. It reads no value, so its cost is
// O(k) for k mapped arguments.
//
// Every source is checked first, in expand order, and the first one with no
// record or with a value that is neither a list nor a dict fails the task,
// even when another source is empty. Then the product is folded: a zero length
// makes it zero, and the fold stops before a multiplication could pass the
// cap, so it never overflows.
func PlanExpansion(mapping *domain.TaskMapping, sources map[string]domain.MapLength, maxLength int) Expansion {
	if mapping == nil || len(mapping.Expand) == 0 {
		return Expansion{Failure: "the task is mapped but maps no argument"}
	}
	limit := effectiveMaxMapLength(maxLength)
	lengths := make([]int, len(mapping.Expand))
	for i, a := range mapping.Expand {
		if a.FromTask == "" {
			lengths[i] = len(a.Values)
			continue
		}
		rec, ok := sources[a.FromTask]
		switch {
		case !ok:
			return Expansion{Failure: fmt.Sprintf("upstream %q wrote no return value to map over (parameter %q)", a.FromTask, a.Param)}
		case rec.Kind != domain.MapSourceList && rec.Kind != domain.MapSourceDict:
			return Expansion{Failure: fmt.Sprintf("upstream %q returned a value that is neither a list nor a dict, so parameter %q cannot be mapped over it", a.FromTask, a.Param)}
		case rec.Length < 0:
			return Expansion{Failure: fmt.Sprintf("upstream %q has a recorded length of %d, which cannot be expanded", a.FromTask, rec.Length)}
		}
		lengths[i] = rec.Length
	}
	product := 1
	for _, n := range lengths {
		if n == 0 {
			return Expansion{}
		}
	}
	for _, n := range lengths {
		if product > limit/n {
			return Expansion{Failure: fmt.Sprintf("the task expands into %s instances, above scheduler.max_map_length %d", productAbove(lengths, limit), limit)}
		}
		product *= n
	}
	return Expansion{Length: product}
}

// effectiveMaxMapLength is the cap PlanExpansion applies for a configured
// value (see PlanExpansion).
func effectiveMaxMapLength(configured int) int {
	if configured <= 0 {
		return domain.DefaultMaxMapLength
	}
	return min(configured, domain.MaxMapLengthCeiling)
}

// productAbove names, for a failure note, a product known to be above limit:
// the exact number when it fits an int, otherwise "more than" the largest
// int. Its lengths are all at least 1.
func productAbove(lengths []int, limit int) string {
	product := 1
	for _, n := range lengths {
		if product > math.MaxInt/n {
			return fmt.Sprintf("more than %d", math.MaxInt)
		}
		product *= n
	}
	return fmt.Sprint(product)
}
