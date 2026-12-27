package scheduler

import (
	"encoding/json"
	"math"
	"strings"
	"testing"

	"github.com/dexadata/dexaflow/internal/domain"
)

func lit(param string, n int) domain.MappedArg {
	values := make([]json.RawMessage, n)
	for i := range values {
		values[i] = json.RawMessage("1")
	}
	return domain.MappedArg{Param: param, Values: values}
}

func from(param, task string) domain.MappedArg {
	return domain.MappedArg{Param: param, FromTask: task}
}

// PlanExpansion decides one expansion from the mapping and the recorded
// lengths of its sources, without reading a value (ADR 0131 items 4 to 6).
func TestPlanExpansion(t *testing.T) {
	list := func(n int) domain.MapLength { return domain.MapLength{Kind: domain.MapSourceList, Length: n} }
	sources := map[string]domain.MapLength{
		"three": list(3),
		"empty": list(0),
		"dict":  {Kind: domain.MapSourceDict, Length: 4},
		"other": {Kind: domain.MapSourceOther},
		"huge":  list(math.MaxInt / 2),
		"minus": list(-1),
	}
	cases := []struct {
		name    string
		expand  []domain.MappedArg
		max     int
		length  int
		failure string
	}{
		{"one literal", []domain.MappedArg{lit("x", 5)}, 0, 5, ""},
		{"one upstream list", []domain.MappedArg{from("x", "three")}, 0, 3, ""},
		{"a dict maps by item", []domain.MappedArg{from("x", "dict")}, 0, 4, ""},
		{"product", []domain.MappedArg{from("x", "three"), lit("y", 2), from("z", "dict")}, 0, 24, ""},
		{"an empty list skips", []domain.MappedArg{from("x", "empty")}, 0, 0, ""},
		{"zero wins over a huge one", []domain.MappedArg{from("x", "huge"), from("y", "empty"), from("z", "huge")}, 0, 0, ""},
		{"exactly the cap", []domain.MappedArg{from("x", "three"), lit("y", 2)}, 6, 6, ""},
		{"one above the cap", []domain.MappedArg{from("x", "three"), lit("y", 2)}, 5, 0, "expands into 6 instances, above scheduler.max_map_length 5"},
		{"the default cap", []domain.MappedArg{lit("x", 1024), lit("y", 1)}, 0, 1024, ""},
		{"above the default cap", []domain.MappedArg{lit("x", 1025)}, 0, 0, "above scheduler.max_map_length 1024"},
		{"a cap above the ceiling is the ceiling", []domain.MappedArg{lit("x", 4097)}, 1 << 30, 0, "above scheduler.max_map_length 4096"},
		{"the ceiling itself is allowed", []domain.MappedArg{lit("x", 4096)}, 1 << 30, 4096, ""},
		{"the largest exact product is named", []domain.MappedArg{from("x", "huge"), lit("y", 2)}, 0, 0, "expands into 9223372036854775806 instances"},
		{"overflow is refused", []domain.MappedArg{from("x", "huge"), from("y", "huge"), lit("z", 3)}, 0, 0, "more than"},
		{"no record", []domain.MappedArg{lit("x", 2), from("y", "ghost")}, 0, 0, `upstream "ghost" wrote no return value to map over`},
		{"not a list or a dict", []domain.MappedArg{from("x", "other")}, 0, 0, `upstream "other" returned a value that is neither a list nor a dict`},
		{"a negative record", []domain.MappedArg{from("x", "minus")}, 0, 0, `upstream "minus" has a recorded length of -1`},
		{"the first bad source is named", []domain.MappedArg{from("x", "other"), from("y", "ghost")}, 0, 0, `upstream "other"`},
		{"a bad source fails even after a zero", []domain.MappedArg{from("x", "empty"), from("y", "ghost")}, 0, 0, `upstream "ghost"`},
	}
	for _, c := range cases {
		got := PlanExpansion(&domain.TaskMapping{Expand: c.expand}, sources, c.max)
		if c.failure == "" {
			if got.Failure != "" || got.Length != c.length {
				t.Errorf("%s: PlanExpansion = %+v, want length %d", c.name, got, c.length)
			}
			continue
		}
		if got.Length != 0 || !strings.Contains(got.Failure, c.failure) {
			t.Errorf("%s: PlanExpansion = %+v, want a failure with %q", c.name, got, c.failure)
		}
	}
}

// A mapping with no argument cannot reach the planner (validation refuses
// it), but if it did it must not expand into one instance.
func TestPlanExpansionWithNoArgumentFails(t *testing.T) {
	for _, m := range []*domain.TaskMapping{nil, {}} {
		if got := PlanExpansion(m, nil, 0); got.Failure == "" {
			t.Errorf("PlanExpansion(%+v) = %+v, want a failure", m, got)
		}
	}
}
