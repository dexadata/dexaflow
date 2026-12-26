package domain

import (
	"encoding/json"
	"errors"
	"math"
	"slices"
	"strings"
	"testing"
)

func literal(param string, values ...any) MappedArg {
	raw := make([]json.RawMessage, len(values))
	for i, v := range values {
		b, err := json.Marshal(v)
		if err != nil {
			panic(err)
		}
		raw[i] = b
	}
	return MappedArg{Param: param, Values: raw}
}

func mappedDAG(m *TaskMapping) *DAGSpec {
	return &DAGSpec{Tasks: []TaskSpec{
		{TaskID: "items", Type: TaskTypePython, Entrypoint: "dag:items"},
		{TaskID: "square", Type: TaskTypePython, Entrypoint: "dag:square", DependsOn: []string{"items"},
			CallArgs: map[string]any{"factor": 2}, XComInput: map[string][]string{"y": {"items"}}, Mapping: m},
	}}
}

// The shapes of a mapped task the scheduler cannot run are refused while the
// author is looking (ADR 0131, Spec 0001).
func TestValidateTaskMappingShapes(t *testing.T) {
	good := []*TaskMapping{
		{Expand: []MappedArg{{Param: "x", FromTask: "items"}}},
		{Expand: []MappedArg{literal("x", 1, 2), {Param: "z", FromTask: "items"}}},
		{Expand: []MappedArg{literal("x", slices.Repeat([]any{1}, 32)...), literal("z", slices.Repeat([]any{1}, 32)...)}},
	}
	for _, m := range good {
		if err := mappedDAG(m).validateTaskMappingShapes(); err != nil {
			t.Errorf("%+v: %v", m, err)
		}
	}
	bad := map[string]*TaskMapping{
		"maps no argument":              {},
		"maps a parameter with no name": {Expand: []MappedArg{literal("", 1)}},
		"maps parameter \"x\" twice":    {Expand: []MappedArg{literal("x", 1), literal("x", 2)}},
		"both values and from_task":     {Expand: []MappedArg{{Param: "x", FromTask: "items", Values: literal("x", 1).Values}}},
		"neither values nor from_task":  {Expand: []MappedArg{{Param: "x"}}},
		"not one of its depends_on":     {Expand: []MappedArg{{Param: "x", FromTask: "ghost"}}},
		"also a call_args":              {Expand: []MappedArg{literal("factor", 1)}},
		"also an xcom_input":            {Expand: []MappedArg{literal("y", 1)}},
		"1056 instances, above the cap": {Expand: []MappedArg{literal("x", slices.Repeat([]any{1}, 33)...), literal("z", slices.Repeat([]any{1}, 32)...)}},
	}
	for want, m := range bad {
		err := mappedDAG(m).validateTaskMappingShapes()
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: err = %v", want, err)
		}
	}

	chained := mappedDAG(&TaskMapping{Expand: []MappedArg{{Param: "x", FromTask: "items"}}})
	chained.Tasks[0].Mapping = &TaskMapping{Expand: []MappedArg{literal("v", 1)}}
	if err := chained.validateTaskMappingShapes(); err == nil || !strings.Contains(err.Error(), "over the output of mapped task \"items\"") {
		t.Errorf("chained mapping: %v", err)
	}
	bash := mappedDAG(&TaskMapping{Expand: []MappedArg{literal("x", 1)}})
	bash.Tasks[1].Type = TaskTypeBash
	if err := bash.validateTaskMappingShapes(); err == nil || !strings.Contains(err.Error(), "only a python task can be mapped") {
		t.Errorf("bash mapping: %v", err)
	}
	if err := (&DAGSpec{Tasks: mappedDAG(nil).Tasks}).validateTaskMappingShapes(); err != nil {
		t.Errorf("a DAG with no mapping: %v", err)
	}
}

// The product check stops before it overflows: lengths whose product wraps
// int around to a small number are still refused.
func TestLiteralProductNeverOverflows(t *testing.T) {
	big := []int{math.MaxInt / 2, 4, 2}
	if p, ok := cappedProduct(big, DefaultMaxMapLength); ok {
		t.Fatalf("cappedProduct(%v) = %d, true; want refused", big, p)
	}
	if p, ok := cappedProduct([]int{32, 32}, DefaultMaxMapLength); !ok || p != 1024 {
		t.Fatalf("cappedProduct(32, 32) = %d, %v; want 1024, true", p, ok)
	}
	if p, ok := cappedProduct([]int{1025}, DefaultMaxMapLength); ok {
		t.Fatalf("cappedProduct(1025) = %d, true; want refused", p)
	}
	if p, ok := cappedProduct([]int{0, math.MaxInt}, DefaultMaxMapLength); !ok || p != 0 {
		t.Fatalf("cappedProduct(0, MaxInt) = %d, %v; want 0, true", p, ok)
	}
	if p, ok := cappedProduct(nil, DefaultMaxMapLength); !ok || p != 1 {
		t.Fatalf("cappedProduct() = %d, %v; want 1, true", p, ok)
	}
	if p, ok := cappedProduct([]int{3, 5, 7}, DefaultMaxMapLength); !ok || p != 105 {
		t.Fatalf("cappedProduct(3, 5, 7) = %d, %v; want 105, true", p, ok)
	}
	// The largest product that fits an int is exact, one more is an overflow.
	if p, ok := cappedProduct([]int{math.MaxInt / 2, 2}, DefaultMaxMapLength); ok || p != math.MaxInt-1 {
		t.Fatalf("cappedProduct(MaxInt/2, 2) = %d, %v; want MaxInt-1, false", p, ok)
	}
	if p, ok := cappedProduct([]int{math.MaxInt/2 + 1, 2}, DefaultMaxMapLength); ok || p != -1 {
		t.Fatalf("cappedProduct(MaxInt/2+1, 2) = %d, %v; want -1, false", p, ok)
	}
	if got := instancesText(-1); got != "more than 9223372036854775807" {
		t.Errorf("instancesText(-1) = %q", got)
	}
	if got := instancesText(0); got != "0" {
		t.Errorf("instancesText(0) = %q", got)
	}
}

// Until the scheduler runs mapped tasks, registration refuses them, after the
// shape checks, so the author sees a wrong shape first (Spec 0001 step 1).
func TestMappedTaskIsRefusedAtRegistration(t *testing.T) {
	raw := `{"schema_version":"1.0","dag_id":"fanout","dag_version":"v1","image":"img:v1","tasks":[
		{"task_id":"items","type":"python","entrypoint":"dag:items"},
		{"task_id":"square","type":"python","entrypoint":"dag:square","depends_on":["items"],
		 "mapping":{"expand":[{"param":"x","from_task":"items"},{"param":"y","values":[1,"a",{"k":2}]}]}}]}`
	var spec DAGSpec
	if err := json.Unmarshal([]byte(raw), &spec); err != nil {
		t.Fatal(err)
	}
	m := spec.Tasks[1].Mapping
	if m == nil || len(m.Expand) != 2 || m.Expand[0].FromTask != "items" || string(m.Expand[1].Values[2]) != `{"k":2}` {
		t.Fatalf("decoded mapping = %+v", m)
	}
	err := spec.Validate()
	if !errors.Is(err, ErrTaskMappingNotRunnable) || !strings.Contains(err.Error(), `task "square"`) {
		t.Fatalf("Validate() = %v, want ErrTaskMappingNotRunnable naming the task", err)
	}

	spec.Tasks[1].Mapping.Expand[0].FromTask = "ghost"
	if err := spec.Validate(); errors.Is(err, ErrTaskMappingNotRunnable) || err == nil {
		t.Fatalf("a wrong shape must be reported before the refusal: %v", err)
	}
	spec.Tasks[1].Mapping = nil
	if err := spec.Validate(); err != nil {
		t.Fatalf("the same DAG without mapping: %v", err)
	}
}

// Validation refuses every malformed mapping that decodes into the Go type:
// no entry, an empty literal, an entry with both sources or none, a nameless
// parameter, no expand at all.
func TestMappingSchema(t *testing.T) {
	for _, mapping := range []string{
		`{"expand":[]}`,
		`{"expand":[{"param":"x","values":[]}]}`,
		`{"expand":[{"param":"x"}]}`,
		`{"expand":[{"param":"x","values":[1],"from_task":"items"}]}`,
		`{"expand":[{"param":"","values":[1]}]}`,
		`{}`,
	} {
		raw := `{"schema_version":"1.0","dag_id":"fanout","dag_version":"v1","image":"img:v1","tasks":[
			{"task_id":"items","type":"python","entrypoint":"dag:items"},
			{"task_id":"square","type":"python","entrypoint":"dag:square","depends_on":["items"],"mapping":` + mapping + `}]}`
		var spec DAGSpec
		if err := json.Unmarshal([]byte(raw), &spec); err != nil {
			t.Fatal(err)
		}
		if err := spec.Validate(); err == nil || errors.Is(err, ErrTaskMappingNotRunnable) {
			t.Errorf("mapping %s: Validate() = %v, want a schema error", mapping, err)
		}
	}
}

// MapItemIndexes numbers the cartesian product in itertools.product order,
// the last argument fastest, so map_index i of Dexaflow is map_index i of
// Airflow.
func TestMapItemIndexes(t *testing.T) {
	cases := []struct {
		index   int
		lengths []int
		want    []int
	}{
		{0, []int{3}, []int{0}},
		{2, []int{3}, []int{2}},
		{0, []int{2, 3}, []int{0, 0}},
		{1, []int{2, 3}, []int{0, 1}},
		{3, []int{2, 3}, []int{1, 0}},
		{5, []int{2, 3}, []int{1, 2}},
		{7, []int{2, 2, 2}, []int{1, 1, 1}},
		{math.MaxInt - 2, []int{math.MaxInt / 2, 2}, []int{math.MaxInt/2 - 1, 1}},
		{4, []int{2, 2, 2}, []int{1, 0, 0}},
	}
	for _, c := range cases {
		got, err := MapItemIndexes(c.index, c.lengths)
		if err != nil || !slices.Equal(got, c.want) {
			t.Errorf("MapItemIndexes(%d, %v) = %v, %v; want %v", c.index, c.lengths, got, err, c.want)
		}
	}
	for _, c := range []struct {
		index   int
		lengths []int
	}{
		{-1, []int{3}},
		{3, []int{3}},
		{6, []int{2, 3}},
		{0, []int{2, 0}},
		{0, []int{-1}},
		{0, nil},
		{0, []int{math.MaxInt, 4}},
		{0, []int{math.MaxInt/2 + 1, 2}},
	} {
		if got, err := MapItemIndexes(c.index, c.lengths); err == nil {
			t.Errorf("MapItemIndexes(%d, %v) = %v, want an error", c.index, c.lengths, got)
		}
	}
}

// Every map index of a product decomposes to a distinct tuple, and walking
// 0..N-1 visits the tuples in lexicographic order: exactly itertools.product.
func TestMapItemIndexesIsTheProductOrder(t *testing.T) {
	for _, lengths := range [][]int{{1}, {5}, {2, 3}, {3, 1, 4}, {2, 2, 2, 2}, {7, 5, 3}} {
		n := 1
		for _, l := range lengths {
			n *= l
		}
		var prev []int
		for i := range n {
			got, err := MapItemIndexes(i, lengths)
			if err != nil {
				t.Fatalf("MapItemIndexes(%d, %v): %v", i, lengths, err)
			}
			for k, idx := range got {
				if idx < 0 || idx >= lengths[k] {
					t.Fatalf("MapItemIndexes(%d, %v) = %v: index %d out of range", i, lengths, got, k)
				}
			}
			if prev != nil && slices.Compare(prev, got) >= 0 {
				t.Fatalf("lengths %v: %v then %v is not increasing", lengths, prev, got)
			}
			prev = got
		}
	}
}
