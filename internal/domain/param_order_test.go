package domain

import (
	"encoding/json"
	"reflect"
	"testing"
)

func TestParamNamesKeepTheDeclaredOrder(t *testing.T) {
	params := map[string]ParamSpec{"rows": {}, "mode": {}, "note": {}}
	cases := []struct {
		name  string
		order []string
		want  []string
	}{
		{"declared", []string{"rows", "mode", "note"}, []string{"rows", "mode", "note"}},
		{"no order from an older compiler", nil, []string{"mode", "note", "rows"}},
		{"partial order, rest by name", []string{"rows"}, []string{"rows", "mode", "note"}},
		{"unknown and repeated names skipped", []string{"gone", "note", "note", "rows"}, []string{"note", "rows", "mode"}},
	}
	for _, tc := range cases {
		d := DAGSpec{Params: params, ParamOrder: tc.order}
		if got := d.ParamNames(); !reflect.DeepEqual(got, tc.want) {
			t.Errorf("%s: ParamNames() = %v, want %v", tc.name, got, tc.want)
		}
	}
}

// TestValidateAcceptsParamOrder: the compiler writes param_order for a DAG
// with two or more params, so the dag.json schema must accept it, or every
// such DAG is refused at registration.
func TestValidateAcceptsParamOrder(t *testing.T) {
	spec := paramSpecWith("rows", ParamSpec{Default: json.RawMessage(`1`)})
	spec.Params["mode"] = ParamSpec{Default: json.RawMessage(`"full"`)}
	spec.ParamOrder = []string{"rows", "mode"}
	if err := spec.Validate(); err != nil {
		t.Fatalf("a spec with param_order is refused: %v", err)
	}
}
