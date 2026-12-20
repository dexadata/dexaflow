package domain

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestExternalTaskMarkerValidation(t *testing.T) {
	marker := func(typ TaskType, m ExternalTaskMarkerSpec) DAGSpec {
		return DAGSpec{DagID: "up", Tasks: []TaskSpec{{TaskID: "mark", Type: typ, Entrypoint: "true", ExternalTaskMarker: &m}}}
	}
	for _, depth := range []int{0, 2, 10, MaxMarkerRecursionDepth} {
		d := marker(TaskTypeBash, ExternalTaskMarkerSpec{ExternalDagID: "down", ExternalTaskID: "load", RecursionDepth: depth})
		if err := d.validateExternalTaskMarkers(); err != nil {
			t.Errorf("depth %d: %v", depth, err)
		}
	}
	for _, c := range []struct {
		name string
		dag  DAGSpec
		want string
	}{
		{"python task", marker(TaskTypePython, ExternalTaskMarkerSpec{ExternalDagID: "d", ExternalTaskID: "t"}), "only a bash task"},
		{"no dag", marker(TaskTypeBash, ExternalTaskMarkerSpec{ExternalTaskID: "t"}), "external_dag_id"},
		{"no task", marker(TaskTypeBash, ExternalTaskMarkerSpec{ExternalDagID: "d"}), "external_task_id"},
		{"depth 1", marker(TaskTypeBash, ExternalTaskMarkerSpec{ExternalDagID: "d", ExternalTaskID: "t", RecursionDepth: 1}), "recursion_depth"},
		{"negative", marker(TaskTypeBash, ExternalTaskMarkerSpec{ExternalDagID: "d", ExternalTaskID: "t", RecursionDepth: -3}), "recursion_depth"},
		{"too deep", marker(TaskTypeBash, ExternalTaskMarkerSpec{ExternalDagID: "d", ExternalTaskID: "t", RecursionDepth: MaxMarkerRecursionDepth + 1}), "recursion_depth"},
	} {
		err := c.dag.validateExternalTaskMarkers()
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: err = %v, want one with %q", c.name, err, c.want)
		}
	}
}

func TestExternalTaskMarkerDepthDefault(t *testing.T) {
	if got := (ExternalTaskMarkerSpec{}).Depth(); got != DefaultMarkerRecursionDepth {
		t.Errorf("default depth = %d", got)
	}
	if got := (ExternalTaskMarkerSpec{RecursionDepth: 3}).Depth(); got != 3 {
		t.Errorf("depth = %d", got)
	}
}

func TestDAGWithAMarkerValidatesAgainstTheSchema(t *testing.T) {
	raw := `{"schema_version":"1.0","dag_id":"up","tasks":[{"task_id":"mark","type":"bash","entrypoint":"true",
	  "external_task_marker":{"external_dag_id":"down","external_task_id":"load","recursion_depth":3}}]}`
	var d DAGSpec
	if err := json.Unmarshal([]byte(raw), &d); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if err := d.Validate(); err != nil {
		t.Fatalf("validate: %v", err)
	}
	bad := strings.Replace(raw, `"recursion_depth":3`, `"recursion_depth":1`, 1)
	var b DAGSpec
	if err := json.Unmarshal([]byte(bad), &b); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if err := b.Validate(); err == nil {
		t.Error("recursion_depth 1 passed the schema")
	}
	if m := d.Tasks[0].ExternalTaskMarker; m == nil || m.ExternalDagID != "down" || m.Depth() != 3 {
		t.Fatalf("marker = %+v", m)
	}
}
