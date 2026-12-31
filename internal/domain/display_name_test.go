package domain

import (
	"encoding/json"
	"strings"
	"testing"
)

// A task's display name is optional: a task without one encodes exactly as
// before (no key), and the schema takes one, but not an empty one.
func TestTaskDisplayNameIsOptional(t *testing.T) {
	b, err := json.Marshal(TaskSpec{TaskID: "t", Type: TaskTypePython, Entrypoint: "d:t"})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(b), "display_name") {
		t.Errorf("a task without a display name encodes one: %s", b)
	}
	raw := `{"schema_version":"1.0","dag_id":"d","tasks":[{"task_id":"t","type":"python","entrypoint":"d:t","display_name":"commit · merge"}]}`
	var d DAGSpec
	if err := json.Unmarshal([]byte(raw), &d); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if err := d.Validate(); err != nil {
		t.Fatalf("validate: %v", err)
	}
	if d.Tasks[0].DisplayName != "commit · merge" {
		t.Errorf("display name = %q", d.Tasks[0].DisplayName)
	}
	s, err := schemas()
	if err != nil {
		t.Fatal(err)
	}
	var doc any
	if err := json.Unmarshal([]byte(strings.Replace(raw, `"commit · merge"`, `""`, 1)), &doc); err != nil {
		t.Fatal(err)
	}
	if err := validateAgainst(s.dag, doc); err == nil {
		t.Error("an empty display name passes the schema")
	}
}
