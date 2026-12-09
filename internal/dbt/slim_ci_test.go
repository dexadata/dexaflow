package dbt

import (
	"reflect"
	"strings"
	"testing"
)

// A Slim CI render keeps only the selected nodes, drops their edges to nodes
// left out (those read the deployed relation), and defers every command to
// the state, joined to a subdir project (#570).
func TestRenderSlimCISelection(t *testing.T) {
	tasks, err := Render(loadManifest(t, "manifest_chain.json"), Options{
		Selected:   map[string]bool{"model.shop.mart": true, "test.shop.unique_mart_id.64fd3f9a60": true},
		State:      "prod-state",
		ProjectDir: "transform",
	})
	if err != nil {
		t.Fatal(err)
	}
	byID := tasksByID(tasks)
	if len(tasks) != 2 || byID["mart"].TaskID == "" {
		t.Fatalf("tasks = %v, want mart and its test", ids(byID))
	}
	if len(byID["mart"].DependsOn) != 0 {
		t.Errorf("mart depends_on = %v, want none (stg is deferred)", byID["mart"].DependsOn)
	}
	for _, task := range tasks {
		if !strings.HasSuffix(task.Entrypoint, "--project-dir transform --defer --state transform/prod-state") {
			t.Errorf("%s entrypoint = %q", task.TaskID, task.Entrypoint)
		}
	}
	test := byID["unique_mart_id"]
	if !reflect.DeepEqual(test.DependsOn, []string{"mart"}) {
		t.Errorf("the test of mart depends_on = %v, want [mart]", test.DependsOn)
	}
}

func TestRenderSlimCIEmptySelection(t *testing.T) {
	_, err := Render(loadManifest(t, "manifest_chain.json"), Options{Selected: map[string]bool{}, State: "s"})
	if err == nil || !strings.Contains(err.Error(), "nothing changed") {
		t.Errorf("an empty selection: %v, want a nothing changed error", err)
	}
}
