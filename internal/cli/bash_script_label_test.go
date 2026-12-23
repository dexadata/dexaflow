package cli

import "testing"

// A .sh or .bash script is read into a bash task's command at compile (#2840),
// so it is an input of the version label: editing it alone makes a new
// version, as it changes what the task runs. A script the build excludes is not.
func TestBashScriptsAreLabelInputs(t *testing.T) {
	dir := versionProject(t, "exclude_paths: [old]\n")
	writeProjectFile(t, dir, "scripts/run.sh", "echo one\n")
	writeProjectFile(t, dir, "old/legacy.sh", "echo old\n")
	before := labelOf(t, dir)
	writeProjectFile(t, dir, "scripts/run.sh", "echo two\n")
	if labelOf(t, dir) == before {
		t.Fatal("editing a .sh script kept the label")
	}
	before = labelOf(t, dir)
	writeProjectFile(t, dir, "old/legacy.sh", "echo changed\n")
	if labelOf(t, dir) != before {
		t.Error("editing an excluded script moved the label")
	}
}
