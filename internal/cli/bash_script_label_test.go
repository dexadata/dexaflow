package cli

import (
	"os"
	"path/filepath"
	"testing"
)

// A .sh or .bash script is read into a bash task's command at compile (#2840),
// so it is an input of the version label: editing it alone makes a new
// version, as it changes what the task runs. It travels in dag.json, so a
// script the build excludes counts too, and a symlink counts as its target.
func TestBashScriptsAreLabelInputs(t *testing.T) {
	dir := versionProject(t, "exclude_paths: [old]\n")
	writeProjectFile(t, dir, "scripts/run.sh", "echo one\n")
	writeProjectFile(t, dir, "old/legacy.sh", "echo old\n")
	writeProjectFile(t, dir, "real/target.bash", "echo t\n")
	if err := os.Symlink(filepath.Join("..", "real", "target.bash"), filepath.Join(dir, "scripts", "link.bash")); err != nil {
		t.Skip("symlinks unavailable:", err)
	}
	for _, edit := range []string{"scripts/run.sh", "old/legacy.sh", "real/target.bash"} {
		before := labelOf(t, dir)
		writeProjectFile(t, dir, edit, "echo changed "+edit+"\n")
		if labelOf(t, dir) == before {
			t.Errorf("editing %s kept the label", edit)
		}
	}
	before := labelOf(t, dir)
	writeProjectFile(t, dir, ".venv/bin/activate.sh", "x\n")
	if labelOf(t, dir) != before {
		t.Error("a script inside .venv moved the label")
	}
}
