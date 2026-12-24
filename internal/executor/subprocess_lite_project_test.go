package executor

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/dexadata/dexaflow/internal/domain"
)

// liteProject lays out a Lite DAG project: a dag.py on disk that differs from
// the registered version's source, a helper package and a SQL file.
func liteProject(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	for name, body := range map[string]string{
		"dag.py":              "ON_DISK = True\n",
		"dexaflow.yaml":       "dag_id: d\n",
		"modules/__init__.py": "",
		"modules/helpers.py":  "def greet():\n    return 'hi'\n",
		"sql/q.sql":           "SELECT 1\n",
	} {
		p := filepath.Join(dir, name)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

// TestMaterializeWorkDirCarriesProjectFiles: a Lite task runs from a
// temporary directory holding the version's dag.py, and the files beside
// dag.py in its project (helper modules, SQL) must be there too, as the image
// a build makes carries them. The dag.py must stay the version's source, not
// the file on disk.
func TestMaterializeWorkDirCarriesProjectFiles(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("symlinks need privileges on Windows")
	}
	project := liteProject(t)
	const source = "VERSION_SOURCE = True\n"
	dir, cleanup, err := materializeWorkDir(source, "ti-proj", project)
	if err != nil {
		t.Fatalf("materializeWorkDir: %v", err)
	}
	t.Cleanup(cleanup)

	if got, _ := os.ReadFile(filepath.Join(dir, "dag.py")); string(got) != source { //nolint:errcheck // compared below
		t.Errorf("dag.py = %q, want the version's source %q", got, source)
	}
	for rel, want := range map[string]string{
		"modules/helpers.py": "def greet():\n    return 'hi'\n",
		"sql/q.sql":          "SELECT 1\n",
		"dexaflow.yaml":      "dag_id: d\n",
	} {
		got, rerr := os.ReadFile(filepath.Join(dir, rel))
		if rerr != nil {
			t.Errorf("%s is not in the task's directory: %v", rel, rerr)
			continue
		}
		if string(got) != want {
			t.Errorf("%s = %q, want %q", rel, got, want)
		}
	}
}

// TestMaterializeWorkDirCleanupKeepsProjectFiles: removing the task's
// directory must never reach the project it links to.
func TestMaterializeWorkDirCleanupKeepsProjectFiles(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("symlinks need privileges on Windows")
	}
	project := liteProject(t)
	dir, cleanup, err := materializeWorkDir("x = 1\n", "ti-keep", project)
	if err != nil {
		t.Fatalf("materializeWorkDir: %v", err)
	}
	cleanup()
	if _, serr := os.Stat(dir); !os.IsNotExist(serr) {
		t.Errorf("task dir should be gone, stat err = %v", serr)
	}
	for _, rel := range []string{"dag.py", "modules/helpers.py", "sql/q.sql"} {
		if _, serr := os.Stat(filepath.Join(project, rel)); serr != nil {
			t.Errorf("cleanup removed the project's %s: %v", rel, serr)
		}
	}
}

// TestResolveLiteProjectForDag follows the link `dexaflow lite` keeps in the
// DAG's venv directory, and reports "" when there is none.
func TestResolveLiteProjectForDag(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("symlinks need privileges on Windows")
	}
	project := liteProject(t)
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "d"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(project, filepath.Join(root, "d", domain.LiteProjectLink)); err != nil {
		t.Fatal(err)
	}
	want := filepath.Join(root, "d", domain.LiteProjectLink)
	if got := resolveLiteProjectForDag(root, "d"); got != want {
		t.Errorf("resolveLiteProjectForDag = %q, want %q", got, want)
	}
	for _, c := range []struct{ root, dag string }{{root, "other"}, {"", "d"}, {root, ""}} {
		if got := resolveLiteProjectForDag(c.root, c.dag); got != "" {
			t.Errorf("resolveLiteProjectForDag(%q, %q) = %q, want \"\"", c.root, c.dag, got)
		}
	}
}

// TestSubprocessExecuteSeesProjectFiles drives Execute: with a source and a
// project linked for the DAG, the agent runs where the project's helper
// files are reachable.
func TestSubprocessExecuteSeesProjectFiles(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("bash agent stub is POSIX-only")
	}
	project := liteProject(t)
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "d"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(project, filepath.Join(root, "d", domain.LiteProjectLink)); err != nil {
		t.Fatal(err)
	}
	out := filepath.Join(t.TempDir(), "seen.txt")
	// The agent writes beside the file and renames it when both reads are
	// done (#2924): waitForFile returns on the first non-empty read, so a
	// redirect straight into out could be read after the first cat and before
	// the second, and the failed test then removed the project under the
	// second cat. The pause between the two reads keeps that window open, so
	// a script that writes into out directly fails every run, not 1 in 30.
	e := NewSubprocessExecutor(writeScript(t, `{ cat dag.py; sleep 0.2; cat sql/q.sql; } > `+out+`.part && mv `+out+`.part `+out), discardLogger())
	e.liteVenvsRoot = root
	if _, err := e.Execute(context.Background(), Request{TaskID: "t", DagID: "d", TaskInstanceID: "ti", Source: "SRC = 1\n"}); err != nil {
		t.Fatalf("execute: %v", err)
	}
	got := string(waitForFile(t, out))
	if !strings.Contains(got, "SRC = 1") || !strings.Contains(got, "SELECT 1") {
		t.Errorf("agent saw %q, want the version's dag.py and the project's sql/q.sql", got)
	}
}

// TestLiteDagDirsMatchTheCLI: `dexaflow lite` names a DAG's directories with
// domain.LiteDagDirName, so a dag_id with a character outside
// [A-Za-z0-9_-] must find its venv and its project view under that name.
func TestLiteDagDirsMatchTheCLI(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("symlinks need privileges on Windows")
	}
	const dagID = "team.etl"
	root := t.TempDir()
	dir := filepath.Join(root, domain.LiteDagDirName(dagID))
	if err := os.MkdirAll(filepath.Join(dir, "bin"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "bin", "python"), nil, 0o755); err != nil { //nolint:gosec // a stand-in interpreter
		t.Fatal(err)
	}
	if err := os.Symlink(liteProject(t), filepath.Join(dir, domain.LiteProjectLink)); err != nil {
		t.Fatal(err)
	}
	if got := resolveLitePythonForDag(root, dagID); got != filepath.Join(dir, "bin", "python") {
		t.Errorf("resolveLitePythonForDag(%q) = %q, want the venv under %s", dagID, got, dir)
	}
	if got := resolveLiteProjectForDag(root, dagID); got != filepath.Join(dir, domain.LiteProjectLink) {
		t.Errorf("resolveLiteProjectForDag(%q) = %q, want the view under %s", dagID, got, dir)
	}
}
