package cli

import (
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"testing"

	"github.com/dexadata/dexaflow/internal/domain"
)

// writeLiteProject lays out a project for the Lite project view tests.
func writeLiteProject(t *testing.T, files ...string) string {
	t.Helper()
	dir := t.TempDir()
	for _, f := range files {
		p := filepath.Join(dir, f)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(f), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

// viewFiles lists, sorted, the files reachable through the DAG's project
// view, following its links, as a task would find them.
func viewFiles(t *testing.T, home, dagID string) []string {
	t.Helper()
	view := filepath.Join(dagVenvDir(home, dagID), domain.LiteProjectLink)
	root, err := filepath.EvalSymlinks(view)
	if err != nil {
		t.Fatalf("no project view at %s: %v", view, err)
	}
	var files []string
	var walk func(dir, rel string)
	walk = func(dir, rel string) {
		entries, rerr := os.ReadDir(dir)
		if rerr != nil {
			t.Fatal(rerr)
		}
		for _, e := range entries {
			p, r := filepath.Join(dir, e.Name()), filepath.ToSlash(filepath.Join(rel, e.Name()))
			info, serr := os.Stat(p)
			if serr != nil {
				t.Fatal(serr)
			}
			if info.IsDir() {
				walk(p, r)
				continue
			}
			files = append(files, r)
		}
	}
	walk(root, "")
	slices.Sort(files)
	return files
}

var liteProjectFiles = []string{
	"dag.py", "dexaflow.yaml", "helpers.py", "notes.txt",
	"modules/__init__.py", "modules/util.py", "modules-old/x.py", "sql/q.sql", "sql/r.sql",
	"lib/tpl/a.j2", "lib/other.txt", "dbt/proj/dbt_project.yml",
}

// TestLiteProjectViewFollowsTheBuild: a Lite task sees the files an image
// built from the project would carry, no more, so a DAG that runs in Lite
// runs in the cluster too: the include_paths entries (a nested one keeps its
// path, a pattern is expanded) and the dbt group projects, beside dag.py.
func TestLiteProjectViewFollowsTheBuild(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("symlinks need privileges on Windows")
	}
	dir := writeLiteProject(t, liteProjectFiles...)
	home := t.TempDir()
	cfg := &domain.DexaflowConfig{
		DagSource:    "dag.py",
		IncludePaths: []string{".", "modules", "modules-old", "modules/util.py", "sql/q.sql", "lib/tp*", "later"},
		DbtGroups:    map[string]*domain.DbtConfig{"g": {Project: "dbt/proj"}},
	}
	// Loading the config expands the pattern, as compile does (#2845).
	if err := expandIncludePatterns(dir, cfg); err != nil {
		t.Fatal(err)
	}
	if err := linkDagProject(home, "d", dir, cfg); err != nil {
		t.Fatalf("linkDagProject: %v", err)
	}
	// A path inside another one listed (modules/util.py) changes nothing, and
	// a pattern (lib/tp*) gives the paths it matches, as the generated
	// Dockerfile copies them.
	want := []string{"dbt/proj/dbt_project.yml", "lib/tpl/a.j2", "modules-old/x.py", "modules/__init__.py", "modules/util.py", "sql/q.sql"}
	if got := viewFiles(t, home, "d"); !slices.Equal(got, want) {
		t.Errorf("project view = %v, want %v", got, want)
	}

	// A listed path created after a reload appears on the next one.
	if err := os.MkdirAll(filepath.Join(dir, "later"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "later", "x.txt"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := linkDagProject(home, "d", dir, cfg); err != nil {
		t.Fatalf("linkDagProject (new path): %v", err)
	}
	if got := viewFiles(t, home, "d"); !slices.Contains(got, "later/x.txt") {
		t.Errorf("project view = %v, want later/x.txt created since the last reload", got)
	}

	// A reload after include_paths changed shows the new set.
	cfg.IncludePaths = []string{"helpers.py"}
	cfg.DbtGroups = nil
	if err := linkDagProject(home, "d", dir, cfg); err != nil {
		t.Fatalf("linkDagProject (reload): %v", err)
	}
	if got := viewFiles(t, home, "d"); !slices.Equal(got, []string{"helpers.py"}) {
		t.Errorf("project view after reload = %v, want [helpers.py]", got)
	}

	// The default include_paths ships nothing besides dag.py.
	cfg.IncludePaths = []string{"."}
	if err := linkDagProject(home, "d", dir, cfg); err != nil {
		t.Fatalf("linkDagProject (default): %v", err)
	}
	if got := viewFiles(t, home, "d"); len(got) != 0 {
		t.Errorf("project view with the default include_paths = %v, want nothing", got)
	}
	// Each reload leaves one view behind the link; the old ones are removed.
	if views, err := os.ReadDir(filepath.Join(dagVenvDir(home, "d"), liteProjectViews)); err != nil || len(views) != 1 {
		t.Errorf("views after four reloads = %v (err %v), want only the current one", views, err)
	}
}

// TestLiteProjectViewWithAMissingBuildDockerfile: a build.dockerfile that
// does not exist falls back to the generated Dockerfile, so the view is the
// include_paths entries, not the whole project.
func TestLiteProjectViewWithAMissingBuildDockerfile(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("symlinks need privileges on Windows")
	}
	dir := writeLiteProject(t, liteProjectFiles...)
	home := t.TempDir()
	cfg := &domain.DexaflowConfig{DagSource: "dag.py", IncludePaths: []string{"sql"}, Build: &domain.BuildConfig{Dockerfile: "docker/Containerfile"}}
	if err := linkDagProject(home, "d", dir, cfg); err != nil {
		t.Fatalf("linkDagProject: %v", err)
	}
	if got, want := viewFiles(t, home, "d"), []string{"sql/q.sql", "sql/r.sql"}; !slices.Equal(got, want) {
		t.Errorf("project view = %v, want %v", got, want)
	}
}

// TestLiteProjectViewIsTheWholeProjectWhenTheBuildIsNotGenerated: a project
// Dockerfile copies what its own COPY lines say, which Lite cannot read, and a
// dbt group at "." copies the whole project; the task then sees all of it.
func TestLiteProjectViewIsTheWholeProjectWhenTheBuildIsNotGenerated(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("symlinks need privileges on Windows")
	}
	all := []string{"dbt/proj/dbt_project.yml", "dexaflow.yaml", "helpers.py", "lib/other.txt", "lib/tpl/a.j2",
		"modules-old/x.py", "modules/__init__.py", "modules/util.py", "notes.txt", "sql/q.sql", "sql/r.sql"}
	for name, c := range map[string]struct {
		cfg   *domain.DexaflowConfig
		extra string
	}{
		"Dockerfile file":  {&domain.DexaflowConfig{DagSource: "dag.py"}, "Dockerfile"},
		"build.dockerfile": {&domain.DexaflowConfig{DagSource: "dag.py", Build: &domain.BuildConfig{Dockerfile: "docker/Containerfile"}}, "docker/Containerfile"},
		"dbt group at .":   {&domain.DexaflowConfig{DagSource: "dag.py", DbtGroups: map[string]*domain.DbtConfig{"g": {Project: "."}}}, ""},
	} {
		t.Run(name, func(t *testing.T) {
			files := liteProjectFiles
			want := all
			if c.extra != "" {
				files = append(slices.Clone(files), c.extra)
				want = append(slices.Clone(all), c.extra)
				slices.Sort(want)
			}
			dir := writeLiteProject(t, files...)
			home := t.TempDir()
			if err := linkDagProject(home, "d", dir, c.cfg); err != nil {
				t.Fatalf("linkDagProject: %v", err)
			}
			got := slices.DeleteFunc(viewFiles(t, home, "d"), func(f string) bool { return f == "dag.py" })
			if !slices.Equal(got, want) {
				t.Errorf("project view = %v, want the whole project %v", got, want)
			}
		})
	}
}
