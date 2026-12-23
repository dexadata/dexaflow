package cli

import (
	"slices"
	"strings"
	"testing"
)

// An include_paths pattern is expanded against the project when its config is
// loaded, so the generated Dockerfile copies each match to its own path
// (#2845). It used to be written as its own destination,
// COPY lib/*.sql /home/leoflow/lib/*.sql, which Docker does not expand: one
// match landed at a path literally named lib/*.sql, several failed the build,
// and a matched directory had its contents copied instead of itself.
func TestIncludePathsPatternCopiesEachMatch(t *testing.T) {
	dir := versionProject(t, "include_paths: [\"lib/*.sql\", \"templates/*\"]\n")
	writeProjectFile(t, dir, "lib/a.sql", "select 1\n")
	writeProjectFile(t, dir, "lib/b.sql", "select 2\n")
	writeProjectFile(t, dir, "lib/notes.txt", "no\n")
	writeProjectFile(t, dir, "templates/mail/body.html", "<p/>\n")
	cfg, err := loadProjectConfig(dir)
	if err != nil {
		t.Fatal(err)
	}
	df, err := generatedDockerfile(cfg, cfg.DagSource)
	if err != nil {
		t.Fatalf("generatedDockerfile: %v", err)
	}
	for _, want := range []string{
		"COPY lib/a.sql /home/leoflow/lib/a.sql\n",
		"COPY lib/b.sql /home/leoflow/lib/b.sql\n",
		"COPY templates/mail /home/leoflow/templates/mail\n",
	} {
		if !strings.Contains(df, want) {
			t.Errorf("missing %q in:\n%s", want, df)
		}
	}
	if strings.Contains(df, "*") || strings.Contains(df, "notes.txt") {
		t.Errorf("a pattern or an unmatched file reached the Dockerfile:\n%s", df)
	}
	// Lite gives a task the same files the image carries (#2837).
	paths, err := liteShippedPaths(cfg)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"lib/a.sql", "lib/b.sql", "templates/mail"} {
		if !slices.Contains(paths, want) {
			t.Errorf("Lite paths = %v, want %s", paths, want)
		}
	}
}

// A pattern that matches nothing in the project is refused at compile, naming
// it: Docker would fail the build on it, far from the cause.
func TestIncludePathsPatternMatchingNothingIsRefused(t *testing.T) {
	dir := versionProject(t, "include_paths: [\"sql/*.sql\"]\n")
	cfg, err := loadProjectConfig(dir)
	if err != nil {
		t.Fatal(err)
	}
	_, err = generatedDockerfile(cfg, cfg.DagSource)
	if err == nil || !strings.Contains(err.Error(), "sql/*.sql") || !strings.Contains(err.Error(), "matches no file") {
		t.Fatalf("err = %v, want a refusal naming the pattern", err)
	}
}

// A pattern left after loading matches nothing; the code layer does not take
// it either, so the build falls back to the whole image, which refuses it.
func TestSplitBlockerNamesAnUnexpandedPattern(t *testing.T) {
	dir := versionProject(t, "include_paths: [\"sql/*.sql\"]\n")
	cfg, err := loadProjectConfig(dir)
	if err != nil {
		t.Fatal(err)
	}
	if got := splitBlocker(dir, "Dockerfile", cfg); !strings.Contains(got, `"sql/*.sql" is a pattern that was not expanded`) {
		t.Errorf("splitBlocker = %q", got)
	}
}

// A pattern never yields a path the build excludes: Docker's wildcard does
// not see .dockerignore or exclude_paths matches, and the code layer refuses
// an excluded path, so __pycache__ under src/* must stay out.
func TestIncludePathsPatternSkipsExcludedMatches(t *testing.T) {
	dir := versionProject(t, "include_paths: [\"src/*\"]\n")
	writeProjectFile(t, dir, "src/pkg/mod.py", "X = 1\n")
	writeProjectFile(t, dir, "src/__pycache__/mod.pyc", "x")
	cfg, err := loadProjectConfig(dir)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(cfg.IncludePaths, []string{"src/pkg"}) {
		t.Errorf("include_paths = %v, want [src/pkg]", cfg.IncludePaths)
	}
}

// Entries that cannot be expanded keep their own refusal at compile, and a
// lenient load (workspace discovery) still returns the project's config, so
// the DAG keeps its id instead of being renamed after its folder.
func TestIncludePathsPatternRefusals(t *testing.T) {
	for entry, want := range map[string]string{
		"/etc/host*":   "is absolute",
		"data/[":       "not a valid pattern",
		"lib/**/*.sql": "**",
	} {
		t.Run(entry, func(t *testing.T) {
			dir := versionProject(t, "include_paths: [\""+entry+"\"]\n")
			writeProjectFile(t, dir, "etc/hosts", "x\n")
			writeProjectFile(t, dir, "lib/a/b.sql", "x\n")
			p, ok := projectAt(dir)
			if !ok || p.Config == nil || p.Config.DagID != "etl" {
				t.Fatalf("discovery = %+v %v, want the project's own config", p, ok)
			}
			cfg, err := loadProjectConfig(dir)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := generatedDockerfile(cfg, cfg.DagSource); err == nil || !strings.Contains(err.Error(), want) {
				t.Errorf("err = %v, want %q", err, want)
			}
		})
	}
}

// A match whose own name Docker reads as a pattern cannot be copied by name;
// the compile says so instead of refusing an entry the user never wrote, and
// a lenient load keeps the config.
func TestIncludePathsPatternMatchNamedLikeAPattern(t *testing.T) {
	dir := versionProject(t, "include_paths: [\"lib/*\"]\n")
	writeProjectFile(t, dir, "lib/a[1].sql", "x\n")
	if _, err := loadProjectConfig(dir); err == nil || !strings.Contains(err.Error(), "lib/a[1].sql") || !strings.Contains(err.Error(), "rename") {
		t.Fatalf("err = %v, want a refusal naming the match", err)
	}
	if p, ok := projectAt(dir); !ok || p.DagID != "etl" {
		t.Fatalf("discovery = %+v, want the project's own config", p)
	}
}

// A .dockerignore that cannot be read fails a strict load, as the build reads
// it too, but discovery keeps the project's config.
func TestIncludePathsPatternUnreadableDockerignore(t *testing.T) {
	dir := versionProject(t, "include_paths: [\"lib/*\"]\n")
	writeProjectFile(t, dir, "lib/a.sql", "x\n")
	writeProjectFile(t, dir, ".dockerignore/x", "")
	if _, err := loadProjectConfig(dir); err == nil {
		t.Fatal("a strict load read past an unreadable .dockerignore")
	}
	if p, ok := projectAt(dir); !ok || p.DagID != "etl" {
		t.Fatalf("discovery = %+v, want the project's own config", p)
	}
}
