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
	if got := splitBlocker(dir, "Dockerfile", cfg); !strings.Contains(got, `"sql/*.sql" is a pattern`) {
		t.Errorf("splitBlocker = %q", got)
	}
}
