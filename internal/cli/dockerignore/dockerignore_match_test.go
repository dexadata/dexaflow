package dockerignore

import "testing"

func TestDockerignoreMatcher(t *testing.T) {
	t.Parallel()
	m := Parse([]byte("# comment\n\n/build\n*.tmp\n**/cache\ndocs/*.md\n!docs/README.md\n"))
	cases := map[string]bool{
		"build":          true,
		"build/out/x":    true,
		"a.tmp":          true,
		"sub/a.tmp":      false,
		"x/y/cache/z":    true,
		"cache":          true,
		"docs/a.md":      true,
		"docs/README.md": false,
		"docs/sub/a.md":  false,
		"src/main.py":    false,
	}
	for p, want := range cases {
		if got := m.Excluded(p); got != want {
			t.Errorf("Excluded(%q) = %v, want %v", p, got, want)
		}
	}
}

func TestDockerignoreReincludeDescendsOnlyWhereItCan(t *testing.T) {
	t.Parallel()
	m := Parse([]byte("notes\nbuild\n!notes/keep.md\n"))
	if !m.MayReinclude("notes") {
		t.Error("notes holds a re-included file; the walk must descend")
	}
	if m.MayReinclude("build") {
		t.Error("nothing under build is re-included; the walk must skip it")
	}
	if !Parse([]byte("data\n!*/keep.txt\n")).MayReinclude("data") {
		t.Error("!*/keep.txt reaches data/keep.txt")
	}
	// A negation naming the directory itself brings back nothing beneath it.
	if Parse([]byte("data\n!data/keep\n")).MayReinclude("data/keep") {
		t.Error("!data/keep names the directory, not anything under it")
	}
	if Parse([]byte("data\n!*/keep.txt\n")).MayReinclude("data/sub") {
		t.Error("!*/keep.txt cannot reach under data/sub")
	}
	if !Parse([]byte("x\n!**/keep\n")).MayReinclude("x") {
		t.Error("a ** negation can match anywhere")
	}
}

func TestDockerignoreClassNeverMatchesASlash(t *testing.T) {
	t.Parallel()
	cases := []struct {
		pattern, path string
		want          bool
	}{
		{"a[/]b", "a/b", false},
		{"a[^x]b", "a/b", false},
		{"a[!x]b", "a/b", false},
		{"a[^x]b", "acb", true},
		{"a[bc]d", "abd", true},
	}
	for _, c := range cases {
		if got := Parse([]byte(c.pattern + "\n")).Excluded(c.path); got != c.want {
			t.Errorf("%q excludes %q = %v, want %v", c.pattern, c.path, got, c.want)
		}
	}
}
