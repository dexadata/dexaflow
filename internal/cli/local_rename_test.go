package cli

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// `dexaflow local` is the edition's command, and `lite` and `dev` keep
// running the same command with every subcommand (#2870).
func TestLocalCommandKeepsLiteAndDevAliases(t *testing.T) {
	root := NewRootCommand()
	for _, args := range [][]string{
		{"local"}, {"lite"}, {"dev"},
		{"local", "backup"}, {"lite", "backup"}, {"dev", "backup"},
		{"local", "migrate-key"}, {"lite", "reset-password"}, {"local", "postgres", "upgrade"},
	} {
		cmd, _, err := root.Find(args)
		if err != nil {
			t.Errorf("%v: %v", args, err)
			continue
		}
		top := cmd
		for top.Parent() != nil && top.Parent() != root {
			top = top.Parent()
		}
		if top.Name() != "local" {
			t.Errorf("%v resolves under %q, want local", args, top.Name())
		}
	}
	out, _, err := run(t, "local", "--help")
	if err != nil {
		t.Fatalf("local --help: %v", err)
	}
	if !strings.Contains(out, "dexaflow local [path]") || !strings.Contains(out, "lite") {
		t.Errorf("local --help lists neither its name nor the lite alias:\n%s", out)
	}
}

// The server `dexaflow local` starts runs as the local edition (#2870).
func TestLocalServerEnvSetsTheLocalEdition(t *testing.T) {
	env := strings.Join(sharedServerEnv(liteEnvParams{}), "\n")
	if !strings.Contains(env, "LEOFLOW_UI_EDITION=local") {
		t.Errorf("server env does not set the local edition:\n%s", env)
	}
}

// `dexaflow setup` writes local_executor and local_port into a fresh config,
// and keeps the lite_* names of a file that already uses them, so an older
// binary reading the file after a downgrade finds its keys (#2870).
func TestWriteLiteConfigKeepsTheFileKeyNames(t *testing.T) {
	lc := liteSettings{Workspace: "/w", Executor: "subprocess", Port: 9090, AdminEmail: "a@b.c"}
	fresh := t.TempDir()
	if err := writeLiteConfig(fresh, "p", lc, "h", liteFileSecrets{jwtSecret: "j"}); err != nil {
		t.Fatal(err)
	}
	got, _ := os.ReadFile(filepath.Join(fresh, "config.yaml")) //nolint:errcheck // checked below
	if !strings.Contains(string(got), "local_executor: \"subprocess\"") || !strings.Contains(string(got), "local_port: 9090") || strings.Contains(string(got), "lite_") {
		t.Errorf("fresh config:\n%s", got)
	}
	old := t.TempDir()
	if err := os.WriteFile(filepath.Join(old, "config.yaml"), []byte("lite_executor: \"k8s\"\nlite_port: 8088\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := writeLiteConfig(old, "p", lc, "h", liteFileSecrets{jwtSecret: "j"}); err != nil {
		t.Fatal(err)
	}
	got, _ = os.ReadFile(filepath.Join(old, "config.yaml")) //nolint:errcheck // checked below
	if !strings.Contains(string(got), "lite_executor: \"subprocess\"") || !strings.Contains(string(got), "lite_port: 9090") || strings.Contains(string(got), "local_") {
		t.Errorf("rewritten config of an older install:\n%s", got)
	}
}
