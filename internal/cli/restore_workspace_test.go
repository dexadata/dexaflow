package cli

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dexadata/dexaflow/migrations"
)

func TestRestoreWorkspaceTarget(t *testing.T) {
	t.Parallel()
	cases := map[string]struct {
		archived, archivedHome, home, flag string
		want                               string
		refused                            bool
	}{
		"under this home stays":           {archived: "/home/b/ws", archivedHome: "/home/a", home: "/home/b", want: "/home/b/ws"},
		"the home itself stays":           {archived: "/home/b", home: "/home/b", want: "/home/b"},
		"a ~ path stays":                  {archived: "~/ws", home: "/home/b", want: "~/ws"},
		"under the backup's home moves":   {archived: "/home/a/proj/ws", archivedHome: "/home/a", home: "/home/b", want: "/home/b/proj/ws"},
		"outside both homes is refused":   {archived: "/srv/ws", archivedHome: "/home/a", home: "/home/b", refused: true},
		"an old archive outside refuses":  {archived: "/home/a/ws", home: "/home/b", refused: true},
		"a sibling prefix is not inside":  {archived: "/home/bob/ws", home: "/home/b", refused: true},
		"--workspace wins over a refusal": {archived: "/srv/ws", home: "/home/b", flag: "/data/ws", want: "/data/ws"},
	}
	for name, c := range cases {
		got, err := restoreWorkspaceTarget(c.archived, c.archivedHome, c.home, c.flag)
		if c.refused {
			if err == nil || !strings.Contains(err.Error(), "--workspace") {
				t.Errorf("%s: got %q, %v; want a refusal naming --workspace", name, got, err)
			}
			continue
		}
		if err != nil || got != c.want {
			t.Errorf("%s: got %q, %v; want %q", name, got, err, c.want)
		}
	}
}

func TestSetConfigWorkspaceKeepsTheRest(t *testing.T) {
	t.Parallel()
	in := []byte("# mine\nsecret_key: \"k\"\nworkspace: /home/a/ws\nauth:\n  admin_email: a@b\n")
	out, err := setConfigWorkspace(in, "/home/b/ws")
	if err != nil {
		t.Fatal(err)
	}
	s := string(out)
	for _, want := range []string{"# mine", "secret_key: \"k\"", "workspace: /home/b/ws", "  admin_email: a@b"} {
		if !strings.Contains(s, want) {
			t.Errorf("rewritten config lost %q:\n%s", want, s)
		}
	}
	added, err := setConfigWorkspace([]byte("secret_key: k\n"), "/home/b/ws")
	if err != nil || !strings.Contains(string(added), "workspace: /home/b/ws") {
		t.Errorf("a config without workspace: %s, %v", added, err)
	}
}

func TestRestoreWorkspaceTreeRefusesEntriesOutsideIt(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	ws := filepath.Join(dir, "ws")
	err := restoreWorkspaceTree(ws, map[string][]byte{"../escape.txt": []byte("x")})
	if err == nil {
		t.Fatal("an entry with ../ was written")
	}
	if _, serr := os.Stat(filepath.Join(dir, "escape.txt")); serr == nil {
		t.Error("the file outside the workspace exists")
	}
}

// #2725: an archive taken under another home restores its workspace under
// this one, the restored config names that path, and nothing is written in
// the other home.
func TestRestoreUnderAnotherHomeMovesTheWorkspace(t *testing.T) {
	d := testDeps()
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("SUDO_USER", "")
	dexaHome := filepath.Join(home, ".dexaflow")
	if err := os.MkdirAll(dexaHome, 0o700); err != nil {
		t.Fatal(err)
	}
	freshRestoreHome(t, dexaHome)
	other := t.TempDir() // the home the backup was taken under
	src := t.TempDir()
	if err := os.WriteFile(filepath.Join(src, "config.yaml"), []byte("workspace: \""+other+"/ws\"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	dump := filepath.Join(t.TempDir(), "dump.sql")
	if err := os.WriteFile(dump, []byte("SELECT 1;\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	latest, err := migrations.Latest()
	if err != nil {
		t.Fatal(err)
	}
	m := newBackupManifest("v0.6.2", latest, "")
	m.Home = other
	mb, err := marshalManifest(m)
	if err != nil {
		t.Fatal(err)
	}
	ws := t.TempDir()
	if serr := os.WriteFile(filepath.Join(ws, "dexaflow.yaml"), []byte("name: demo\n"), 0o600); serr != nil {
		t.Fatal(serr)
	}
	archive := filepath.Join(t.TempDir(), "b.tar.gz")
	if serr := writeBackupArchive(archive, src, ws, dump, mb); serr != nil {
		t.Fatal(serr)
	}
	fakeRestoreDatastore(t, d, nil)
	d.psqlRestore = func(context.Context, string, []byte) error { return nil }

	cmd, out := restoreCmd(d)
	if serr := runRestore(cmd, archive, false, ""); serr != nil {
		t.Fatalf("restore: %v\n%s", serr, out.String())
	}
	if _, serr := os.Stat(filepath.Join(home, "ws", "dexaflow.yaml")); serr != nil {
		t.Errorf("workspace not restored under this home: %v", serr)
	}
	if _, serr := os.Stat(filepath.Join(other, "ws")); serr == nil {
		t.Error("restore wrote into the home the backup was taken under")
	}
	cfg, err := os.ReadFile(filepath.Join(dexaHome, "config.yaml")) //nolint:gosec // test fixture
	if err != nil || !strings.Contains(string(cfg), filepath.Join(home, "ws")) {
		t.Errorf("restored config does not name the new workspace: %s, %v", cfg, err)
	}
}

// A workspace outside both homes is refused before anything is written.
func TestRestoreRefusesAWorkspaceOutsideTheHome(t *testing.T) {
	d := testDeps()
	dexaHome, archive := restoreFixture(t, d)
	freshRestoreHome(t, dexaHome)
	f := fakeRestoreDatastore(t, d, nil)
	t.Setenv("HOME", t.TempDir()) // the archive's workspace is under the fixture home, not this one
	cmd, out := restoreCmd(d)
	err := runRestore(cmd, archive, true, "")
	if err == nil || !strings.Contains(err.Error(), "--workspace") {
		t.Fatalf("restore = %v, want a refusal naming --workspace\n%s", err, out.String())
	}
	if len(f.events) != 0 {
		t.Errorf("datastore touched before the refusal: %v", f.events)
	}
}
