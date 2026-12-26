package agent

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dexadata/dexaflow/internal/sourcepkg"
)

// ADR 0125: the agent of a dedicated pod checks the projected package against
// the digest in its environment and extracts it before the task starts.

func writePackage(t *testing.T, files []sourcepkg.File) (path, digest string) {
	t.Helper()
	data, err := sourcepkg.Build(files)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(data)
	path = filepath.Join(t.TempDir(), "source-package.b64")
	if err := os.WriteFile(path, []byte(base64.StdEncoding.EncodeToString(data)), 0o600); err != nil {
		t.Fatal(err)
	}
	return path, hex.EncodeToString(sum[:])
}

func envOf(m map[string]string) func(string) string {
	return func(k string) string { return m[k] }
}

func TestPrepareSourcePackageExtracts(t *testing.T) {
	t.Setenv("TMPDIR", t.TempDir())
	path, digest := writePackage(t, []sourcepkg.File{
		{Path: "dag.py", Data: []byte("from lib.transform import clean\n")},
		{Path: "lib/transform.py", Data: []byte("def clean(): pass\n")},
		{Path: "sql/q.sql", Data: []byte("select 1\n")},
	})
	dir, err := PrepareSourcePackage(envOf(map[string]string{SourcePackageEnv: path, SourcePackageSHA256Env: digest}))
	if err != nil {
		t.Fatalf("PrepareSourcePackage: %v", err)
	}
	if !strings.HasPrefix(dir, os.Getenv("TMPDIR")) {
		t.Errorf("dir %s is not under the temporary directory", dir)
	}
	got, err := os.ReadFile(filepath.Join(dir, "sql", "q.sql"))
	if err != nil || string(got) != "select 1\n" {
		t.Fatalf("sql/q.sql = %q, %v", got, err)
	}
}

func TestPrepareSourcePackageWithoutOne(t *testing.T) {
	dir, err := PrepareSourcePackage(envOf(nil))
	if dir != "" || err != nil {
		t.Fatalf("PrepareSourcePackage with no package = %q, %v; want nothing", dir, err)
	}
}

// The digest comes from the pod's environment, which a patch of the
// annotation cannot reach: a package that changed after the pod was created
// is refused, and nothing of it is left on disk.
func TestPrepareSourcePackageRefuses(t *testing.T) {
	path, digest := writePackage(t, []sourcepkg.File{{Path: "dag.py", Data: []byte("x = 1\n")}})
	notB64 := filepath.Join(t.TempDir(), "bad.b64")
	if err := os.WriteFile(notB64, []byte("%%%"), 0o600); err != nil {
		t.Fatal(err)
	}
	big := filepath.Join(t.TempDir(), "big.b64")
	if err := os.WriteFile(big, []byte(strings.Repeat("A", sourcepkg.MaxEncodedBytes+4)), 0o600); err != nil {
		t.Fatal(err)
	}
	cases := map[string]map[string]string{
		"other digest": {SourcePackageEnv: path, SourcePackageSHA256Env: strings.Repeat("0", 64)},
		"no digest":    {SourcePackageEnv: path},
		"missing file": {SourcePackageEnv: filepath.Join(t.TempDir(), "none"), SourcePackageSHA256Env: digest},
		"not base64":   {SourcePackageEnv: notB64, SourcePackageSHA256Env: digest},
		"over the cap": {SourcePackageEnv: big, SourcePackageSHA256Env: digest},
	}
	for name, env := range cases {
		t.Run(name, func(t *testing.T) {
			tmp := t.TempDir()
			t.Setenv("TMPDIR", tmp)
			dir, err := PrepareSourcePackage(envOf(env))
			if err == nil {
				t.Fatalf("PrepareSourcePackage = %q, want an error", dir)
			}
			if left, _ := os.ReadDir(tmp); len(left) != 0 {
				t.Errorf("left %d entries in the temporary directory", len(left))
			}
		})
	}
}

// A failure is reported with its own closed reason, never with the error's
// text.
func TestClassifySourcePackageFailure(t *testing.T) {
	got := ClassifyBootstrapFailure(StageSourcePackage, os.ErrNotExist)
	if got != reasonSourcePackage || strings.Contains(got, os.ErrNotExist.Error()) {
		t.Fatalf("reason = %q", got)
	}
}

func TestRunInDir(t *testing.T) {
	r := RunInDir(NewExecRunner(), "/tmp/pkg")
	if er, ok := r.(execRunner); !ok || er.dir != "/tmp/pkg" {
		t.Fatalf("RunInDir = %#v, want the exec runner in /tmp/pkg", r)
	}
	if r := RunInDir(NewExecRunner(), ""); r.(execRunner).dir != "" {
		t.Fatalf("RunInDir with no dir changed the runner")
	}
}
