package cli

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dexadata/dexaflow/internal/domain"
)

// liteDockerfileBody is the Dockerfile an older `dexaflow lite` left in a
// project, before it marked the file: FROM the local task base image.
const liteDockerfileBody = "FROM leoflow-base:py3.11\nCOPY dag.py /home/leoflow/\nENV PYTHONPATH=/home/leoflow\n"

// The Dockerfile `dexaflow lite` writes says what it is, so a later deploy
// and a reader of the project can tell it from the project's own (#2822).
func TestLiteDockerfileIsMarked(t *testing.T) {
	t.Parallel()
	df, err := devDockerfile(devBaseImage, "dag.py", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(df, liteDockerfileMarker+"\n") {
		t.Errorf("the Lite Dockerfile does not start with the marker:\n%s", df)
	}
	if !isLiteDockerfileContent(df) {
		t.Errorf("the marked Lite Dockerfile is not recognized:\n%s", df)
	}
}

func TestIsLiteDockerfileContent(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, body string
		want       bool
	}{
		{"older lite file", liteDockerfileBody, true},
		{"marked, any base", liteDockerfileMarker + "\nFROM img\n", true},
		{"comment before the FROM", "# syntax=docker/dockerfile:1\nFROM leoflow-base:py3.12\n", true},
		{"project's own", "FROM python:3.12-slim\nCOPY . /app\n", false},
		{"base image named alike", "FROM ghcr.io/acme/leoflow-base:py3.11\n", false},
		{"lite base in a later stage", "FROM python:3.12 AS deps\nFROM leoflow-base:py3.11\n", false},
		{"marker below another line", "# notes\n" + liteDockerfileMarker + "\nFROM img\n", false},
		{"empty", "", false},
	} {
		if got := isLiteDockerfileContent(tc.body); got != tc.want {
			t.Errorf("%s: isLiteDockerfileContent = %v, want %v", tc.name, got, tc.want)
		}
	}
}

// deploy builds with the generated Dockerfile, not the one Lite left in the
// project, and says why: Lite's file starts FROM a base image only the local
// cluster has (#2822).
func TestDeployIgnoresTheDockerfileLiteLeft(t *testing.T) {
	dir, _ := platformProjectWith(t, singleManifest, "build:\n  platforms: [linux/amd64]\n")
	writeProjectFile(t, dir, "Dockerfile", liteDockerfileBody)
	builder, log := argvBuilder(t)
	out, errOut, err := deployDir(t, &deployServer{}, dir, builder, "--rebuild")
	if err != nil {
		t.Fatalf("deploy: %v\n%s\n%s", err, out, errOut)
	}
	calls := argvLines(t, log)
	if len(calls) == 0 || !strings.Contains(calls[0], generatedDockerfileName) {
		t.Errorf("builder calls = %q, want a build from %s", calls, generatedDockerfileName)
	}
	if !strings.Contains(errOut, "dexaflow local") || !strings.Contains(errOut, "build.dockerfile") {
		t.Errorf("stderr does not say the Lite Dockerfile was ignored:\n%s", errOut)
	}
}

// The content label does not change when Lite leaves its Dockerfile, so a
// lite run before a deploy does not make the same content a new version.
func TestTheLiteDockerfileDoesNotChangeTheLabel(t *testing.T) {
	dir := versionProject(t, "")
	before := labelOf(t, dir)
	writeProjectFile(t, dir, "Dockerfile", liteDockerfileBody)
	if after := labelOf(t, dir); after != before {
		t.Errorf("label with Lite's Dockerfile = %s, want %s as without it", after, before)
	}
}

// Naming the file in build.dockerfile, or a compile for Lite itself, still
// builds from it.
func TestTheLiteDockerfileIsUsedWhenNamed(t *testing.T) {
	dir := versionProject(t, "")
	writeProjectFile(t, dir, "Dockerfile", liteDockerfileBody)
	cmd := newCompileCommand()
	if name, _ := resolveDockerfileName(cmd, dir, compileOptions{dockerfile: "Dockerfile", lite: true}, mustLoadConfig(t, dir)); name != "Dockerfile" {
		t.Errorf("Lite's compile builds from %q, want its own Dockerfile", name)
	}
	if name, _ := resolveDockerfileName(cmd, dir, compileOptions{dockerfile: "Dockerfile"}, mustLoadConfig(t, dir)); name != generatedDockerfileName {
		t.Errorf("a cluster compile builds from %q, want %s", name, generatedDockerfileName)
	}
	writeProjectFile(t, dir, "dexaflow.yaml", "dag_id: etl\nbuild:\n  dockerfile: Dockerfile\n")
	if name, _ := resolveDockerfileName(cmd, dir, compileOptions{dockerfile: "Dockerfile"}, mustLoadConfig(t, dir)); name != "Dockerfile" {
		t.Errorf("with build.dockerfile set the compile builds from %q, want Dockerfile", name)
	}
}

func mustLoadConfig(t *testing.T, dir string) *domain.DexaflowConfig {
	t.Helper()
	cfg, err := loadProjectConfig(dir)
	if err != nil {
		t.Fatal(err)
	}
	return cfg
}

// TestLeftoverGeneratedDockerfileIsNotTheProjectsOwn (#2822): with Lite's
// Dockerfile left out, a build resolves to the generated Dockerfile's name;
// one a crashed build left behind is not the project's own, so the label
// does not hash it as such.
func TestLeftoverGeneratedDockerfileIsNotTheProjectsOwn(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, generatedDockerfileName), []byte("FROM img\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if got := projectDockerfile(dir, &domain.DexaflowConfig{}, generatedDockerfileName); got != "" {
		t.Errorf("projectDockerfile = %q, want none for a leftover generated Dockerfile", got)
	}
}
