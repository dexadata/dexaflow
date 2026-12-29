package cli

import (
	"bytes"
	"strings"
	"testing"

	"github.com/dexadata/dexaflow/internal/build"
	"github.com/dexadata/dexaflow/internal/domain"
)

// bakedEnvProject is a dbt project at ".", whose generated Dockerfile copies
// the whole context, so its .env and .aws ship in the image.
func bakedEnvProject(t *testing.T, allow ...string) (dir string, cfg *domain.DexaflowConfig) {
	t.Helper()
	dir = writeCtx(t, map[string]string{".env": "API_URL=https://example.test", ".aws/config": "[default]", "dag.py": "x"})
	cfg = &domain.DexaflowConfig{DagID: "d", Dbt: &domain.DbtConfig{Project: "."}, AllowBakedFiles: allow}
	cfg.ApplyDefaults()
	return dir, cfg
}

// TestAllowBakedFilesAcknowledgesTheWarning (#1063): a project that bakes its
// .env on purpose (load_dotenv) had no way to say so; only exclude_paths
// silenced the warning, and that removed the file the DAG reads. A path in
// allow_baked_files is no longer warned about and still ships.
func TestAllowBakedFilesAcknowledgesTheWarning(t *testing.T) {
	t.Parallel()
	dir, cfg := bakedEnvProject(t, ".env")
	var out bytes.Buffer
	_, baked, err := ensureDockerignore(&out, dir, cfg, false)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(out.String(), "warning: .env ") {
		t.Errorf("an acknowledged .env is still warned about: %q", out.String())
	}
	if strings.Contains(readIgnore(t, dir), "\n.env\n") {
		t.Error("an acknowledged .env was excluded from the context; it must still ship")
	}
	// Only what was acknowledged: the .aws directory is still reported.
	if !strings.Contains(out.String(), "warning: .aws ") {
		t.Errorf("an unacknowledged .aws lost its warning: %q", out.String())
	}
	if len(baked) != 1 || baked[0] != ".aws" {
		t.Errorf("reminded after the build about %v, want only [.aws]", baked)
	}
}

// TestAllowBakedFilesMatchesTheReportedPath: an entry is the path the warning
// prints, relative to dexaflow.yaml; "./.env" is the same file, while a bare
// name does not acknowledge the same name in another directory.
func TestAllowBakedFilesMatchesTheReportedPath(t *testing.T) {
	t.Parallel()
	dir, cfg := bakedEnvProject(t, "./.env", ".aws/")
	var out bytes.Buffer
	if _, _, err := ensureDockerignore(&out, dir, cfg, false); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(out.String(), "warning") {
		t.Errorf("./.env and .aws/ should acknowledge .env and .aws: %q", out.String())
	}

	nested := writeCtx(t, map[string]string{"dbt/.env": "A=1", "dag.py": "x"})
	ncfg := &domain.DexaflowConfig{DagID: "d", Dbt: &domain.DbtConfig{Project: "dbt"}, AllowBakedFiles: []string{".env"}}
	ncfg.ApplyDefaults()
	var nout bytes.Buffer
	if _, _, err := ensureDockerignore(&nout, nested, ncfg, false); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(nout.String(), "warning: dbt/.env ") {
		t.Errorf("a root .env entry silenced dbt/.env: %q", nout.String())
	}
}

// TestSecretWarningNamesTheWayToKeepTheFile: the warning offers both exits,
// excluding the file or acknowledging it, so an author who needs the file is
// not told only to remove it.
func TestSecretWarningNamesTheWayToKeepTheFile(t *testing.T) {
	t.Parallel()
	dir, cfg := bakedEnvProject(t)
	var out bytes.Buffer
	if _, _, err := ensureDockerignore(&out, dir, cfg, false); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), `add ".env" to allow_baked_files`) {
		t.Errorf("the warning does not name allow_baked_files: %q", out.String())
	}
}

// TestAllowBakedFilesLeavesTheUploadWarning: the remote builder uploads the
// whole context, including files the image never copies, so acknowledging a
// file as baked does not silence the warning that it is uploaded.
func TestAllowBakedFilesLeavesTheUploadWarning(t *testing.T) {
	t.Parallel()
	cfg := &domain.DexaflowConfig{AllowBakedFiles: []string{".env", "dbt/.env", ".aws"}}
	var w strings.Builder
	warnUploadedSecrets(&w, []build.LayerFile{{Path: ".env", Source: "x"}, {Path: "dbt/.env", Source: "y"}, {Path: ".aws", Dir: true}}, cfg)
	for _, p := range []string{".env", "dbt/.env", ".aws"} {
		if !strings.Contains(w.String(), "warning: "+p+" ") {
			t.Errorf("upload warning for %s was silenced: %q", p, w.String())
		}
	}
	if strings.Contains(w.String(), "allow_baked_files") {
		t.Errorf("the upload warning offers allow_baked_files, which does not cover an upload: %q", w.String())
	}
}

// TestAllowBakedFilesRefusesALineBreak: an entry is one path; a line break in
// it is refused before the build rather than matched against nothing.
func TestAllowBakedFilesRefusesALineBreak(t *testing.T) {
	t.Parallel()
	dir, cfg := bakedEnvProject(t, ".env\n*")
	if _, _, err := ensureDockerignore(&bytes.Buffer{}, dir, cfg, false); err == nil || !strings.Contains(err.Error(), "allow_baked_files") {
		t.Fatalf("err = %v, want a refusal naming allow_baked_files", err)
	}
}
