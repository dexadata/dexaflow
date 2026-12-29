package sourcecheck

import (
	"github.com/dexadata/dexaflow/internal/domain"

	"bytes"
	"encoding/base64"
	"strings"
	"testing"

	"github.com/dexadata/dexaflow/internal/sourcepkg"
)

// ADR 0125: the spec form of a source package and the register's checks.

func TestDecode(t *testing.T) {
	data, err := sourcepkg.Build([]sourcepkg.File{{Path: "dag.py", Data: []byte("x = 1\n")}})
	if err != nil {
		t.Fatal(err)
	}
	p := Encode("dag.py", data)
	got, err := Decode(p)
	if err != nil || !bytes.Equal(got, data) {
		t.Fatalf("Decode = %v", err)
	}
	for name, mutate := range map[string]func(*domain.SourcePackage){
		"format":     func(p *domain.SourcePackage) { p.Format = "zip" },
		"digest":     func(p *domain.SourcePackage) { p.SHA256 = strings.Repeat("0", 64) },
		"not base64": func(p *domain.SourcePackage) { p.Data = "%%%" },
		"over cap": func(p *domain.SourcePackage) {
			p.Data = base64.StdEncoding.EncodeToString(make([]byte, domain.MaxSourceModeBytes))
		},
	} {
		t.Run(name, func(t *testing.T) {
			bad := *p
			mutate(&bad)
			if _, err := Decode(&bad); err == nil {
				t.Fatal("Decode accepted it")
			}
		})
	}
}

const runtimeImage = "ghcr.io/dexadata/dexaflow-runtime@sha256:" + "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

func packagedSpec(t *testing.T) *domain.DAGSpec {
	t.Helper()
	files := []sourcepkg.File{{Path: "dag.py", Data: []byte("from lib.transform import clean\n")}, {Path: "lib/transform.py", Data: []byte("def clean(x):\n    return x\n")}}
	data, err := sourcepkg.Build(files)
	if err != nil {
		t.Fatal(err)
	}
	p := Encode("dag.py", data)
	return &domain.DAGSpec{DagID: "orders", Image: runtimeImage, Source: string(files[0].Data), SourcePackage: p}
}

func TestCheckSpec(t *testing.T) {
	if err := CheckSpec(packagedSpec(t), runtimeImage, true); err != nil {
		t.Fatalf("CheckSpec of a good package: %v", err)
	}
	old := packagedSpec(t)
	old.Image = "registry.example/runtime:old"
	if err := CheckSpec(old, runtimeImage, true); err == nil {
		t.Error("CheckSpec took a package on an image that is not the runtime image")
	}
	if err := CheckSpec(old, runtimeImage, true, old.Image); err != nil {
		t.Errorf("CheckSpec of a package on a previous runtime image (a rollback): %v", err)
	}
	if err := CheckSpec(&domain.DAGSpec{DagID: "x", Image: "other", Source: "x"}, "", false); err != nil {
		t.Fatalf("a spec without a package: %v", err)
	}
	cases := map[string]struct {
		mutate     func(*domain.DAGSpec)
		modeImage  string
		packagesOn bool
		want       string
	}{
		"mode off":        {func(*domain.DAGSpec) {}, "", true, "only in source mode"},
		"other image":     {func(s *domain.DAGSpec) { s.Image = "repo/img@sha256:" + strings.Repeat("a", 64) }, runtimeImage, true, "only in source mode"},
		"packages off":    {func(*domain.DAGSpec) {}, runtimeImage, false, "packages is off"},
		"entry missing":   {func(s *domain.DAGSpec) { s.SourcePackage.Entry = "main.py" }, runtimeImage, true, "does not hold its entry"},
		"entry in subdir": {func(s *domain.DAGSpec) { s.SourcePackage.Entry = "lib/transform.py" }, runtimeImage, true, "package root"},
		"entry not py":    {func(s *domain.DAGSpec) { s.SourcePackage.Entry = "sql" }, runtimeImage, true, "package root"},
		"source differs":  {func(s *domain.DAGSpec) { s.Source = "print('other')\n" }, runtimeImage, true, "not the version's source"},
		"digest":          {func(s *domain.DAGSpec) { s.SourcePackage.SHA256 = strings.Repeat("1", 64) }, runtimeImage, true, "SHA-256"},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			spec := packagedSpec(t)
			c.mutate(spec)
			err := CheckSpec(spec, c.modeImage, c.packagesOn)
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("CheckSpec = %v, want %q", err, c.want)
			}
		})
	}
}

// The agent links sourcepkg and not the domain, so sourcepkg repeats the cap;
// the two must agree.
func TestSourcePackageCapIsTheSourceModeCap(t *testing.T) {
	if sourcepkg.MaxEncodedBytes != domain.MaxSourceModeBytes {
		t.Fatalf("sourcepkg.MaxEncodedBytes = %d, domain.MaxSourceModeBytes = %d", sourcepkg.MaxEncodedBytes, domain.MaxSourceModeBytes)
	}
}
