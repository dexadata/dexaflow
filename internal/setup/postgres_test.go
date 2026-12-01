package setup

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestResolvePostgres covers the platform/libc → relocatable Postgres asset
// mapping (theseus-rs/postgresql-binaries), including the musl variants that let
// Lite run an own-managed Postgres without Docker on Alpine too, for each major.
func TestResolvePostgres(t *testing.T) {
	cases := []struct {
		goos, goarch, libc string
		wantTriple         string
	}{
		{"darwin", "arm64", "", "aarch64-apple-darwin"},
		{"darwin", "amd64", "", "x86_64-apple-darwin"},
		{"linux", "amd64", "", "x86_64-unknown-linux-gnu"},
		{"linux", "arm64", "", "aarch64-unknown-linux-gnu"},
		{"linux", "amd64", "musl", "x86_64-unknown-linux-musl"},
		{"linux", "arm64", "musl", "aarch64-unknown-linux-musl"},
	}
	for _, major := range []string{PostgresMajor16, PostgresMajor18} {
		for _, c := range cases {
			b, err := ResolvePostgres(major, c.goos, c.goarch, c.libc, "")
			if err != nil {
				t.Errorf("%s %s/%s libc=%q: unexpected error %v", major, c.goos, c.goarch, c.libc, err)
				continue
			}
			wantAsset := "postgresql-" + b.Version + "-" + c.wantTriple + ".tar.gz"
			if got := b.URL; !strings.Contains(got, wantAsset) || !strings.Contains(got, pgBaseURL) {
				t.Errorf("%s %s/%s libc=%q: URL=%q, want it to contain %q", major, c.goos, c.goarch, c.libc, got, wantAsset)
			}
			if len(b.SHA256) != 64 {
				t.Errorf("%s %s/%s libc=%q: SHA256=%q, want a 64-hex digest", major, c.goos, c.goarch, c.libc, b.SHA256)
			}
			if !strings.HasPrefix(b.Version, major+".") {
				t.Errorf("%s: version = %q, want major %s", major, b.Version, major)
			}
		}
	}

	// A new install gets 18.
	if b, err := ResolvePostgres("", "linux", "amd64", "", "2.39"); err != nil || pgMajor(b.Version) != PostgresMajorDefault {
		t.Errorf("default major: %+v, %v; want %s", b, err, PostgresMajorDefault)
	}
	// Windows is unsupported (WSL2 is the path), as is an unknown arch or major.
	if _, err := ResolvePostgres("", "windows", "amd64", "", "2.39"); err == nil {
		t.Error("windows should be unsupported")
	}
	if _, err := ResolvePostgres("", "linux", "riscv64", "", "2.39"); err == nil {
		t.Error("unknown arch should error")
	}
	if _, err := ResolvePostgres("17", "linux", "amd64", "", "2.39"); err == nil {
		t.Error("an unmanaged major should error")
	}
}

// TestResolvePostgresSelfContained covers the build choice by glibc version
// (#2540): from glibc 2.36 on, glibc Linux gets the build that carries its own
// libxml2, Kerberos and OpenSSL; older or unknown glibc and musl keep the linked
// build. macOS gets the self-contained build on 18 only (#2570).
func TestResolvePostgresSelfContained(t *testing.T) {
	cases := []struct {
		major, goos, goarch, libc, glibc string
		want                             string
	}{
		{"16", "linux", "amd64", "glibc", "2.43", "16.16.0"}, // Ubuntu 26.04
		{"16", "linux", "amd64", "glibc", "2.39", "16.16.0"}, // Ubuntu 24.04
		{"16", "linux", "arm64", "", "2.36", "16.16.0"},      // Debian 12
		{"16", "linux", "amd64", "glibc", "3.0", "16.16.0"},
		{"16", "linux", "amd64", "glibc", "2.35", "16.13.0"}, // Ubuntu 22.04
		{"16", "linux", "amd64", "glibc", "2.34", "16.13.0"}, // RHEL 9
		{"16", "linux", "amd64", "glibc", "", "16.13.0"},
		{"16", "linux", "amd64", "glibc", "unknown", "16.13.0"},
		{"16", "linux", "amd64", "musl", "2.39", "16.13.0"},
		{"16", "darwin", "arm64", "", "2.39", "16.13.0"},
		{"18", "linux", "amd64", "glibc", "2.43", "18.7.0"},
		{"18", "linux", "arm64", "glibc", "2.39", "18.7.0"},
		{"18", "linux", "amd64", "", "2.36", "18.7.0"},
		{"18", "linux", "amd64", "glibc", "2.35", "18.3.0"},
		{"18", "linux", "arm64", "glibc", "2.34", "18.3.0"},
		{"18", "linux", "amd64", "glibc", "", "18.3.0"},
		{"18", "linux", "amd64", "musl", "2.39", "18.3.0"},
		{"18", "darwin", "arm64", "", "", "18.7.0"},
		{"18", "darwin", "amd64", "", "", "18.7.0"},
	}
	for _, c := range cases {
		b, err := ResolvePostgres(c.major, c.goos, c.goarch, c.libc, c.glibc)
		if err != nil {
			t.Fatalf("%+v: %v", c, err)
		}
		if b.Version != c.want {
			t.Errorf("%+v: version %q, want %q", c, b.Version, c.want)
		}
		if !strings.Contains(b.URL, "/"+c.want+"/postgresql-"+c.want+"-") {
			t.Errorf("%+v: URL %q does not name version %s", c, b.URL, c.want)
		}
		if len(b.SHA256) != 64 {
			t.Errorf("%+v: SHA256 %q, want a 64-hex digest", c, b.SHA256)
		}
	}
}

// TestDataDirPostgresMajor: the binaries follow the data directory, so a 16
// cluster keeps 16 and a new install gets 18 (#2570).
func TestDataDirPostgresMajor(t *testing.T) {
	dir := t.TempDir()
	if got, err := DataDirPostgresMajor(filepath.Join(dir, "absent")); err != nil || got != "18" {
		t.Errorf("no data dir: %q, %v; want 18", got, err)
	}
	for content, want := range map[string]string{"16\n": "16", "18\n": "18", "16": "16"} {
		if err := os.WriteFile(filepath.Join(dir, "PG_VERSION"), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		if got, err := DataDirPostgresMajor(dir); err != nil || got != want {
			t.Errorf("PG_VERSION %q: %q, %v; want %s", content, got, err, want)
		}
	}
	if err := os.WriteFile(filepath.Join(dir, "PG_VERSION"), []byte("17\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := DataDirPostgresMajor(dir); err == nil || !strings.Contains(err.Error(), "PostgreSQL 17") {
		t.Errorf("PG_VERSION 17: err %v, want one naming PostgreSQL 17", err)
	}
}

func TestParseGlibcVersion(t *testing.T) {
	for in, want := range map[string]string{
		"glibc 2.39\n": "2.39",
		"glibc 2.43":   "2.43",
		"":             "",
		"musl 1.2.5":   "",
		"glibc":        "",
	} {
		if got := parseGlibcVersion(in); got != want {
			t.Errorf("parseGlibcVersion(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestGlibcAtLeast(t *testing.T) {
	for _, c := range []struct {
		v    string
		want bool
	}{
		{"2.36", true}, {"2.36.1", true}, {"2.40", true}, {"3.1", true},
		{"2.35", false}, {"1.99", false}, {"", false}, {"2", false}, {"x.36", false}, {"2.y", false},
	} {
		if got := glibcAtLeast(c.v, [2]int{2, 36}); got != c.want {
			t.Errorf("glibcAtLeast(%q) = %v, want %v", c.v, got, c.want)
		}
	}
}
