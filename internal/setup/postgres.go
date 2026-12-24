package setup

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
)

// Pinned relocatable PostgreSQL builds (theseus-rs/postgresql-binaries). These
// are the datastore Dexaflow Lite manages itself so it needs no Docker (Fase 2).
// A new install gets PostgreSQL 18 (#2570); a data directory initialized with 16
// keeps the 16 binaries, since a 16 cluster does not start on 18 (the upgrade is
// opt-in, #2571). Bumping a version means refreshing every SHA-256 of its build
// from the release's per-asset .sha256 files.
//
// Each major pins two builds. The linked one links libxml2, Kerberos, OpenSSL 3,
// zstd and lz4 from the host and runs on glibc 2.34 and later. The
// self-contained one carries all of those (and ICU) under its own lib/, so it
// needs nothing from the host but glibc, and it needs glibc 2.36: its bundled
// libstdc++ does. A host from glibc 2.36 on gets the self-contained build. That
// covers Ubuntu 26.04, whose libxml2 moved to the libxml2.so.16 soname and no
// longer ships the libxml2.so.2 the linked build needs (#2540), and lets a bare
// Debian 12 or Ubuntu 24.04 start without installing a package. Ubuntu 22.04
// (glibc 2.35) and RHEL 9 (2.34) keep the linked build, and so does musl. On
// macOS, 18 uses the self-contained build (its libraries load from
// @loader_path/../lib); 16 keeps the linked one it always used.
const pgBaseURL = "https://github.com/theseus-rs/postgresql-binaries/releases/download"

// PostgreSQL majors Lite manages. PostgresMajorDefault is the major a new data
// directory is initialized with.
const (
	PostgresMajor16      = "16"
	PostgresMajor18      = "18"
	PostgresMajorDefault = PostgresMajor18
)

// pgSelfContainedMinGlibc is the oldest glibc (major, minor) the self-contained
// build runs on.
var pgSelfContainedMinGlibc = [2]int{2, 36}

// pgBuildSet is one major's pinned builds.
type pgBuildSet struct {
	linked, selfContained       string            // versions
	linkedSHA, selfContainedSHA map[string]string // checksum per triple
	selfContainedOnDarwin       bool
}

// postgresBuilds holds the pinned builds per major.
var postgresBuilds = map[string]pgBuildSet{
	PostgresMajor16: {
		linked:        "16.13.0",
		selfContained: "16.16.0",
		linkedSHA: map[string]string{
			"aarch64-apple-darwin":       "770cb9985aa903a8207ec98a3dfe762bf40234486ee5950c3809ddf6b1c9f921",
			"x86_64-apple-darwin":        "cff3bdaae703162b36c7622d5a30486df498ad72c2b0dc4a62173ec0d17df29a",
			"x86_64-unknown-linux-gnu":   "bb8dba9ca0f04e5cc6e21a13a41a3f111e030ef6c3b41a872e32c6f9e5a39331",
			"aarch64-unknown-linux-gnu":  "d4fe7f1fd8762d837d4091438fb139321ea7cb11abce95f51616ae1434fffd77",
			"x86_64-unknown-linux-musl":  "7a2cfa7515765933d6b8c112f9dd68890147af6631fbc1dc5cabca7416ecd363",
			"aarch64-unknown-linux-musl": "f6348a9bf53b84d5995336f4a9f059fec2ae9cf2dc6ad0e800c8c0d0d20172d9",
		},
		selfContainedSHA: map[string]string{
			"x86_64-unknown-linux-gnu":  "f668fbc685cdcb71d6a82f57035bed7d97b059e2d8a1d3adf317ec36c5e861d2",
			"aarch64-unknown-linux-gnu": "05f13472e1da9df11e801fc7b1ad92408ba02fb6af7f7cbaffd346934a5e5b0a",
		},
	},
	PostgresMajor18: {
		linked:        "18.3.0",
		selfContained: "18.7.0",
		linkedSHA: map[string]string{
			"x86_64-unknown-linux-gnu":   "71066f6534cfbc1f6d1f645b3c5c7d2d352eb6a53280fe863a5b3d82614e9f7b",
			"aarch64-unknown-linux-gnu":  "d2a94bc296758f93bc7d29abb12365b1bdb9e32d14ed25086042802995a606cf",
			"x86_64-unknown-linux-musl":  "7c226e3dc23e1940214bdde2b60f47161f77b6fbe083702f320426268f90de16",
			"aarch64-unknown-linux-musl": "ba5ba86fda498567af9704b35252087f63ca4f8659ffd6c2e3127d0975328082",
		},
		selfContainedSHA: map[string]string{
			"aarch64-apple-darwin":      "86456c0ed99d2466524eaa074db6580cf7d748b91042e252c83eaca9a9d216e7",
			"x86_64-apple-darwin":       "9cd649259d6bf4af60a235e772c83853df215b63f4c1967c2eed7f9376aefb89",
			"x86_64-unknown-linux-gnu":  "53ca01952cb581145e4fb16b6b3b675da345a82879f350707b9f65863a0642f4",
			"aarch64-unknown-linux-gnu": "6fcf45163aa044fe58597885b0e27c4b1614c53ad088d4d0ebbbfdf5df510eaf",
		},
		selfContainedOnDarwin: true,
	},
}

// PostgresBuild is a relocatable PostgreSQL release asset and its checksum.
type PostgresBuild struct {
	URL     string
	SHA256  string
	Version string
}

// pgTriple maps a (GOOS, GOARCH, libc) host to the theseus-rs target triple. libc
// is honored only on linux; "" defaults to glibc. Mirrors pythonTriple, since both
// projects use Rust target-triple naming.
func pgTriple(goos, goarch, libc string) (string, error) {
	switch goos {
	case "darwin":
		switch goarch {
		case "arm64":
			return "aarch64-apple-darwin", nil
		case "amd64":
			return "x86_64-apple-darwin", nil
		}
	case "linux":
		suffix := "gnu"
		if libc == "musl" {
			suffix = "musl"
		}
		switch goarch {
		case "amd64":
			return "x86_64-unknown-linux-" + suffix, nil
		case "arm64":
			return "aarch64-unknown-linux-" + suffix, nil
		}
	}
	return "", fmt.Errorf("no relocatable PostgreSQL build for %s/%s (libc %q)", goos, goarch, libc)
}

// ResolvePostgres returns the pinned relocatable PostgreSQL asset of the given
// major ("" is PostgresMajorDefault) for the host, or an error if the platform
// is unsupported (e.g. Windows, where WSL2 is the path). glibc is the host's
// glibc version ("2.39"), or "" when unknown; it selects the self-contained
// build on glibc Linux from pgSelfContainedMinGlibc on.
func ResolvePostgres(major, goos, goarch, libc, glibc string) (PostgresBuild, error) {
	if major == "" {
		major = PostgresMajorDefault
	}
	set, ok := postgresBuilds[major]
	if !ok {
		return PostgresBuild{}, fmt.Errorf("no managed PostgreSQL %s build (Local manages %s and %s)",
			major, PostgresMajor16, PostgresMajor18)
	}
	triple, err := pgTriple(goos, goarch, libc)
	if err != nil {
		return PostgresBuild{}, err
	}
	version, sums := set.linked, set.linkedSHA
	_, hasSelfContained := set.selfContainedSHA[triple]
	selfContained := hasSelfContained && (goos == "darwin" && set.selfContainedOnDarwin ||
		goos == "linux" && glibcAtLeast(glibc, pgSelfContainedMinGlibc))
	if selfContained {
		version, sums = set.selfContained, set.selfContainedSHA
	}
	sha, ok := sums[triple]
	if !ok {
		return PostgresBuild{}, fmt.Errorf("no pinned checksum for triple %q", triple)
	}
	asset := fmt.Sprintf("postgresql-%s-%s.tar.gz", version, triple)
	return PostgresBuild{
		URL:     fmt.Sprintf("%s/%s/%s", pgBaseURL, version, asset),
		SHA256:  sha,
		Version: version,
	}, nil
}

// DataDirPostgresMajor returns the PostgreSQL major the managed binaries must
// match for the data directory dataDir: the major its PG_VERSION records, or
// PostgresMajorDefault when it has none (a new install). A major Lite does not
// manage is an error, so a cluster is never started with binaries that cannot
// read it.
func DataDirPostgresMajor(dataDir string) (string, error) {
	b, err := os.ReadFile(filepath.Join(dataDir, "PG_VERSION")) //nolint:gosec // the per-user managed data dir
	if errors.Is(err, fs.ErrNotExist) {
		return PostgresMajorDefault, nil
	}
	if err != nil {
		return "", fmt.Errorf("reading the managed Postgres data dir version: %w", err)
	}
	major := strings.TrimSpace(string(b))
	if _, ok := postgresBuilds[major]; !ok {
		return "", fmt.Errorf("%s holds PostgreSQL %s data, which Local cannot start (it manages %s and %s)",
			dataDir, major, PostgresMajor16, PostgresMajor18)
	}
	return major, nil
}

// glibcAtLeast reports whether the glibc version v ("2.39", "2.36.1") is at
// least min. An empty or unparsable version is not: the linked build is the
// one that ran before the version was known.
func glibcAtLeast(v string, minVer [2]int) bool {
	parts := strings.SplitN(strings.TrimSpace(v), ".", 3)
	if len(parts) < 2 {
		return false
	}
	major, err := strconv.Atoi(parts[0])
	if err != nil {
		return false
	}
	minor, err := strconv.Atoi(parts[1])
	if err != nil {
		return false
	}
	return major > minVer[0] || (major == minVer[0] && minor >= minVer[1])
}

// HostGlibcVersion returns the version of the glibc this host runs ("2.39"),
// or "" when it cannot tell (musl, macOS, no getconf). Go links no libc here,
// so it asks getconf, which every glibc distribution ships with the library.
func HostGlibcVersion(ctx context.Context) string {
	out, err := exec.CommandContext(ctx, "getconf", "GNU_LIBC_VERSION").Output()
	if err != nil {
		return ""
	}
	return parseGlibcVersion(string(out))
}

// parseGlibcVersion reads getconf's "glibc 2.39" answer.
func parseGlibcVersion(s string) string {
	f := strings.Fields(s)
	if len(f) != 2 || f[0] != "glibc" {
		return ""
	}
	return f[1]
}
