package cli

import (
	"bufio"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
)

// liteDockerfileMarker is the first line of the Dockerfile `dexaflow lite`
// writes into a project that ships none (#2822).
const liteDockerfileMarker = "# Written by dexaflow lite for its local cluster: deploy and compile --build ignore this file unless build.dockerfile names it."

// liteBaseRepo is the repository of the local task base image a Lite
// Dockerfile builds FROM (devBaseImage); no cluster pulls it.
const liteBaseRepo = "leoflow-base:"

// liteDockerfileScanBytes is the largest Dockerfile read to tell whether Lite
// wrote it; the ones it writes are a few lines.
const liteDockerfileScanBytes = 64 << 10

// isLiteDockerfile reports whether the file at path is a Dockerfile
// `dexaflow lite` wrote (isLiteDockerfileContent). A file it cannot read is
// not one.
func isLiteDockerfile(path string) bool {
	st, err := os.Stat(path)
	if err != nil || !st.Mode().IsRegular() || st.Size() > liteDockerfileScanBytes {
		return false
	}
	b, err := os.ReadFile(path) //nolint:gosec // a Dockerfile inside the project being built
	if err != nil {
		return false
	}
	return isLiteDockerfileContent(string(b))
}

// isLiteDockerfileContent reports whether body is a Dockerfile `dexaflow
// lite` wrote: it starts with the marker, or its first instruction is FROM
// the local task base image, as the files Lite wrote before the marker do.
func isLiteDockerfileContent(body string) bool {
	sc := bufio.NewScanner(strings.NewReader(body))
	first := true
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if first && line == liteDockerfileMarker {
			return true
		}
		first = false
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		fields := strings.Fields(line)
		return len(fields) >= 2 && strings.EqualFold(fields[0], "FROM") && strings.HasPrefix(fields[1], liteBaseRepo)
	}
	return false
}

// liteDockerfileLeft reports whether the project at dir would build from a
// Dockerfile Lite left there: the default name, not chosen by the --dockerfile
// flag or build.dockerfile, holding a Lite Dockerfile.
func liteDockerfileLeft(dir, name string, chosen bool) bool {
	return !chosen && name == "Dockerfile" && isLiteDockerfile(filepath.Join(dir, name))
}

// noteLiteDockerfile says the build left out the Dockerfile Lite wrote into
// the project at dir.
func noteLiteDockerfile(w io.Writer, dir string) {
	//nolint:errcheck // a note that cannot be delivered must not fail the build
	fmt.Fprintf(w, "note: ignoring %s: dexaflow local wrote it for its local cluster (FROM %s...), an image no cluster has, so the build uses the generated Dockerfile. "+
		"Delete the file, or set build.dockerfile in dexaflow.yaml to build from it.\n", filepath.Join(dir, "Dockerfile"), liteBaseRepo)
}
