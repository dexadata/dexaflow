package agent

import (
	"encoding/base64"
	"errors"
	"fmt"
	"os"
	"strings"

	"github.com/dexadata/dexaflow/internal/sourcepkg"
)

// Environment the Kubernetes executor sets on a source-mode pod whose version
// carries a source package (ADR 0125).
const (
	// SourcePackageEnv names the projected file holding the base64 package.
	SourcePackageEnv = "DEXAFLOW_SOURCE_PACKAGE"
	// SourcePackageSHA256Env is the hex SHA-256 the decoded package must have.
	SourcePackageSHA256Env = "DEXAFLOW_SOURCE_PACKAGE_SHA256"
)

// PrepareSourcePackage extracts the task's source package (ADR 0125) into a
// new directory under the temporary directory and returns it, the directory
// the task must run from; "" with no error when the pod carries no package.
//
// It reads the projected file once, refuses one larger than the annotation
// cap, checks the decoded bytes against the digest in the environment, which
// a later patch of the pod's annotation cannot change, and extracts with
// sourcepkg.Extract, the checks the register ran. The task then runs from that
// copy, so a later refresh of the projected file reaches nothing.
func PrepareSourcePackage(getenv func(string) string) (string, error) {
	file := getenv(SourcePackageEnv)
	if file == "" {
		return "", nil
	}
	want := getenv(SourcePackageSHA256Env)
	if want == "" {
		return "", fmt.Errorf("%s is set but %s is not", SourcePackageEnv, SourcePackageSHA256Env)
	}
	info, err := os.Stat(file)
	if err != nil {
		return "", fmt.Errorf("reading the source package: %w", err)
	}
	if info.Size() > sourcepkg.MaxEncodedBytes {
		return "", fmt.Errorf("the source package is %d bytes encoded, over the %d byte limit", info.Size(), sourcepkg.MaxEncodedBytes)
	}
	encoded, err := os.ReadFile(file) //nolint:gosec // the path the executor projected the package at
	if err != nil {
		return "", fmt.Errorf("reading the source package: %w", err)
	}
	data, err := base64.StdEncoding.DecodeString(strings.TrimSpace(string(encoded)))
	if err != nil {
		return "", fmt.Errorf("decoding the source package: %w", err)
	}
	if derr := sourcepkg.CheckDigest(data, want); derr != nil {
		return "", derr
	}
	dir, err := os.MkdirTemp("", "dexaflow-source-")
	if err != nil {
		return "", fmt.Errorf("creating the source directory: %w", err)
	}
	if xerr := sourcepkg.Extract(data, dir); xerr != nil {
		return "", errors.Join(xerr, os.RemoveAll(dir))
	}
	return dir, nil
}

// RunInDir returns c with the task's working directory set to dir, when c
// can run from a given directory (the exec runner can), and c unchanged
// otherwise or when dir is empty.
func RunInDir(c CommandRunner, dir string) CommandRunner {
	if dir == "" {
		return c
	}
	if dr, ok := c.(dirCommandRunner); ok {
		return dr.InDir(dir)
	}
	return c
}
