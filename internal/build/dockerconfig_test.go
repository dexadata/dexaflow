package build

import (
	"fmt"
	"os"
	"testing"
)

// runWithEmptyDockerConfig runs the tests with DOCKER_CONFIG pointing at an
// empty directory. The tests talk to local registries through the default
// keychain, which otherwise reads the docker config of whoever runs them. A
// credsStore there (Docker Desktop writes "desktop") makes every lookup run a
// credential helper, and that helper can hang on a registry it does not know,
// so a run on a workstation stopped at the test timeout while CI passed.
// Tests that need a docker config still set DOCKER_CONFIG themselves.
func runWithEmptyDockerConfig(m *testing.M) int {
	dir, err := os.MkdirTemp("", "docker-config-")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	defer func() { _ = os.RemoveAll(dir) }()
	if err := os.Setenv("DOCKER_CONFIG", dir); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	return m.Run()
}

func TestMain(m *testing.M) { os.Exit(runWithEmptyDockerConfig(m)) }
