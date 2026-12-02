//go:build !integration

package cli

import (
	"os"
	"testing"
)

// The integration build has its own TestMain, which also empties the docker config.
func TestMain(m *testing.M) { os.Exit(runWithEmptyDockerConfig(m)) }
