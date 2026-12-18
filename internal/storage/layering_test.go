package storage_test

import (
	"os/exec"
	"strings"
	"testing"
)

// TestStorageReadsNoServerConfig (#2518): storage takes its own options,
// mapped from the server configuration in internal/serverapp and the CLI, as
// api, scheduler and executor do since #1948.
func TestStorageReadsNoServerConfig(t *testing.T) {
	if testing.Short() {
		t.Skip("runs go list")
	}
	const storage = "github.com/dexadata/dexaflow/internal/storage"
	out, err := exec.CommandContext(t.Context(), "go", "list", "-deps", storage).Output()
	if err != nil {
		t.Fatalf("go list -deps %s: %v", storage, err)
	}
	for _, dep := range strings.Fields(string(out)) {
		if dep == "github.com/dexadata/dexaflow/internal/config" {
			t.Errorf("internal/storage links %s", dep)
		}
	}
}
