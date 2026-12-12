package domain_test

import (
	"os/exec"
	"strings"
	"testing"
)

// TestDomainIsALeaf (#2518): fifteen packages import internal/domain, so
// whatever it imports becomes a dependency of almost the whole tree. It links
// only the standard library and third-party modules, never another internal
// package (the depguard domain-leaf rule says the same).
func TestDomainIsALeaf(t *testing.T) {
	if testing.Short() {
		t.Skip("runs go list")
	}
	const self = "github.com/dexadata/dexaflow/internal/domain"
	out, err := exec.CommandContext(t.Context(), "go", "list", "-deps", self).Output()
	if err != nil {
		t.Fatalf("go list -deps %s: %v", self, err)
	}
	for _, dep := range strings.Fields(string(out)) {
		if strings.HasPrefix(dep, "github.com/dexadata/dexaflow/internal/") && dep != self {
			t.Errorf("internal/domain links %s", dep)
		}
	}
}
