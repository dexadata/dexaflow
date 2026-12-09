package execution_test

import (
	"os/exec"
	"strings"
	"testing"
)

// TestOrchestrationLinksNoClientGo holds #2516: the scheduler, the stores and
// the dispatcher read the execution contract from this package, so none of
// them links the Kubernetes client, directly or through another package.
// depguard only sees direct imports; this walks the whole graph.
func TestOrchestrationLinksNoClientGo(t *testing.T) {
	if testing.Short() {
		t.Skip("runs go list")
	}
	pkgs := []string{
		"github.com/dexadata/dexaflow/internal/execution",
		"github.com/dexadata/dexaflow/internal/scheduler",
		"github.com/dexadata/dexaflow/internal/storage",
		"github.com/dexadata/dexaflow/internal/dispatch",
	}
	for _, p := range pkgs {
		out, err := exec.CommandContext(t.Context(), "go", "list", "-deps", p).Output()
		if err != nil {
			t.Fatalf("go list -deps %s: %v", p, err)
		}
		for _, dep := range strings.Fields(string(out)) {
			if strings.HasPrefix(dep, "k8s.io/client-go") || dep == "github.com/dexadata/dexaflow/internal/executor" {
				t.Errorf("%s links %s", p, dep)
			}
		}
	}
}
