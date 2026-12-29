package serverapp

import (
	"testing"

	"github.com/dexadata/dexaflow/internal/storage"
	"github.com/dexadata/dexaflow/internal/xcom"
)

// TestAgentXComFollowsTheAgentPool: with database.agent_max_conns set the
// agent handlers' XCom pushes and pulls run on the agent pool (Redis review
// R-06), so API traffic that holds every main pool connection cannot block a
// task's push. Without it, and for an XCom store an embedder supplied, the
// handlers keep the server's own service.
func TestAgentXComFollowsTheAgentPool(t *testing.T) {
	pg, agentPG := &storage.Postgres{}, &storage.Postgres{}
	backend := xcom.NewPostgresBackend(nil)
	svc := xcom.NewService(backend, nil, xcom.DefaultTTL)

	if got := agentXCom(svc, backend, false, pg, pg); got != svc {
		t.Error("without an agent pool the handlers got a service of their own")
	}
	if got := agentXCom(svc, backend, false, pg, agentPG); got == svc {
		t.Error("with an agent pool the handlers kept the main pool's service")
	}
	if got := agentXCom(svc, backend, true, pg, agentPG); got != svc {
		t.Error("an embedder's XCom store was rebuilt on the agent pool")
	}
}
