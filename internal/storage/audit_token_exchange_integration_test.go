//go:build integration

package storage_test

import (
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/agentrpc"
	"github.com/dexadata/dexaflow/internal/storage"
)

// The Repository is the token exchange auditor serverapp wires (#2690).
var _ agentrpc.TokenExchangeAuditor = (*storage.Repository)(nil)

// TestRecordTokenExchangeIntegration: an exchange with a resolved identity is
// recorded in that identity's tenant, one without in the default tenant, as
// auth.token_exchange against the pod, with the outcome in its metadata.
func TestRecordTokenExchangeIntegration(t *testing.T) {
	repo, _, ctx := openRepo(t)
	tenantUUID, err := repo.TenantUUID(ctx, "default")
	if err != nil {
		t.Fatalf("TenantUUID: %v", err)
	}
	pod := fmt.Sprintf("etl-extract-1-%d", time.Now().UnixNano())
	if err := repo.RecordTokenExchange(ctx, tenantUUID, "success", map[string]string{"pod": pod, "task_instance_id": "ti-1"}); err != nil {
		t.Fatalf("RecordTokenExchange(success): %v", err)
	}
	if err := repo.RecordTokenExchange(ctx, "", "review_rejected", map[string]string{}); err != nil {
		t.Fatalf("RecordTokenExchange(no tenant): %v", err)
	}
	if err := repo.RecordTokenExchange(ctx, "default", "success", nil); err == nil {
		t.Error("a tenant name in place of its UUID must be refused")
	}

	entries, _, err := repo.ListAuditLogs(ctx, "default", "", 200, 0)
	if err != nil {
		t.Fatalf("ListAuditLogs: %v", err)
	}
	var found, rejected bool
	for _, e := range entries {
		if e.Action != "auth.token_exchange" {
			continue
		}
		var meta map[string]any
		if err := json.Unmarshal([]byte(e.Extra), &meta); err != nil {
			t.Fatalf("metadata is not JSON: %v", err)
		}
		switch {
		case e.ResourceID == pod:
			found = true
			if e.ResourceType != "pod" || meta["outcome"] != "success" || meta["task_instance_id"] != "ti-1" {
				t.Errorf("success entry = %+v meta %v", e, meta)
			}
		case meta["outcome"] == "review_rejected":
			rejected = true
		}
	}
	if !found || !rejected {
		t.Errorf("entries found: success %v, review_rejected %v; want both", found, rejected)
	}
}
