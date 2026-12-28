package serverapp

import (
	"github.com/dexadata/dexaflow/internal/api"
	"github.com/dexadata/dexaflow/internal/storage"
)

// The XComs page lists entries across DAGs only through a reader that can
// (#2915).
var _ api.TenantXComLister = (*storage.XComReader)(nil)
