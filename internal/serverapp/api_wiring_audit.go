package serverapp

import (
	"github.com/dexadata/dexaflow/internal/api"
	"github.com/dexadata/dexaflow/internal/storage"
)

// The Audit Log tabs filter by run, task and event only through a reader
// that can (#2911); both API audit stores must.
var (
	_ api.FilteredAuditLogReader     = (*storage.Repository)(nil)
	_ api.FilteredAuditLogPageReader = (*storage.Repository)(nil)
	_ api.FilteredAuditLogReader     = (*storage.ReadRouted)(nil)
	_ api.FilteredAuditLogPageReader = (*storage.ReadRouted)(nil)
)
