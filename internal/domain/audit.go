package domain

import "time"

// AuditLogEntry is one recorded action against a resource — the source for the
// UI's Audit Log table. ResourceID carries the DAG id for dag-scoped events.
type AuditLogEntry struct {
	ID           int64
	When         time.Time
	Action       string
	ResourceType string
	ResourceID   string
	Owner        string
	Extra        string
}

// AuditLogFilter selects audit entries the way Airflow's GET
// /api/v2/eventLogs does. Empty strings and nil pointers filter nothing. Run,
// task, try and map index are read from the entry's metadata (an entry
// without map_index is the unmapped -1). Events, IncludedEvents and
// ExcludedEvents hold event names already expanded with their Airflow
// aliases; EventPatterns are case-insensitive LIKE patterns, any of which
// matches. The *Pattern fields are case-insensitive substrings, the *Prefix
// ones case-sensitive prefixes, as in Airflow.
type AuditLogFilter struct {
	DagID, RunID, TaskID string
	TryNumber, MapIndex  *int
	Owner                string
	Events               []string
	IncludedEvents       []string
	ExcludedEvents       []string
	Before, After        *time.Time
	DagIDPattern         string
	RunIDPattern         string
	TaskIDPattern        string
	OwnerPattern         string
	EventPatterns        []string
	DagIDPrefix          string
	RunIDPrefix          string
	TaskIDPrefix         string
	OwnerPrefix          string
}
