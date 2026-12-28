package domain

import "time"

// XComEntryMeta is the metadata for one stored XCom value (without the value
// payload) — the source for a task instance's XCom list. Dexaflow XComs are
// unmapped, so MapIndex is -1.
type XComEntryMeta struct {
	Key       string
	Timestamp time.Time
	MapIndex  int
}

// XComListFilter selects the XCom entries of a tenant across DAGs, runs and
// tasks (the XComs page, where "~" stands for every dag, run or task): an
// empty DagID, RunID or TaskID means every one, Key is an exact key, and the
// patterns are Airflow's case-insensitive substring searches.
type XComListFilter struct {
	DagID, RunID, TaskID string
	Key                  string
	KeyPattern           string
	DagIDPattern         string
	RunIDPattern         string
	TaskIDPattern        string
	Limit, Offset        int
}

// XComListEntry is one XCom entry of the cross-DAG list: its metadata and
// where it was pushed, never its value.
type XComListEntry struct {
	XComEntryMeta
	DagID, RunID, TaskID string
	LogicalDate          *time.Time
}
