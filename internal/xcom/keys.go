package xcom

import (
	"context"
	"errors"
)

// TaskKeys is what an ancestor of a task stored in one run: its live XCom
// keys, return_value included, in name order, and whether they are every key
// it pushed (#3110). Complete holds for a task that succeeded, and for one that
// ended without running (skipped, upstream_failed, removed), which pushed
// nothing. A task that failed, or was skipped or removed after it started, may
// have pushed keys that were not stored, since the agent stores pushes only on
// success, so its keys are not complete.
type TaskKeys struct {
	TaskID   string
	Keys     []string
	Complete bool
}

// KeysComplete reports whether a task in state, which started or not, has
// stored every key it pushed (see TaskKeys).
func KeysComplete(state string, started bool) bool {
	switch state {
	case "success":
		return true
	case "skipped", "upstream_failed", "removed", "none":
		return !started
	}
	return false
}

// KeyLister is an Index that lists the keys tasks stored (*storage.XComIndex).
type KeyLister interface {
	ListXComKeys(ctx context.Context, tenantID, runID string, taskIDs []string) ([]TaskKeys, error)
}

// ErrKeysUnsupported is returned by ListKeys when the index cannot list keys.
var ErrKeysUnsupported = errors.New("the xcom index does not list keys")

// ListKeys returns the keys each of taskIDs stored in run runID of the tenant,
// in the order of taskIDs (see TaskKeys).
func (s *Service) ListKeys(ctx context.Context, tenantID, runID string, taskIDs []string) ([]TaskKeys, error) {
	kl, ok := s.index.(KeyLister)
	if !ok {
		return nil, ErrKeysUnsupported
	}
	return kl.ListXComKeys(ctx, tenantID, runID, taskIDs)
}
