package storage

import (
	"context"
	"fmt"

	"github.com/dexadata/dexaflow/internal/storage/queries"
	"github.com/dexadata/dexaflow/internal/xcom"
)

// ListXComKeys returns, for each of taskIDs in run runID of the tenant, the
// live XCom keys the task stored and whether they are complete (#3110), in the
// order of taskIDs. A task with no instance in the run comes back with no keys
// and not complete. A mapped task is complete only when every instance is.
func (x *XComIndex) ListXComKeys(ctx context.Context, tenantID, runID string, taskIDs []string) ([]xcom.TaskKeys, error) {
	tid, err := parseUUID(tenantID)
	if err != nil {
		return nil, fmt.Errorf("parsing tenant id: %w", err)
	}
	rid, err := parseUUID(runID)
	if err != nil {
		return nil, fmt.Errorf("parsing run id: %w", err)
	}
	rows, err := x.q.ListXComKeysOfTasks(ctx, queries.ListXComKeysOfTasksParams{
		TenantID: tid, DagRunID: rid, TaskIds: taskIDs,
	})
	if err != nil {
		return nil, fmt.Errorf("listing xcom keys: %w", err)
	}
	type acc struct {
		keys     []string
		seen     map[string]bool
		found    bool
		complete bool
	}
	byTask := map[string]*acc{}
	for _, row := range rows {
		a := byTask[row.TaskID]
		if a == nil {
			a = &acc{seen: map[string]bool{}, found: true, complete: true}
			byTask[row.TaskID] = a
		}
		a.complete = a.complete && xcom.KeysComplete(row.State, row.Started)
		if row.Key != nil && !a.seen[*row.Key] {
			a.seen[*row.Key] = true
			a.keys = append(a.keys, *row.Key)
		}
	}
	out := make([]xcom.TaskKeys, len(taskIDs))
	for i, id := range taskIDs {
		out[i] = xcom.TaskKeys{TaskID: id}
		if a := byTask[id]; a != nil {
			out[i].Keys, out[i].Complete = a.keys, a.complete
		}
	}
	return out, nil
}
