package migrations

import (
	"io/fs"
	"strings"
	"testing"
)

// readMigration returns the embedded file whose name ends with suffix.
func readMigration(t *testing.T, suffix string) string {
	t.Helper()
	entries, err := fs.ReadDir(Files, ".")
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), suffix) {
			b, err := fs.ReadFile(Files, e.Name())
			if err != nil {
				t.Fatal(err)
			}
			return string(b)
		}
	}
	t.Fatalf("no migration ends with %s", suffix)
	return ""
}

// TestDagCallbackDownsKeepTheAdditiveColumns covers the rollback of ADR 0113:
// the columns the up added stay (ADR 0090: a down removes what a previous
// binary would mishandle, never an additive column it ignores). The index's
// down deletes the callback attempts before it drops the index, and the
// replica registry goes with the first down.
func TestDagCallbackDownsKeepTheAdditiveColumns(t *testing.T) {
	first := readMigration(t, "_dag_callbacks.down.sql")
	index := readMigration(t, "_ti_dag_callback_index.down.sql")
	if strings.Contains(strings.ToUpper(first), "DROP COLUMN") || strings.Contains(strings.ToUpper(index), "DROP COLUMN") {
		t.Error("a DAG callback down migration drops a column")
	}
	if !strings.Contains(first, "DROP TABLE IF EXISTS control_plane_replicas") {
		t.Error("the dag_callbacks down does not drop control_plane_replicas")
	}
	if strings.Contains(first, "DELETE FROM task_instances") {
		t.Error("the dag_callbacks down deletes the callback attempts; the index down does")
	}
	del := strings.Index(index, "DELETE FROM task_instances WHERE type = 'dag_callback'")
	drop := strings.Index(index, "DROP INDEX")
	if del < 0 || drop < 0 || del > drop {
		t.Errorf("the index down must delete the callback attempts (at %d) before it drops the index (at %d)", del, drop)
	}
	if !strings.HasPrefix(first, "-- rollback: lossless\n") {
		t.Error("the dag_callbacks down loses nothing a restore brings back: -- rollback: lossless")
	}
	if !strings.HasPrefix(index, "-- rollback: restore\n") {
		t.Error("the index down deletes callback attempts: -- rollback: restore")
	}
}
