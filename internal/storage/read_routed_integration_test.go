//go:build integration

package storage_test

import (
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/config"
	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/storage"
)

// With a read replica, the list pages and the dashboard issue no query on the
// primary, and every other read still does (#2331). The primary's pool is
// closed before the reads, so any query on it fails.
func TestReadRoutedListsReadOnlyTheReplica(t *testing.T) {
	url := os.Getenv("DATABASE_URL")
	if url == "" {
		t.Skip("DATABASE_URL must point at a migrated database for integration tests")
	}
	repo, sched, pg, ctx := openInfra(t)
	dagID := fmt.Sprintf("read_routed_%d", time.Now().UnixNano())
	runID, _ := seedInfraFailed(t, repo, sched, pg, ctx, dagID)

	primary, err := storage.NewPostgres(ctx, config.DatabaseSection{URL: url})
	if err != nil {
		t.Fatal(err)
	}
	replica, err := storage.NewPostgres(ctx, config.DatabaseSection{URL: url})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(replica.Close)
	routed := storage.NewReadRouted(storage.NewRepository(primary), replica)
	primary.Close()

	reads := map[string]func() error{
		"ListDags": func() error { _, _, err := routed.ListDags(ctx, "default", 10, 0); return err },
		"ListDagsWithFilter": func() error {
			_, _, err := routed.ListDagsWithFilter(ctx, "default", domain.DagFilter{Limit: 10})
			return err
		},
		"ListDagRuns": func() error { _, _, err := routed.ListDagRuns(ctx, "default", dagID, 10, 0); return err },
		"ListDagRunsWithFilter": func() error {
			_, _, err := routed.ListDagRunsWithFilter(ctx, "default", dagID, domain.DagRunFilter{Limit: 10})
			return err
		},
		"ListTaskInstances": func() error { _, _, err := routed.ListTaskInstances(ctx, "default", dagID, runID, 10, 0); return err },
		"TaskInstancesForRuns": func() error {
			_, err := routed.TaskInstancesForRuns(ctx, "default", dagID, []string{runID})
			return err
		},
		"LatestRunsForDags": func() error {
			_, err := routed.LatestRunsForDags(ctx, "default", []string{dagID}, 5)
			return err
		},
		"DagRunVersionLabels": func() error {
			_, err := routed.DagRunVersionLabels(ctx, "default", dagID, []string{runID})
			return err
		},
		"DagStats": func() error { _, err := routed.DagStats(ctx, "default"); return err },
		"HistoricalMetrics": func() error {
			_, err := routed.HistoricalMetrics(ctx, "default", time.Now().Add(-time.Hour), time.Now())
			return err
		},
		"ListAuditLogs": func() error { _, _, err := routed.ListAuditLogs(ctx, "default", dagID, 10, 0); return err },
	}
	for name, read := range reads {
		if err := read(); err != nil {
			t.Errorf("%s reached the primary or failed: %v", name, err)
		}
	}
	if _, err := routed.GetDagRun(ctx, "default", dagID, runID); err == nil {
		t.Error("GetDagRun read the replica; a read of one resource must stay on the primary")
	}
}
