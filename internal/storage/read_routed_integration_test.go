//go:build integration

package storage_test

import (
	"fmt"
	"net"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/config"
	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/readroute"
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
	// A standby refuses writes; read-only sessions make the replica refuse them
	// too, so a routed method that writes fails here.
	replica, err := storage.NewPostgres(ctx, config.DatabaseSection{URL: withOption(url, "options=-c%20default_transaction_read_only%3Don")})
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
		"ListDagsFiltered": func() error {
			_, _, err := routed.ListDagsFiltered(ctx, "default", "", nil, 10, 0)
			return err
		},
		"ListDagTags":     func() error { _, _, err := routed.ListDagTags(ctx, "default", "%", "%", 10, 0); return err },
		"ListDagRunsPage": func() error { _, err := routed.ListDagRunsPage(ctx, "default", dagID, 10, 0); return err },
		"ListDagRunsAfter": func() error {
			_, _, err := routed.ListDagRunsAfter(ctx, "default", dagID, nil, domain.PageCursor{}, 10)
			return err
		},
		"ListTaskInstancesWithFilter": func() error {
			_, _, err := routed.ListTaskInstancesWithFilter(ctx, "default", dagID, runID, domain.TaskInstanceFilter{Limit: 10})
			return err
		},
		"ListAuditLogsAfter": func() error {
			_, _, err := routed.ListAuditLogsAfter(ctx, "default", dagID, domain.PageCursor{At: time.Now(), Key: "9223372036854775807"}, 10)
			return err
		},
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
	// The task instances of one run are what a mark-state reads back; they
	// stay on the primary.
	if _, _, err := routed.ListTaskInstances(ctx, "default", dagID, runID, 10, 0); err == nil {
		t.Error("ListTaskInstances read the replica; it must stay on the primary")
	}
	if _, _, err := routed.ListDags(readroute.Primary(ctx), "default", 10, 0); err == nil {
		t.Error("a context marked readroute.Primary read the replica")
	}
}

// A replica that cannot be reached neither fails the pool's creation nor the
// reads: they fall back to the primary (#2331).
func TestReadRoutedFallsBackWhenTheReplicaIsDown(t *testing.T) {
	url := os.Getenv("DATABASE_URL")
	if url == "" {
		t.Skip("DATABASE_URL must point at a migrated database for integration tests")
	}
	_, _, pg, ctx := openInfra(t)
	ln, err := (&net.ListenConfig{}).Listen(ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	replica, err := storage.NewReplicaPostgres(ctx, config.DatabaseSection{URL: "postgres://nobody@" + addr + "/none?sslmode=disable", MaxOpenConns: 2})
	if err != nil {
		t.Fatalf("a replica that is down must not fail the pool's creation: %v", err)
	}
	t.Cleanup(replica.Close)
	routed := storage.NewReadRouted(storage.NewRepository(pg), replica)
	var reasons []string
	routed.SetFallbackObserver(func(reason string, _ error) { reasons = append(reasons, reason) })
	if _, _, err := routed.ListDags(ctx, "default", 10, 0); err != nil {
		t.Fatalf("a read must fall back to the primary when the replica is down: %v", err)
	}
	if len(reasons) != 1 || reasons[0] != storage.FallbackUnreachable {
		t.Errorf("fallback reasons = %v, want one %q", reasons, storage.FallbackUnreachable)
	}
}

func withOption(url, opt string) string {
	if strings.Contains(url, "?") {
		return url + "&" + opt
	}
	return url + "?" + opt
}
