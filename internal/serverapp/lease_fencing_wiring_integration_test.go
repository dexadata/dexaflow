//go:build integration

package serverapp

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/config"
	"github.com/dexadata/dexaflow/internal/storage"
)

// TestLeaseFencingWiring drives the server's own wiring (ADR 0106, #2329):
// with scheduler.lease_fencing on, the scheduler side writes through a
// dedicated pool whose sessions carry the lease's term, and with it off the
// scheduler keeps the main pool, untagged, as before.
func TestLeaseFencingWiring(t *testing.T) {
	url := os.Getenv("DATABASE_URL")
	if url == "" {
		t.Skip("DATABASE_URL must point at a Postgres for integration tests")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	pg, err := storage.NewPostgres(ctx, storage.DatabaseOptions{URL: url})
	if err != nil {
		t.Fatal(err)
	}
	defer pg.Close()

	for _, fencing := range []bool{true, false} {
		t.Run(fmt.Sprintf("lease_fencing=%v", fencing), func(t *testing.T) {
			cfg := &config.ServerConfig{Database: config.DatabaseSection{URL: url}}
			cfg.Scheduler.Enabled = true
			cfg.Scheduler.LeaseFencing = fencing
			lease, closeLease, err := openSchedulerLease(ctx, cfg, logger)
			if err != nil {
				t.Fatal(err)
			}
			defer closeLease()
			schedPG, release, err := schedulerPool(ctx, pg, cfg, lease, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer release()
			acquireLease(ctx, t, lease)
			defer lease.Release(ctx) //nolint:errcheck // cleanup

			var app, tag string
			if err := schedPG.Pool.QueryRow(ctx,
				`SELECT current_setting('application_name'), coalesce(current_setting('dexaflow.leader_term', true), '')`).Scan(&app, &tag); err != nil {
				t.Fatal(err)
			}
			if fencing {
				if schedPG == pg {
					t.Fatal("fencing on, but the scheduler shares the main pool")
				}
				if want := fmt.Sprint(lease.Term()); tag != want || app != "dexaflow-leader/"+want+";caps=dag_callbacks" {
					t.Fatalf("scheduler session tag=%q app=%q, want term %s", tag, app, want)
				}
				return
			}
			if schedPG != pg || tag != "" {
				t.Fatalf("fencing off: dedicated=%v tag=%q, want the main pool untagged", schedPG != pg, tag)
			}
		})
	}
}

// acquireLease takes the scheduler lease, waiting while another test holds
// it: the integration packages run side by side on one database, and the
// lease is one advisory lock id for all of them, so a scheduler or storage
// test of another package may hold it for a moment.
func acquireLease(ctx context.Context, t *testing.T, lease *storage.SchedulerLease) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for {
		ok, err := lease.TryAcquire(ctx)
		if err != nil {
			t.Fatalf("acquire: %v", err)
		}
		if ok {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("acquire: another session held the scheduler lease for 20 s")
		}
		time.Sleep(100 * time.Millisecond)
	}
}
