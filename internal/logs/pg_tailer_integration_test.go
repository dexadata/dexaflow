//go:build integration

package logs

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// newPGReplica builds a PostgresTailer as one API replica would: the main
// pool and a listening pool of one connection, started until the test ends.
func newPGReplica(t *testing.T) *PostgresTailer {
	tl, _ := newPGReplicaNamed(t)
	return tl
}

// newPGReplicaNamed is newPGReplica, also returning the application_name of
// its listening connection, so a test can find that backend alone.
func newPGReplicaNamed(t *testing.T) (*PostgresTailer, string) {
	t.Helper()
	url := os.Getenv("DATABASE_URL")
	if url == "" {
		t.Skip("DATABASE_URL must point at a migrated database for integration tests")
	}
	ctx, cancel := context.WithCancel(context.Background())
	main, err := pgxpool.New(ctx, url)
	if err != nil {
		t.Fatalf("main pool: %v", err)
	}
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		t.Fatal(err)
	}
	cfg.MaxConns = 1
	appName := fmt.Sprintf("tail_it_%d", time.Now().UnixNano())
	cfg.ConnConfig.RuntimeParams["application_name"] = appName
	listen, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatalf("listen pool: %v", err)
	}
	t.Cleanup(func() {
		cancel()
		listen.Close()
		main.Close()
	})
	tl := NewPostgresTailer(main, listen)
	tl.Start(ctx)
	return tl, appName
}

func pgRef(name string) Ref {
	return Ref{TenantID: "t", DagID: "d", RunID: fmt.Sprintf("%s-%d", name, time.Now().UnixNano()), TaskID: "task", TryNumber: 1}
}

// receive reads n lines from ch or fails after a few seconds.
func receive(t *testing.T, ch <-chan string, n int) []string {
	t.Helper()
	var got []string
	deadline := time.After(5 * time.Second)
	for len(got) < n {
		select {
		case l, ok := <-ch:
			if !ok {
				t.Fatalf("subscription closed after %d of %d lines", len(got), n)
			}
			got = append(got, l)
		case <-deadline:
			t.Fatalf("received %d of %d lines", len(got), n)
		}
	}
	return got
}

// A follower on one replica receives, in order, every line another replica
// publishes after it subscribed, a line longer than one NOTIFY payload
// included; the probe sees the follower from any replica, and stops seeing
// it once it leaves (ADR 0117, #2733).
func TestPostgresTailerAcrossReplicasIntegration(t *testing.T) {
	a, b := newPGReplica(t), newPGReplica(t)
	ctx := context.Background()
	ref := pgRef("across")

	if ok, err := a.HasSubscribers(ctx, ref); err != nil || ok {
		t.Fatalf("HasSubscribers before anyone follows = %v, %v; want false", ok, err)
	}
	lines, cancel := b.Subscribe(ctx, ref)
	if ok, err := a.HasSubscribers(ctx, ref); err != nil || !ok {
		t.Fatalf("HasSubscribers on the other replica = %v, %v; want true", ok, err)
	}

	var want []string
	for i := 0; i < 600; i++ {
		want = append(want, fmt.Sprintf(`{"msg":"line %d with \"quotes\" and é"}`, i))
	}
	long := `{"msg":"` + strings.Repeat("ü", 9000) + `"}`
	want = append(want, long, `{"msg":"after the long line"}`)
	if err := a.PublishBatch(ctx, ref, want[:300]); err != nil {
		t.Fatalf("PublishBatch: %v", err)
	}
	if err := a.PublishBatch(ctx, ref, want[300:]); err != nil {
		t.Fatalf("PublishBatch: %v", err)
	}
	got := receive(t, lines, len(want))
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("line %d = %.60q, want %.60q", i, got[i], want[i])
		}
	}

	// Two equal lines that each fill a payload, published in one statement,
	// both arrive: Postgres folds equal payloads of one transaction into one.
	same := `{"msg":"` + strings.Repeat("x", 5000) + `"}`
	if err := a.PublishBatch(ctx, ref, []string{same, same}); err != nil {
		t.Fatal(err)
	}
	receive(t, lines, 2)

	cancel()
	if ok, err := a.HasSubscribers(ctx, ref); err != nil || ok {
		t.Errorf("HasSubscribers after the follower left = %v, %v; want false", ok, err)
	}
}

// A replica that already waits for notifications on one channel starts
// listening on a second one when a follower arrives, and a follower of one
// attempt never sees another attempt's lines.
func TestPostgresTailerListensWhileWaitingIntegration(t *testing.T) {
	tl := newPGReplica(t)
	ctx := context.Background()
	first, second := pgRef("first"), pgRef("second")
	l1, c1 := tl.Subscribe(ctx, first)
	defer c1()
	time.Sleep(100 * time.Millisecond) // the listener is now waiting
	l2, c2 := tl.Subscribe(ctx, second)
	defer c2()
	if err := tl.Publish(ctx, second, "to second"); err != nil {
		t.Fatal(err)
	}
	if err := tl.Publish(ctx, first, "to first"); err != nil {
		t.Fatal(err)
	}
	if got := receive(t, l2, 1); got[0] != "to second" {
		t.Errorf("second follower got %q", got)
	}
	if got := receive(t, l1, 1); got[0] != "to first" {
		t.Errorf("first follower got %q", got)
	}
}

// After the listening connection is killed, the replica reconnects, listens
// again on what it follows, and the follower keeps receiving.
func TestPostgresTailerReconnectsIntegration(t *testing.T) {
	tl, appName := newPGReplicaNamed(t)
	ctx := context.Background()
	ref := pgRef("reconnect")
	lines, cancel := tl.Subscribe(ctx, ref)
	defer cancel()
	var killed int
	if err := tl.db.QueryRow(ctx,
		`SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity WHERE application_name = $1`, appName).Scan(&killed); err != nil || killed == 0 {
		t.Skipf("could not terminate the listening backend (%d, %v)", killed, err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if err := tl.Publish(ctx, ref, "after reconnect"); err != nil {
			t.Fatal(err)
		}
		select {
		case l := <-lines:
			if l != "after reconnect" {
				t.Fatalf("got %q", l)
			}
			return
		case <-time.After(300 * time.Millisecond):
		}
	}
	t.Fatal("no line after the listening connection was killed")
}

// A follower that leaves and comes back right away on the same replica keeps
// receiving lines and stays visible to the probe: the leaving follower's
// UNLISTEN and row delete never undo the new follower's LISTEN and row.
func TestPostgresTailerResubscribeIntegration(t *testing.T) {
	tl := newPGReplica(t)
	ctx := context.Background()
	ref := pgRef("resub")
	for i := 0; i < 30; i++ {
		_, cancel := tl.Subscribe(ctx, ref)
		go cancel()
		lines, again := tl.Subscribe(ctx, ref)
		time.Sleep(5 * time.Millisecond)
		if ok, err := tl.HasSubscribers(ctx, ref); err != nil || !ok {
			again()
			t.Fatalf("round %d: HasSubscribers = %v, %v; want true while a follower is there", i, ok, err)
		}
		if err := tl.Publish(ctx, ref, fmt.Sprintf("round %d", i)); err != nil {
			t.Fatal(err)
		}
		if got := receive(t, lines, 1); got[0] != fmt.Sprintf("round %d", i) {
			t.Fatalf("round %d: got %q", i, got[0])
		}
		again()
	}
}

// The row delete of a follower that left runs after a new follower of the
// same attempt registered (the interleaving the resubscribe test can only
// hit by chance): the new follower's row survives.
func TestPostgresTailerLateUnfollowKeepsANewFollowerIntegration(t *testing.T) {
	tl := newPGReplica(t)
	ctx := context.Background()
	ref := pgRef("late-unfollow")
	_, again := tl.Subscribe(ctx, ref)
	defer again()
	tl.unfollow(ctx, pgChannel(ref)) // the leaving follower's delete, late
	if ok, err := tl.HasSubscribers(ctx, ref); err != nil || !ok {
		t.Errorf("HasSubscribers after a late unfollow = %v, %v; want true", ok, err)
	}
}

// Waits that time out with nothing to receive check the connection and go
// on listening: a follower still receives after several of them.
func TestPostgresTailerKeepsListeningAcrossPingsIntegration(t *testing.T) {
	orig := listenPingEvery
	listenPingEvery = 50 * time.Millisecond
	t.Cleanup(func() { listenPingEvery = orig })
	tl := newPGReplica(t)
	ctx := context.Background()
	ref := pgRef("ping")
	lines, cancel := tl.Subscribe(ctx, ref)
	defer cancel()
	time.Sleep(300 * time.Millisecond)
	if err := tl.Publish(ctx, ref, "after the pings"); err != nil {
		t.Fatal(err)
	}
	if got := receive(t, lines, 1); got[0] != "after the pings" {
		t.Errorf("got %q", got[0])
	}
}
