//go:build integration

package agentrpc

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/dexadata/dexaflow/internal/logs"
)

// pgTailReplica builds the Postgres live tailer one replica runs.
func pgTailReplica(t *testing.T, ctx context.Context, url string) *logs.PostgresTailer {
	t.Helper()
	main, err := pgxpool.New(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		t.Fatal(err)
	}
	cfg.MaxConns = 1
	listen, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { listen.Close(); main.Close() })
	tl := logs.NewPostgresTailer(main, listen)
	tl.Start(ctx)
	return tl
}

// TestTailGateOnPostgresKeepsEveryLineForAFollowerOnAnotherReplica: the
// on_demand gate of the replica that receives an agent's log stream, on the
// Postgres tailer, holds lines while nobody follows, notices a follower that
// subscribed on another replica, and that follower receives every line that
// arrived after it subscribed, the replayed ones first (ADR 0117, #2733).
func TestTailGateOnPostgresKeepsEveryLineForAFollowerOnAnotherReplica(t *testing.T) {
	url := os.Getenv("DATABASE_URL")
	if url == "" {
		t.Skip("DATABASE_URL must point at a migrated database for integration tests")
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	agentSide, apiSide := pgTailReplica(t, ctx, url), pgTailReplica(t, ctx, url)
	ref := logs.Ref{TenantID: "t", DagID: "d", RunID: fmt.Sprintf("gate-%d", time.Now().UnixNano()), TaskID: "task", TryNumber: 1}
	clock := newFakeClock()
	g := newTailGate(agentSide, ref, clock.now, true, nil)

	// Held after a probe that found nobody: the follower that arrives before
	// the next probe gets it in the replay.
	first := logs.EncodeLine(logs.Event{Message: "nobody follows yet"})
	g.publish(ctx, first)
	lines, stop := apiSide.Subscribe(ctx, ref)
	defer stop()
	want := []string{first}
	for i := 0; i < 50; i++ {
		line := logs.EncodeLine(logs.Event{Message: fmt.Sprintf("held %d", i)})
		want = append(want, line)
		g.publish(ctx, line)
	}
	clock.t = clock.t.Add(tailProbeInterval) // the next line probes again
	for i := 0; i < 50; i++ {
		line := logs.EncodeLine(logs.Event{Message: fmt.Sprintf("live %d", i)})
		want = append(want, line)
		g.publish(ctx, line)
	}
	var got []string
	deadline := time.After(5 * time.Second)
	for len(got) < len(want) {
		select {
		case l := <-lines:
			raw, _ := logs.SplitReplay(l)
			got = append(got, raw)
		case <-deadline:
			t.Fatalf("the follower received %d of %d lines", len(got), len(want))
		}
	}
	assertSameLines(t, got, want)
}
