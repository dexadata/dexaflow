//go:build integration

package logs_test

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/dexadata/dexaflow/internal/logs"
)

func testRedis(t *testing.T) *redis.Client {
	t.Helper()
	url := os.Getenv("LEOFLOW_TEST_REDIS_URL")
	if url == "" {
		url = "redis://localhost:6379/0"
	}
	opts, err := redis.ParseURL(url)
	if err != nil {
		t.Fatal(err)
	}
	c := redis.NewClient(opts)
	if perr := c.Ping(context.Background()).Err(); perr != nil {
		t.Skipf("redis unavailable: %v", perr)
	}
	return c
}

func TestRedisTailerPublishSubscribe(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	tailer := logs.NewRedisTailer(testRedis(t))
	ref := logs.Ref{TenantID: "t", DagID: "d", RunID: "r", TaskID: "task", TryNumber: 1}

	lines, stop := tailer.Subscribe(ctx, ref)
	defer stop()
	time.Sleep(100 * time.Millisecond) // let the subscription register

	if err := tailer.Publish(ctx, ref, "hello live"); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	select {
	case got := <-lines:
		if got != "hello live" {
			t.Errorf("tailed line = %q, want %q", got, "hello live")
		}
	case <-ctx.Done():
		t.Fatal("timed out waiting for the published line")
	}
}

// TestRedisTailerHasSubscribers reads the attempt's follower set, so the
// agent-facing writer can skip publishing while nobody tails the attempt, and
// stops counting a replica as soon as its last follower leaves.
func TestRedisTailerHasSubscribers(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	client := testRedis(t)
	tailer := logs.NewRedisTailer(client)
	other := logs.NewRedisTailer(client) // a second replica
	ref := logs.Ref{TenantID: "t", DagID: "d", RunID: "watch-" + time.Now().Format("150405.000000"), TaskID: "task", TryNumber: 1}

	if has, err := tailer.HasSubscribers(ctx, ref); err != nil || has {
		t.Fatalf("HasSubscribers() = %v, %v before subscribing, want false", has, err)
	}
	_, stop := tailer.Subscribe(ctx, ref)
	if has, err := other.HasSubscribers(ctx, ref); err != nil || !has {
		t.Fatalf("HasSubscribers() = %v, %v right after a subscribe, want true", has, err)
	}
	_, stopOther := other.Subscribe(ctx, ref)
	stop()
	if has, _ := tailer.HasSubscribers(ctx, ref); !has {
		t.Fatal("HasSubscribers() = false while the other replica still follows")
	}
	stopOther()
	if has, _ := tailer.HasSubscribers(ctx, ref); has {
		t.Fatal("HasSubscribers() = true after every follower left")
	}
}

// TestRedisTailerFollowerGetsOnlyLinesAfterItSubscribed: a follower joining
// an attempt this replica already reads gets no line from before it
// subscribed (those are in the stored log the UI shows first), the first one
// keeps getting every line once, and lines published before the reader picks
// a new follower up are not lost.
func TestRedisTailerFollowerGetsOnlyLinesAfterItSubscribed(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	tailer := logs.NewRedisTailer(testRedis(t))
	ref := logs.Ref{TenantID: "t", DagID: "d", RunID: "join-" + time.Now().Format("150405.000000"), TaskID: "task", TryNumber: 1}
	if err := tailer.Publish(ctx, ref, "before anyone"); err != nil {
		t.Fatal(err)
	}
	first, stopFirst := tailer.Subscribe(ctx, ref)
	defer stopFirst()
	// Published at once, before the reader can have read: still delivered.
	if err := tailer.PublishBatch(ctx, ref, []string{"a", "b"}); err != nil {
		t.Fatal(err)
	}
	expect(ctx, t, first, "a", "b")
	second, stopSecond := tailer.Subscribe(ctx, ref)
	defer stopSecond()
	if err := tailer.Publish(ctx, ref, "c"); err != nil {
		t.Fatal(err)
	}
	expect(ctx, t, second, "c")
	expect(ctx, t, first, "c")
	select {
	case extra := <-first:
		t.Fatalf("first follower got %q twice or out of order", extra)
	case extra := <-second:
		t.Fatalf("second follower got %q from before it subscribed", extra)
	case <-time.After(1500 * time.Millisecond):
	}
}

func expect(ctx context.Context, t *testing.T, lines <-chan string, want ...string) {
	t.Helper()
	for i, w := range want {
		select {
		case got := <-lines:
			if got != w {
				t.Fatalf("line %d = %q, want %q", i, got, w)
			}
		case <-ctx.Done():
			t.Fatalf("timed out waiting for line %d (%q)", i, w)
		}
	}
}

// TestRedisTailerPublishBatchKeepsOrder (#2356): a batch reaches a follower as
// separate lines, in the order they were sent.
func TestRedisTailerPublishBatchKeepsOrder(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	tailer := logs.NewRedisTailer(testRedis(t))
	ref := logs.Ref{TenantID: "t", DagID: "d", RunID: "r-batch", TaskID: "task", TryNumber: 1}

	lines, stop := tailer.Subscribe(ctx, ref)
	defer stop()
	time.Sleep(100 * time.Millisecond) // let the subscription register

	want := []string{"one", "two", "three", "four"}
	if err := tailer.PublishBatch(ctx, ref, want); err != nil {
		t.Fatalf("PublishBatch: %v", err)
	}
	if err := tailer.PublishBatch(ctx, ref, nil); err != nil {
		t.Fatalf("PublishBatch of nothing: %v", err)
	}
	for i, w := range want {
		select {
		case got := <-lines:
			if got != w {
				t.Fatalf("line %d = %q, want %q", i, got, w)
			}
		case <-ctx.Done():
			t.Fatalf("timed out waiting for line %d of the batch", i)
		}
	}
}
