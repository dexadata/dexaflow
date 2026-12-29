//go:build integration

package logs

import (
	"context"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// TestRedisTailerLastUnfollowIsNotUndoneByAStaleRenewal: a group's reader
// decides which watch entries to renew under the tailer's lock and writes
// them after releasing it. A renewal decided before the last follower left
// must not land after that follower's unfollow removed the entry: the writer
// would then keep publishing for nobody until the entry expired, and
// TestRedisTailerHasSubscribers failed whenever the write came late. The
// test holds the reader between its decision and its write until the
// follower is gone.
func TestRedisTailerLastUnfollowIsNotUndoneByAStaleRenewal(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	url := os.Getenv("LEOFLOW_TEST_REDIS_URL")
	if url == "" {
		url = "redis://localhost:6379/0"
	}
	opts, err := redis.ParseURL(url)
	if err != nil {
		t.Fatal(err)
	}
	client := redis.NewClient(opts)
	t.Cleanup(func() { _ = client.Close() })
	if perr := client.Ping(ctx).Err(); perr != nil {
		t.Skipf("redis unavailable: %v", perr)
	}

	tailer := NewRedisTailer(client)
	decided := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	tailer.beforeRenew = func() {
		once.Do(func() {
			close(decided)
			<-release
		})
	}
	ref := Ref{TenantID: "t", DagID: "d", RunID: "stale-renewal-" + time.Now().Format("150405.000000"), TaskID: "task", TryNumber: 1}
	_, stop := tailer.Subscribe(ctx, ref)
	select {
	case <-decided:
	case <-ctx.Done():
		t.Fatal("the reader never decided to renew the new follow's entry")
	}
	stopped := make(chan struct{})
	go func() {
		stop()
		close(stopped)
	}()
	// The unfollow may wait for the held renewal; let the renewal go once
	// the unfollow had its chance to run first.
	select {
	case <-stopped:
	case <-time.After(200 * time.Millisecond):
	}
	close(release)
	<-stopped
	// Give a renewal still in flight time to land.
	time.Sleep(100 * time.Millisecond)
	if has, err := tailer.HasSubscribers(ctx, ref); err != nil || has {
		t.Fatalf("HasSubscribers() = %v, %v after the only follower left, want false", has, err)
	}
}
