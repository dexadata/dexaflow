package serverapp

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"slices"
	"sync"
	"testing"
	"time"
)

type replicaCall struct {
	replica, release string
	caps             []string
}

type fakeReplicaRecorder struct {
	mu    sync.Mutex
	calls []replicaCall
	err   error
}

func (f *fakeReplicaRecorder) Record(_ context.Context, replica, release string, caps []string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, replicaCall{replica, release, caps})
	return f.err
}

func (f *fakeReplicaRecorder) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.calls)
}

// Every replica records its release and the dag_callbacks capability at
// startup and on every beat after, so the leader opens the callback gate only
// once the whole control plane handles callback attempts (ADR 0113, section 6).
func TestReplicaHeartbeatRecordsTheCallbackCapability(t *testing.T) {
	rec := &fakeReplicaRecorder{}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		heartbeatReplica(ctx, rec, "pod-a", "v1.2.3", 5*time.Millisecond, slog.New(slog.NewTextHandler(io.Discard, nil)))
		close(done)
	}()
	deadline := time.Now().Add(2 * time.Second)
	for rec.count() < 3 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	cancel()
	<-done
	if rec.count() < 3 {
		t.Fatalf("recorded %d times, want a record at startup and on each beat", rec.count())
	}
	first := rec.calls[0]
	if first.replica != "pod-a" || first.release != "v1.2.3" || !slices.Equal(first.caps, []string{"dag_callbacks"}) {
		t.Fatalf("first record = %+v", first)
	}
}

// A failed record is logged and retried on the next beat.
func TestReplicaHeartbeatKeepsBeatingAfterAnError(t *testing.T) {
	rec := &fakeReplicaRecorder{err: errors.New("database down")}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	go heartbeatReplica(ctx, rec, "pod-a", "v1", time.Millisecond, slog.New(slog.NewTextHandler(io.Discard, nil)))
	for rec.count() < 2 {
		if ctx.Err() != nil {
			t.Fatal("no second record after a failed one")
		}
		time.Sleep(time.Millisecond)
	}
}

func TestReplicaNameIsSet(t *testing.T) {
	if replicaName() == "" {
		t.Fatal("replicaName is empty")
	}
}
