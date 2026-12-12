package logs

import (
	"bytes"
	"context"
	"errors"
	"io"
	"sync/atomic"
	"testing"
	"time"
)

func readPendingLog(t *testing.T, sink *ObjectSink) []byte {
	t.Helper()
	rc, err := sink.Read(t.Context(), sampleRef())
	if err != nil {
		t.Fatalf("Read() error = %v", err)
	}
	defer rc.Close() //nolint:errcheck // test read
	b, err := io.ReadAll(rc)
	if err != nil {
		t.Fatalf("reading the log: %v", err)
	}
	return b
}

func fastPendingRetry(t *testing.T) {
	t.Helper()
	first, maxWait := objectPendingRetryFirst, objectPendingRetryMax
	objectPendingRetryFirst, objectPendingRetryMax = 5*time.Millisecond, 20*time.Millisecond
	t.Cleanup(func() { objectPendingRetryFirst, objectPendingRetryMax = first, maxWait })
}

func waitPending(t *testing.T, what string, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// The object store is unreachable when a short task's stream ends: Close keeps
// the tail and the sink stores it once the store answers again, instead of
// dropping the whole log (0.6.0-rc.2 cluster validation, object store cut for
// 5 minutes).
func TestObjectSinkRetriesAFailedFinalFlush(t *testing.T) {
	for _, layout := range []string{ObjectLayoutSingle, ObjectLayoutSegmented} {
		t.Run(layout, func(t *testing.T) {
			fastPendingRetry(t)
			store := newMemStore()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			sink := NewObjectSink(ctx, store, "", nil, WithObjectLayout(layout))
			w, err := sink.Open(sampleRef())
			if err != nil {
				t.Fatalf("Open() error = %v", err)
			}
			store.setPutErr(errors.New("network down"))
			if werr := w.WriteEvent(Event{Message: "the only line"}); werr != nil {
				t.Fatalf("WriteEvent() error = %v", werr)
			}
			if cerr := w.Close(); cerr != nil {
				t.Fatalf("Close() error = %v, want nil: the tail is kept for a retry", cerr)
			}
			if sink.pendingCount() != 1 {
				t.Fatalf("pending = %d, want 1", sink.pendingCount())
			}
			store.setPutErr(nil)
			waitPending(t, "the tail to be stored", func() bool { return sink.pendingCount() == 0 })
			got := readPendingLog(t, sink)
			if !bytes.Contains(got, []byte("the only line")) {
				t.Errorf("stored log = %q, want the line written before the outage", got)
			}
		})
	}
}

// A stream that resumes the attempt while its tail is still kept continues
// from the tail, and the background retry never overwrites the newer content.
func TestObjectSinkResumeTakesOverAKeptTail(t *testing.T) {
	fastPendingRetry(t)
	store := newMemStore()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sink := NewObjectSink(ctx, store, "", nil)
	w, err := sink.Open(sampleRef())
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	store.setPutErr(errors.New("network down"))
	if werr := w.WriteEvent(Event{Message: "first stream"}); werr != nil {
		t.Fatalf("WriteEvent() error = %v", werr)
	}
	if cerr := w.Close(); cerr != nil {
		t.Fatalf("Close() error = %v", cerr)
	}
	r, err := sink.Resume(sampleRef())
	if err != nil {
		t.Fatalf("Resume() error = %v", err)
	}
	if sink.pendingCount() != 0 {
		t.Fatalf("pending = %d after Resume, want 0: the resumed writer holds the tail", sink.pendingCount())
	}
	store.setPutErr(nil)
	if werr := r.WriteEvent(Event{Message: "second stream"}); werr != nil {
		t.Fatalf("WriteEvent() error = %v", werr)
	}
	if cerr := r.Close(); cerr != nil {
		t.Fatalf("Close() error = %v", cerr)
	}
	got := readPendingLog(t, sink)
	if !bytes.Contains(got, []byte("first stream")) || !bytes.Contains(got, []byte("second stream")) {
		t.Errorf("stored log = %q, want both streams' lines", got)
	}
}

// A tail the store never accepts is dropped after objectPendingWindow.
func TestObjectSinkDropsATailAfterTheWindow(t *testing.T) {
	fastPendingRetry(t)
	orig := objectPendingWindow
	objectPendingWindow = 30 * time.Millisecond
	t.Cleanup(func() { objectPendingWindow = orig })
	store := newMemStore()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sink := NewObjectSink(ctx, store, "", nil)
	w, err := sink.Open(sampleRef())
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	store.setPutErr(errors.New("network down"))
	_ = w.WriteEvent(Event{Message: "x"})
	if cerr := w.Close(); cerr != nil {
		t.Fatalf("Close() error = %v", cerr)
	}
	waitPending(t, "the tail to be dropped", func() bool { return sink.pendingCount() == 0 })
	if _, ok := store.object(sink.key(sampleRef())); ok {
		t.Error("the tail was stored although the store never accepted a Put")
	}
}

// hangingStore is a memStore whose Put, while hang is set, never answers and
// returns only when its context ends: an object store behind a network path
// that drops packets instead of refusing them.
type hangingStore struct {
	*memStore
	hang atomic.Bool
}

func (h *hangingStore) Put(ctx context.Context, key string, r io.Reader) error {
	if h.hang.Load() {
		<-ctx.Done()
		return ctx.Err()
	}
	return h.memStore.Put(ctx, key, r)
}

// The cluster validation of 0.6.0 cut the object store with a NetworkPolicy,
// so every Put hung instead of failing. Close must still return within the
// Put timeout, keep the tail, and store it once the path is back.
func TestObjectSinkKeepsTheTailWhenTheStoreHangs(t *testing.T) {
	fastPendingRetry(t)
	orig := objectPutTimeout
	objectPutTimeout = 50 * time.Millisecond
	t.Cleanup(func() { objectPutTimeout = orig })
	store := &hangingStore{memStore: newMemStore()}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sink := NewObjectSink(ctx, store, "", nil)
	w, err := sink.Open(sampleRef())
	if err != nil {
		t.Fatalf("Open() error = %v", err)
	}
	store.hang.Store(true)
	if werr := w.WriteEvent(Event{Message: "written while the store hangs"}); werr != nil {
		t.Fatalf("WriteEvent() error = %v", werr)
	}
	start := time.Now()
	if cerr := w.Close(); cerr != nil {
		t.Fatalf("Close() error = %v, want nil: the tail is kept for a retry", cerr)
	}
	if took := time.Since(start); took > 2*time.Second {
		t.Fatalf("Close() took %s on a hanging store, want it bounded by the Put timeout", took)
	}
	if sink.pendingCount() != 1 {
		t.Fatalf("pending = %d, want 1", sink.pendingCount())
	}
	store.hang.Store(false)
	waitPending(t, "the tail to be stored", func() bool { return sink.pendingCount() == 0 })
	if got := readPendingLog(t, sink); !bytes.Contains(got, []byte("written while the store hangs")) {
		t.Errorf("stored log = %q, want the line written during the outage", got)
	}
}
