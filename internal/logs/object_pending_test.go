package logs

import (
	"bytes"
	"context"
	"errors"
	"io"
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
