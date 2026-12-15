package planfeed

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/scheduler"
	"github.com/dexadata/dexaflow/internal/storage"
)

// fakeViews answers the source's snapshot reads.
type fakeViews struct {
	loaded   storage.FeedSnapshot
	loads    int
	reads    []storage.FeedSnapshot
	requests []scheduler.ChangeRequest
	answers  []storage.ViewChanges
	err      error
}

func (v *fakeViews) LoadView(context.Context) ([]scheduler.RunState, storage.FeedSnapshot, error) {
	v.loads++
	return []scheduler.RunState{{RunID: "r1"}}, v.loaded, v.err
}

func (v *fakeViews) ReadViewChanges(_ context.Context, prev storage.FeedSnapshot, req scheduler.ChangeRequest) (storage.ViewChanges, error) {
	v.reads = append(v.reads, prev)
	v.requests = append(v.requests, req)
	if v.err != nil {
		return storage.ViewChanges{}, v.err
	}
	a := v.answers[0]
	v.answers = v.answers[1:]
	return a, nil
}

// Load starts the feed, so the switch is set and the horizon passed before
// the view is read, and makes the load's snapshot the watermark the first
// change read starts from (ADR 0115 section 2).
func TestSourceLoadStartsTheFeedThenReadsFromTheLoadSnapshot(t *testing.T) {
	now := time.Unix(1000, 0)
	store := &fakeStore{wasOn: true}
	f, _ := newTestFeed(store, &now)
	views := &fakeViews{loaded: storage.FeedSnapshot{Xmin: 10, Xmax: 12}, answers: []storage.ViewChanges{
		{Snapshot: storage.FeedSnapshot{Xmin: 12, Xmax: 15}, Set: scheduler.ChangeSet{Gone: []string{"r9"}}},
		{Snapshot: storage.FeedSnapshot{Xmin: 15, Xmax: 15}},
	}}
	src := NewSource(f, views)
	if set, err := src.Changes(context.Background(), scheduler.ChangeRequest{}); err != nil || !set.Reload {
		t.Fatalf("Changes before Load = %+v, %v; want a reload", set, err)
	}
	runs, err := src.Load(context.Background())
	if err != nil || len(runs) != 1 {
		t.Fatalf("Load = %v, %v", runs, err)
	}
	if len(store.enables) != 1 || store.horizonCalls == 0 {
		t.Errorf("Load set the switch %d times and checked the horizon %d times; want the feed started first", len(store.enables), store.horizonCalls)
	}
	req := scheduler.ChangeRequest{Reload: []string{"r1"}, Full: true}
	set, err := src.Changes(context.Background(), req)
	if err != nil || set.Reload || len(set.Gone) != 1 {
		t.Fatalf("Changes = %+v, %v", set, err)
	}
	if _, err := src.Changes(context.Background(), scheduler.ChangeRequest{}); err != nil {
		t.Fatal(err)
	}
	if len(views.reads) != 2 || views.reads[0].Xmax != 12 || views.reads[1].Xmax != 15 {
		t.Errorf("reads started from %+v, want the load's snapshot then the first read's", views.reads)
	}
	if !views.requests[0].Full || len(views.requests[0].Reload) != 1 {
		t.Errorf("request = %+v, want it passed through", views.requests[0])
	}
}

// A read whose snapshot moved the transaction counter back is a failover:
// the source asks for a reload and runs the hook that clears the pod
// sweep's memory.
func TestSourceReportsAFailoverAndRunsTheHook(t *testing.T) {
	now := time.Unix(1000, 0)
	store := &fakeStore{wasOn: true}
	f, _ := newTestFeed(store, &now)
	hooked := 0
	f.OnFailover(func() { hooked++ })
	views := &fakeViews{loaded: storage.FeedSnapshot{Xmin: 100, Xmax: 120}, answers: []storage.ViewChanges{
		{Snapshot: storage.FeedSnapshot{Xmin: 90, Xmax: 95}},
	}}
	src := NewSource(f, views)
	if _, err := src.Load(context.Background()); err != nil {
		t.Fatal(err)
	}
	set, err := src.Changes(context.Background(), scheduler.ChangeRequest{})
	if err != nil || !set.Reload || hooked != 1 {
		t.Fatalf("Changes = %+v, %v, hook ran %d times; want a reload and the hook once", set, err, hooked)
	}
	if set, _ := src.Changes(context.Background(), scheduler.ChangeRequest{}); !set.Reload {
		t.Error("the source read again after a failover without a load")
	}
}

// A switch found expired when renewed is a gap in the feed: the source asks
// for a reload without reading.
func TestSourceReloadsAfterALapsedSwitch(t *testing.T) {
	now := time.Unix(1000, 0)
	store := &fakeStore{wasOn: true}
	f, _ := newTestFeed(store, &now)
	views := &fakeViews{}
	src := NewSource(f, views)
	if _, err := src.Load(context.Background()); err != nil {
		t.Fatal(err)
	}
	store.wasOn = false
	now = now.Add(RenewEvery)
	set, err := src.Changes(context.Background(), scheduler.ChangeRequest{})
	if err != nil || !set.Reload || len(views.reads) != 0 {
		t.Fatalf("Changes = %+v, %v after %d reads; want a reload without a read", set, err, len(views.reads))
	}
}

// A changed system identifier or timeline is a failover even when the
// transaction counter did not move back (ADR 0115 section 2).
func TestFeedDetectsAChangedServerIdentity(t *testing.T) {
	for name, next := range map[string]storage.ServerIdentity{
		"timeline":          {SystemIdentifier: "7", Timeline: 2},
		"system identifier": {SystemIdentifier: "8", Timeline: 1},
	} {
		t.Run(name, func(t *testing.T) {
			now := time.Unix(1000, 0)
			store := &fakeStore{wasOn: true, identities: []storage.ServerIdentity{{SystemIdentifier: "7", Timeline: 1}, next}}
			f, _ := newTestFeed(store, &now)
			hooked := 0
			f.OnFailover(func() { hooked++ })
			if err := f.Start(context.Background()); err != nil {
				t.Fatal(err)
			}
			f.Reset(storage.FeedSnapshot{Xmin: 1, Xmax: 2})
			reload, err := f.Prepare(context.Background())
			if err != nil || !reload || hooked != 1 {
				t.Errorf("Prepare = %v, %v, hook %d; want a reload and the hook", reload, err, hooked)
			}
		})
	}
}

// A role refused the pg_control functions logs it once and relies on the
// transaction counter alone: no further identity read, no reload.
func TestFeedRefusedServerIdentityFallsBackToTheCounter(t *testing.T) {
	now := time.Unix(1000, 0)
	store := &fakeStore{wasOn: true, identityErr: fmt.Errorf("%w: permission denied", storage.ErrControlRefused)}
	f, _ := newTestFeed(store, &now)
	var logs bytes.Buffer
	f.SetLogger(slog.New(slog.NewTextHandler(&logs, nil)))
	for range 2 {
		if err := f.Start(context.Background()); err != nil {
			t.Fatalf("Start: %v", err)
		}
	}
	f.Reset(storage.FeedSnapshot{Xmin: 1, Xmax: 2})
	calls := store.identityCalls
	if reload, err := f.Prepare(context.Background()); err != nil || reload {
		t.Errorf("Prepare = %v, %v; want no reload", reload, err)
	}
	if store.identityCalls != calls {
		t.Error("Prepare read the identity a refused role may not read")
	}
	if n := strings.Count(logs.String(), "level=WARN"); n != 1 {
		t.Errorf("the refusal was logged %d times, want once:\n%s", n, logs.String())
	}
	other := &fakeStore{wasOn: true, identityErr: errors.New("connection reset")}
	g, _ := newTestFeed(other, &now)
	if err := g.Start(context.Background()); err == nil {
		t.Error("Start hid an identity read that failed for another reason")
	}
}

// Load does not block on the horizon: until it passes the source answers
// scheduler.ErrViewNotReady without reading the view, setting the switch
// once and waiting on that switch's transaction across calls.
func TestSourceLoadDoesNotWaitForTheHorizon(t *testing.T) {
	now := time.Unix(1000, 0)
	store := &fakeStore{wasOn: true, horizonAfter: 2}
	f, _ := newTestFeed(store, &now)
	views := &fakeViews{}
	src := NewSource(f, views)
	for range 2 {
		if _, err := src.Load(context.Background()); !errors.Is(err, scheduler.ErrViewNotReady) {
			t.Fatalf("Load = %v, want ErrViewNotReady", err)
		}
	}
	if views.loads != 0 || len(store.enables) != 1 {
		t.Errorf("before the horizon: %d view loads, %d switch writes; want 0 and 1", views.loads, len(store.enables))
	}
	if _, err := src.Load(context.Background()); err != nil {
		t.Fatalf("Load once the horizon passed: %v", err)
	}
	if views.loads != 1 {
		t.Errorf("view loads = %d, want 1", views.loads)
	}
}
