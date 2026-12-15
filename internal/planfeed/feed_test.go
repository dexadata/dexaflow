package planfeed

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/storage"
)

// fakeStore records the feed's calls and answers from its fields.
type fakeStore struct {
	wasOn        bool
	enables      []time.Time
	disables     int
	horizonAfter int // HorizonPassed answers true from this call on
	horizonCalls int
	reads        []storage.FeedSnapshot
	answers      []readAnswer
	prunes       []storage.FeedSnapshot
	pruneLeft    []int64 // rows each Prune call deletes, in order
	lapsedLeft   []int64
	lapsed       int
	size         int64
	err          error
	// identities answers ServerIdentity in order, then repeats the last;
	// identityErr answers every call when set.
	identities    []storage.ServerIdentity
	identityErr   error
	identityCalls int
}

type readAnswer struct {
	changes []storage.PlanChange
	snap    storage.FeedSnapshot
}

func (f *fakeStore) EnableRecording(_ context.Context, until time.Time) (wasOn bool, xid uint64, err error) {
	f.enables = append(f.enables, until)
	return f.wasOn, 42, f.err
}

func (f *fakeStore) DisableRecording(context.Context) (bool, error) {
	f.disables++
	return true, f.err
}

func (f *fakeStore) HorizonPassed(_ context.Context, xid uint64) (bool, error) {
	f.horizonCalls++
	return xid == 42 && f.horizonCalls > f.horizonAfter, nil
}

func (f *fakeStore) Read(_ context.Context, prev storage.FeedSnapshot) ([]storage.PlanChange, storage.FeedSnapshot, error) {
	f.reads = append(f.reads, prev)
	if f.err != nil {
		return nil, storage.FeedSnapshot{}, f.err
	}
	a := f.answers[0]
	f.answers = f.answers[1:]
	return a.changes, a.snap, nil
}

func pop(s *[]int64) int64 {
	if len(*s) == 0 {
		return 0
	}
	n := (*s)[0]
	*s = (*s)[1:]
	return n
}

func (f *fakeStore) Prune(_ context.Context, wm storage.FeedSnapshot, _ int) (int64, error) {
	f.prunes = append(f.prunes, wm)
	return pop(&f.pruneLeft), f.err
}

func (f *fakeStore) PruneLapsed(context.Context, int) (int64, error) {
	f.lapsed++
	return pop(&f.lapsedLeft), f.err
}

func (f *fakeStore) Size(context.Context, int) (int64, error) { return f.size, f.err }

func (f *fakeStore) ServerIdentity(context.Context) (storage.ServerIdentity, error) {
	f.identityCalls++
	if f.identityErr != nil {
		return storage.ServerIdentity{}, f.identityErr
	}
	if len(f.identities) == 0 {
		return storage.ServerIdentity{SystemIdentifier: "7", Timeline: 1}, nil
	}
	id := f.identities[0]
	if len(f.identities) > 1 {
		f.identities = f.identities[1:]
	}
	return id, nil
}

// gauges records the feed's metrics.
type gauges struct {
	age  time.Duration
	rows int64
}

func (g *gauges) SetPlanFeedXminAge(d time.Duration) { g.age = d }
func (g *gauges) SetPlanFeedRows(n int64)            { g.rows = n }

func newTestFeed(store *fakeStore, now *time.Time) (*Feed, *gauges) {
	g := &gauges{}
	f := New(store, g)
	f.now = func() time.Time { return *now }
	f.sleep = func(context.Context, time.Duration) error { return nil }
	f.SetLogger(slog.New(slog.NewTextHandler(io.Discard, nil)))
	return f, g
}

// Becoming leader sets the switch five minutes ahead, then waits until no
// transaction that read it as off is running (ADR 0115 section 2).
func TestStartSetsTheSwitchAndWaitsForTheHorizon(t *testing.T) {
	now := time.Unix(1000, 0)
	store := &fakeStore{horizonAfter: 2}
	f, _ := newTestFeed(store, &now)
	if err := f.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if len(store.enables) != 1 || !store.enables[0].Equal(now.Add(SwitchLease)) {
		t.Errorf("switch set to %v, want once to %v", store.enables, now.Add(SwitchLease))
	}
	if store.horizonCalls != 3 {
		t.Errorf("horizon checked %d times, want until it passed (3)", store.horizonCalls)
	}
}

// Each tick reads from the watermark and moves it to the read's snapshot.
func TestNextReadsFromTheWatermark(t *testing.T) {
	now := time.Unix(1000, 0)
	s1 := storage.FeedSnapshot{Xmin: 10, Xmax: 20}
	s2 := storage.FeedSnapshot{Xmin: 15, Xmax: 30}
	store := &fakeStore{wasOn: true, answers: []readAnswer{
		{changes: []storage.PlanChange{{Kind: storage.PlanChangeRun, Key: "r1"}}, snap: s2},
		{snap: s2},
	}}
	f, _ := newTestFeed(store, &now)
	f.Reset(s1)
	changes, reload, err := f.Next(context.Background())
	if err != nil || reload || len(changes) != 1 {
		t.Fatalf("Next = %v, %v, %v; want one change", changes, reload, err)
	}
	if _, _, err := f.Next(context.Background()); err != nil {
		t.Fatal(err)
	}
	if store.reads[0].Xmax != 20 || store.reads[1].Xmax != 30 {
		t.Errorf("reads from %v, want the watermark then the first read's snapshot", store.reads)
	}
}

// The switch is renewed every RenewEvery, before the read, not every tick.
func TestNextRenewsTheSwitchEveryInterval(t *testing.T) {
	now := time.Unix(1000, 0)
	s := storage.FeedSnapshot{Xmin: 10, Xmax: 20}
	store := &fakeStore{wasOn: true, answers: []readAnswer{{snap: s}, {snap: s}, {snap: s}}}
	f, _ := newTestFeed(store, &now)
	if err := f.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	f.Reset(s)
	for _, step := range []time.Duration{time.Second, RenewEvery} {
		now = now.Add(step)
		if _, _, err := f.Next(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	if len(store.enables) != 2 {
		t.Errorf("switch written %d times, want at the start and once the interval passed", len(store.enables))
	}
}

// A switch found expired at a renewal is a gap of lost feed rows: the
// caller loads its full view again.
func TestNextReloadsAfterTheSwitchLapsed(t *testing.T) {
	now := time.Unix(1000, 0)
	s := storage.FeedSnapshot{Xmin: 10, Xmax: 20}
	store := &fakeStore{wasOn: false, answers: []readAnswer{{snap: s}}}
	f, _ := newTestFeed(store, &now)
	f.Reset(s)
	_, reload, err := f.Next(context.Background())
	if err != nil || !reload {
		t.Fatalf("Next after a lapsed switch = reload %v, %v; want a reload", reload, err)
	}
}

// The xid counter going backwards is a failover: reload, and the failover
// hook runs (it clears the pod sweep's memory).
func TestNextReloadsOnAFailover(t *testing.T) {
	now := time.Unix(1000, 0)
	store := &fakeStore{wasOn: true, answers: []readAnswer{{snap: storage.FeedSnapshot{Xmin: 5, Xmax: 15}}}}
	f, _ := newTestFeed(store, &now)
	failovers := 0
	f.OnFailover(func() { failovers++ })
	f.Reset(storage.FeedSnapshot{Xmin: 10, Xmax: 20})
	_, reload, err := f.Next(context.Background())
	if err != nil || !reload || failovers != 1 {
		t.Fatalf("Next with the counter back = reload %v, failovers %d, %v; want a reload and one failover", reload, failovers, err)
	}
}

// Before Reset there is no watermark to read from: the caller must load
// its view first.
func TestNextBeforeResetAsksForAReload(t *testing.T) {
	now := time.Unix(1000, 0)
	f, _ := newTestFeed(&fakeStore{wasOn: true}, &now)
	if _, reload, err := f.Next(context.Background()); err != nil || !reload {
		t.Fatalf("Next before Reset = reload %v, %v; want a reload", reload, err)
	}
}

// The prune deletes in batches below the watermark until a batch comes
// back short, and exports the feed's size and xmin age.
func TestPruneBatchesBelowTheWatermark(t *testing.T) {
	now := time.Unix(1000, 0)
	s := storage.FeedSnapshot{Xmin: 10, Xmax: 20}
	store := &fakeStore{pruneLeft: []int64{PruneBatch, PruneBatch, 3}, size: 7}
	f, g := newTestFeed(store, &now)
	f.Reset(s)
	now = now.Add(time.Minute)
	if err := f.Prune(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(store.prunes) != 3 || store.prunes[0].Xmin != 10 {
		t.Errorf("prunes = %v, want three batches below the watermark", store.prunes)
	}
	if g.rows != 7 || g.age != time.Minute {
		t.Errorf("gauges = %+v, want 7 rows and a one minute xmin age", g)
	}
}

// The prune never runs away: past MaxPruneBatches it leaves the rest for
// the next tick.
func TestPruneIsBoundedPerTick(t *testing.T) {
	now := time.Unix(1000, 0)
	left := make([]int64, MaxPruneBatches+5)
	for i := range left {
		left[i] = PruneBatch
	}
	store := &fakeStore{pruneLeft: left}
	f, _ := newTestFeed(store, &now)
	f.Reset(storage.FeedSnapshot{Xmin: 10, Xmax: 20})
	if err := f.Prune(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(store.prunes) != MaxPruneBatches {
		t.Errorf("prune batches = %d, want at most %d", len(store.prunes), MaxPruneBatches)
	}
}

// A leader in off clears the switch and deletes what is left, and reports
// whether rows remain.
func TestLapseClearsTheSwitchAndEmptiesTheFeed(t *testing.T) {
	now := time.Unix(1000, 0)
	store := &fakeStore{lapsedLeft: []int64{PruneBatch, 2}}
	f, _ := newTestFeed(store, &now)
	done, err := f.Lapse(context.Background())
	if err != nil || !done {
		t.Fatalf("Lapse = %v, %v; want done", done, err)
	}
	if store.disables != 1 || store.lapsed != 2 {
		t.Errorf("disables %d, lapsed prunes %d; want 1 and 2", store.disables, store.lapsed)
	}
	store.err = errors.New("down")
	if done, err := f.Lapse(context.Background()); err == nil || done {
		t.Errorf("Lapse with the store down = %v, %v; want an error", done, err)
	}
}
