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
	// xids counts the HorizonXid calls; each answers 100 plus its number,
	// and HorizonPassed passes only the last one answered.
	xids       int
	horizon    []uint64
	prunes     []storage.FeedSnapshot
	pruneLeft  []int64 // rows each Prune call deletes, in order
	lapsedLeft []int64
	lapsed     int
	size       int64
	err        error
	// identities answers ServerIdentity in order, then repeats the last;
	// identityErr answers every call when set.
	identities    []storage.ServerIdentity
	identityErr   error
	identityCalls int
}

func (f *fakeStore) EnableRecording(_ context.Context, until time.Time) (wasOn bool, err error) {
	f.enables = append(f.enables, until)
	return f.wasOn, f.err
}

func (f *fakeStore) HorizonXid(context.Context) (uint64, error) {
	f.xids++
	return 100 + uint64(f.xids), f.err
}

func (f *fakeStore) DisableRecording(context.Context) (bool, error) {
	f.disables++
	return true, f.err
}

func (f *fakeStore) HorizonPassed(_ context.Context, xid uint64) (bool, error) {
	f.horizonCalls++
	f.horizon = append(f.horizon, xid)
	return f.xids > 0 && xid == 100+uint64(f.xids) && f.horizonCalls > f.horizonAfter, nil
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
		return baseIdentity, nil
	}
	id := f.identities[0]
	if len(f.identities) > 1 {
		f.identities = f.identities[1:]
	}
	return id, nil
}

// baseIdentity is the fake server's identity unless a test sets another.
var baseIdentity = storage.ServerIdentity{SystemIdentifier: "7", Timeline: 1, StartedAt: time.Unix(500, 0)}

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
	f.SetLogger(slog.New(slog.NewTextHandler(io.Discard, nil)))
	return f, g
}

// begin calls Begin until the horizon has passed, as the tick does once per
// tick.
func begin(t *testing.T, f *Feed) error {
	t.Helper()
	for range 100 {
		ready, err := f.Begin(context.Background())
		if err != nil || ready {
			return err
		}
	}
	t.Fatal("the horizon never passed")
	return nil
}

// Becoming leader sets the switch five minutes ahead, then waits until no
// transaction that read it as off is running (ADR 0115 section 2).
func TestBeginSetsTheSwitchAndWaitsForTheHorizon(t *testing.T) {
	now := time.Unix(1000, 0)
	store := &fakeStore{horizonAfter: 2}
	f, _ := newTestFeed(store, &now)
	if err := begin(t, f); err != nil {
		t.Fatalf("Begin: %v", err)
	}
	if len(store.enables) != 1 || !store.enables[0].Equal(now.Add(SwitchLease)) {
		t.Errorf("switch set to %v, want once to %v", store.enables, now.Add(SwitchLease))
	}
	if store.horizonCalls != 3 {
		t.Errorf("horizon checked %d times, want until it passed (3)", store.horizonCalls)
	}
}

// The horizon Begin waits for is a transaction id taken after the switch's
// transaction committed, never the switch's own: a READ COMMITTED writer
// whose id is above the switch's can run its trigger before the switch
// commits, see it off and write no row, and the horizon passes the switch's
// id while that writer still runs (ADR 0115 section 2).
func TestBeginWaitsForAnIdTakenAfterTheSwitchCommitted(t *testing.T) {
	now := time.Unix(1000, 0)
	store := &fakeStore{horizonAfter: 1}
	f, _ := newTestFeed(store, &now)
	if err := begin(t, f); err != nil {
		t.Fatalf("Begin: %v", err)
	}
	if store.xids != 1 {
		t.Fatalf("ids taken = %d, want one, after the switch", store.xids)
	}
	for _, x := range store.horizon {
		if x != 101 {
			t.Errorf("horizon checked against %d, want the id taken after the switch (101)", x)
		}
	}
}

// A switch found lapsed while Begin waits sets a new horizon, taken after
// the new switch committed.
func TestBeginTakesANewHorizonAfterALapse(t *testing.T) {
	now := time.Unix(1000, 0)
	store := &fakeStore{horizonAfter: 100}
	f, _ := newTestFeed(store, &now)
	if ready, err := f.Begin(context.Background()); err != nil || ready {
		t.Fatalf("Begin = %v, %v; want not ready", ready, err)
	}
	now = now.Add(RenewEvery)
	store.wasOn = false
	if ready, err := f.Begin(context.Background()); err != nil || ready {
		t.Fatalf("Begin = %v, %v; want not ready", ready, err)
	}
	if store.xids != 2 || store.horizon[len(store.horizon)-1] != 102 {
		t.Errorf("ids taken = %d, last horizon %v; want a new id after the lapse", store.xids, store.horizon)
	}
}

// Accept moves the watermark to each read's snapshot.
func TestAcceptMovesTheWatermark(t *testing.T) {
	now := time.Unix(1000, 0)
	f, _ := newTestFeed(&fakeStore{wasOn: true}, &now)
	f.Reset(storage.FeedSnapshot{Xmin: 10, Xmax: 20})
	if f.Accept(storage.FeedSnapshot{Xmin: 15, Xmax: 30}) {
		t.Fatal("a snapshot ahead of the watermark was taken for a failover")
	}
	if wm := f.Watermark(); wm.Xmin != 15 || wm.Xmax != 30 {
		t.Errorf("watermark = %s, want the accepted snapshot", wm)
	}
}

// The switch is renewed every RenewEvery, before the read, not every tick.
func TestPrepareRenewsTheSwitchEveryInterval(t *testing.T) {
	now := time.Unix(1000, 0)
	store := &fakeStore{wasOn: true}
	f, _ := newTestFeed(store, &now)
	if err := begin(t, f); err != nil {
		t.Fatal(err)
	}
	f.Reset(storage.FeedSnapshot{Xmin: 10, Xmax: 20})
	for _, step := range []time.Duration{time.Second, RenewEvery} {
		now = now.Add(step)
		if _, err := f.Prepare(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	if len(store.enables) != 2 {
		t.Errorf("switch written %d times, want at the start and once the interval passed", len(store.enables))
	}
}

// A switch found expired at a renewal is a gap of lost feed rows: the
// caller loads its full view again.
func TestPrepareReloadsAfterTheSwitchLapsed(t *testing.T) {
	now := time.Unix(1000, 0)
	store := &fakeStore{wasOn: false}
	f, _ := newTestFeed(store, &now)
	f.Reset(storage.FeedSnapshot{Xmin: 10, Xmax: 20})
	reload, err := f.Prepare(context.Background())
	if err != nil || !reload {
		t.Fatalf("Prepare after a lapsed switch = reload %v, %v; want a reload", reload, err)
	}
}

// The xid counter going backwards is a failover: reload, and the failover
// hook runs (it clears the pod sweep's memory).
func TestAcceptReportsAFailover(t *testing.T) {
	now := time.Unix(1000, 0)
	f, _ := newTestFeed(&fakeStore{wasOn: true}, &now)
	failovers := 0
	f.OnFailover(func() { failovers++ })
	f.Reset(storage.FeedSnapshot{Xmin: 10, Xmax: 20})
	if !f.Accept(storage.FeedSnapshot{Xmin: 5, Xmax: 15}) || failovers != 1 {
		t.Fatalf("Accept with the counter back: failovers %d; want a failover and the hook once", failovers)
	}
	if reload, err := f.Prepare(context.Background()); err != nil || !reload {
		t.Errorf("Prepare after a failover = %v, %v; want a reload", reload, err)
	}
}

// Before Reset there is no watermark to read from: the caller must load
// its view first.
func TestPrepareBeforeResetAsksForAReload(t *testing.T) {
	now := time.Unix(1000, 0)
	f, _ := newTestFeed(&fakeStore{wasOn: true}, &now)
	if reload, err := f.Prepare(context.Background()); err != nil || !reload {
		t.Fatalf("Prepare before Reset = reload %v, %v; want a reload", reload, err)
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
