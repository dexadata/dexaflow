package planfeed

import (
	"context"

	"github.com/dexadata/dexaflow/internal/scheduler"
	"github.com/dexadata/dexaflow/internal/storage"
)

// ViewReader reads the scheduler's view in one snapshot;
// *storage.SchedulerStore implements it.
type ViewReader interface {
	LoadView(ctx context.Context) ([]scheduler.RunState, storage.FeedSnapshot, error)
	ReadViewChanges(ctx context.Context, prev storage.FeedSnapshot, req scheduler.ChangeRequest) (storage.ViewChanges, error)
}

// Source is the incremental tick's scheduler.ViewSource over the feed: the
// feed keeps the switch, the watermark and the failover checks, the reader
// loads the view and reads the changes in one snapshot.
type Source struct {
	feed  *Feed
	views ViewReader
}

var _ scheduler.ViewSource = (*Source)(nil)

// NewSource builds the source. Both must be on the primary, the feed on the
// term-fenced scheduler pool.
func NewSource(feed *Feed, views ViewReader) *Source {
	return &Source{feed: feed, views: views}
}

// Load starts the feed (the switch, then the horizon), loads every active
// run in one snapshot and makes that snapshot the watermark. It does not
// wait for the horizon: while it has not passed it answers
// scheduler.ErrViewNotReady, and the tick reads in full meanwhile.
func (s *Source) Load(ctx context.Context) ([]scheduler.RunState, error) {
	ready, err := s.feed.Begin(ctx)
	if err != nil {
		return nil, err
	}
	if !ready {
		return nil, scheduler.ErrViewNotReady
	}
	runs, snap, err := s.views.LoadView(ctx)
	if err != nil {
		return nil, err
	}
	s.feed.Reset(snap)
	return runs, nil
}

// Changes renews the switch, checks for a failover, then reads the changes
// since the watermark with the runs they name, in one snapshot that becomes
// the watermark. It answers Reload when the view must be loaded again.
func (s *Source) Changes(ctx context.Context, req scheduler.ChangeRequest) (scheduler.ChangeSet, error) {
	reload, err := s.feed.Prepare(ctx)
	if err != nil || reload {
		return scheduler.ChangeSet{Reload: reload}, err
	}
	got, err := s.views.ReadViewChanges(ctx, s.feed.Watermark(), req)
	if err != nil {
		return scheduler.ChangeSet{}, err
	}
	if s.feed.Accept(got.Snapshot) {
		return scheduler.ChangeSet{Reload: true}, nil
	}
	return got.Set, nil
}

// Prune deletes the feed rows below the watermark's xmin and exports the
// feed's health.
func (s *Source) Prune(ctx context.Context) error {
	return s.feed.Prune(ctx)
}

// Forget drops what the feed holds of a leadership and zeroes its gauges
// (Feed.Forget); the scheduler calls it between leaderships.
func (s *Source) Forget() { s.feed.Forget() }
