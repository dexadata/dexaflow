package logs

import (
	"bytes"
	"context"
	"sync"
	"time"
)

// A final flush that fails is not the end of an attempt's log. When the
// object store is unreachable as a stream ends (an outage, a network policy,
// a throttled bucket), Close used to return the error and drop the buffer, so
// every attempt that ended during the outage lost the lines not yet stored:
// for a short task, all of them, while the task itself was recorded as a
// success. Found on the 0.6.0-rc.2 cluster validation with the object store
// cut for 5 minutes: 22 of 40 attempts that ended in it had no log at all.
//
// The sink keeps such a tail in memory and retries it in the background, with
// a backoff, for objectPendingWindow. A stream that opens or resumes the same
// attempt before then takes the tail over, so a later writer never loses it
// and the retry never overwrites the later writer's newer content. The tails
// are bounded by objectPendingMaxBytes; past that, the failed flush is
// reported as before. A server restart still loses them: they are memory, not
// disk.
var (
	objectPendingWindow     = 30 * time.Minute
	objectPendingMaxBytes   = 256 << 20 // 256 MiB
	objectPendingRetryFirst = 5 * time.Second
	objectPendingRetryMax   = time.Minute
)

// pendingFlush is the unstored tail of one attempt: the bytes its last open
// object or segment should hold.
type pendingFlush struct {
	key     string
	segment int
	body    []byte
	since   time.Time
}

// pendingFlushes holds the tails of an ObjectSink.
type pendingFlushes struct {
	mu    sync.Mutex
	byRef map[string]*pendingFlush
	bytes int
	wake  chan struct{}
	start sync.Once
	// The tunables, read once when the retry starts.
	window, first, maxWait time.Duration
}

// deferFlush keeps body as the stored content of key, the last open object or
// segment of the attempt id, and retries it in the background. It reports
// false, keeping nothing, when the bytes would pass objectPendingMaxBytes.
func (o *ObjectSink) deferFlush(id, key string, segment int, body []byte) bool {
	p := &o.pending
	p.mu.Lock()
	if p.byRef == nil {
		p.byRef = make(map[string]*pendingFlush)
		p.wake = make(chan struct{}, 1)
	}
	old := p.byRef[id]
	grow := len(body)
	if old != nil {
		grow -= len(old.body)
	}
	if p.bytes+grow > objectPendingMaxBytes {
		p.mu.Unlock()
		o.logger.Error("a failed final log flush cannot be retried: the tails kept for retry are at their cap; this attempt's tail is lost",
			"key", logSafe(key), "bytes", len(body), "kept_bytes", p.bytes, "cap_bytes", objectPendingMaxBytes)
		return false
	}
	since := time.Now()
	if old != nil {
		since = old.since
	}
	p.byRef[id] = &pendingFlush{key: key, segment: segment, body: bytes.Clone(body), since: since}
	p.bytes += grow
	p.mu.Unlock()
	p.start.Do(func() {
		p.window, p.first, p.maxWait = objectPendingWindow, objectPendingRetryFirst, objectPendingRetryMax
		go o.retryPending(o.ctx)
	})
	select {
	case p.wake <- struct{}{}:
	default:
	}
	return true
}

// takePending removes and returns the kept tail of attempt id, or nil, so a
// writer opening the same attempt continues from it.
func (o *ObjectSink) takePending(id string) *pendingFlush {
	p := &o.pending
	p.mu.Lock()
	defer p.mu.Unlock()
	f := p.byRef[id]
	if f != nil {
		delete(p.byRef, id)
		p.bytes -= len(f.body)
	}
	return f
}

// pendingCount reports how many tails are kept, for tests and the shutdown log.
func (o *ObjectSink) pendingCount() int {
	p := &o.pending
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.byRef)
}

// retryPending stores the kept tails until each succeeds or outlives
// objectPendingWindow, waiting objectPendingRetryFirst after a failed pass and
// twice as long after each later one, up to objectPendingRetryMax. It runs for
// the life of the sink's context.
func (o *ObjectSink) retryPending(ctx context.Context) {
	backoff := o.pending.first
	for {
		select {
		case <-ctx.Done():
			if n := o.pendingCount(); n > 0 {
				o.logger.Error("the server is stopping with log tails it could not store; those attempts' tails are lost", "attempts", n)
			}
			return
		case <-o.pending.wake:
		case <-time.After(backoff):
		}
		if o.retryPendingOnce(ctx) {
			backoff = o.pending.first
			continue
		}
		backoff = min(2*backoff, o.pending.maxWait)
	}
}

// retryPendingOnce tries every kept tail once and reports whether none is left.
func (o *ObjectSink) retryPendingOnce(ctx context.Context) bool {
	p := &o.pending
	p.mu.Lock()
	ids := make([]string, 0, len(p.byRef))
	for id := range p.byRef {
		ids = append(ids, id)
	}
	p.mu.Unlock()
	for _, id := range ids {
		p.mu.Lock()
		f := p.byRef[id]
		p.mu.Unlock()
		if f == nil {
			continue // a writer took it over
		}
		putCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), objectPutTimeout)
		err := o.store.Put(putCtx, f.key, bytes.NewReader(f.body))
		cancel()
		p.mu.Lock()
		if p.byRef[id] != f {
			// Taken over, or replaced by a newer tail, while the Put ran: the
			// writer that holds it now stores it; this Put wrote the same
			// bytes or an older prefix it will overwrite.
			p.mu.Unlock()
			continue
		}
		switch {
		case err == nil:
			delete(p.byRef, id)
			p.bytes -= len(f.body)
			p.mu.Unlock()
			o.logger.Info("stored a log tail whose final flush had failed", "key", logSafe(f.key), "bytes", len(f.body),
				"after", time.Since(f.since).Round(time.Second).String())
		case time.Since(f.since) > p.window:
			delete(p.byRef, id)
			p.bytes -= len(f.body)
			p.mu.Unlock()
			o.logger.Error("gave up storing a log tail whose final flush failed; this attempt's tail is lost",
				"key", logSafe(f.key), "bytes", len(f.body), "window", p.window.String(), "error", logSafe(err.Error()))
		default:
			p.mu.Unlock()
		}
	}
	return o.pendingCount() == 0
}
