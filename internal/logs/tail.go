package logs

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/fnv"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

// tailChannel names a task attempt's live tail. Both the agent-facing writer
// and the read API derive it from the same Ref, so they meet without an extra
// lookup. The in-process tailer keys its subscribers by it; the Redis tailer
// derives its stream and watch keys from it.
func tailChannel(r Ref) string {
	return "log_tail:" + r.TenantID + ":" + r.DagID + ":" + r.RunID + ":" + r.TaskID + ":" + strconv.Itoa(r.TryNumber)
}

// Tailer publishes and subscribes to a task's live log lines for the UI's live
// tail. RedisTailer is the production implementation.
type Tailer interface {
	Publish(ctx context.Context, ref Ref, line string) error
	Subscribe(ctx context.Context, ref Ref) (<-chan string, func())
}

// tailGroups is how many reader groups the Redis tailer spreads attempts
// over. Every key of one group carries the same hash tag, so one XREAD reads
// all the group's followed attempts even on a Redis Cluster, and a replica
// holds at most this many blocked connections for the live tail.
const tailGroups = 8

// tailStreamMaxLen bounds one attempt's stream (approximately, MAXLEN ~). The
// stream only has to bridge a follower's reconnect, a few seconds of output,
// and with logs.tail.publish: always every running attempt keeps one, so it
// stays small: Redis memory is shared with XCom under noeviction.
const tailStreamMaxLen = 500

// tailStreamTTL is how long an attempt's stream outlives its last line.
const tailStreamTTL = 2 * time.Minute

// tailWatchTTL and tailWatchRefresh: each replica that has followers of an
// attempt keeps its own entry in the attempt's watch set (a sorted set scored
// by the entry's expiry), and the writer publishes only while an entry is
// live (on_demand). A replica drops its entry when its last follower leaves;
// one that dies stops counting at most a TTL later.
const (
	tailWatchTTL     = 30 * time.Second
	tailWatchRefresh = 10 * time.Second
)

// tailReadBlock is how long one XREAD waits for lines. A new follower of a
// group joins its reads at most this late, and loses no line meanwhile: it
// reads from the stream's last id at the moment it subscribed. var (not
// const) so tests can shorten it.
var tailReadBlock = time.Second

// tailFollowerBuffer is how many lines a slow follower may lag behind before
// lines are dropped for it (the full log stays in the log sink).
const tailFollowerBuffer = 1024

// tailKeys are the Redis keys of one attempt's tail.
type tailKeys struct {
	group  int
	stream string
	watch  string
}

func keysOf(ref Ref) tailKeys {
	ch := tailChannel(ref)
	h := fnv.New32a()
	_, _ = h.Write([]byte(ch))
	g := int(h.Sum32() % tailGroups)
	tag := "{log_tail_" + strconv.Itoa(g) + "}"
	return tailKeys{group: g, stream: tag + ":" + ch, watch: tag + ":watch:" + ch}
}

// RedisTailer carries the live tail on Redis Streams (#2738): one stream per
// attempt, trimmed to about tailStreamMaxLen lines and expiring tailStreamTTL
// after its last line. A follower reads from the stream's end as of the
// moment it subscribed, and a reconnect to Redis resumes from the last line
// read, so no line still in the stream is lost. Each replica runs at most one
// blocking reader per group for all its followers, on a client that can be
// its own (WithTailReadClient), so followers do not hold XCom's connections.
type RedisTailer struct {
	client  redis.UniversalClient // writes, watch sets
	reads   redis.UniversalClient // the blocking XREADs
	replica string                // this replica's member in the watch sets

	mu     sync.Mutex
	groups [tailGroups]*tailGroup

	// marks orders a reader's renewal of watch entries against the removal
	// by an attempt's last unfollow, so a renewal decided before the last
	// follower left never lands after the removal. Taken before mu.
	marks sync.Mutex

	// beforeRenew, when set (tests only), runs in a reader between deciding
	// which watch entries to renew and writing them.
	beforeRenew func()
}

// tailGroup is one group's followed attempts and whether its reader runs.
type tailGroup struct {
	running bool
	follows map[string]*streamFollow // by stream key
}

// streamFollow is one followed attempt on this replica.
type streamFollow struct {
	keys    tailKeys
	lastID  string
	subs    map[*streamSub]struct{}
	watched time.Time
}

// streamSub is one follower. last is the newest stream id it has been handed
// (at first the stream's end when it subscribed): it gets only lines after
// it, so a follower joining an attempt this replica already reads gets no
// older line, and a read rewound for a newcomer hands nobody a line twice.
type streamSub struct {
	last string
	ch   chan string
	done chan struct{}
}

// RedisTailerOption configures a RedisTailer.
type RedisTailerOption func(*RedisTailer)

// WithTailReadClient makes the followers' blocking reads use a client of
// their own, so they never hold the connections XCom uses.
func WithTailReadClient(c redis.UniversalClient) RedisTailerOption {
	return func(t *RedisTailer) { t.reads = c }
}

// NewRedisTailer builds a RedisTailer over the given go-redis client.
func NewRedisTailer(client redis.UniversalClient, opts ...RedisTailerOption) *RedisTailer {
	id := make([]byte, 8)
	_, _ = rand.Read(id)
	t := &RedisTailer{client: client, reads: client, replica: hex.EncodeToString(id)}
	for _, o := range opts {
		o(t)
	}
	return t
}

// Publish appends one log line to the attempt's stream.
func (t *RedisTailer) Publish(ctx context.Context, ref Ref, line string) error {
	return t.PublishBatch(ctx, ref, []string{line})
}

// PublishBatch appends several log lines to the attempt's stream in one round
// trip, in order, and pushes the stream's expiry back (#2356).
func (t *RedisTailer) PublishBatch(ctx context.Context, ref Ref, lines []string) error {
	if len(lines) == 0 {
		return nil
	}
	k := keysOf(ref)
	pipe := t.client.Pipeline()
	for _, line := range lines {
		pipe.XAdd(ctx, &redis.XAddArgs{Stream: k.stream, MaxLen: tailStreamMaxLen, Approx: true, Values: []any{"l", line}})
	}
	pipe.PExpire(ctx, k.stream, tailStreamTTL)
	if _, err := pipe.Exec(ctx); err != nil {
		return fmt.Errorf("publishing %d log tail lines: %w", len(lines), err)
	}
	return nil
}

// HasSubscribers reports whether a replica with followers of the attempt has
// a live entry in its watch set: one ZCOUNT of one key, which a Redis Cluster
// answers from one node.
func (t *RedisTailer) HasSubscribers(ctx context.Context, ref Ref) (bool, error) {
	now := strconv.FormatInt(time.Now().UnixMilli(), 10)
	n, err := t.client.ZCount(ctx, keysOf(ref).watch, now, "+inf").Result()
	if err != nil {
		return false, fmt.Errorf("checking log tail followers: %w", err)
	}
	return n > 0, nil
}

// Subscribe returns a channel of the attempt's live log lines from now on and
// a cancel function that ends the subscription. The line channel closes when
// the subscription is canceled or the context is done. A follower that reads
// too slowly loses lines past tailFollowerBuffer; the full log stays in the
// log sink.
func (t *RedisTailer) Subscribe(ctx context.Context, ref Ref) (lines <-chan string, cancel func()) {
	k := keysOf(ref)
	// Read from the stream's end as of now, taken before joining the reads,
	// so the lines published until the reader picks this stream up are kept.
	start := "0-0"
	last, err := t.client.XRevRangeN(ctx, k.stream, "+", "-", 1).Result()
	switch {
	case err != nil:
		// Unknown end: start from this clock, never from the stream's first
		// line, which the stored log the follower saw already holds.
		start = strconv.FormatInt(time.Now().UnixMilli(), 10) + "-0"
	case len(last) == 1:
		start = last[0].ID
	}
	// Mark the attempt followed at once, so the writer's next probe sees it.
	t.markWatched(ctx, []string{k.watch})
	sub := &streamSub{last: start, ch: make(chan string, tailFollowerBuffer), done: make(chan struct{})}
	// The reader and the unmark outlive this call's cancellation on purpose:
	// the reader serves every follower of the group, and the unmark runs
	// when ctx is already done.
	detached := context.WithoutCancel(ctx)
	t.follow(detached, k, sub)
	var once sync.Once
	stop := func() {
		once.Do(func() {
			close(sub.done)
			t.unfollow(detached, k, sub)
		})
	}
	out := make(chan string)
	go func() {
		defer close(out)
		defer stop()
		for {
			select {
			case line := <-sub.ch:
				select {
				case out <- line:
				case <-ctx.Done():
					return
				case <-sub.done:
					return
				}
			case <-ctx.Done():
				return
			case <-sub.done:
				return
			}
		}
	}()
	return out, stop
}

func (t *RedisTailer) follow(ctx context.Context, k tailKeys, sub *streamSub) {
	t.mu.Lock()
	defer t.mu.Unlock()
	g := t.groups[k.group]
	if g == nil {
		g = &tailGroup{follows: map[string]*streamFollow{}}
		t.groups[k.group] = g
	}
	f := g.follows[k.stream]
	if f == nil {
		// watched stays zero: the reader renews the mark on its next pass,
		// which also restores one a concurrent last unfollow just removed.
		f = &streamFollow{keys: k, lastID: sub.last, subs: map[*streamSub]struct{}{}}
		g.follows[k.stream] = f
	} else if streamIDAfter(f.lastID, sub.last) {
		// The reader went past where the newcomer subscribed: read again
		// from there, the others skip what they already have.
		f.lastID = sub.last
	}
	f.subs[sub] = struct{}{}
	if !g.running {
		g.running = true
		go t.read(ctx, k.group)
	}
}

func (t *RedisTailer) unfollow(ctx context.Context, k tailKeys, sub *streamSub) {
	t.mu.Lock()
	last := false
	if g := t.groups[k.group]; g != nil {
		if f := g.follows[k.stream]; f != nil {
			delete(f.subs, sub)
			if len(f.subs) == 0 {
				delete(g.follows, k.stream)
				last = true
			}
		}
	}
	t.mu.Unlock()
	if !last {
		return
	}
	// The last follower here left: drop this replica's entry, so the writer
	// stops publishing at its next probe unless another replica follows.
	// Under marks, so a renewal the reader already decided on lands before
	// this removal, or sees the attempt unfollowed and skips it.
	t.marks.Lock()
	defer t.marks.Unlock()
	if t.following(k) {
		// A new follower arrived meanwhile: its entry stays.
		return
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if err := t.client.ZRem(ctx, k.watch, t.replica).Err(); err != nil {
		slog.Warn("log tail: unmarking an attempt followed", "error", err)
	}
}

// read is one group's reader: one XREAD BLOCK over every stream the group's
// followers watch, from the last id each has read. It ends when the group has
// no follower left. A Redis error is retried from the same ids, so a
// reconnect loses no line still in the stream.
func (t *RedisTailer) read(ctx context.Context, group int) {
	backoff := 100 * time.Millisecond
	for {
		streams, refresh := t.readArgs(group)
		if streams == nil {
			return
		}
		if t.beforeRenew != nil {
			t.beforeRenew()
		}
		t.renewWatched(ctx, refresh)
		res, err := t.reads.XRead(ctx, &redis.XReadArgs{Streams: streams, Block: tailReadBlock, Count: 512}).Result()
		if errors.Is(err, redis.Nil) {
			backoff = 100 * time.Millisecond
			continue
		}
		if errors.Is(err, redis.ErrClosed) {
			t.stopReader(group) // the server is shutting down
			return
		}
		if err != nil {
			slog.Warn("log tail: reading streams; retrying", "error", err)
			time.Sleep(backoff)
			backoff = min(2*backoff, 5*time.Second)
			continue
		}
		backoff = 100 * time.Millisecond
		t.dispatch(group, res)
	}
}

// stopReader marks a group's reader stopped, so a later follower starts one.
func (t *RedisTailer) stopReader(group int) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if g := t.groups[group]; g != nil {
		g.running = false
	}
}

// readArgs returns the XREAD arguments of a group (its stream keys, then
// their last ids) and the watch keys due a refresh, or nil streams when the
// group has no follower, which also stops its reader.
func (t *RedisTailer) readArgs(group int) (streams []string, refresh []tailKeys) {
	t.mu.Lock()
	defer t.mu.Unlock()
	g := t.groups[group]
	if g == nil || len(g.follows) == 0 {
		if g != nil {
			g.running = false
		}
		return nil, nil
	}
	keys := make([]string, 0, 2*len(g.follows))
	ids := make([]string, 0, len(g.follows))
	now := time.Now()
	for _, f := range g.follows {
		keys = append(keys, f.keys.stream)
		ids = append(ids, f.lastID)
		if now.Sub(f.watched) >= tailWatchRefresh {
			f.watched = now
			refresh = append(refresh, f.keys)
		}
	}
	return append(keys, ids...), refresh
}

// renewWatched renews this replica's entry in the watch sets of the given
// attempts the group still follows. The check and the write run under marks,
// so they cannot cross the last unfollow of an attempt: a renewal decided
// before its follower left is dropped instead of bringing the entry back.
func (t *RedisTailer) renewWatched(ctx context.Context, refresh []tailKeys) {
	if len(refresh) == 0 {
		return
	}
	t.marks.Lock()
	defer t.marks.Unlock()
	keys := make([]string, 0, len(refresh))
	for _, k := range refresh {
		if t.following(k) {
			keys = append(keys, k.watch)
		}
	}
	t.markWatched(ctx, keys)
}

// following reports whether this replica still has a follower of the
// attempt.
func (t *RedisTailer) following(k tailKeys) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	g := t.groups[k.group]
	return g != nil && g.follows[k.stream] != nil
}

// markWatched sets this replica's entry in the given watch sets to expire a
// TTL from now, drops entries already expired, and keeps the sets themselves
// from outliving their entries. Keys of one group share its hash tag, so one
// pipeline reaches one node.
func (t *RedisTailer) markWatched(ctx context.Context, keys []string) {
	if len(keys) == 0 {
		return
	}
	now := time.Now()
	pipe := t.client.Pipeline()
	for _, k := range keys {
		pipe.ZAdd(ctx, k, redis.Z{Score: float64(now.Add(tailWatchTTL).UnixMilli()), Member: t.replica})
		pipe.ZRemRangeByScore(ctx, k, "-inf", "("+strconv.FormatInt(now.UnixMilli(), 10))
		pipe.PExpire(ctx, k, tailWatchTTL)
	}
	if _, err := pipe.Exec(ctx); err != nil {
		slog.Warn("log tail: marking attempts followed", "error", err)
	}
}

// dispatch hands the lines read to the followers of each stream, never
// blocking the reader on a slow follower.
func (t *RedisTailer) dispatch(group int, res []redis.XStream) {
	t.mu.Lock()
	defer t.mu.Unlock()
	g := t.groups[group]
	if g == nil {
		return
	}
	for _, s := range res {
		f := g.follows[s.Stream]
		if f == nil || len(s.Messages) == 0 {
			continue
		}
		for _, m := range s.Messages {
			line, ok := m.Values["l"].(string)
			if !ok {
				continue
			}
			for sub := range f.subs {
				if !streamIDAfter(m.ID, sub.last) {
					continue
				}
				sub.last = m.ID
				select {
				case sub.ch <- line:
				default: // a follower this far behind reads the stored log
				}
			}
		}
		f.lastID = s.Messages[len(s.Messages)-1].ID
	}
}

// streamIDAfter reports whether stream id a ("ms-seq") comes after b.
func streamIDAfter(a, b string) bool {
	am, as := splitStreamID(a)
	bm, bs := splitStreamID(b)
	if am != bm {
		return am > bm
	}
	return as > bs
}

// splitStreamID parses a stream id; a malformed part reads as 0, which only
// Redis could hand us and never does.
func splitStreamID(id string) (ms, seq uint64) {
	l, r, _ := strings.Cut(id, "-")
	if v, err := strconv.ParseUint(l, 10, 64); err == nil {
		ms = v
	}
	if v, err := strconv.ParseUint(r, 10, 64); err == nil {
		seq = v
	}
	return ms, seq
}
