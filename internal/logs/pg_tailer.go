package logs

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Bounds of the Postgres live tail.
const (
	// pgNotifyMaxPayload is the most bytes one NOTIFY payload carries here,
	// under the server's 8,000 byte limit.
	pgNotifyMaxPayload = 7800
	// pgTailerBuffer is the per-subscriber buffer. One goroutine receives
	// every notification of the replica, so a send that would block drops
	// the line instead, as the in-process tailer does.
	pgTailerBuffer = 1024
	// followerTTL is how long a follower row counts after its last refresh;
	// followerRefresh is how often a replica refreshes its rows.
	followerTTL     = 30 * time.Second
	followerRefresh = 10 * time.Second
	// listenTimeout bounds how long Subscribe waits for its LISTEN.
	listenTimeout = 5 * time.Second
	// pgTailerReconnect is the wait before the listening connection is
	// opened again after it failed.
	pgTailerReconnect = time.Second
	// maxPendingLines and maxPendingBytes bound the long lines being joined
	// from fragments, per replica.
	maxPendingLines = 64
	maxPendingBytes = 8 << 20
)

// listenPingEvery is how long the listening connection waits for a
// notification before it checks, with a query bounded by listenTimeout, that
// the database still answers: a connection that died without a TCP reset
// would otherwise wait forever while the follower rows, kept alive through
// the main pool, keep publishers sending. A var so tests can shorten it.
var listenPingEvery = 30 * time.Second

// pgExecer is the part of the main pool the tailer publishes and probes
// through.
type pgExecer interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// PostgresTailer fans task log lines out over Postgres LISTEN/NOTIFY, so a
// Cluster install without Redis streams a live log to a follower on any API
// replica (ADR 0117, #2733).
//
// Each replica holds one dedicated listening connection, from a pool of its
// own that never goes through a transaction-mode pooler (like the leader
// election connection), and LISTENs on one channel per followed attempt.
// Lines are published in batches split under the NOTIFY payload limit; a line
// longer than one payload travels in fragments that the receiver joins.
// Publishing is meant for logs.tail.publish on_demand only: each NOTIFY takes
// the server's commit lock, so the probe (HasSubscribers) reads the
// log_tail_followers table every replica keeps for the attempts it follows.
type PostgresTailer struct {
	db      pgExecer
	listen  *pgxpool.Pool
	replica string
	seq     atomic.Uint64

	mu   sync.Mutex
	subs map[string]map[int]chan string
	next int

	// rowMu orders the writes of this replica's follower rows, so a row a
	// new follower registered is never deleted by the cancel of the
	// previous one.
	rowMu sync.Mutex

	// waitMu guards waiters, the Subscribe calls waiting for the listening
	// connection to LISTEN on what is followed; wake asks it to reconcile.
	waitMu  sync.Mutex
	waiters []chan error
	wake    chan struct{}

	// pending joins the fragments of a long line, by channel and publisher.
	// Only the listener goroutine touches it.
	pending map[string][]byte
}

// tailPayload is one NOTIFY payload: the publisher, a sequence number that
// keeps two equal payloads of one transaction apart (Postgres folds them into
// one), and either whole lines or one fragment of a line.
type tailPayload struct {
	Publisher string   `json:"p"`
	Seq       uint64   `json:"s"`
	Lines     []string `json:"l,omitempty"`
	Fragment  string   `json:"f,omitempty"`
	Last      bool     `json:"e,omitempty"`
}

// NewPostgresTailer builds the tailer over db, the main pool, and listen, a
// pool of one connection the tailer holds for LISTEN. Start runs it.
func NewPostgresTailer(db pgExecer, listen *pgxpool.Pool) *PostgresTailer {
	var id [8]byte
	_, _ = rand.Read(id[:]) //nolint:errcheck // crypto/rand.Read never fails on the supported platforms
	return &PostgresTailer{
		db:      db,
		listen:  listen,
		replica: hex.EncodeToString(id[:]),
		subs:    make(map[string]map[int]chan string),
		wake:    make(chan struct{}, 1),
		pending: make(map[string][]byte),
	}
}

// pgChannel is the NOTIFY channel of an attempt: a hash of its tail channel,
// since a Postgres identifier is at most 63 bytes.
func pgChannel(ref Ref) string {
	sum := sha256.Sum256([]byte(tailChannel(ref)))
	return "dexaflow_tail_" + hex.EncodeToString(sum[:16])
}

// Start runs the listening connection and the follower refresh until ctx
// ends.
func (t *PostgresTailer) Start(ctx context.Context) {
	go t.runListener(ctx)
	go t.runRefresh(ctx)
}

// Publish sends one log line to the attempt's channel.
func (t *PostgresTailer) Publish(ctx context.Context, ref Ref, line string) error {
	return t.PublishBatch(ctx, ref, []string{line})
}

// PublishBatch sends lines to the attempt's channel in order, in one
// statement: as few payloads as fit them under the NOTIFY limit.
func (t *PostgresTailer) PublishBatch(ctx context.Context, ref Ref, lines []string) error {
	if len(lines) == 0 {
		return nil
	}
	payloads, err := t.encode(lines)
	if err != nil {
		return fmt.Errorf("encoding log tail lines: %w", err)
	}
	// The ordered subquery makes pg_notify run in the payloads' order, which
	// is the order the listeners receive them in.
	if _, err := t.db.Exec(ctx,
		`SELECT pg_notify($1, p) FROM (SELECT p FROM unnest($2::text[]) WITH ORDINALITY AS u(p, i) ORDER BY i) s`,
		pgChannel(ref), payloads); err != nil {
		return fmt.Errorf("publishing %d log tail lines: %w", len(lines), err)
	}
	return nil
}

// encode packs lines into payloads of at most pgNotifyMaxPayload bytes, in
// order, splitting a line too long for one payload into fragments.
func (t *PostgresTailer) encode(lines []string) ([]string, error) {
	var out []string
	cur := tailPayload{Publisher: t.replica}
	size := 0
	flush := func() error {
		if len(cur.Lines) == 0 {
			return nil
		}
		cur.Seq = t.seq.Add(1)
		b, err := json.Marshal(cur)
		if err != nil {
			return err
		}
		out = append(out, string(b))
		cur.Lines, size = nil, 0
		return nil
	}
	// overhead is the encoded size of a payload with no lines, with room for
	// the largest sequence number.
	overhead := len(`{"p":"`+t.replica+`","s":18446744073709551615,"l":[]}`) + 1
	for _, line := range lines {
		enc, err := json.Marshal(line)
		if err != nil {
			return nil, err
		}
		if overhead+len(enc) > pgNotifyMaxPayload {
			if err := flush(); err != nil {
				return nil, err
			}
			frags, err := t.fragments(line)
			if err != nil {
				return nil, err
			}
			out = append(out, frags...)
			continue
		}
		if overhead+size+len(enc)+1 > pgNotifyMaxPayload {
			if err := flush(); err != nil {
				return nil, err
			}
		}
		cur.Lines = append(cur.Lines, line)
		size += len(enc) + 1
	}
	if err := flush(); err != nil {
		return nil, err
	}
	return out, nil
}

// fragments splits one long line into fragment payloads, each under the
// limit once encoded. The pieces are cut on byte boundaries, which may fall
// inside a UTF-8 sequence, so each travels hex encoded (two bytes a byte) and
// the receiver joins them back in order.
func (t *PostgresTailer) fragments(line string) ([]string, error) {
	room := (pgNotifyMaxPayload - 128) / 2
	var out []string
	for start := 0; start < len(line); start += room {
		end := min(start+room, len(line))
		b, err := json.Marshal(tailPayload{Publisher: t.replica, Seq: t.seq.Add(1), Fragment: hex.EncodeToString([]byte(line[start:end])), Last: end == len(line)})
		if err != nil {
			return nil, err
		}
		out = append(out, string(b))
	}
	return out, nil
}

// HasSubscribers reports whether any replica follows the attempt: a
// follower row of its channel that has not expired.
func (t *PostgresTailer) HasSubscribers(ctx context.Context, ref Ref) (bool, error) {
	var ok bool
	if err := t.db.QueryRow(ctx,
		`SELECT EXISTS (SELECT 1 FROM log_tail_followers WHERE channel = $1 AND expires_at > now())`,
		pgChannel(ref)).Scan(&ok); err != nil {
		return false, fmt.Errorf("counting log tail subscribers: %w", err)
	}
	return ok, nil
}

// Subscribe returns a channel of live log lines for the attempt and a cancel
// function. The first local follower of an attempt LISTENs on its channel and
// registers the replica as a follower, in that order, so a publisher that
// finds the follower row is heard. The channel closes on cancel or when ctx
// is done.
func (t *PostgresTailer) Subscribe(ctx context.Context, ref Ref) (lines <-chan string, cancel func()) {
	channel := pgChannel(ref)
	ch := make(chan string, pgTailerBuffer)
	t.mu.Lock()
	id := t.next
	t.next++
	first := len(t.subs[channel]) == 0
	if first {
		t.subs[channel] = make(map[int]chan string)
	}
	t.subs[channel][id] = ch
	t.mu.Unlock()

	if first {
		if err := t.awaitListen(ctx); err != nil {
			slog.Warn("live log tail: LISTEN failed; the follower sees lines once the listener reconnects", "error", err)
		}
		t.rowMu.Lock()
		err := t.follow(ctx, []string{channel})
		t.rowMu.Unlock()
		if err != nil {
			slog.Warn("live log tail: registering the follower failed; lines are published from the next refresh", "error", err)
		}
	}

	var once sync.Once
	cancelFn := func() {
		once.Do(func() {
			t.mu.Lock()
			delete(t.subs[channel], id)
			last := len(t.subs[channel]) == 0
			if last {
				delete(t.subs, channel)
			}
			close(ch)
			t.mu.Unlock()
			if last {
				t.signal()
				t.unfollow(context.WithoutCancel(ctx), channel)
			}
		})
	}
	stop := context.AfterFunc(ctx, cancelFn)
	return ch, func() {
		stop()
		cancelFn()
	}
}

// unfollow deletes the replica's follower row of channel unless a follower
// arrived meanwhile; rowMu keeps it from racing that follower's upsert.
func (t *PostgresTailer) unfollow(ctx context.Context, channel string) {
	t.rowMu.Lock()
	defer t.rowMu.Unlock()
	t.mu.Lock()
	followed := len(t.subs[channel]) > 0
	t.mu.Unlock()
	if followed {
		return
	}
	uctx, done := context.WithTimeout(ctx, listenTimeout)
	defer done()
	if _, err := t.db.Exec(uctx, `DELETE FROM log_tail_followers WHERE channel = $1 AND replica = $2`, channel, t.replica); err != nil {
		slog.Debug("live log tail: removing the follower row failed; it expires on its own", "error", err)
	}
}

// awaitListen wakes the listening connection and waits, at most
// listenTimeout, until it LISTENs on every followed channel.
func (t *PostgresTailer) awaitListen(ctx context.Context) error {
	done := make(chan error, 1)
	t.waitMu.Lock()
	t.waiters = append(t.waiters, done)
	t.waitMu.Unlock()
	t.signal()
	timer := time.NewTimer(listenTimeout)
	defer timer.Stop()
	select {
	case err := <-done:
		return err
	case <-timer.C:
		return errors.New("timed out waiting for the listening connection")
	case <-ctx.Done():
		return ctx.Err()
	}
}

// signal wakes the listening connection to reconcile what it listens on.
func (t *PostgresTailer) signal() {
	select {
	case t.wake <- struct{}{}:
	default:
	}
}

// answerWaiters hands err to every Subscribe waiting for a reconcile.
func (t *PostgresTailer) answerWaiters(err error) {
	t.waitMu.Lock()
	ws := t.waiters
	t.waiters = nil
	t.waitMu.Unlock()
	for _, w := range ws {
		w <- err
	}
}

// follow upserts the replica's follower rows of channels.
func (t *PostgresTailer) follow(ctx context.Context, channels []string) error {
	if len(channels) == 0 {
		return nil
	}
	_, err := t.db.Exec(ctx,
		`INSERT INTO log_tail_followers (channel, replica, expires_at)
		 SELECT c, $2, now() + make_interval(secs => $3::float8) FROM unnest($1::text[]) AS c
		 ON CONFLICT (channel, replica) DO UPDATE SET expires_at = EXCLUDED.expires_at`,
		channels, t.replica, followerTTL.Seconds())
	if err != nil {
		return fmt.Errorf("registering log tail followers: %w", err)
	}
	return nil
}

// channels lists the channels this replica follows.
func (t *PostgresTailer) channels() []string {
	t.mu.Lock()
	defer t.mu.Unlock()
	out := make([]string, 0, len(t.subs))
	for c := range t.subs {
		out = append(out, c)
	}
	return out
}

// runRefresh keeps the replica's follower rows alive and removes the rows
// of replicas that stopped refreshing.
func (t *PostgresTailer) runRefresh(ctx context.Context) {
	tick := time.NewTicker(followerRefresh)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			t.rowMu.Lock()
			err := t.follow(ctx, t.channels())
			t.rowMu.Unlock()
			if err != nil {
				slog.Warn("live log tail: refreshing followers failed", "error", err)
			}
			if _, err := t.db.Exec(ctx, `DELETE FROM log_tail_followers WHERE expires_at <= now()`); err != nil {
				slog.Debug("live log tail: sweeping expired followers failed", "error", err)
			}
		}
	}
}

// runListener holds the listening connection until ctx ends, opening it
// again after a failure and LISTENing again on every followed channel.
func (t *PostgresTailer) runListener(ctx context.Context) {
	for ctx.Err() == nil {
		err := t.serve(ctx)
		if ctx.Err() != nil {
			return
		}
		slog.Warn("live log tail: the listening connection failed; reconnecting", "error", err)
		select {
		case <-ctx.Done():
			return
		case <-time.After(pgTailerReconnect):
		}
	}
}

// serve runs one listening connection: it LISTENs on what is followed and
// UNLISTENs from what no longer is, waits for notifications until woken to
// reconcile again, checks the connection when nothing arrived for
// listenPingEvery, and returns when the connection fails.
func (t *PostgresTailer) serve(ctx context.Context) error {
	pc, err := t.listen.Acquire(ctx)
	if err != nil {
		t.answerWaiters(err)
		return fmt.Errorf("acquiring the listening connection: %w", err)
	}
	conn := pc.Conn()
	defer func() {
		// A connection that failed, or that was left listening, is not given
		// back for reuse.
		_ = conn.Close(context.WithoutCancel(ctx)) //nolint:errcheck // closing a broken connection
		pc.Release()
	}()
	listening := make(map[string]bool)
	needSync := true
	for {
		if needSync {
			err := t.reconcile(ctx, conn, listening)
			t.answerWaiters(err)
			if err != nil {
				return err
			}
		}
		n, woke, timedOut, err := t.wait(ctx, conn)
		needSync = woke
		if err == nil {
			t.dispatch(n.Channel, n.Payload)
			continue
		}
		if ctx.Err() != nil || conn.IsClosed() {
			return fmt.Errorf("waiting for notifications: %w", err)
		}
		if woke {
			continue
		}
		if !timedOut {
			return fmt.Errorf("waiting for notifications: %w", err)
		}
		pctx, done := context.WithTimeout(ctx, listenTimeout)
		_, perr := conn.Exec(pctx, "SELECT 1")
		done()
		if perr != nil {
			return fmt.Errorf("checking the listening connection: %w", perr)
		}
	}
}

// wait waits for one notification, at most listenPingEvery. It reports
// whether a wake arrived meanwhile (the caller reconciles before it waits
// again) and whether the wait timed out.
func (t *PostgresTailer) wait(ctx context.Context, conn *pgx.Conn) (n *pgconn.Notification, woke, timedOut bool, err error) {
	wctx, stop := context.WithTimeout(ctx, listenPingEvery)
	var wakeSeen atomic.Bool
	exited := make(chan struct{})
	go func() {
		defer close(exited)
		select {
		case <-t.wake:
			wakeSeen.Store(true)
			stop()
		case <-wctx.Done():
		}
	}()
	n, err = conn.WaitForNotification(wctx)
	timedOut = errors.Is(wctx.Err(), context.DeadlineExceeded)
	stop()
	<-exited
	return n, wakeSeen.Load(), timedOut, err
}

// reconcile makes the connection listen on exactly the followed channels.
func (t *PostgresTailer) reconcile(ctx context.Context, conn *pgx.Conn, listening map[string]bool) error {
	want := make(map[string]bool)
	for _, c := range t.channels() {
		want[c] = true
		if !listening[c] {
			if _, err := conn.Exec(ctx, "LISTEN "+pgx.Identifier{c}.Sanitize()); err != nil {
				return fmt.Errorf("listening on %s: %w", c, err)
			}
			listening[c] = true
		}
	}
	for c := range listening {
		if !want[c] {
			if _, err := conn.Exec(ctx, "UNLISTEN "+pgx.Identifier{c}.Sanitize()); err != nil {
				return fmt.Errorf("unlistening from %s: %w", c, err)
			}
			delete(listening, c)
		}
	}
	return nil
}

// dispatch decodes one payload and hands its lines to the local followers of
// channel. Only the listener goroutine calls it.
func (t *PostgresTailer) dispatch(channel, payload string) {
	var p tailPayload
	if err := json.Unmarshal([]byte(payload), &p); err != nil {
		slog.Debug("live log tail: dropping a payload that does not decode", "error", err)
		return
	}
	lines := p.Lines
	key := channel + "/" + p.Publisher
	if p.Fragment == "" {
		// A whole payload from a publisher ends any line it left unfinished.
		delete(t.pending, key)
	} else {
		piece, err := hex.DecodeString(p.Fragment)
		if err != nil {
			return
		}
		if _, ok := t.pending[key]; !ok && len(t.pending) >= maxPendingLines {
			return
		}
		if len(t.pending[key])+len(piece) > maxPendingBytes {
			delete(t.pending, key)
			return
		}
		t.pending[key] = append(t.pending[key], piece...)
		if !p.Last {
			return
		}
		lines = []string{string(t.pending[key])}
		delete(t.pending, key)
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, ch := range t.subs[channel] {
		for _, line := range lines {
			select {
			case ch <- line:
			default:
			}
		}
	}
}
