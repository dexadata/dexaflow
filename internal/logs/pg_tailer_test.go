package logs

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// fakeExec records what the tailer sends to the main pool.
type fakeExec struct {
	mu     sync.Mutex
	execs  []fakeCall
	err    error
	exists bool
	rowErr error
}

type fakeCall struct {
	sql  string
	args []any
}

func (f *fakeExec) Exec(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.execs = append(f.execs, fakeCall{sql: sql, args: args})
	return pgconn.CommandTag{}, f.err
}

func (f *fakeExec) QueryRow(_ context.Context, _ string, _ ...any) pgx.Row {
	return fakeRow{ok: f.exists, err: f.rowErr}
}

func (f *fakeExec) calls() []fakeCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]fakeCall(nil), f.execs...)
}

type fakeRow struct {
	ok  bool
	err error
}

func (r fakeRow) Scan(dest ...any) error {
	if r.err != nil {
		return r.err
	}
	*dest[0].(*bool) = r.ok
	return nil
}

func decodePayload(t *testing.T, s string) tailPayload {
	t.Helper()
	var p tailPayload
	if err := json.Unmarshal([]byte(s), &p); err != nil {
		t.Fatalf("payload does not decode: %v", err)
	}
	return p
}

func TestPgChannelIsAShortStableIdentifier(t *testing.T) {
	a := pgChannel(Ref{DagID: strings.Repeat("d", 200), RunID: "r", TaskID: "t", TryNumber: 1})
	b := pgChannel(Ref{DagID: strings.Repeat("d", 200), RunID: "r", TaskID: "t", TryNumber: 1})
	c := pgChannel(Ref{DagID: strings.Repeat("d", 200), RunID: "r", TaskID: "t", TryNumber: 2})
	if a != b {
		t.Fatalf("channel not stable: %q vs %q", a, b)
	}
	if a == c {
		t.Fatal("two attempts share a channel")
	}
	if len(a) > 63 || !strings.HasPrefix(a, "dexaflow_tail_") {
		t.Fatalf("channel %q is not a valid short identifier", a)
	}
}

func TestEncodePacksLinesInOrderUnderTheLimit(t *testing.T) {
	tl := NewPostgresTailer(&fakeExec{}, nil)
	lines := make([]string, 0, 500)
	for i := range 500 {
		lines = append(lines, strings.Repeat("x", 100)+string(rune('a'+i%26)))
	}
	payloads, err := tl.encode(lines)
	if err != nil {
		t.Fatal(err)
	}
	if len(payloads) < 2 {
		t.Fatalf("got %d payloads, want the lines split over several", len(payloads))
	}
	var got []string
	var last uint64
	for _, s := range payloads {
		if len(s) > pgNotifyMaxPayload {
			t.Fatalf("payload of %d bytes is over the limit", len(s))
		}
		p := decodePayload(t, s)
		if p.Publisher != tl.replica || p.Fragment != "" {
			t.Fatalf("unexpected payload %+v", p)
		}
		if p.Seq <= last {
			t.Fatalf("sequence %d does not grow past %d", p.Seq, last)
		}
		last = p.Seq
		got = append(got, p.Lines...)
	}
	if strings.Join(got, "\n") != strings.Join(lines, "\n") {
		t.Fatal("lines lost or reordered")
	}
}

func TestEncodeSplitsALongLineIntoFragments(t *testing.T) {
	tl := NewPostgresTailer(&fakeExec{}, nil)
	long := strings.Repeat("é", 3*pgNotifyMaxPayload)
	payloads, err := tl.encode([]string{"before", long, "after"})
	if err != nil {
		t.Fatal(err)
	}
	if len(payloads) < 4 {
		t.Fatalf("got %d payloads, want before, fragments, after", len(payloads))
	}
	if p := decodePayload(t, payloads[0]); len(p.Lines) != 1 || p.Lines[0] != "before" {
		t.Fatalf("first payload %+v", p)
	}
	if p := decodePayload(t, payloads[len(payloads)-1]); len(p.Lines) != 1 || p.Lines[0] != "after" {
		t.Fatalf("last payload %+v", p)
	}
	frags := payloads[1 : len(payloads)-1]
	for i, s := range frags {
		if len(s) > pgNotifyMaxPayload {
			t.Fatalf("fragment of %d bytes is over the limit", len(s))
		}
		p := decodePayload(t, s)
		if p.Fragment == "" || len(p.Lines) != 0 {
			t.Fatalf("fragment %d is %+v", i, p)
		}
		if p.Last != (i == len(frags)-1) {
			t.Fatalf("fragment %d has Last=%v", i, p.Last)
		}
	}
}

func TestDispatchDeliversLinesAndJoinsFragments(t *testing.T) {
	sender := NewPostgresTailer(&fakeExec{}, nil)
	recv := NewPostgresTailer(&fakeExec{}, nil)
	channel := "dexaflow_tail_test"
	ch := make(chan string, 16)
	recv.subs[channel] = map[int]chan string{0: ch}

	long := strings.Repeat("ü", pgNotifyMaxPayload)
	payloads, err := sender.encode([]string{"one", long, "two"})
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range payloads {
		recv.dispatch(channel, p)
	}
	recv.dispatch(channel, "not json")
	recv.dispatch(channel, `{"p":"x","s":1,"f":"zz","e":true}`)
	for _, want := range []string{"one", long, "two"} {
		select {
		case got := <-ch:
			if got != want {
				t.Fatalf("got a line of %d bytes, want %d", len(got), len(want))
			}
		default:
			t.Fatalf("line of %d bytes not delivered", len(want))
		}
	}
	if len(ch) != 0 {
		t.Fatalf("%d unexpected lines", len(ch))
	}
	if len(recv.pending) != 0 {
		t.Fatalf("pending fragments left: %d", len(recv.pending))
	}
}

func TestDispatchBoundsPendingFragments(t *testing.T) {
	tl := NewPostgresTailer(&fakeExec{}, nil)
	for i := range maxPendingLines + 5 {
		tl.dispatch("c", `{"p":"p`+strings.Repeat("x", i)+`","s":1,"f":"6869"}`)
	}
	if len(tl.pending) != maxPendingLines {
		t.Fatalf("pending holds %d lines, want the bound %d", len(tl.pending), maxPendingLines)
	}
	// A whole payload from a publisher drops what it left unfinished.
	tl.dispatch("c", `{"p":"p","s":2,"l":["x"]}`)
	if _, ok := tl.pending["c/p"]; ok {
		t.Fatal("unfinished line kept after a whole payload")
	}
	// A line over the byte bound is dropped.
	tl.pending["c/big"] = make([]byte, maxPendingBytes)
	tl.dispatch("c", `{"p":"big","s":3,"f":"6869"}`)
	if _, ok := tl.pending["c/big"]; ok {
		t.Fatal("line over the byte bound kept")
	}
}

func TestPublishBatchSendsThePayloadsInOneStatement(t *testing.T) {
	db := &fakeExec{}
	tl := NewPostgresTailer(db, nil)
	ref := Ref{DagID: "d", RunID: "r", TaskID: "t", TryNumber: 1}
	if err := tl.PublishBatch(context.Background(), ref, nil); err != nil {
		t.Fatal(err)
	}
	if len(db.calls()) != 0 {
		t.Fatal("an empty batch reached the database")
	}
	if err := tl.Publish(context.Background(), ref, "hello"); err != nil {
		t.Fatal(err)
	}
	calls := db.calls()
	if len(calls) != 1 || calls[0].args[0] != pgChannel(ref) {
		t.Fatalf("calls %+v", calls)
	}
	db.err = errors.New("boom")
	if err := tl.Publish(context.Background(), ref, "hello"); err == nil {
		t.Fatal("a failed NOTIFY was not reported")
	}
}

func TestHasSubscribersReadsTheFollowerRows(t *testing.T) {
	db := &fakeExec{exists: true}
	tl := NewPostgresTailer(db, nil)
	ref := Ref{DagID: "d", RunID: "r", TaskID: "t", TryNumber: 1}
	ok, err := tl.HasSubscribers(context.Background(), ref)
	if err != nil || !ok {
		t.Fatalf("got %v, %v", ok, err)
	}
	db.rowErr = errors.New("boom")
	if _, err := tl.HasSubscribers(context.Background(), ref); err == nil {
		t.Fatal("a failed probe was not reported")
	}
}

func TestSubscribeRegistersAndRemovesTheFollower(t *testing.T) {
	db := &fakeExec{}
	tl := NewPostgresTailer(db, nil)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	// Stand in for the listening connection: answer each wake.
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case <-tl.wake:
				tl.answerWaiters(nil)
			}
		}
	}()
	ref := Ref{DagID: "d", RunID: "r", TaskID: "t", TryNumber: 1}
	lines, stop := tl.Subscribe(ctx, ref)
	_, stop2 := tl.Subscribe(ctx, ref)
	if got := tl.channels(); len(got) != 1 || got[0] != pgChannel(ref) {
		t.Fatalf("channels %v", got)
	}
	tl.dispatch(pgChannel(ref), `{"p":"x","s":1,"l":["a"]}`)
	if got := <-lines; got != "a" {
		t.Fatalf("got %q", got)
	}
	stop()
	stop() // a second cancel does nothing
	if _, open := <-lines; open {
		t.Fatal("channel left open after cancel")
	}
	if n := countSQL(db.calls(), "DELETE FROM log_tail_followers WHERE channel"); n != 0 {
		t.Fatalf("follower row removed while another follower remains (%d)", n)
	}
	stop2()
	if n := countSQL(db.calls(), "INSERT INTO log_tail_followers"); n != 1 {
		t.Fatalf("follower row registered %d times, want once", n)
	}
	if n := countSQL(db.calls(), "DELETE FROM log_tail_followers WHERE channel"); n != 1 {
		t.Fatalf("follower row removed %d times, want once", n)
	}
	if len(tl.channels()) != 0 {
		t.Fatal("channel still followed")
	}
}

func TestSubscribeSurvivesAListenerThatDoesNotAnswer(t *testing.T) {
	db := &fakeExec{err: errors.New("down")}
	tl := NewPostgresTailer(db, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	lines, stop := tl.Subscribe(ctx, Ref{DagID: "d", RunID: "r", TaskID: "t", TryNumber: 1})
	defer stop()
	<-ctx.Done()
	select {
	case _, open := <-lines:
		if open {
			t.Fatal("unexpected line")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("channel not closed when ctx ended")
	}
}

func countSQL(calls []fakeCall, prefix string) int {
	n := 0
	for _, c := range calls {
		if strings.HasPrefix(strings.TrimSpace(c.sql), prefix) {
			n++
		}
	}
	return n
}
