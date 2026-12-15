package logs

import (
	"context"
	"testing"

	"github.com/redis/go-redis/v9"
)

func TestStreamIDAfter(t *testing.T) {
	for _, c := range []struct {
		a, b string
		want bool
	}{
		{"2-0", "1-9", true},
		{"1-10", "1-9", true}, // numeric, not lexical
		{"10-0", "9-0", true},
		{"1-9", "1-9", false},
		{"1-8", "1-9", false},
		{"1-0", "0-0", true},
	} {
		if got := streamIDAfter(c.a, c.b); got != c.want {
			t.Errorf("streamIDAfter(%q, %q) = %v, want %v", c.a, c.b, got, c.want)
		}
	}
}

// TestRedisTailerDispatchHandsEachFollowerOnlyNewerLines: when the reader
// rewinds for a newcomer that subscribed before the reader's last id, the
// followers already there skip what they have and the newcomer gets no line
// from before its own start.
func TestRedisTailerDispatchHandsEachFollowerOnlyNewerLines(t *testing.T) {
	tl := &RedisTailer{}
	k := keysOf(Ref{TenantID: "t", DagID: "d", RunID: "r", TaskID: "x", TryNumber: 1})
	old := &streamSub{last: "5-0", ch: make(chan string, 8), done: make(chan struct{})}
	tl.groups[k.group] = &tailGroup{running: true, follows: map[string]*streamFollow{}}
	tl.groups[k.group].follows[k.stream] = &streamFollow{keys: k, lastID: "5-0", subs: map[*streamSub]struct{}{old: {}}}
	// Newcomer subscribed at 3-0, so the reader goes back to 3-0.
	newcomer := &streamSub{last: "3-0", ch: make(chan string, 8), done: make(chan struct{})}
	tl.follow(context.Background(), k, newcomer) // the group's reader runs already: no goroutine
	if f := tl.groups[k.group].follows[k.stream]; f.lastID != "3-0" {
		t.Fatalf("reader reads from %s after the newcomer joined, want 3-0", f.lastID)
	}
	tl.dispatch(k.group, []redis.XStream{{Stream: k.stream, Messages: []redis.XMessage{
		{ID: "4-0", Values: map[string]any{"l": "four"}},
		{ID: "5-0", Values: map[string]any{"l": "five"}},
		{ID: "6-0", Values: map[string]any{"l": "six"}},
	}}})
	if got := drain(old.ch); len(got) != 1 || got[0] != "six" {
		t.Errorf("follower at 5-0 got %v, want [six]", got)
	}
	if got := drain(newcomer.ch); len(got) != 3 {
		t.Errorf("newcomer at 3-0 got %v, want [four five six]", got)
	}
	if f := tl.groups[k.group].follows[k.stream]; f.lastID != "6-0" {
		t.Errorf("reader resumes from %s, want 6-0", f.lastID)
	}
}

func drain(ch chan string) []string {
	var out []string
	for {
		select {
		case l := <-ch:
			out = append(out, l)
		default:
			return out
		}
	}
}
