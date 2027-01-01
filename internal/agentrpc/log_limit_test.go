package agentrpc

import (
	"encoding/json"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/logs"
	agentv1 "github.com/dexadata/dexaflow/proto/agent/v1"
	"google.golang.org/grpc/metadata"
)

// limitRecorder is a LogLimitMeter that keeps what it was told.
type limitRecorder struct {
	mu      sync.Mutex
	limited map[string]int
	dropped map[string]int64
}

func (r *limitRecorder) RecordTaskLogLimited(reason string, droppedBytes int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.limited == nil {
		r.limited, r.dropped = map[string]int{}, map[string]int64{}
	}
	r.limited[reason]++
	r.dropped[reason] += droppedBytes
}

// lineCollector is a LogWriter that keeps every stored line.
type lineCollector struct{ lines []string }

func (c *lineCollector) WriteEvent(ev logs.Event) error {
	c.lines = append(c.lines, logs.EncodeLine(ev))
	return nil
}
func (c *lineCollector) WriteLine(line string) error { c.lines = append(c.lines, line); return nil }
func (c *lineCollector) Close() error                { return nil }

func messages(t *testing.T, lines []string) []string {
	t.Helper()
	out := make([]string, 0, len(lines))
	for _, l := range lines {
		var ev logs.Event
		if err := json.Unmarshal([]byte(l), &ev); err != nil {
			t.Fatalf("stored line is not an event: %q: %v", l, err)
		}
		out = append(out, ev.Message)
	}
	return out
}

func feed(t *testing.T, w logs.LogWriter, publish func(string), n int, msg string) {
	t.Helper()
	for i := 0; i < n; i++ {
		line := &agentv1.LogLine{Message: msg, Stream: "stdout"}
		if err := writeLine(w, line, publish, nil); err != nil {
			t.Fatalf("line %d: %v", i, err)
		}
	}
}

// A task that prints without end is cut at the cap: what came before is
// stored whole, one marker line says why the rest is missing, nothing after
// it is stored or published, and the meter counts the cut once with the
// bytes it dropped.
func TestLogLimitTruncatesAnAttemptAtItsCap(t *testing.T) {
	sink := &lineCollector{}
	var published []string
	meter := &limitRecorder{}
	lim := newLogLimiter(LogLimits{MaxBytesPerAttempt: 4096, Meter: meter}, time.Now)
	w, publish := lim.wrap(sink, func(l string) { published = append(published, l) })

	feed(t, w, publish, 1000, strings.Repeat("x", 100))
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	msgs := messages(t, sink.lines)
	if len(msgs) < 2 {
		t.Fatalf("stored %d lines, want the lines under the cap and a marker", len(msgs))
	}
	marker := msgs[len(msgs)-1]
	if !strings.Contains(marker, "logs.max_bytes_per_attempt") {
		t.Fatalf("last stored line = %q, want the truncation marker naming the setting", marker)
	}
	for _, m := range msgs[:len(msgs)-1] {
		if m != strings.Repeat("x", 100) {
			t.Fatalf("a line before the marker was changed: %q", m)
		}
	}
	var stored int
	for _, l := range sink.lines[:len(sink.lines)-1] {
		stored += len(l)
	}
	if stored > 4096 {
		t.Fatalf("stored %d bytes before the marker, cap 4096", stored)
	}
	if len(published) != len(sink.lines) {
		t.Fatalf("published %d lines, stored %d: the live tail must show what is stored, marker included", len(published), len(sink.lines))
	}
	if meter.limited["size"] != 1 {
		t.Fatalf("size cut counted %d times, want once", meter.limited["size"])
	}
	if meter.dropped["size"] <= 0 {
		t.Fatalf("dropped bytes = %d, want the bytes past the cap", meter.dropped["size"])
	}
}

// Over the rate, lines are dropped rather than queued, so the stream never
// waits; when the bucket refills, one marker counts what was dropped before
// the next line is stored.
func TestLogLimitDropsLinesOverTheRateAndSaysHowMany(t *testing.T) {
	sink := &lineCollector{}
	meter := &limitRecorder{}
	now := time.Unix(1_700_000_000, 0)
	clock := func() time.Time { return now }
	lim := newLogLimiter(LogLimits{BytesPerSecond: 1000, Meter: meter}, clock)
	w, publish := lim.wrap(sink, func(string) {})

	feed(t, w, publish, 100, strings.Repeat("y", 100))
	before := len(sink.lines)
	if before == 0 || before >= 100 {
		t.Fatalf("stored %d of 100 lines in one instant at 1000 B/s, want some but not all", before)
	}
	now = now.Add(2 * time.Second)
	feed(t, w, publish, 1, "after the pause")

	msgs := messages(t, sink.lines)
	if got := msgs[len(msgs)-1]; got != "after the pause" {
		t.Fatalf("last line = %q, want the line written after the refill", got)
	}
	marker := msgs[len(msgs)-2]
	if !strings.Contains(marker, "logs.max_bytes_per_second") || !strings.Contains(marker, " lines ") {
		t.Fatalf("line before it = %q, want the marker with the dropped count and the setting", marker)
	}
	if meter.limited["rate"] != 1 || meter.dropped["rate"] <= 0 {
		t.Fatalf("rate meter = %d times, %d bytes; want one episode with its bytes", meter.limited["rate"], meter.dropped["rate"])
	}
}

// Zero limits change nothing: every line is stored and published.
func TestLogLimitZeroIsOff(t *testing.T) {
	sink := &lineCollector{}
	n := 0
	lim := newLogLimiter(LogLimits{}, time.Now)
	w, publish := lim.wrap(sink, func(string) { n++ })
	feed(t, w, publish, 500, strings.Repeat("z", 1000))
	if len(sink.lines) != 500 || n != 500 {
		t.Fatalf("stored %d, published %d of 500 with no limit", len(sink.lines), n)
	}
}

// A sink that only takes events still gets the lines, and the marker.
func TestLogLimitWritesThroughAnEventOnlySink(t *testing.T) {
	sink := &eventOnly{}
	lim := newLogLimiter(LogLimits{MaxBytesPerAttempt: 300}, time.Now)
	w, publish := lim.wrap(sink, func(string) {})
	feed(t, w, publish, 10, strings.Repeat("e", 100))
	if len(sink.events) < 2 || !strings.Contains(sink.events[len(sink.events)-1].Message, "logs.max_bytes_per_attempt") {
		t.Fatalf("events = %d, last %+v; want the lines and the marker", len(sink.events), sink.events)
	}
}

type eventOnly struct{ events []logs.Event }

func (e *eventOnly) WriteEvent(ev logs.Event) error { e.events = append(e.events, ev); return nil }
func (e *eventOnly) Close() error                   { return nil }

// The limits apply on the real entry point: StreamLogs of a server with
// SetLogLimits stores the lines under the cap, then the marker, and the meter
// counts the cut when the stream ends.
func TestStreamLogsAppliesTheLogLimits(t *testing.T) {
	srv, a := newServer(&fakeStore{})
	sink := &captureSink{}
	srv.SetLogSink(sink)
	meter := &limitRecorder{}
	srv.SetLogLimits(LogLimits{MaxBytesPerAttempt: 2048, Meter: meter})
	token, err := a.IssueAgentToken(testIdentity(), time.Hour)
	if err != nil {
		t.Fatalf("IssueAgentToken: %v", err)
	}
	msgs := make([]*agentv1.LogLine, 200)
	for i := range msgs {
		msgs[i] = &agentv1.LogLine{Message: strings.Repeat("s", 100), Stream: "stdout"}
	}
	stream := &fakeStreamLogsServer{
		ctx:  metadata.NewIncomingContext(t.Context(), metadata.Pairs("authorization", "Bearer "+token)),
		msgs: msgs,
	}
	if err := srv.StreamLogs(stream); err != nil {
		t.Fatalf("StreamLogs: %v", err)
	}
	if n := len(sink.lines); n < 2 || n > 30 {
		t.Fatalf("stored %d lines of 200 with a 2048 byte cap", n)
	}
	if last := sink.lines[len(sink.lines)-1]; !strings.Contains(last, "logs.max_bytes_per_attempt") {
		t.Fatalf("last stored line = %q, want the marker", last)
	}
	if !sink.closed || meter.limited[LogLimitSize] != 1 {
		t.Fatalf("closed=%v size cuts=%d; want the writer closed and the cut counted once", sink.closed, meter.limited[LogLimitSize])
	}
}
