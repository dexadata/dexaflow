package agentrpc

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/dexadata/dexaflow/internal/logs"
)

// Reasons a LogLimitMeter is told about.
const (
	// LogLimitSize is an attempt cut at logs.max_bytes_per_attempt.
	LogLimitSize = "size"
	// LogLimitRate is a run of lines dropped over logs.max_bytes_per_second.
	LogLimitRate = "rate"
)

// LogLimitMeter records what the log limits cut (observability.Metrics
// implements it). Optional.
type LogLimitMeter interface {
	// RecordTaskLogLimited counts one cut of reason (LogLimitSize, once per
	// attempt, or LogLimitRate, once per run of dropped lines) and the bytes
	// it dropped.
	RecordTaskLogLimited(reason string, droppedBytes int64)
}

// LogLimits bounds what one log stream stores (#3076). The log of every
// attempt goes through the control plane, so without a bound a task that
// prints in a loop fills the gRPC stream, the control plane's disk and the
// bucket for every tenant. Zero turns a limit off.
type LogLimits struct {
	// MaxBytesPerAttempt is the most encoded bytes one stream stores. The line
	// that would cross it is replaced by a marker, and nothing after it is
	// stored or published. A stream the agent resumes after the control plane
	// restarted counts again from zero.
	MaxBytesPerAttempt int64
	// BytesPerSecond is the rate a stream may store at, as a token bucket that
	// holds two seconds of it. A line over the rate is dropped, never queued,
	// so the task and the other streams never wait on it; the next line stored
	// is preceded by a marker that counts what was dropped.
	BytesPerSecond int64
	// Meter, when set, counts every cut.
	Meter LogLimitMeter
}

// logLimiter applies LogLimits to one stream. Lines arrive one at a time on
// the stream's goroutine, so it holds no lock.
type logLimiter struct {
	limits LogLimits
	now    func() time.Time

	written   int64
	truncated bool
	// cutBytes is what the size cut dropped, counted once when the stream
	// closes.
	cutBytes int64

	tokens       float64
	last         time.Time
	droppedLines int64
	droppedBytes int64

	// admitted says whether the line the writer last saw was stored, so the
	// publish wrapper publishes exactly what is stored.
	admitted bool
}

func newLogLimiter(limits LogLimits, now func() time.Time) *logLimiter {
	return &logLimiter{limits: limits, now: now, tokens: float64(2 * limits.BytesPerSecond)}
}

// off reports whether the limiter bounds nothing.
func (l *logLimiter) off() bool {
	return l.limits.MaxBytesPerAttempt <= 0 && l.limits.BytesPerSecond <= 0
}

// wrap returns the writer and the publish function a stream uses in place of
// w and publish. With no limit set they are returned unchanged.
func (l *logLimiter) wrap(w logs.LogWriter, publish func(string)) (out logs.LogWriter, pub func(string)) {
	if l.off() {
		return w, publish
	}
	lw := &limitedWriter{inner: w, lim: l, publish: publish}
	return lw, func(line string) {
		if l.admitted {
			publish(line)
		}
	}
}

// refill adds the tokens earned since the last line.
func (l *logLimiter) refill() {
	now := l.now()
	if !l.last.IsZero() {
		l.tokens += now.Sub(l.last).Seconds() * float64(l.limits.BytesPerSecond)
		if capacity := float64(2 * l.limits.BytesPerSecond); l.tokens > capacity {
			l.tokens = capacity
		}
	}
	l.last = now
}

// decision is what the limiter does with one line.
type decision struct {
	markers []string // marker messages to store before the line
	store   bool
}

// admit decides about a line of n encoded bytes.
func (l *logLimiter) admit(n int) decision {
	var d decision
	size := int64(n)
	if l.truncated {
		l.cutBytes += size
		return d
	}
	if l.limits.BytesPerSecond > 0 {
		l.refill()
		if l.tokens < float64(size) {
			l.droppedLines++
			l.droppedBytes += size
			return d
		}
		if l.droppedLines > 0 {
			d.markers = append(d.markers, fmt.Sprintf(
				"[dexaflow] %d lines (%d bytes) of this task's output were dropped: it wrote faster than logs.max_bytes_per_second (%d bytes per second)",
				l.droppedLines, l.droppedBytes, l.limits.BytesPerSecond))
			l.meter(LogLimitRate, l.droppedBytes)
			l.droppedLines, l.droppedBytes = 0, 0
		}
		l.tokens -= float64(size)
	}
	if limit := l.limits.MaxBytesPerAttempt; limit > 0 && l.written+size > limit {
		l.truncated = true
		d.markers = append(d.markers, fmt.Sprintf(
			"[dexaflow] this attempt's log was truncated after %d bytes (logs.max_bytes_per_attempt is %d); the rest of its output is not stored",
			l.written, limit))
		l.cutBytes += size
		return d
	}
	l.written += size
	d.store = true
	return d
}

// close counts what is still pending when the stream ends: the size cut, and
// lines dropped over the rate that no later line reported.
func (l *logLimiter) close() {
	if l.truncated {
		l.meter(LogLimitSize, l.cutBytes)
	}
	if l.droppedLines > 0 {
		l.meter(LogLimitRate, l.droppedBytes)
		l.droppedLines, l.droppedBytes = 0, 0
	}
}

func (l *logLimiter) meter(reason string, n int64) {
	if l.limits.Meter != nil {
		l.limits.Meter.RecordTaskLogLimited(reason, n)
	}
}

// limitedWriter is the LogWriter of a limited stream. It stores and
// publishes the markers itself; the line's own publish goes through the
// wrapper wrap returns, which reads admitted.
type limitedWriter struct {
	inner   logs.LogWriter
	lim     *logLimiter
	publish func(string)
}

// WriteLine applies the limits to one encoded line.
func (w *limitedWriter) WriteLine(line string) error {
	d := w.lim.admit(len(line))
	for _, m := range d.markers {
		ev := logs.Event{Time: w.lim.now().UTC(), Level: "warning", Stream: "stderr", Message: m}
		encoded := logs.EncodeLine(ev)
		if err := w.store(encoded, ev); err != nil {
			return err
		}
		w.publish(encoded)
	}
	w.lim.admitted = d.store
	if !d.store {
		return nil
	}
	return w.store(line, logs.Event{})
}

// WriteEvent applies the limits to an event, encoded as the sink stores it.
func (w *limitedWriter) WriteEvent(ev logs.Event) error {
	return w.WriteLine(logs.EncodeLine(ev))
}

// store writes one encoded line to the inner writer, as a line when it takes
// one, else as the event (decoded back when only the line is at hand).
func (w *limitedWriter) store(line string, ev logs.Event) error {
	if lw, ok := w.inner.(logs.LineWriter); ok {
		return lw.WriteLine(line)
	}
	if ev.Message == "" && ev.Time.IsZero() {
		if err := json.Unmarshal([]byte(line), &ev); err != nil {
			return fmt.Errorf("decoding a log line for an event sink: %w", err)
		}
	}
	return w.inner.WriteEvent(ev)
}

// Close counts what the limits cut and closes the inner writer.
func (w *limitedWriter) Close() error {
	w.lim.close()
	return w.inner.Close()
}
