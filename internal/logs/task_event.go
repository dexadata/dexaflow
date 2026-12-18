package logs

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
)

// TaskEventMarker starts a line the task runtime wrote as a structured event
// (#2754): the ASCII record separator, then one JSON object with the keys of
// an Airflow structured log record (level, logger, event, filename, lineno,
// error_detail). The runtime writes it only when the agent asks for it, so a
// person reading a raw task stream never sees it.
const TaskEventMarker = "\x1e"

// taskEvent is the JSON object after TaskEventMarker.
type taskEvent struct {
	Level       string          `json:"level"`
	Logger      string          `json:"logger"`
	Event       string          `json:"event"`
	Filename    string          `json:"filename"`
	Lineno      int             `json:"lineno"`
	ErrorDetail json.RawMessage `json:"error_detail"`
}

// TaskLine turns one line a task wrote on stream into the Event the log stores.
// A runtime event (TaskEventMarker, then JSON) keeps its own level, logger,
// source location and error detail; any other line keeps its text, with the
// level its text names or, failing that, fallback, the level of its stream.
func TaskLine(msg, stream, fallback string) Event {
	if ev, ok := decodeTaskEvent(msg, stream); ok {
		return ev
	}
	return Event{Level: RefineLevel(msg, fallback), Stream: stream, Message: msg}
}

// decodeTaskEvent reads a runtime event line, reporting false for a line that
// is not one, or whose JSON does not hold an event, so it is kept as text.
func decodeTaskEvent(msg, stream string) (Event, bool) {
	body, ok := strings.CutPrefix(msg, TaskEventMarker)
	if !ok || !strings.HasPrefix(body, "{") {
		return Event{}, false
	}
	var te taskEvent
	if err := json.Unmarshal([]byte(body), &te); err != nil || te.Event == "" {
		return Event{}, false
	}
	ev := Event{
		Level:    taskEventLevel(te.Level),
		Stream:   stream,
		Message:  te.Event,
		Logger:   te.Logger,
		Filename: te.Filename,
		Lineno:   te.Lineno,
	}
	if d := bytes.TrimSpace(te.ErrorDetail); len(d) > 0 && d[0] == '[' {
		ev.ErrorDetail = RawJSON(d)
	}
	return ev, true
}

// taskEventLevel maps a Python logging level name onto the level names the
// UI's log viewer colors by; an unknown name reads as info.
func taskEventLevel(name string) string {
	switch l := strings.ToLower(name); l {
	case "debug", "info", "warning", "error", "critical":
		return l
	case "warn":
		return "warning"
	case "fatal":
		return "critical"
	default:
		return "info"
	}
}

// errorDetail is one exception of an Event's ErrorDetail.
type errorDetail struct {
	ExcType  string `json:"exc_type"`
	ExcValue string `json:"exc_value"`
	IsCause  bool   `json:"is_cause"`
	Frames   []struct {
		Filename string `json:"filename"`
		Lineno   int    `json:"lineno"`
		Name     string `json:"name"`
	} `json:"frames"`
}

// Text is an Event as plain text: its message, then, when it carries error
// detail, each exception as a Python traceback. The plain-text log view and
// its live tail print it.
func Text(ev Event) string {
	if len(ev.ErrorDetail) == 0 {
		return ev.Message
	}
	var details []errorDetail
	if err := json.Unmarshal([]byte(ev.ErrorDetail), &details); err != nil {
		return ev.Message
	}
	var b strings.Builder
	b.WriteString(ev.Message)
	for i, d := range details {
		if i > 0 && d.IsCause {
			b.WriteString("\n\nThe above exception was the direct cause of the following exception:\n")
		}
		b.WriteString("\nTraceback (most recent call last):")
		for _, f := range d.Frames {
			fmt.Fprintf(&b, "\n  File %q, line %d, in %s", f.Filename, f.Lineno, f.Name)
		}
		fmt.Fprintf(&b, "\n%s: %s", d.ExcType, d.ExcValue)
	}
	return b.String()
}
