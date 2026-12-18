package logs

import (
	"encoding/json"
	"strings"
	"testing"
)

// The runtime writes each Python logging record and the task's error as one
// line: the record separator, then a JSON object (#2754). The server keeps
// its level, logger, source location and error detail instead of storing the
// JSON text as an info or error line.
func TestTaskLineReadsARuntimeEvent(t *testing.T) {
	line := TaskEventMarker + `{"level":"warning","logger":"etl.load","event":"3 rows skipped","filename":"dag.py","lineno":17}`
	ev := TaskLine(line, "stdout", "info")
	if ev.Level != "warning" || ev.Logger != "etl.load" || ev.Message != "3 rows skipped" ||
		ev.Filename != "dag.py" || ev.Lineno != 17 || ev.Stream != "stdout" {
		t.Errorf("event = %+v", ev)
	}
	for in, want := range map[string]string{"critical": "critical", "error": "error", "debug": "debug", "info": "info", "WARNING": "warning", "bogus": "info"} {
		got := TaskLine(TaskEventMarker+`{"level":"`+in+`","event":"x"}`, "stderr", "error").Level
		if got != want {
			t.Errorf("level %q read as %q, want %q", in, got, want)
		}
	}
}

func TestTaskLineKeepsErrorDetail(t *testing.T) {
	detail := `[{"exc_type":"ValueError","exc_value":"boom","exc_notes":[],"syntax_error":null,"is_cause":false,"frames":[{"filename":"dag.py","lineno":9,"name":"load"}]}]`
	ev := TaskLine(TaskEventMarker+`{"level":"error","logger":"task","event":"Task failed with exception","error_detail":`+detail+`}`, "stderr", "error")
	if string(ev.ErrorDetail) != detail {
		t.Errorf("error_detail = %s", ev.ErrorDetail)
	}
	// It survives storage.
	back := DecodeLine(EncodeLine(ev))
	if back.Logger != "task" || string(back.ErrorDetail) != detail || back.Message != ev.Message || back.Level != "error" {
		t.Errorf("round trip = %+v", back)
	}
	// The plain text view shows it as a Python traceback.
	want := "Task failed with exception\nTraceback (most recent call last):\n  File \"dag.py\", line 9, in load\nValueError: boom"
	if got := Text(back); got != want {
		t.Errorf("Text = %q, want %q", got, want)
	}
}

func TestTaskLineLeavesOtherLinesAlone(t *testing.T) {
	// A plain line keeps the level its text or its stream gives it.
	if ev := TaskLine("WARNING something", "stdout", "info"); ev.Level != "warning" || ev.Message != "WARNING something" || ev.Logger != "" {
		t.Errorf("plain line = %+v", ev)
	}
	// A marker followed by text that is not a JSON object stays text.
	bad := TaskEventMarker + "not json"
	if ev := TaskLine(bad, "stdout", "info"); ev.Message != bad || ev.Level != "info" {
		t.Errorf("bad marker line = %+v", ev)
	}
	// An event with no text keeps the whole line, so nothing is lost.
	if ev := TaskLine(TaskEventMarker+`{"level":"info"}`, "stdout", "info"); ev.Message == "" {
		t.Errorf("event with no text lost the line: %+v", ev)
	}
	// error_detail that is not an array is dropped, not stored.
	if ev := TaskLine(TaskEventMarker+`{"level":"error","event":"x","error_detail":"nope"}`, "stderr", "error"); ev.ErrorDetail != "" {
		t.Errorf("bad error_detail kept: %s", ev.ErrorDetail)
	}
	// A plain event encodes as it always did: no new keys.
	enc := EncodeLine(TaskLine("hello", "stdout", "info"))
	var m map[string]any
	if err := json.Unmarshal([]byte(enc), &m); err != nil {
		t.Fatal(err)
	}
	for _, k := range []string{"logger", "filename", "lineno", "error_detail"} {
		if _, ok := m[k]; ok {
			t.Errorf("plain line encodes %q: %s", k, enc)
		}
	}
	if Text(DecodeLine(enc)) != "hello" || strings.Contains(enc, "\x1e") {
		t.Errorf("plain round trip: %s", enc)
	}
}
