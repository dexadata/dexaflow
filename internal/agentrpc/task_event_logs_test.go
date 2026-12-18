package agentrpc

import (
	"io"
	"testing"

	agentv1 "github.com/dexadata/dexaflow/proto/agent/v1"

	"github.com/dexadata/dexaflow/internal/logs"
)

// A line the runtime wrote as a structured event is stored with its own level,
// logger and error detail, not as the JSON text at the stream's level (#2754).
func TestWriteLinesStoresRuntimeEvents(t *testing.T) {
	lines := []*agentv1.LogLine{
		{Stream: "stderr", Level: agentv1.LogLevel_LOG_LEVEL_ERROR,
			Message: logs.TaskEventMarker + `{"level":"warning","logger":"etl","event":"slow source","filename":"dag.py","lineno":4}`},
		{Stream: "stdout", Level: agentv1.LogLevel_LOG_LEVEL_INFO, Message: "plain print"},
	}
	i := 0
	recv := func() (*agentv1.LogLine, error) {
		if i >= len(lines) {
			return nil, io.EOF
		}
		i++
		return lines[i-1], nil
	}
	var published []string
	if err := writeLines(nil, &fakeLogWriter{}, recv, func(l string) { published = append(published, l) }, nil); err != nil {
		t.Fatal(err)
	}
	if len(published) != 2 {
		t.Fatalf("published %d lines", len(published))
	}
	ev := logs.DecodeLine(published[0])
	if ev.Level != "warning" || ev.Logger != "etl" || ev.Message != "slow source" || ev.Lineno != 4 || ev.Stream != "stderr" {
		t.Errorf("runtime event stored as %+v", ev)
	}
	if plain := logs.DecodeLine(published[1]); plain.Message != "plain print" || plain.Level != "info" || plain.Logger != "" {
		t.Errorf("plain line stored as %+v", plain)
	}
}
