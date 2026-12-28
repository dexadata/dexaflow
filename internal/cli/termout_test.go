package cli

import (
	"bytes"
	"errors"
	"testing"
)

type brokenTerminal struct{ calls int }

func (f *brokenTerminal) Write([]byte) (int, error) {
	f.calls++
	return 0, errors.New("terminal gone")
}

// TestTermHelpersWriteWhatFmtWrites: each helper writes what its fmt
// counterpart writes, and a writer that fails is still called once and does
// not stop the caller.
func TestTermHelpersWriteWhatFmtWrites(t *testing.T) {
	var b bytes.Buffer
	termf(&b, "%s=%d\n", "a", 1)
	termln(&b, "b", 2)
	termText(&b, "c", "d")
	if got, want := b.String(), "a=1\nb 2\ncd"; got != want {
		t.Errorf("output = %q, want %q", got, want)
	}
	f := &brokenTerminal{}
	termf(f, "x")
	termln(f, "y")
	termText(f, "z")
	if f.calls != 3 {
		t.Errorf("failing writer called %d times, want 3", f.calls)
	}
}
