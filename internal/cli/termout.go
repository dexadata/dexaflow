package cli

import (
	"fmt"
	"io"
)

// The helpers below write command output meant for a person: progress lines,
// notes, warnings, prompts and reports on the terminal. They drop the write
// error in this one place, because a terminal that cannot take a line leaves
// nothing useful to do with the error, and a warning that cannot be shown must
// not fail the command that printed it. Output a caller depends on, such as a
// file, a JSON document on stdout or a hash, keeps its own error handling and
// does not go through them.

// termf writes formatted output for a person to read; see the note above.
func termf(w io.Writer, format string, a ...any) {
	_, _ = fmt.Fprintf(w, format, a...) //nolint:errcheck // the one place terminal output drops its write error
}

// termln writes a line for a person to read; see the note above.
func termln(w io.Writer, a ...any) {
	_, _ = fmt.Fprintln(w, a...) //nolint:errcheck // the one place terminal output drops its write error
}

// termText writes text for a person to read, as fmt.Fprint does; see the note
// above.
func termText(w io.Writer, a ...any) {
	_, _ = fmt.Fprint(w, a...) //nolint:errcheck // the one place terminal output drops its write error
}
