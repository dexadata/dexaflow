package agent

import (
	"os"
	"strings"
)

// maxCallbackErrorBytes bounds what the callback error file adds to a failure
// message: the runtime caps each line, and a task has few callbacks.
const maxCallbackErrorBytes = 2048

// callbackErrors reads the lines the runtime recorded for failing
// on_failure_callbacks (#2565), joined with "; ", or "" when there are none.
// A read error is treated as none: the task's own failure must still be
// reported, and the traceback is in the task log either way.
func (r *Runner) callbackErrors() string {
	if r.CallbackErrorPath == "" {
		return ""
	}
	data, err := os.ReadFile(r.CallbackErrorPath)
	if err != nil {
		return ""
	}
	if len(data) > maxCallbackErrorBytes {
		data = data[:maxCallbackErrorBytes]
	}
	var lines []string
	for _, line := range strings.Split(string(data), "\n") {
		if line = strings.TrimSpace(line); line != "" {
			lines = append(lines, line+" (its alert was not sent)")
		}
	}
	return strings.Join(lines, "; ")
}
