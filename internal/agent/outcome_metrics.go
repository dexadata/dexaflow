package agent

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"math"
	"os"
	"strconv"

	agentv1 "github.com/dexadata/dexaflow/proto/agent/v1"
)

// The task process contract of ADR 0126 is files and environment variables.
// These two belong to it:
//
//   - attemptEpochEnv is the execution of the try this attempt is (ADR 0051
//     amendment). With the try number it names the attempt, which scopes a
//     stream's staging files (ADR 0127 item 3).
//   - metricsPathEnv is where the process may write what it measured about its
//     own work, as one JSON object (outcomeMetricsKeys). The agent reads it
//     after the process exits and sends it with the attempt's last report.
const (
	attemptEpochEnv = "DEXAFLOW_ATTEMPT_EPOCH"
	metricsPathEnv  = "DEXAFLOW_TASK_METRICS_PATH"
)

// maxMetricsFileBytes bounds the metrics file. Six numbers fit in a few
// hundred bytes; a larger file is not a metrics file and is not read whole.
const maxMetricsFileBytes = 4 << 10

// The keys of the metrics file. Any other key is ignored, so a later engine
// can add one without breaking an older agent.
const (
	keyRowsRead        = "rows_read"
	keyRowsWritten     = "rows_written"
	keyBytesRead       = "bytes_read"
	keyBytesWritten    = "bytes_written"
	keyCPUSeconds      = "cpu_seconds"
	keyPeakMemoryBytes = "peak_memory_bytes"
)

var (
	errMetricsTooLarge = errors.New("the metrics file is larger than its limit")
	// errNoMetrics says the process reported nothing: no file, or an object
	// with no measured field. It is not a fault.
	errNoMetrics = errors.New("the task reported no outcome metrics")
)

// loadOutcomeMetrics reads the metrics the task process wrote for this
// attempt, once the process has exited. Metrics never decide a task's
// outcome: an absent file is nil, and a file that is unreadable or invalid
// is logged and dropped whole, so no half-trusted number is sent.
func (r *Runner) loadOutcomeMetrics() *agentv1.TaskOutcomeMetrics {
	if r.MetricsPath == "" {
		return nil
	}
	m, err := readOutcomeMetrics(r.MetricsPath)
	if errors.Is(err, errNoMetrics) {
		return nil
	}
	if err != nil {
		slog.Warn("ignoring the task's outcome metrics", "path", r.MetricsPath, "error", err)
		return nil
	}
	return m
}

// readOutcomeMetrics reads and validates the metrics file at path. It
// returns errNoMetrics when the file is absent or measured nothing.
func readOutcomeMetrics(path string) (*agentv1.TaskOutcomeMetrics, error) {
	f, err := os.Open(path) //nolint:gosec // an agent-owned per-attempt path
	if errors.Is(err, fs.ErrNotExist) {
		return nil, errNoMetrics
	}
	if err != nil {
		return nil, fmt.Errorf("opening the metrics file: %w", err)
	}
	defer func() { _ = f.Close() }() //nolint:errcheck // read only
	data, err := io.ReadAll(io.LimitReader(f, maxMetricsFileBytes+1))
	if err != nil {
		return nil, fmt.Errorf("reading the metrics file: %w", err)
	}
	if len(data) > maxMetricsFileBytes {
		return nil, errMetricsTooLarge
	}
	return parseOutcomeMetrics(data)
}

// parseOutcomeMetrics decodes one JSON object of metrics. Counts and sizes
// must be whole numbers from 0 to the int64 maximum, CPU seconds a finite
// number from 0; null is the same as absent. The values are JSON already, so
// a number written as a string keeps its quotes and is refused, not coerced.
func parseOutcomeMetrics(data []byte) (*agentv1.TaskOutcomeMetrics, error) {
	dec := json.NewDecoder(bytes.NewReader(data))
	var fields map[string]json.RawMessage
	if err := dec.Decode(&fields); err != nil {
		return nil, fmt.Errorf("decoding the metrics file: %w", err)
	}
	if fields == nil {
		return nil, errors.New("the metrics file is not a JSON object")
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return nil, errors.New("the metrics file has data after its object")
	}
	m := &agentv1.TaskOutcomeMetrics{}
	counts := []struct {
		key string
		dst **int64
	}{
		{keyRowsRead, &m.RowsRead},
		{keyRowsWritten, &m.RowsWritten},
		{keyBytesRead, &m.BytesRead},
		{keyBytesWritten, &m.BytesWritten},
		{keyPeakMemoryBytes, &m.PeakMemoryBytes},
	}
	set := false
	for _, c := range counts {
		raw, ok := present(fields, c.key)
		if !ok {
			continue
		}
		n, err := strconv.ParseInt(string(raw), 10, 64)
		if err != nil || n < 0 {
			return nil, fmt.Errorf("%s must be a whole number from 0, got %s", c.key, raw)
		}
		*c.dst, set = &n, true
	}
	if raw, ok := present(fields, keyCPUSeconds); ok {
		v, err := strconv.ParseFloat(string(raw), 64)
		if err != nil || v < 0 || math.IsInf(v, 0) || math.IsNaN(v) {
			return nil, fmt.Errorf("%s must be a number from 0, got %s", keyCPUSeconds, raw)
		}
		m.CpuSeconds, set = &v, true
	}
	if !set {
		return nil, errNoMetrics
	}
	return m, nil
}

// present returns the raw value of key when it is set and not null.
func present(fields map[string]json.RawMessage, key string) (json.RawMessage, bool) {
	raw, ok := fields[key]
	if !ok || string(raw) == "null" {
		return nil, false
	}
	return raw, true
}
