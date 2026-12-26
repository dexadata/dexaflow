package domain

import (
	"errors"
	"fmt"
	"math"
)

// TaskOutcomeMetrics is what a task's process measured about its own work in
// one attempt (ADR 0126): rows and bytes read and written, CPU seconds and
// peak resident memory. A nil field was not measured, which is not the same
// as zero: an empty load read and wrote zero rows. The agent measures CPU
// seconds and peak memory for every task; rows and bytes come from a process
// that reports them, such as the engine.
type TaskOutcomeMetrics struct {
	RowsRead        *int64
	RowsWritten     *int64
	BytesRead       *int64
	BytesWritten    *int64
	CPUSeconds      *float64
	PeakMemoryBytes *int64
}

// ErrInvalidOutcomeMetrics is returned by Validate for a value no process
// could have measured.
var ErrInvalidOutcomeMetrics = errors.New("invalid task outcome metrics")

// IsZero reports whether no field was measured.
func (m TaskOutcomeMetrics) IsZero() bool {
	return m.RowsRead == nil && m.RowsWritten == nil && m.BytesRead == nil &&
		m.BytesWritten == nil && m.CPUSeconds == nil && m.PeakMemoryBytes == nil
}

// Validate refuses a negative count or size and a CPU time that is negative,
// infinite or not a number.
func (m TaskOutcomeMetrics) Validate() error {
	for _, c := range []struct {
		name string
		v    *int64
	}{
		{"rows_read", m.RowsRead},
		{"rows_written", m.RowsWritten},
		{"bytes_read", m.BytesRead},
		{"bytes_written", m.BytesWritten},
		{"peak_memory_bytes", m.PeakMemoryBytes},
	} {
		if c.v != nil && *c.v < 0 {
			return fmt.Errorf("%w: %s is %d", ErrInvalidOutcomeMetrics, c.name, *c.v)
		}
	}
	if c := m.CPUSeconds; c != nil && (*c < 0 || math.IsInf(*c, 0) || math.IsNaN(*c)) {
		return fmt.Errorf("%w: cpu_seconds is %v", ErrInvalidOutcomeMetrics, *c)
	}
	return nil
}

// Equal reports whether m and o measured the same fields with the same
// values.
func (m TaskOutcomeMetrics) Equal(o TaskOutcomeMetrics) bool {
	return eqPtr(m.RowsRead, o.RowsRead) && eqPtr(m.RowsWritten, o.RowsWritten) &&
		eqPtr(m.BytesRead, o.BytesRead) && eqPtr(m.BytesWritten, o.BytesWritten) &&
		eqPtr(m.CPUSeconds, o.CPUSeconds) && eqPtr(m.PeakMemoryBytes, o.PeakMemoryBytes)
}

func eqPtr[T comparable](a, b *T) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}
