package domain

import (
	"errors"
	"time"
)

// The task state store (ADR 0123, #2854).

// TaskStateMaxKeys is how many live keys one task instance may hold.
const TaskStateMaxKeys = 100

// ErrTaskStateNotLive is returned for a task state write from an attempt that
// is no longer live: reaped, superseded by a retry or cleared (ADR 0051).
var ErrTaskStateNotLive = errors.New("task instance is not live")

// ErrTaskStateFull is returned for a new key past TaskStateMaxKeys.
var ErrTaskStateFull = errors.New("task instance holds the maximum number of state keys")

// TaskStateEntry is one key of a task instance's state, for the REST API.
type TaskStateEntry struct {
	Key       string
	Value     []byte // JSON
	UpdatedAt time.Time
	ExpiresAt *time.Time
}
