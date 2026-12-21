package agentrpc

import (
	"context"
	"encoding/json"
	"errors"
	"time"
	"unicode/utf8"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	agentv1 "github.com/dexadata/dexaflow/proto/agent/v1"

	"github.com/dexadata/dexaflow/internal/auth"
	"github.com/dexadata/dexaflow/internal/domain"
)

// The task state store (ADR 0123, #2854). The control plane takes the scope
// (tenant, run, task) from the attempt's credential, never from the request.

// TaskStateMaxValueBytes caps one value, Airflow's default
// [state_store] max_value_storage_bytes. Airflow only warns past it; here a
// larger value is refused, since there is no external backend to offload it.
const TaskStateMaxValueBytes = 65535

// TaskStateMaxKeyLength caps a key, as the table's check does.
const TaskStateMaxKeyLength = 512

// MaxTaskStateRetention is the longest retention kept as such, about 100
// years; a longer one never expires.
const MaxTaskStateRetention = 100 * 365 * 24 * time.Hour

// DefaultTaskStateRetention is Airflow's [state_store] default_retention_days.
const DefaultTaskStateRetention = 30 * 24 * time.Hour

// TaskStateStore is the storage the task state RPCs use. storage.ExecutionStore
// implements it.
type TaskStateStore interface {
	GetTaskState(ctx context.Context, id auth.AgentIdentity, key string) ([]byte, bool, error)
	SetTaskState(ctx context.Context, id auth.AgentIdentity, key string, value []byte, expiresAt *time.Time) error
	DeleteTaskState(ctx context.Context, id auth.AgentIdentity, key string) error
	ClearTaskState(ctx context.Context, id auth.AgentIdentity) error
}

// SetTaskStateStore wires the task state store (ADR 0123). retention is the
// default expiry of a key set without one; zero never expires. Without it the
// RPCs answer Unimplemented and the task sees no state store.
func (s *Server) SetTaskStateStore(store TaskStateStore, retention time.Duration) {
	s.taskState.Store(&taskStateConfig{store: store, retention: max(retention, 0)})
}

// taskStateConfig is the wired store and the default retention of a key.
type taskStateConfig struct {
	store     TaskStateStore
	retention time.Duration
}

// taskStateCaller authenticates a task state call: an attempt credential of a
// task (not a DAG callback), with the store wired.
func (s *Server) taskStateCaller(ctx context.Context) (*auth.AgentIdentity, *taskStateConfig, error) {
	id, err := s.identify(ctx)
	if err != nil {
		return nil, nil, err
	}
	if aerr := s.requireAttemptToken(id); aerr != nil {
		return nil, nil, aerr
	}
	cfg := s.taskState.Load()
	if cfg == nil {
		return nil, nil, status.Error(codes.Unimplemented, "the task state store is not served")
	}
	if id.TaskID == domain.DagCallbackTaskID {
		return nil, nil, status.Error(codes.PermissionDenied, "the DAG callback has no task state store")
	}
	return id, cfg, nil
}

func validTaskStateKey(key string) bool {
	return key != "" && utf8.ValidString(key) && utf8.RuneCountInString(key) <= TaskStateMaxKeyLength
}

// GetTaskState reads one key of the caller's task instance.
func (s *Server) GetTaskState(ctx context.Context, req *agentv1.GetTaskStateRequest) (*agentv1.GetTaskStateResponse, error) {
	id, cfg, err := s.taskStateCaller(ctx)
	if err != nil {
		return nil, err
	}
	if !validTaskStateKey(req.GetKey()) {
		return nil, status.Error(codes.InvalidArgument, "invalid task state key")
	}
	value, found, err := cfg.store.GetTaskState(ctx, *id, req.GetKey())
	if err != nil {
		return nil, internalStatus("reading task state", err, attemptAttrs(id)...)
	}
	return &agentv1.GetTaskStateResponse{Found: found, Value: value}, nil
}

// SetTaskState writes one key of the caller's task instance, from its live
// attempt only.
func (s *Server) SetTaskState(ctx context.Context, req *agentv1.SetTaskStateRequest) (*agentv1.SetTaskStateResponse, error) {
	id, cfg, err := s.taskStateCaller(ctx)
	if err != nil {
		return nil, err
	}
	reject := func(reason string) (*agentv1.SetTaskStateResponse, error) {
		return &agentv1.SetTaskStateResponse{Accepted: false, RejectionReason: reason}, nil
	}
	if !validTaskStateKey(req.GetKey()) {
		return reject("invalid_key")
	}
	value := req.GetValue()
	if len(value) > TaskStateMaxValueBytes {
		return reject("value_too_large")
	}
	if !json.Valid(value) || string(value) == "null" {
		return reject("invalid_value")
	}
	if req.GetRetentionSeconds() < 0 {
		return reject("invalid_retention")
	}
	expiresAt := s.taskStateExpiry(req, cfg.retention)
	switch serr := cfg.store.SetTaskState(ctx, *id, req.GetKey(), value, expiresAt); {
	case errors.Is(serr, domain.ErrTaskStateNotLive):
		return nil, status.Error(codes.PermissionDenied, "task instance is no longer live")
	case errors.Is(serr, domain.ErrTaskStateFull):
		return reject("too_many_keys")
	case serr != nil:
		return nil, internalStatus("writing task state", serr, attemptAttrs(id)...)
	}
	return &agentv1.SetTaskStateResponse{Accepted: true}, nil
}

// taskStateExpiry resolves a set's retention to its expiry, nil for never.
// A retention past MaxTaskStateRetention is read as never: a Duration that
// long overflows.
func (s *Server) taskStateExpiry(req *agentv1.SetTaskStateRequest, retention time.Duration) *time.Time {
	var d time.Duration
	switch {
	case req.GetNeverExpire():
		return nil
	case req.GetRetentionSeconds() > int64(MaxTaskStateRetention/time.Second):
		return nil
	case req.GetRetentionSeconds() > 0:
		d = time.Duration(req.GetRetentionSeconds()) * time.Second
	case retention > 0:
		d = retention
	default:
		return nil
	}
	t := s.now().UTC().Add(d)
	return &t
}

// DeleteTaskState deletes one key of the caller's task instance.
func (s *Server) DeleteTaskState(ctx context.Context, req *agentv1.DeleteTaskStateRequest) (*agentv1.DeleteTaskStateResponse, error) {
	id, cfg, err := s.taskStateCaller(ctx)
	if err != nil {
		return nil, err
	}
	if !validTaskStateKey(req.GetKey()) {
		return nil, status.Error(codes.InvalidArgument, "invalid task state key")
	}
	if err := s.taskStateWriteErr(cfg.store.DeleteTaskState(ctx, *id, req.GetKey()), id); err != nil {
		return nil, err
	}
	return &agentv1.DeleteTaskStateResponse{}, nil
}

// ClearTaskState deletes every key of the caller's task instance.
func (s *Server) ClearTaskState(ctx context.Context, _ *agentv1.ClearTaskStateRequest) (*agentv1.ClearTaskStateResponse, error) {
	id, cfg, err := s.taskStateCaller(ctx)
	if err != nil {
		return nil, err
	}
	if err := s.taskStateWriteErr(cfg.store.ClearTaskState(ctx, *id), id); err != nil {
		return nil, err
	}
	return &agentv1.ClearTaskStateResponse{}, nil
}

func (s *Server) taskStateWriteErr(err error, id *auth.AgentIdentity) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, domain.ErrTaskStateNotLive):
		return status.Error(codes.PermissionDenied, "task instance is no longer live")
	default:
		return internalStatus("writing task state", err, attemptAttrs(id)...)
	}
}
