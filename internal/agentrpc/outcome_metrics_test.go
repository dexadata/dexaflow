package agentrpc

import (
	"context"
	"errors"
	"math"
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/auth"
	"github.com/dexadata/dexaflow/internal/domain"
	agentv1 "github.com/dexadata/dexaflow/proto/agent/v1"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// metricsStore is a fakeStore that also records outcome metrics, in the
// order they arrive relative to the state writes.
type metricsStore struct {
	fakeStore
	metrics   []domain.TaskOutcomeMetrics
	ids       []auth.AgentIdentity
	order     []string
	metricErr error
}

func (s *metricsStore) RecordOutcomeMetrics(_ context.Context, id auth.AgentIdentity, m domain.TaskOutcomeMetrics) error {
	s.metrics = append(s.metrics, m)
	s.ids = append(s.ids, id)
	s.order = append(s.order, "metrics")
	return s.metricErr
}

func (s *metricsStore) ReportState(ctx context.Context, id auth.AgentIdentity, state domain.TaskState, exitCode int, errMsg string) error {
	s.order = append(s.order, "state")
	return s.fakeStore.ReportState(ctx, id, state, exitCode, errMsg)
}

func (s *metricsStore) Reschedule(ctx context.Context, id auth.AgentIdentity, at time.Time) error {
	s.order = append(s.order, "reschedule")
	return s.fakeStore.Reschedule(ctx, id, at)
}

func i64(v int64) *int64     { return &v }
func f64(v float64) *float64 { return &v }

func sendReport(t *testing.T, store Store, req *agentv1.ReportStateRequest) *agentv1.ReportStateResponse {
	t.Helper()
	srv, a := newServer(store)
	resp, err := srv.ReportState(ctxWithToken(t, a), req)
	if err != nil {
		t.Fatalf("ReportState: %v", err)
	}
	return resp
}

// The metrics of an ended attempt are stored before its state, so the
// usage event the state write produces can carry them.
func TestReportStateRecordsOutcomeMetricsBeforeTheState(t *testing.T) {
	store := &metricsStore{}
	sendReport(t, store, &agentv1.ReportStateRequest{
		State: agentv1.TaskState_TASK_STATE_SUCCESS,
		Metrics: &agentv1.TaskOutcomeMetrics{
			RowsRead: i64(10), RowsWritten: i64(0), BytesRead: i64(2048), BytesWritten: i64(1024),
			CpuSeconds: f64(1.5), PeakMemoryBytes: i64(1 << 20),
		},
	})
	want := domain.TaskOutcomeMetrics{
		RowsRead: i64(10), RowsWritten: i64(0), BytesRead: i64(2048), BytesWritten: i64(1024),
		CPUSeconds: f64(1.5), PeakMemoryBytes: i64(1 << 20),
	}
	if len(store.metrics) != 1 || !store.metrics[0].Equal(want) {
		t.Fatalf("metrics = %+v, want %+v", store.metrics, want)
	}
	if got := store.order; len(got) != 2 || got[0] != "metrics" || got[1] != "state" {
		t.Errorf("order = %v, want metrics then state", got)
	}
	if store.ids[0].TaskID != "extract" || store.ids[0].TryNumber != 1 {
		t.Errorf("metrics recorded for %+v, want the token's attempt", store.ids[0])
	}
}

// A field the agent did not set stays unset: not measured is not zero.
func TestReportStateKeepsUnsetMetricsUnset(t *testing.T) {
	store := &metricsStore{}
	sendReport(t, store, &agentv1.ReportStateRequest{
		State:   agentv1.TaskState_TASK_STATE_FAILED,
		Metrics: &agentv1.TaskOutcomeMetrics{CpuSeconds: f64(0.25)},
	})
	if len(store.metrics) != 1 {
		t.Fatalf("metrics = %+v, want one", store.metrics)
	}
	m := store.metrics[0]
	if m.RowsRead != nil || m.RowsWritten != nil || m.BytesRead != nil || m.BytesWritten != nil || m.PeakMemoryBytes != nil {
		t.Errorf("unset fields were filled: %+v", m)
	}
	if m.CPUSeconds == nil || *m.CPUSeconds != 0.25 {
		t.Errorf("cpu = %v, want 0.25", m.CPUSeconds)
	}
}

// A reschedule poke is an attempt of its own, with its metrics.
func TestReportStateRecordsOutcomeMetricsOnAReschedule(t *testing.T) {
	store := &metricsStore{}
	sendReport(t, store, &agentv1.ReportStateRequest{
		State:        agentv1.TaskState_TASK_STATE_UP_FOR_RESCHEDULE,
		RescheduleAt: timestamppb.Now(),
		Metrics:      &agentv1.TaskOutcomeMetrics{CpuSeconds: f64(0.01)},
	})
	if got := store.order; len(got) != 2 || got[0] != "metrics" || got[1] != "reschedule" {
		t.Errorf("order = %v, want metrics then reschedule", got)
	}
}

// A report from an agent that sends none (every agent before this field,
// or one whose process measured nothing) writes nothing new.
func TestReportStateWithoutMetricsRecordsNone(t *testing.T) {
	store := &metricsStore{}
	sendReport(t, store, &agentv1.ReportStateRequest{State: agentv1.TaskState_TASK_STATE_SUCCESS})
	sendReport(t, store, &agentv1.ReportStateRequest{State: agentv1.TaskState_TASK_STATE_SUCCESS, Metrics: &agentv1.TaskOutcomeMetrics{}})
	if len(store.metrics) != 0 {
		t.Fatalf("metrics = %+v, want none", store.metrics)
	}
	if len(store.reported) != 2 {
		t.Fatalf("reported = %v, want both states", store.reported)
	}
}

// RUNNING does not end the attempt, so its metrics would be a guess.
func TestReportStateIgnoresMetricsOnRunning(t *testing.T) {
	store := &metricsStore{}
	sendReport(t, store, &agentv1.ReportStateRequest{
		State: agentv1.TaskState_TASK_STATE_RUNNING, Metrics: &agentv1.TaskOutcomeMetrics{RowsRead: i64(1)},
	})
	if len(store.metrics) != 0 {
		t.Fatalf("metrics = %+v, want none on RUNNING", store.metrics)
	}
}

// Numbers no process could have measured are dropped whole, and the state
// still lands: metrics never decide an outcome.
func TestReportStateDropsInvalidMetrics(t *testing.T) {
	for name, m := range map[string]*agentv1.TaskOutcomeMetrics{
		"negative rows":   {RowsRead: i64(-1), CpuSeconds: f64(1)},
		"negative bytes":  {BytesWritten: i64(-5)},
		"negative peak":   {PeakMemoryBytes: i64(-1)},
		"negative cpu":    {CpuSeconds: f64(-0.5)},
		"infinite cpu":    {CpuSeconds: f64(math.Inf(1))},
		"not a number":    {CpuSeconds: f64(math.NaN())},
		"negative writes": {RowsWritten: i64(-2)},
		"negative reads":  {BytesRead: i64(-3)},
	} {
		t.Run(name, func(t *testing.T) {
			store := &metricsStore{}
			sendReport(t, store, &agentv1.ReportStateRequest{State: agentv1.TaskState_TASK_STATE_SUCCESS, Metrics: m})
			if len(store.metrics) != 0 {
				t.Errorf("metrics = %+v, want none", store.metrics)
			}
			if len(store.reported) != 1 || store.reported[0].state != domain.TaskStateSuccess {
				t.Errorf("reported = %v, want the success", store.reported)
			}
		})
	}
}

// A store that fails to keep the metrics does not fail the report.
func TestReportStateLandsWhenMetricsFailToStore(t *testing.T) {
	for _, err := range []error{errors.New("database blip"), ErrStaleReport} {
		store := &metricsStore{metricErr: err}
		resp := sendReport(t, store, &agentv1.ReportStateRequest{
			State: agentv1.TaskState_TASK_STATE_SUCCESS, Metrics: &agentv1.TaskOutcomeMetrics{RowsRead: i64(1)},
		})
		if !resp.GetAcknowledged() || resp.GetShouldTerminate() {
			t.Errorf("%v: response = %v, want a plain acknowledgement", err, resp)
		}
		if len(store.reported) != 1 {
			t.Errorf("%v: reported = %v, want the state", err, store.reported)
		}
	}
}

// A store that cannot keep metrics records the state as before.
func TestReportStateWithMetricsOnAPlainStore(t *testing.T) {
	store := &fakeStore{}
	sendReport(t, store, &agentv1.ReportStateRequest{
		State: agentv1.TaskState_TASK_STATE_SUCCESS, Metrics: &agentv1.TaskOutcomeMetrics{RowsRead: i64(1)},
	})
	if len(store.reported) != 1 || store.reported[0].state != domain.TaskStateSuccess {
		t.Fatalf("reported = %v, want the success", store.reported)
	}
}

// Zero is a measurement: an attempt that used no CPU time or read no rows
// keeps its zeros.
func TestReportStateKeepsZeroMetrics(t *testing.T) {
	store := &metricsStore{}
	sendReport(t, store, &agentv1.ReportStateRequest{
		State:   agentv1.TaskState_TASK_STATE_SUCCESS,
		Metrics: &agentv1.TaskOutcomeMetrics{RowsRead: i64(0), CpuSeconds: f64(0), PeakMemoryBytes: i64(0)},
	})
	want := domain.TaskOutcomeMetrics{RowsRead: i64(0), CPUSeconds: f64(0), PeakMemoryBytes: i64(0)}
	if len(store.metrics) != 1 || !store.metrics[0].Equal(want) {
		t.Fatalf("metrics = %+v, want the zeros kept", store.metrics)
	}
}
