package scheduler

import (
	"context"
	"testing"

	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/executor"
)

// spanDispatcher records the span each dispatch is called under.
type spanDispatcher struct{ spans []trace.SpanContext }

func (d *spanDispatcher) Dispatch(ctx context.Context, _, _, _ string, _ domain.TaskSpec) (executor.Disposition, error) {
	d.spans = append(d.spans, trace.SpanContextFromContext(ctx))
	return executor.Dispatched, nil
}

// A leader's tick over active runs opens the scheduler.tick span and
// dispatches under it, so the buffered dispatcher can parent each task's
// dispatch span to it; a follower's tick and an idle one open none (#2517).
func TestLeaderTickDispatchesUnderTheTickSpan(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
	prev := otel.GetTracerProvider()
	otel.SetTracerProvider(tp)
	t.Cleanup(func() { otel.SetTracerProvider(prev) })

	store := newFakeStore(RunState{RunID: "r1", DagID: "etl", State: domain.DagRunStateRunning, Tasks: linearTasks(), States: map[string]domain.TaskState{"a": domain.TaskStateScheduled}})
	disp := &spanDispatcher{}
	s := newScheduler(store)
	s.SetDispatcher(disp)
	s.tick(context.Background())

	ended := rec.Ended()
	if len(ended) != 1 || ended[0].Name() != "scheduler.tick" {
		t.Fatalf("ended spans = %d, want one scheduler.tick", len(ended))
	}
	if got := ended[0].InstrumentationScope().Name; got != "dexaflow" {
		t.Errorf("scheduler.tick scope = %q, want dexaflow (#3057)", got)
	}
	if len(disp.spans) != 1 || disp.spans[0].SpanID() != ended[0].SpanContext().SpanID() {
		t.Fatalf("dispatch spans = %v, want the tick span %v", disp.spans, ended[0].SpanContext().SpanID())
	}

	s.SetLeading(false)
	s.tick(context.Background())
	if n := len(rec.Ended()); n != 1 {
		t.Errorf("a follower tick opened a span: %d ended, want 1", n)
	}

	idle := newScheduler(newFakeStore())
	idle.tick(context.Background())
	if n := len(rec.Ended()); n != 1 {
		t.Errorf("an idle tick opened a span: %d ended, want 1", n)
	}
}
