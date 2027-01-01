package dispatch_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/dexadata/dexaflow/internal/dispatch"
	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/executor"
)

type tenantKey struct{}

// seenCtx is a context a fake received, with its error at the time of the
// call: a bounded context is canceled once the call returns.
type seenCtx struct {
	ctx context.Context
	err error
}

// ctxInner records the context each dispatch receives.
type ctxInner struct {
	got chan seenCtx
	err error
}

func (c ctxInner) Dispatch(ctx context.Context, _, _, _ string, _ domain.TaskSpec) (executor.Disposition, error) {
	c.got <- seenCtx{ctx, ctx.Err()}
	if c.err != nil {
		return executor.Rejected, c.err
	}
	return executor.Dispatched, nil
}

// ctxSink records the context of each failure report.
type ctxSink struct{ got chan seenCtx }

func (s ctxSink) MarkTaskDispatchFailed(ctx context.Context, _, _, _ string) error {
	s.got <- seenCtx{ctx, ctx.Err()}
	return nil
}

func receive(t *testing.T, ch chan seenCtx) seenCtx {
	t.Helper()
	select {
	case s := <-ch:
		return s
	case <-time.After(2 * time.Second):
		t.Fatal("the worker did not run")
		return seenCtx{}
	}
}

// A worker dispatches on the caller's values without its cancellation: the
// span opened by the tick is the dispatch span's parent, a value the caller
// set is still there, and a tick that ended before the worker ran does not
// cancel the dispatch or its failure report (#2517).
func TestBuffered_WorkerKeepsTheCallersValuesNotItsCancellation(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
	prev := otel.GetTracerProvider()
	otel.SetTracerProvider(tp)
	t.Cleanup(func() { otel.SetTracerProvider(prev) })

	inner := ctxInner{got: make(chan seenCtx, 1), err: errors.New("refused")}
	sink := ctxSink{got: make(chan seenCtx, 1)}
	gate := make(chan struct{})
	d := dispatch.NewBuffered(inner, sink, discardLogger(), nil, dispatch.BufferConfig{BufferSize: 1, Workers: 1})
	d.SetTermCheck(func(context.Context) bool { <-gate; return true })
	defer func() { _ = d.Close() }()

	tickCtx, cancel := context.WithCancel(context.WithValue(context.Background(), tenantKey{}, "acme"))
	tickCtx, tick := tp.Tracer("test").Start(tickCtx, "scheduler.tick")
	if _, err := d.Dispatch(tickCtx, "r1", "etl", "", domain.TaskSpec{TaskID: "extract"}); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}
	tick.End()
	cancel()
	close(gate)

	for name, seen := range map[string]seenCtx{"dispatch": receive(t, inner.got), "failure report": receive(t, sink.got)} {
		if seen.err != nil {
			t.Errorf("%s context was done (%v), want it detached from the tick", name, seen.err)
		}
		if seen.ctx.Value(tenantKey{}) != "acme" {
			t.Errorf("%s context lost the caller's values", name)
		}
	}
	if err := d.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	var dispatchSpan sdktrace.ReadOnlySpan
	for _, s := range rec.Ended() {
		if s.Name() == "scheduler.dispatch" {
			dispatchSpan = s
		}
	}
	if dispatchSpan == nil {
		t.Fatalf("no scheduler.dispatch span among %d ended spans", len(rec.Ended()))
	}
	if got := dispatchSpan.InstrumentationScope().Name; got != "dexaflow" {
		t.Errorf("dispatch span scope = %q, want dexaflow (#3057)", got)
	}
	if got, want := dispatchSpan.Parent().SpanID(), tick.SpanContext().SpanID(); got != want {
		t.Errorf("dispatch span parent = %v, want the tick span %v", got, want)
	}
	if dispatchSpan.SpanContext().TraceID() != tick.SpanContext().TraceID() {
		t.Error("dispatch span is in another trace than the tick")
	}
}

// ctxRetrySink records the context of each re-offer.
type ctxRetrySink struct {
	ctxSink
	deadline chan time.Time
}

func (s ctxRetrySink) HandleDispatchFailure(ctx context.Context, _, _ string, _ executor.Disposition, _ error) error {
	d, _ := ctx.Deadline()
	s.deadline <- d
	s.got <- seenCtx{ctx, ctx.Err()}
	return nil
}

// A re-offer through a RetrySink also runs on the caller's values, detached
// from its cancellation and under a bound of its own.
func TestBuffered_ReofferKeepsTheCallersValuesUnderABound(t *testing.T) {
	inner := ctxInner{got: make(chan seenCtx, 1), err: errors.New("throttled")}
	sink := ctxRetrySink{ctxSink: ctxSink{got: make(chan seenCtx, 1)}, deadline: make(chan time.Time, 1)}
	d := dispatch.NewBuffered(inner, sink, discardLogger(), nil, dispatch.BufferConfig{BufferSize: 1, Workers: 1})
	defer func() { _ = d.Close() }()

	tickCtx, cancel := context.WithCancel(context.WithValue(context.Background(), tenantKey{}, "acme"))
	if _, err := d.Dispatch(tickCtx, "r1", "etl", "", domain.TaskSpec{TaskID: "extract"}); err != nil {
		t.Fatalf("Dispatch: %v", err)
	}
	cancel()
	receive(t, inner.got)
	seen := receive(t, sink.got)
	if seen.err != nil || seen.ctx.Value(tenantKey{}) != "acme" {
		t.Errorf("re-offer context: err=%v tenant=%v, want live with the caller's values", seen.err, seen.ctx.Value(tenantKey{}))
	}
	if dl := <-sink.deadline; dl.IsZero() || time.Until(dl) > 11*time.Second {
		t.Errorf("re-offer deadline = %v, want one about 10s out", dl)
	}
}
