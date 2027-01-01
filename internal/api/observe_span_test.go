package api

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

func serveOneSpan(t *testing.T, status int) sdktrace.ReadOnlySpan {
	t.Helper()
	gin.SetMode(gin.TestMode)
	rec := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
	t.Cleanup(func() { _ = tp.Shutdown(t.Context()) })
	r := gin.New()
	r.Use(Observe(nil, tp.Tracer("test")))
	r.GET("/api/v2/dags", func(c *gin.Context) { c.Status(status) })
	r.ServeHTTP(httptest.NewRecorder(), httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/v2/dags", http.NoBody))
	spans := rec.Ended()
	if len(spans) != 1 {
		t.Fatalf("got %d spans, want 1", len(spans))
	}
	return spans[0]
}

func spanAttr(s sdktrace.ReadOnlySpan, key attribute.Key) (attribute.Value, bool) {
	for _, kv := range s.Attributes() {
		if kv.Key == key {
			return kv.Value, true
		}
	}
	return attribute.Value{}, false
}

// The request span is a server span carrying the stable HTTP semantic
// convention names, so a tracing backend builds its service map and error
// rate from it. The names from before, http.method and http.status_code, are
// gone since the 0.7.0 defaults release.
func TestObserveSpanIsAServerSpanWithStableHTTPNames(t *testing.T) {
	s := serveOneSpan(t, http.StatusOK)
	if s.SpanKind() != trace.SpanKindServer {
		t.Errorf("span kind = %v, want server", s.SpanKind())
	}
	if v, ok := spanAttr(s, "http.request.method"); !ok || v.AsString() != http.MethodGet {
		t.Errorf("http.request.method = %v (set %v), want GET", v.AsString(), ok)
	}
	if v, ok := spanAttr(s, "http.response.status_code"); !ok || v.AsInt64() != http.StatusOK {
		t.Errorf("http.response.status_code = %v (set %v), want 200", v.AsInt64(), ok)
	}
	for _, old := range []attribute.Key{"http.method", "http.status_code"} {
		if _, ok := spanAttr(s, old); ok {
			t.Errorf("%s is set: 0.7.0 keeps only the stable name", old)
		}
	}
	if s.Status().Code == codes.Error {
		t.Errorf("a 200 marked the span failed")
	}
}

// A server error marks the span failed; a client error does not, as the
// semantic conventions say for server spans.
func TestObserveSpanStatusFollowsServerErrors(t *testing.T) {
	if got := serveOneSpan(t, http.StatusServiceUnavailable).Status().Code; got != codes.Error {
		t.Errorf("503: span status = %v, want Error", got)
	}
	if got := serveOneSpan(t, http.StatusNotFound).Status().Code; got == codes.Error {
		t.Errorf("404: span status = Error, want unset")
	}
}

// TestObserveDefaultTracerScopeIsDexaflow pins the instrumentation scope of the
// request spans when no tracer is passed: dexaflow since 0.7.0, leoflow before
// (#3057).
func TestObserveDefaultTracerScopeIsDexaflow(t *testing.T) {
	gin.SetMode(gin.TestMode)
	rec := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
	prev := otel.GetTracerProvider()
	otel.SetTracerProvider(tp)
	t.Cleanup(func() { otel.SetTracerProvider(prev); _ = tp.Shutdown(t.Context()) })
	r := gin.New()
	r.Use(Observe(nil, nil))
	r.GET("/api/v2/dags", func(c *gin.Context) { c.Status(http.StatusOK) })
	r.ServeHTTP(httptest.NewRecorder(), httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/v2/dags", http.NoBody))
	spans := rec.Ended()
	if len(spans) != 1 {
		t.Fatalf("got %d spans, want 1", len(spans))
	}
	if got := spans[0].InstrumentationScope().Name; got != "dexaflow" {
		t.Errorf("request span scope = %q, want dexaflow", got)
	}
}
