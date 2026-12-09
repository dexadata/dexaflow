package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
)

func probeReadyz(t *testing.T, checks map[string]HealthChecker) (code int, body map[string]any) {
	t.Helper()
	gin.SetMode(gin.TestMode)
	r := gin.New()
	r.GET("/readyz", readinessHandler(checks, defaultProbeBudget))
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/readyz", http.NoBody))

	_ = json.Unmarshal(rec.Body.Bytes(), &body)
	return rec.Code, body
}

// TestReadinessDegradingDependency is #2637: a Redis every replica shares
// being down must not take every replica out of the Service. A degrading
// dependency that fails leaves /readyz at 200, "degraded", naming it without
// its error; a required one that fails still answers 503.
func TestReadinessDegradingDependency(t *testing.T) {
	down := errors.New("dial tcp redis.internal:6379: connection refused")

	t.Run("degrading down, required up: 200 degraded", func(t *testing.T) {
		code, body := probeReadyz(t, map[string]HealthChecker{
			"postgres": &fakeHealthCheck{},
			"redis":    Degrading(&fakeHealthCheck{err: down}),
		})
		if code != http.StatusOK {
			t.Fatalf("status = %d, want 200", code)
		}
		if body["status"] != "degraded" {
			t.Errorf("status = %v, want degraded", body["status"])
		}
		if got, _ := body["degraded"].([]any); len(got) != 1 || got[0] != "redis" {
			t.Errorf("degraded = %v, want [redis]", body["degraded"])
		}
		raw, _ := json.Marshal(body)
		if strings.Contains(string(raw), "connection refused") || strings.Contains(string(raw), "redis.internal") {
			t.Errorf("body leaked the raw dependency error: %s", raw)
		}
	})

	t.Run("degrading up: 200 ready", func(t *testing.T) {
		code, body := probeReadyz(t, map[string]HealthChecker{
			"postgres": &fakeHealthCheck{},
			"redis":    Degrading(&fakeHealthCheck{}),
		})
		if code != http.StatusOK || body["status"] != "ready" {
			t.Errorf("got %d %v, want 200 ready", code, body)
		}
	})

	t.Run("required down: 503 whatever the degrading one says", func(t *testing.T) {
		code, _ := probeReadyz(t, map[string]HealthChecker{
			"postgres": &fakeHealthCheck{err: down},
			"redis":    Degrading(&fakeHealthCheck{err: down}),
		})
		if code != http.StatusServiceUnavailable {
			t.Errorf("status = %d, want 503", code)
		}
	})
}

// TestProbeOrderRequiredFirst: the required dependencies are checked before
// the degrading ones whatever their names, so a slow degrading dependency
// cannot spend the budget a required one needs.
func TestProbeOrderRequiredFirst(t *testing.T) {
	got := probeOrder(map[string]HealthChecker{
		"a-cache":  Degrading(&fakeHealthCheck{}),
		"postgres": &fakeHealthCheck{},
		"b-store":  &fakeHealthCheck{},
	})
	if want := []string{"b-store", "postgres", "a-cache"}; !slices.Equal(got, want) {
		t.Errorf("order = %v, want %v", got, want)
	}
}

// slowCheck blocks until the probe's deadline.
type slowCheck struct{}

func (slowCheck) Ping(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(time.Minute):
		return nil
	}
}

// A degrading dependency that runs the budget out degrades readiness too: the
// required ones were checked before it.
func TestReadinessDegradingDependencyTimesOut(t *testing.T) {
	gin.SetMode(gin.TestMode)
	r := gin.New()
	r.GET("/readyz", readinessHandler(map[string]HealthChecker{
		"postgres": &fakeHealthCheck{},
		"redis":    Degrading(slowCheck{}),
	}, 50*time.Millisecond))
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/readyz", http.NoBody))
	if rec.Code != http.StatusOK {
		t.Errorf("status = %d, want 200 degraded", rec.Code)
	}
}
