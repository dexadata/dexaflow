package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/dexadata/dexaflow/internal/domain"
)

type fakeCalendar struct {
	granularity string
	rng         domain.CalendarRange
	err         error
}

func (f *fakeCalendar) DagRunCalendar(_ context.Context, _, _, granularity string, rng domain.CalendarRange) ([]domain.CalendarBucket, error) {
	f.granularity, f.rng = granularity, rng
	if f.err != nil {
		return nil, f.err
	}
	day := time.Date(2026, 3, 10, 0, 0, 0, 0, time.FixedZone("x", 3600))
	return []domain.CalendarBucket{{Date: day, State: "success", Count: 2}}, nil
}

func serveCalendar(t *testing.T, store CalendarReader, query string) *httptest.ResponseRecorder {
	t.Helper()
	gin.SetMode(gin.TestMode)
	r := gin.New()
	r.GET("/ui/calendar/:dag_id", calendarHandler(store))
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/ui/calendar/d"+query, http.NoBody)
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	return rec
}

func TestCalendarHandlerGranularityAndBounds(t *testing.T) {
	store := &fakeCalendar{}
	rec := serveCalendar(t, store, "?logical_date_gte=2026-03-01T00:00:00Z&logical_date_lt=2026-04-01T00:00:00Z")
	if rec.Code != http.StatusOK || store.granularity != "day" || store.rng.Gte == nil || store.rng.Lt == nil || store.rng.Gt != nil || store.rng.Lte != nil {
		t.Fatalf("daily = %d, store %+v", rec.Code, store)
	}
	var got struct {
		TotalEntries int                 `json:"total_entries"`
		DagRuns      []calendarBucketDTO `json:"dag_runs"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if got.TotalEntries != 1 || got.DagRuns[0].Count != 2 || got.DagRuns[0].Date.Location() != time.UTC {
		t.Errorf("answer = %+v, want one bucket in UTC", got)
	}
	if rec := serveCalendar(t, store, "?granularity=hourly"); rec.Code != http.StatusOK || store.granularity != "hour" {
		t.Errorf("hourly = %d, granularity %q", rec.Code, store.granularity)
	}
	for _, q := range []string{"?granularity=weekly", "?logical_date_gt=yesterday"} {
		if rec := serveCalendar(t, store, q); rec.Code != http.StatusBadRequest {
			t.Errorf("%s = %d, want 400", q, rec.Code)
		}
	}
	store.err = domain.Safef(domain.ErrNotFound, "dag not found")
	if rec := serveCalendar(t, store, ""); rec.Code != http.StatusNotFound {
		t.Errorf("unknown DAG = %d, want 404", rec.Code)
	}
}

func TestRunAfterBoundsTakesTheNarrowerOfBothSpellings(t *testing.T) {
	gin.SetMode(gin.TestMode)
	bounds := func(query string) (gte, lte *time.Time, err error) {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		c.Request = httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/x?"+query, http.NoBody)
		return runAfterBounds(c)
	}
	gte, lte, err := bounds("run_after_gte=2026-03-01T00:00:00Z&logical_date_gte=2026-03-05T00:00:00Z&run_after_lte=2026-03-20T00:00:00Z&logical_date_lte=2026-03-25T00:00:00Z")
	if err != nil {
		t.Fatal(err)
	}
	if gte == nil || gte.Day() != 5 || lte == nil || lte.Day() != 20 {
		t.Errorf("bounds = %v, %v; want 5 to 20", gte, lte)
	}
	if gte, lte, _ = bounds("run_after_lte=2026-03-20T00:00:00Z"); gte != nil || lte == nil {
		t.Errorf("one bound = %v, %v", gte, lte)
	}
	if _, _, err := bounds("run_after_gte=soon"); err == nil {
		t.Error("a bad timestamp was accepted")
	}
}
