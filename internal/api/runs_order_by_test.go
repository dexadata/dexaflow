package api

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
)

// GET dagRuns?order_by=... reaches the repository with Airflow's names
// mapped to the columns the run list sorts on, and an order other than the
// default pages by offset, since the keyset cursor only walks newest first.
// A name the list cannot sort on keeps the default order, as before.
func TestDagRunListOrderBy(t *testing.T) {
	for _, tc := range []struct {
		query   string
		want    string
		keyset  bool
		wantErr bool
	}{
		{"", "", true, false},
		{"order_by=-logical_date", "", true, false},
		{"order_by=-run_after", "", true, false},
		{"order_by=logical_date", "logical_date", false, false},
		{"order_by=run_after", "logical_date", false, false},
		{"order_by=dag_run_id", "run_id", false, false},
		{"order_by=-run_id", "-run_id", false, false},
		{"order_by=start_date", "start_date", false, false},
		{"order_by=-end_date", "-end_date", false, false},
		{"order_by=state", "state", false, false},
		{"order_by=id", "id", false, false},
		{"order_by=conf", "", true, false},
		{"order_by=duration", "", true, false},
	} {
		t.Run(tc.query, func(t *testing.T) {
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			c.Request = httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/v2/dags/d/dagRuns?"+tc.query, http.NoBody)
			f, err := parseDagRunFilter(c, 10, 0)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("want an error for %q, got filter %+v", tc.query, f)
				}
				return
			}
			if err != nil {
				t.Fatalf("parse: %v", err)
			}
			if f.OrderBy != tc.want {
				t.Errorf("OrderBy = %q, want %q", f.OrderBy, tc.want)
			}
			if got := !narrowsBeyondState(f); got != tc.keyset {
				t.Errorf("keyset allowed = %v, want %v", got, tc.keyset)
			}
		})
	}
}
