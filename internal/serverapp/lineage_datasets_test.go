package serverapp

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/config"
	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/lineage/dataset"
	"github.com/dexadata/dexaflow/internal/scheduler"
	"github.com/dexadata/dexaflow/internal/xcom"
)

type mapXComs map[string][]byte

func (m mapXComs) Fetch(_ context.Context, key xcom.Key) (xcom.Entry, error) {
	v, ok := m[key.String()]
	if !ok {
		return xcom.Entry{}, xcom.ErrNotFound
	}
	return xcom.Entry{Value: v}, nil
}

// The emitter the leader starts names the datasets an agent stored for a
// task that succeeded, so its COMPLETE event carries them.
func TestLeaderLineageEmitterSendsTheDatasetsAgentsStored(t *testing.T) {
	var mu sync.Mutex
	var bodies []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		mu.Lock()
		bodies = append(bodies, string(b))
		mu.Unlock()
		w.WriteHeader(http.StatusCreated)
	}))
	defer srv.Close()

	report, _ := json.Marshal(dataset.Report{ //nolint:errcheck // a plain struct
		Version:  dataset.ReportVersion,
		Location: dataset.Location{Adapter: "postgres", Host: "warehouse", Port: 5432},
		Outputs:  []dataset.Relation{{Database: "w", Schema: "mart", Name: "orders"}},
	})
	key := xcom.Key{TenantID: "t1", DagID: "shop", RunID: "run-1", TaskID: "build", Name: dataset.XComKey}
	e := newLineageEmitter(config.LineageSection{Enabled: true, URL: srv.URL, Namespace: "prod", Timeout: 2 * time.Second},
		mapXComs{key.String(): report}, nil, nil)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { e.Run(ctx); close(done) }()
	e.RunEnded(scheduler.RunState{
		RunID: "run-1", TenantID: "t1", DagID: "shop",
		Tasks:  []domain.TaskSpec{{TaskID: "build"}},
		States: map[string]domain.TaskState{"build": domain.TaskStateSuccess},
	}, domain.DagRunStateSuccess, time.Now())
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		n := len(bodies)
		mu.Unlock()
		if n >= 2 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	<-done
	mu.Lock()
	defer mu.Unlock()
	if len(bodies) < 2 || !strings.Contains(bodies[1], `"outputs":[{"namespace":"postgres://warehouse:5432","name":"w.mart.orders"}]`) {
		t.Fatalf("task event = %v", bodies)
	}
}
