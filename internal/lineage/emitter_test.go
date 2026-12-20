package lineage

import (
	"context"
	"encoding/json"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/config"
	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/scheduler"
)

type sink struct {
	mu     sync.Mutex
	events []map[string]any
	auth   []string
	status int
}

func (s *sink) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	var ev map[string]any
	_ = json.Unmarshal(body, &ev)
	s.mu.Lock()
	s.events = append(s.events, ev)
	s.auth = append(s.auth, r.Header.Get("Authorization"))
	status := s.status
	s.mu.Unlock()
	if status == 0 {
		status = http.StatusCreated
	}
	w.WriteHeader(status)
}

func (s *sink) snapshot() []map[string]any {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]map[string]any(nil), s.events...)
}

const dagRunID = "0193f1d2-7c4e-7a10-9c55-3a1f0e2d4b6c"

func sampleRun() scheduler.RunState {
	return scheduler.RunState{
		RunID: dagRunID, DisplayRunID: "scheduled__2026-12-01T00:00:00+00:00", DagID: "etl",
		LogicalDate: "2026-12-01T00:00:00Z", DataIntervalEnd: "2026-12-02T00:00:00Z",
		Tasks: []domain.TaskSpec{{TaskID: "extract"}, {TaskID: "load"}, {TaskID: "report"}, {TaskID: "cleanup"}},
		States: map[string]domain.TaskState{
			"extract": domain.TaskStateSuccess, "load": domain.TaskStateFailed,
			"report": domain.TaskStateUpstreamFailed, "cleanup": domain.TaskStateSkipped,
		},
		Tries: map[string]int{"extract": 1, "load": 3},
	}
}

// startEmitter runs an emitter on url. counts reads how many sends ended
// each way so far; a send is counted only after the response is read, which
// is after the sink has recorded the event, so a test waits on counts (see
// waitCounted) before it stops the emitter or the last send can be cancelled.
func startEmitter(t *testing.T, url, key string) (e *Emitter, counts func() map[string]int, stop func()) {
	t.Helper()
	var mu sync.Mutex
	seen := map[string]int{}
	counts = func() map[string]int {
		mu.Lock()
		defer mu.Unlock()
		return maps.Clone(seen)
	}
	e = New(config.LineageSection{Enabled: true, URL: url, APIKey: key, Namespace: "prod", Timeout: 2 * time.Second},
		"0.6.3", func(r string) { mu.Lock(); seen[r]++; mu.Unlock() }, nil)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { e.Run(ctx); close(done) }()
	return e, counts, func() { cancel(); <-done }
}

func waitFor(t *testing.T, s *sink, n int) []map[string]any {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if got := s.snapshot(); len(got) >= n {
			return got
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("got %d events, want %d", len(s.snapshot()), n)
	return nil
}

// waitCounted waits until counts says n sends have ended, however they ended.
func waitCounted(t *testing.T, counts func() map[string]int, n int) map[string]int {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		c := counts()
		total := 0
		for _, v := range c {
			total += v
		}
		if total >= n || time.Now().After(deadline) {
			return c
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func dig(m map[string]any, path ...string) any {
	var cur any = m
	for _, p := range path {
		mm, ok := cur.(map[string]any)
		if !ok {
			return nil
		}
		cur = mm[p]
	}
	return cur
}

func TestEmitterSendsTheRunAndItsTasks(t *testing.T) {
	s := &sink{}
	srv := httptest.NewServer(s)
	defer srv.Close()
	e, counts, stop := startEmitter(t, srv.URL, "om-bot-token")
	at := time.Date(2026, 12, 2, 1, 0, 0, 0, time.UTC)
	e.RunStarted(sampleRun(), at)
	e.RunEnded(sampleRun(), domain.DagRunStateFailed, at.Add(time.Hour))
	got := waitFor(t, s, 4)
	counted := waitCounted(t, counts, 4)
	stop()

	start := got[0]
	if start["eventType"] != EventStart || dig(start, "run", "runId") != dagRunID ||
		dig(start, "job", "namespace") != "prod" || dig(start, "job", "name") != "etl" {
		t.Fatalf("start = %v", start)
	}
	if dig(start, "run", "facets", "nominalTime", "nominalStartTime") != "2026-12-01T00:00:00Z" ||
		dig(start, "run", "facets", "nominalTime", "nominalEndTime") != "2026-12-02T00:00:00Z" {
		t.Errorf("nominal time = %v", dig(start, "run", "facets", "nominalTime"))
	}
	if dig(start, "job", "facets", "jobType", "jobType") != "DAG" || dig(start, "job", "facets", "jobType", "integration") != "DEXAFLOW" {
		t.Errorf("job type = %v", dig(start, "job", "facets", "jobType"))
	}
	if dig(start, "run", "facets", "processing_engine", "version") != "0.6.3" {
		t.Errorf("processing engine = %v", dig(start, "run", "facets", "processing_engine"))
	}
	if start["schemaURL"] == "" || start["producer"] != Producer || start["inputs"] == nil {
		t.Errorf("envelope = %v", start)
	}

	end := got[1]
	msg, _ := dig(end, "run", "facets", "errorMessage", "message").(string)
	if end["eventType"] != EventFail || !strings.Contains(msg, "[load]") {
		t.Errorf("dag end = %v %q", end["eventType"], msg)
	}
	tasks := map[string]map[string]any{}
	for _, ev := range got[2:] {
		tasks[dig(ev, "job", "name").(string)] = ev
	}
	if len(tasks) != 2 {
		t.Fatalf("task events for %v, want extract and load only (skipped and upstream_failed never ran)", tasks)
	}
	if tasks["etl.extract"]["eventType"] != EventComplete || tasks["etl.load"]["eventType"] != EventFail {
		t.Errorf("task event types: extract %v, load %v", tasks["etl.extract"]["eventType"], tasks["etl.load"]["eventType"])
	}
	load := tasks["etl.load"]
	if dig(load, "run", "runId") != TaskRunID(dagRunID, "load", 3) ||
		dig(load, "run", "facets", "parent", "run", "runId") != dagRunID ||
		dig(load, "run", "facets", "parent", "job", "name") != "etl" ||
		dig(load, "job", "facets", "jobType", "jobType") != "TASK" {
		t.Errorf("load task event = %v", load)
	}
	for _, a := range s.auth {
		if a != "Bearer om-bot-token" {
			t.Errorf("Authorization = %q", a)
		}
	}
	if counted[ResultSent] != 4 {
		t.Errorf("counts = %v", counted)
	}
}

func TestEmitterSuccessRunHasNoErrorFacet(t *testing.T) {
	run := sampleRun()
	run.States["load"] = domain.TaskStateSuccess
	evs := builder{namespace: "n", version: "v"}.runEnded(run, domain.DagRunStateSuccess, time.Now())
	if evs[0].EventType != EventComplete || evs[0].Run.Facets.ErrorMessageRunFacet != nil {
		t.Errorf("successful run = %+v", evs[0])
	}
	unscheduled := sampleRun()
	unscheduled.LogicalDate = ""
	if ev := (builder{namespace: "n"}).runStarted(unscheduled, time.Now()); ev.Run.Facets.NominalTimeRunFacet != nil {
		t.Error("a run with no logical date carries a nominal time")
	}
}

func TestEmitterCountsFailuresAndDropsWhenFull(t *testing.T) {
	s := &sink{status: http.StatusInternalServerError}
	srv := httptest.NewServer(s)
	defer srv.Close()
	e, counts, stop := startEmitter(t, srv.URL, "")
	e.RunStarted(sampleRun(), time.Now())
	waitFor(t, s, 1)
	counted := waitCounted(t, counts, 1)
	stop()
	if counted[ResultFailed] != 1 || s.auth[0] != "" {
		t.Errorf("counts = %v, auth = %q", counted, s.auth[0])
	}

	// No worker: the queue fills and the next event is dropped, at once.
	var dropped int
	idle := New(config.LineageSection{Enabled: true, URL: srv.URL, Namespace: "n", Timeout: time.Second}, "v",
		func(r string) {
			if r == ResultDropped {
				dropped++
			}
		}, nil)
	begin := time.Now()
	for range QueueSize + 3 {
		idle.RunStarted(sampleRun(), time.Now())
	}
	if dropped != 3 || time.Since(begin) > 5*time.Second {
		t.Errorf("dropped %d events in %s, want 3 at once", dropped, time.Since(begin))
	}
}

func TestTaskRunIDIsStablePerTry(t *testing.T) {
	a, b := TaskRunID(dagRunID, "load", 1), TaskRunID(dagRunID, "load", 1)
	if a != b || a == TaskRunID(dagRunID, "load", 2) || a == TaskRunID(dagRunID, "loa", 1) {
		t.Errorf("task run ids: %s %s", a, TaskRunID(dagRunID, "load", 2))
	}
}
