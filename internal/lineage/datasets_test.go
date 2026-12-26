package lineage

import (
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/lineage/dataset"
	"github.com/dexadata/dexaflow/internal/xcom"
)

type fakeSource struct {
	mu    sync.Mutex
	asked []TaskRef
	err   error
}

func (f *fakeSource) TaskDatasets(_ context.Context, ref TaskRef) (inputs, outputs []Dataset, err error) {
	f.mu.Lock()
	f.asked = append(f.asked, ref)
	f.mu.Unlock()
	if f.err != nil {
		return nil, nil, f.err
	}
	return []Dataset{{Namespace: "postgres://db:5432", Name: "w.raw.orders"}},
		[]Dataset{{Namespace: "postgres://db:5432", Name: "w.mart.orders"}}, nil
}

func TestEmitterAddsTheDatasetsOfATaskThatSucceeded(t *testing.T) {
	s := &sink{}
	srv := httptest.NewServer(s)
	defer srv.Close()
	src := &fakeSource{}
	e, _, stop := startEmitter(t, srv.URL, "")
	e.SetDatasets(src)
	run := sampleRun()
	run.TenantID = "tenant-uuid"
	e.RunEnded(run, domain.DagRunStateFailed, time.Now())
	got := waitFor(t, s, 3)
	stop()

	tasks := map[string]map[string]any{}
	for _, ev := range got[1:] {
		tasks[dig(ev, "job", "name").(string)] = ev
	}
	extract := tasks["etl.extract"]
	if dig(extract, "inputs") == nil || len(extract["inputs"].([]any)) != 1 || len(extract["outputs"].([]any)) != 1 {
		t.Fatalf("extract datasets: inputs %v, outputs %v", extract["inputs"], extract["outputs"])
	}
	if out := extract["outputs"].([]any)[0].(map[string]any); out["namespace"] != "postgres://db:5432" || out["name"] != "w.mart.orders" {
		t.Errorf("output = %v", out)
	}
	if load := tasks["etl.load"]; len(load["inputs"].([]any)) != 0 || len(load["outputs"].([]any)) != 0 {
		t.Errorf("a failed task carries datasets: %v", load)
	}
	want := []TaskRef{{TenantID: "tenant-uuid", DagID: "etl", RunID: dagRunID, TaskID: "extract"}}
	if !reflect.DeepEqual(src.asked, want) {
		t.Errorf("asked = %+v, want %+v", src.asked, want)
	}
	if len(dig(got[0], "inputs").([]any)) != 0 {
		t.Errorf("the DAG event carries datasets: %v", got[0])
	}
}

func TestEmitterSendsATaskWhoseDatasetsCannotBeRead(t *testing.T) {
	s := &sink{}
	srv := httptest.NewServer(s)
	defer srv.Close()
	e, counts, stop := startEmitter(t, srv.URL, "")
	e.SetDatasets(&fakeSource{err: errors.New("xcom down")})
	run := sampleRun()
	run.States["load"] = domain.TaskStateSuccess
	e.RunEnded(run, domain.DagRunStateSuccess, time.Now())
	waitFor(t, s, 3)
	// The sink holds the third event before its answer reaches the
	// emitter: stopping now could cancel that send and count it failed.
	counted := waitCounted(t, counts, 3)
	stop()
	if counted[ResultSent] != 3 {
		t.Fatalf("counts = %v", counted)
	}
}

type fakeFetcher struct {
	entries map[string][]byte
	err     error
}

func (f fakeFetcher) Fetch(_ context.Context, key xcom.Key) (xcom.Entry, error) {
	if f.err != nil {
		return xcom.Entry{}, f.err
	}
	v, ok := f.entries[key.String()]
	if !ok {
		return xcom.Entry{}, xcom.ErrNotFound
	}
	return xcom.Entry{Value: v}, nil
}

func TestXComDatasetsNamesTheReportedRelations(t *testing.T) {
	ref := TaskRef{TenantID: "t1", DagID: "shop", RunID: dagRunID, TaskID: "build"}
	report := dataset.Report{
		Version:  dataset.ReportVersion,
		Location: dataset.Location{Adapter: "postgres", Host: "warehouse", Port: 6432},
		Inputs:   []dataset.Relation{{Database: "w", Schema: "raw", Name: "orders"}},
		Outputs: []dataset.Relation{
			{Database: "w", Schema: "mart", Name: "orders"},
			{Schema: "mart", Name: "no_database"},
		},
	}
	b, _ := json.Marshal(report) //nolint:errcheck // a plain struct
	key := xcom.Key{TenantID: "t1", DagID: "shop", RunID: dagRunID, TaskID: "build", Name: dataset.XComKey}
	src := NewXComDatasets(fakeFetcher{entries: map[string][]byte{key.String(): b}})
	in, out, err := src.TaskDatasets(context.Background(), ref)
	if err != nil {
		t.Fatal(err)
	}
	wantIn := []Dataset{{Namespace: "postgres://warehouse:6432", Name: "w.raw.orders"}}
	wantOut := []Dataset{{Namespace: "postgres://warehouse:6432", Name: "w.mart.orders"}}
	if !reflect.DeepEqual(in, wantIn) || !reflect.DeepEqual(out, wantOut) {
		t.Fatalf("datasets = %v %v", in, out)
	}

	other := ref
	other.TaskID = "untouched"
	if in, out, err := src.TaskDatasets(context.Background(), other); err != nil || in != nil || out != nil {
		t.Fatalf("a task with no report = %v %v %v", in, out, err)
	}
}

func TestXComDatasetsRefusesWhatItCannotRead(t *testing.T) {
	ref := TaskRef{TenantID: "t1", DagID: "shop", RunID: dagRunID, TaskID: "build"}
	key := xcom.Key{TenantID: "t1", DagID: "shop", RunID: dagRunID, TaskID: "build", Name: dataset.XComKey}
	for name, value := range map[string]string{
		"not json":      `{`,
		"other version": `{"version":99,"location":{"adapter":"postgres"},"inputs":[],"outputs":[]}`,
	} {
		t.Run(name, func(t *testing.T) {
			src := NewXComDatasets(fakeFetcher{entries: map[string][]byte{key.String(): []byte(value)}})
			if _, _, err := src.TaskDatasets(context.Background(), ref); err == nil {
				t.Fatal("no error")
			}
		})
	}
	if _, _, err := NewXComDatasets(fakeFetcher{err: errors.New("down")}).TaskDatasets(context.Background(), ref); err == nil {
		t.Fatal("a fetch error was not returned")
	}
}

func TestXComDatasetsBoundsWhatAReportCarries(t *testing.T) {
	ref := TaskRef{TenantID: "t1", DagID: "shop", RunID: dagRunID, TaskID: "build"}
	report := dataset.Report{Version: dataset.ReportVersion, Location: dataset.Location{Adapter: "bigquery"}}
	for range dataset.MaxRelations + 10 {
		report.Outputs = append(report.Outputs, dataset.Relation{Database: "p", Schema: "d", Name: "t"})
	}
	b, _ := json.Marshal(report) //nolint:errcheck // a plain struct
	key := xcom.Key{TenantID: "t1", DagID: "shop", RunID: dagRunID, TaskID: "build", Name: dataset.XComKey}
	_, out, err := NewXComDatasets(fakeFetcher{entries: map[string][]byte{key.String(): b}}).TaskDatasets(context.Background(), ref)
	if err != nil || len(out) != dataset.MaxRelations {
		t.Fatalf("%d outputs, err %v", len(out), err)
	}
}
