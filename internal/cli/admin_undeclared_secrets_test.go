package cli

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	apiclient "github.com/dexadata/dexaflow/pkg/client"
)

// undeclaredSecretsServer serves a DAG list and each DAG's current spec.
func undeclaredSecretsServer(t *testing.T, specs map[string]string) *httptest.Server {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("/api/v2/dags", func(w http.ResponseWriter, _ *http.Request) {
		dags := make([]apiclient.DAG, 0, len(specs))
		for _, id := range []string{"declares", "reads_all", "partial"} {
			if _, ok := specs[id]; ok {
				dags = append(dags, apiclient.DAG{DagId: strptr(id)})
			}
		}
		total := len(dags)
		writeJSON(t, w, apiclient.DAGCollection{Dags: &dags, TotalEntries: &total})
	})
	mux.HandleFunc("/api/v2/dags/", func(w http.ResponseWriter, r *http.Request) {
		id := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/api/v2/dags/"), "/spec")
		spec, ok := specs[id]
		if !ok || !strings.HasSuffix(r.URL.Path, "/spec") {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(spec))
	})
	return httptest.NewServer(mux)
}

// The listing names, per DAG and kind, the tasks that receive nothing of that
// kind under auth.secret_scoping: enforce, and leaves out a DAG that declares
// what it uses (#3070).
func TestUndeclaredSecretsListsWhatEnforceTakesAway(t *testing.T) {
	t.Parallel()
	srv := undeclaredSecretsServer(t, map[string]string{
		"declares":  `{"dag_id":"declares","variables":["v"],"connections":["c"],"tasks":[{"task_id":"t"}]}`,
		"reads_all": `{"dag_id":"reads_all","tasks":[{"task_id":"extract"},{"task_id":"load"}]}`,
		"partial":   `{"dag_id":"partial","tasks":[{"task_id":"a","connections":["pg"]},{"task_id":"b"}]}`,
	})
	defer srv.Close()

	var sb strings.Builder
	n, err := listUndeclaredSecrets(context.Background(), &sb, newTestClient(t, srv.URL), nil)
	if err != nil {
		t.Fatalf("listUndeclaredSecrets: %v", err)
	}
	// Column widths vary; compare each line with its spaces collapsed.
	split := strings.Split(sb.String(), "\n")
	rows := make([]string, 0, len(split))
	for _, l := range split {
		rows = append(rows, strings.Join(strings.Fields(l), " "))
	}
	out := strings.Join(rows, "\n")
	if n != 2 {
		t.Errorf("DAGs with undeclared tasks = %d, want 2; output:\n%s", n, out)
	}
	for _, want := range []string{
		"reads_all variables extract, load",
		"reads_all connections extract, load",
		"partial variables a, b",
		"partial connections b",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("output lacks %q:\n%s", want, out)
		}
	}
	if strings.Contains(out, "\ndeclares ") {
		t.Errorf("a DAG that declares what it uses is listed:\n%s", out)
	}
}

func TestUndeclaredSecretsSaysSoWhenEveryDAGDeclares(t *testing.T) {
	t.Parallel()
	srv := undeclaredSecretsServer(t, map[string]string{
		"declares": `{"dag_id":"declares","variables":["v"],"connections":["c"],"tasks":[{"task_id":"t"}]}`,
	})
	defer srv.Close()
	var sb strings.Builder
	n, err := listUndeclaredSecrets(context.Background(), &sb, newTestClient(t, srv.URL), nil)
	if err != nil || n != 0 {
		t.Fatalf("n = %d, err = %v", n, err)
	}
	if !strings.Contains(sb.String(), "Every DAG declares") {
		t.Errorf("output does not say every DAG declares:\n%s", sb.String())
	}
}
