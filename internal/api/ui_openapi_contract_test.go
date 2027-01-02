package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/santhosh-tekuri/jsonschema/v6"
	"go.yaml.in/yaml/v3"
	"golang.org/x/text/language"
	"golang.org/x/text/message"

	"github.com/dexadata/dexaflow/internal/auth"
	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/ui"
	"github.com/dexadata/dexaflow/internal/xcom"
)

const airflowOpenAPIDir = "testdata/airflow-openapi"

// openAPIGapEntry is one allowlisted difference in known-gaps.yaml.
type openAPIGapEntry struct {
	Key    string `yaml:"key"`
	Reason string `yaml:"reason"`
	Issue  string `yaml:"issue"`
}

// openAPIGapFile is the root document of known-gaps.yaml.
type openAPIGapFile struct {
	Gaps []openAPIGapEntry `yaml:"gaps"`
}

// airflowOpenAPIDoc holds a parsed Airflow OpenAPI 3.1 document.
type airflowOpenAPIDoc struct {
	name       string
	paths      map[string]map[string]map[string]any
	components map[string]any
}

// TestEmbeddedOpenAPISpecsMatchBundleVersion ensures the pinned Airflow OpenAPI
// specs stay locked to the embedded UI bundle version.
func TestEmbeddedOpenAPISpecsMatchBundleVersion(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join(airflowOpenAPIDir, "VERSION"))
	if err != nil {
		t.Fatalf("read pinned OpenAPI VERSION: %v", err)
	}
	got := strings.TrimSpace(string(raw))
	want := ui.Version()
	if got != want {
		t.Fatalf("pinned OpenAPI VERSION = %q, embedded UI bundle VERSION = %q; run `make fetch-airflow-ui`", got, want)
	}
}

// TestEmbeddedBundleOpenAPIContract validates every GET response and every
// write request body used by the embedded Airflow UI bundle against the pinned
// Airflow OpenAPI 3.1 documents (#3278). Any unlisted mismatch fails the test,
// and any allowlisted entry in known-gaps.yaml that no longer triggers fails as
// stale so the list only shrinks.
func TestEmbeddedBundleOpenAPIContract(t *testing.T) {
	specs := []*airflowOpenAPIDoc{
		loadOpenAPISpec(t, "v2-rest-api-generated.yaml"),
		loadOpenAPISpec(t, "_private_ui.yaml"),
	}
	allowlist := loadOpenAPIGaps(t)
	getSrv := newContractTestServer(t)
	writeSrv := newContractTestServer(t)

	calls := sortedBundleCalls(extractEmbeddedBundleCalls(t))
	observed := map[string]bool{}

	for _, call := range calls {
		if embeddedBundleUnreachedCalls[call] {
			continue
		}
		spec, op := findOpenAPIOperation(specs, call.method, call.url)
		if op == nil {
			recordContractGap(observed, fmt.Sprintf("%s %s | missing from pinned OpenAPI specs", call.method, call.url))
			continue
		}
		if call.method == http.MethodGet {
			validateContractGet(t, getSrv, spec, op, call, observed)
			continue
		}
		validateContractWrite(t, writeSrv, spec, op, call, observed)
	}

	assertOpenAPIGapsMatch(t, allowlist, observed)
}

func loadOpenAPISpec(t *testing.T, name string) *airflowOpenAPIDoc {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(airflowOpenAPIDir, name))
	if err != nil {
		t.Fatalf("read %s: %v", name, err)
	}
	var doc map[string]any
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		t.Fatalf("parse %s: %v", name, err)
	}
	norm, ok := normalizeYAMLValue(doc).(map[string]any)
	if !ok {
		t.Fatalf("%s root is not a mapping", name)
	}
	paths := map[string]map[string]map[string]any{}
	if rawPaths, ok := norm["paths"].(map[string]any); ok {
		for p, item := range rawPaths {
			itemMap, ok := item.(map[string]any)
			if !ok {
				continue
			}
			ops := map[string]map[string]any{}
			for m, op := range itemMap {
				if opMap, ok := op.(map[string]any); ok {
					ops[strings.ToUpper(m)] = opMap
				}
			}
			paths[p] = ops
		}
	}
	comps, _ := norm["components"].(map[string]any)
	return &airflowOpenAPIDoc{name: name, paths: paths, components: comps}
}

func normalizeYAMLValue(v any) any {
	switch x := v.(type) {
	case map[string]any:
		out := make(map[string]any, len(x))
		for k, val := range x {
			out[k] = normalizeYAMLValue(val)
		}
		return out
	case map[any]any:
		out := make(map[string]any, len(x))
		for k, val := range x {
			out[fmt.Sprint(k)] = normalizeYAMLValue(val)
		}
		return out
	case []any:
		out := make([]any, len(x))
		for i, val := range x {
			out[i] = normalizeYAMLValue(val)
		}
		return out
	default:
		return v
	}
}

func loadOpenAPIGaps(t *testing.T) map[string]openAPIGapEntry {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(airflowOpenAPIDir, "known-gaps.yaml"))
	if err != nil {
		t.Fatalf("read known-gaps.yaml: %v", err)
	}
	var f openAPIGapFile
	if err := yaml.Unmarshal(raw, &f); err != nil {
		t.Fatalf("parse known-gaps.yaml: %v", err)
	}
	out := make(map[string]openAPIGapEntry, len(f.Gaps))
	for _, g := range f.Gaps {
		if g.Key == "" || g.Reason == "" {
			t.Fatalf("known-gaps.yaml entry must carry key and reason: %+v", g)
		}
		if _, dup := out[g.Key]; dup {
			t.Fatalf("duplicate key in known-gaps.yaml: %q", g.Key)
		}
		out[g.Key] = g
	}
	return out
}

func sortedBundleCalls(m map[embeddedBundleCall]bool) []embeddedBundleCall {
	out := make([]embeddedBundleCall, 0, len(m))
	for c := range m {
		out = append(out, c)
	}
	slices.SortFunc(out, func(a, b embeddedBundleCall) int {
		if a.url != b.url {
			return strings.Compare(a.url, b.url)
		}
		return strings.Compare(a.method, b.method)
	})
	return out
}

func findOpenAPIOperation(specs []*airflowOpenAPIDoc, method, path string) (spec *airflowOpenAPIDoc, op map[string]any) {
	for _, s := range specs {
		if ops, ok := s.paths[path]; ok {
			if found, ok := ops[method]; ok {
				return s, found
			}
		}
	}
	return nil, nil
}

// contractGetQuery supplies required query parameters for GET endpoints whose
// OpenAPI specification requires them.
var contractGetQuery = map[string]string{
	"/ui/structure/structure_data":               "dag_id=etl",
	"/ui/grid/ti_summaries/{dag_id}":             "run_ids=r1",
	"/ui/calendar/{dag_id}":                      "logical_date_gte=2026-01-01T00:00:00Z&logical_date_lte=2026-12-31T23:59:59Z",
	"/ui/dags/run_state_counts":                  "dag_ids=etl",
	"/ui/dags/recent_task_instance_state_counts": "dag_run_ids=1",
	"/ui/dashboard/historical_metrics_data":      "start_date=2026-01-01T00:00:00Z",
	"/ui/partitioned_dag_runs":                   "dag_id=etl",
	"/ui/pending_partitioned_dag_run/{dag_id}":   "partition_key=p1",
	"/api/v2/dags/{dag_id}/dagVersions/diff":     "base_version_number=1&target_version_number=1",
}

func validateContractGet(t *testing.T, srv *gin.Engine, spec *airflowOpenAPIDoc, op map[string]any, call embeddedBundleCall, observed map[string]bool) {
	t.Helper()
	target := resolveBundleURL(call.url)
	if q, ok := contractGetQuery[call.url]; ok {
		target += "?" + q
	}
	rec := doContractRequest(srv, http.MethodGet, target, "")
	if rec.Code == http.StatusNotImplemented || rec.Code == http.StatusNotFound {
		recordContractGap(observed, fmt.Sprintf("GET %s | status %d", call.url, rec.Code))
		return
	}
	if rec.Code != http.StatusOK {
		recordContractGap(observed, fmt.Sprintf("GET %s | status %d", call.url, rec.Code))
		return
	}
	mediaType, rawSchema := response200Schema(op)
	if rawSchema == nil {
		return
	}
	ct := rec.Header().Get("Content-Type")
	if strings.Contains(ct, "application/x-ndjson") || mediaType == "application/x-ndjson" {
		itemSchema := ndjsonItemSchema(call.url, rawSchema)
		compiled := compileOpenAPISchema(t, spec, call.method+" "+call.url+" response", itemSchema)
		validateNDJSONResponse(call.url, rec.Body.Bytes(), compiled, observed)
		return
	}
	if !strings.Contains(ct, "application/json") {
		return
	}
	compiled := compileOpenAPISchema(t, spec, call.method+" "+call.url+" response", rawSchema)
	validateJSONPayload("GET "+call.url, rec.Body.Bytes(), compiled, observed)
}

func ndjsonItemSchema(url string, fallback map[string]any) map[string]any {
	if url == "/ui/grid/ti_summaries/{dag_id}" {
		return map[string]any{"$ref": "#/components/schemas/GridTISummaries"}
	}
	return fallback
}

func validateNDJSONResponse(url string, body []byte, schema *jsonschema.Schema, observed map[string]bool) {
	for _, line := range bytes.Split(bytes.TrimSpace(body), []byte("\n")) {
		line = bytes.TrimSpace(line)
		if len(line) == 0 {
			continue
		}
		validateJSONPayload("GET "+url, line, schema, observed)
	}
}

func validateJSONPayload(prefix string, body []byte, schema *jsonschema.Schema, observed map[string]bool) {
	var val any
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	if err := dec.Decode(&val); err != nil {
		recordContractGap(observed, fmt.Sprintf("%s | invalid json: %v", prefix, err))
		return
	}
	if err := schema.Validate(val); err != nil {
		for _, leaf := range flattenSchemaErrors(err) {
			recordContractGap(observed, fmt.Sprintf("%s | %s", prefix, leaf))
		}
	}
}

// contractWriteBodies supplies representative spec-valid payloads for write
// routes called by the embedded UI bundle.
var contractWriteBodies = map[embeddedBundleCall]string{
	{http.MethodPost, "/api/v2/dags/{dag_id}/dagRuns"}:                                                               `{"logical_date":"2026-06-01T00:00:00Z","conf":{}}`,
	{http.MethodPatch, "/api/v2/dags/{dag_id}"}:                                                                      `{"is_paused":true}`,
	{http.MethodPatch, "/api/v2/dags/bulk"}:                                                                          `{"actions":[{"action":"update","entities":[{"dag_id":"etl","is_paused":true}]}]}`,
	{http.MethodPatch, "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}"}:                                                 `{"state":"success"}`,
	{http.MethodPatch, "/api/v2/dags/{dag_id}/dagRuns"}:                                                              `{"actions":[{"action":"delete","entities":["r1"]}]}`,
	{http.MethodPost, "/api/v2/dags/{dag_id}/clearTaskInstances"}:                                                    `{"dry_run":true,"task_ids":["extract"]}`,
	{http.MethodPost, "/api/v2/dags/{dag_id}/clearDagRuns"}:                                                          `{"dry_run":true}`,
	{http.MethodPost, "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/clear"}:                                            `{"dry_run":true}`,
	{http.MethodPost, "/api/v2/dags/{dag_id}/clearPartitions"}:                                                       `{"dry_run":true}`,
	{http.MethodPatch, "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}"}:                         `{"new_state":"success"}`,
	{http.MethodPatch, "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/dry_run"}:                 `{"new_state":"success"}`,
	{http.MethodPatch, "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}"}:             `{"new_state":"success"}`,
	{http.MethodPatch, "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}/dry_run"}:     `{"new_state":"success"}`,
	{http.MethodPatch, "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances"}:                                   `{"actions":[{"action":"update","entities":[{"task_id":"extract","new_state":"success"}]}]}`,
	{http.MethodPatch, "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskGroupInstances/{group_id}"}:                   `{"new_state":"success"}`,
	{http.MethodPatch, "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskGroupInstances/{group_id}/dry_run"}:           `{"new_state":"success"}`,
	{http.MethodPost, "/api/v2/variables"}:                                                                           `{"key":"new_var","value":"hello"}`,
	{http.MethodPatch, "/api/v2/variables/{variable_key}"}:                                                           `{"key":"k1","value":"updated"}`,
	{http.MethodPatch, "/api/v2/variables"}:                                                                          `{"actions":[{"action":"delete","entities":["k1"]}]}`,
	{http.MethodPost, "/api/v2/connections"}:                                                                         `{"connection_id":"c2","conn_type":"postgres","host":"db.example.com"}`,
	{http.MethodPatch, "/api/v2/connections/{connection_id}"}:                                                        `{"connection_id":"c1","conn_type":"postgres","host":"db.example.com"}`,
	{http.MethodPatch, "/api/v2/connections"}:                                                                        `{"actions":[{"action":"delete","entities":["c1"]}]}`,
	{http.MethodPost, "/api/v2/connections/test"}:                                                                    `{"connection_id":"c1","conn_type":"postgres","host":"db.example.com"}`,
	{http.MethodPost, "/api/v2/pools"}:                                                                               `{"name":"p2","slots":4}`,
	{http.MethodPatch, "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/{map_index}/hitlDetails"}: `{"chosen_options":["ok"]}`,
	{http.MethodPatch, "/api/v2/pools/{pool_name}"}:                                                                  `{"slots":8}`,
	{http.MethodPost, "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/xcomEntries"}:              `{"key":"k1","value":"v1"}`,
	{http.MethodPatch, "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/xcomEntries/{xcom_key}"}:  `{"value":"v2"}`,
	{http.MethodPut, "/api/v2/assets/{asset_id}/state-store/{key}"}:                                                  `{"value":1}`,
	{http.MethodPut, "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/state-store/{key}"}:         `{"value":1}`,
	{http.MethodPatch, "/api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/taskInstances/{task_id}/state-store/{key}"}:       `{"value":1}`,
	{http.MethodPost, "/ui/auth/token"}:                                                                              `{}`,
}

func validateContractWrite(t *testing.T, srv *gin.Engine, spec *airflowOpenAPIDoc, op map[string]any, call embeddedBundleCall, observed map[string]bool) {
	t.Helper()
	reqSchema := requestBodySchema(op)
	if reqSchema == nil {
		return
	}
	body, ok := contractWriteBodies[call]
	if !ok {
		recordContractGap(observed, fmt.Sprintf("%s %s | missing test request fixture", call.method, call.url))
		return
	}
	compiled := compileOpenAPISchema(t, spec, call.method+" "+call.url+" request", reqSchema)
	var val any
	dec := json.NewDecoder(strings.NewReader(body))
	dec.UseNumber()
	if err := dec.Decode(&val); err != nil {
		t.Fatalf("%s %s fixture is invalid JSON: %v", call.method, call.url, err)
	}
	if err := compiled.Validate(val); err != nil {
		t.Fatalf("%s %s fixture violates pinned OpenAPI request schema: %v", call.method, call.url, err)
	}
	rec := doContractRequest(srv, call.method, resolveBundleURL(call.url), body)
	if rec.Code == http.StatusNotImplemented || rec.Code == http.StatusBadRequest || rec.Code == http.StatusUnprocessableEntity {
		recordContractGap(observed, fmt.Sprintf("%s %s | request status %d", call.method, call.url, rec.Code))
	}
}

func doContractRequest(srv *gin.Engine, method, target, body string) *httptest.ResponseRecorder {
	var r *strings.Reader
	if body != "" {
		r = strings.NewReader(body)
	} else {
		r = strings.NewReader("")
	}
	req := httptest.NewRequestWithContext(context.Background(), method, target, r)
	req.Header.Set("Authorization", "Bearer engine")
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	return rec
}

func response200Schema(op map[string]any) (mediaType string, schema map[string]any) {
	responses, ok := op["responses"].(map[string]any)
	if !ok {
		return "", nil
	}
	resp, ok := responses["200"].(map[string]any)
	if !ok {
		return "", nil
	}
	content, ok := resp["content"].(map[string]any)
	if !ok {
		return "", nil
	}
	for _, mt := range []string{"application/json", "application/x-ndjson"} {
		media, ok := content[mt].(map[string]any)
		if !ok {
			continue
		}
		if s, ok := media["schema"].(map[string]any); ok {
			return mt, s
		}
	}
	return "", nil
}

func requestBodySchema(op map[string]any) map[string]any {
	rb, ok := op["requestBody"].(map[string]any)
	if !ok {
		return nil
	}
	content, ok := rb["content"].(map[string]any)
	if !ok {
		return nil
	}
	media, ok := content["application/json"].(map[string]any)
	if !ok {
		return nil
	}
	s, _ := media["schema"].(map[string]any)
	return s
}

func compileOpenAPISchema(t *testing.T, spec *airflowOpenAPIDoc, label string, root map[string]any) *jsonschema.Schema {
	t.Helper()
	doc := make(map[string]any, len(root)+2)
	for k, v := range root {
		doc[k] = v
	}
	doc["$schema"] = "https://json-schema.org/draft/2020-12/schema"
	if spec.components != nil {
		doc["components"] = spec.components
	}
	c := jsonschema.NewCompiler()
	if err := c.AddResource("schema.json", doc); err != nil {
		t.Fatalf("add schema resource for %s: %v", label, err)
	}
	sch, err := c.Compile("schema.json")
	if err != nil {
		t.Fatalf("compile schema for %s: %v", label, err)
	}
	return sch
}

func flattenSchemaErrors(err error) []string {
	var ve *jsonschema.ValidationError
	if !errors.As(err, &ve) {
		return []string{err.Error()}
	}
	var out []string
	walkValidationError(ve, &out)
	slices.Sort(out)
	return slices.Compact(out)
}

var contractPrinter = message.NewPrinter(language.English)

func walkValidationError(ve *jsonschema.ValidationError, out *[]string) {
	if len(ve.Causes) == 0 {
		loc := "/" + strings.Join(ve.InstanceLocation, "/")
		msg := strings.TrimSpace(ve.ErrorKind.LocalizedString(contractPrinter))
		*out = append(*out, loc+": "+msg)
		return
	}
	for _, cause := range ve.Causes {
		walkValidationError(cause, out)
	}
}

func recordContractGap(observed map[string]bool, key string) {
	observed[key] = true
}

func assertOpenAPIGapsMatch(t *testing.T, allowlist map[string]openAPIGapEntry, observed map[string]bool) {
	t.Helper()
	var unexpected []string
	for k := range observed {
		if _, ok := allowlist[k]; !ok {
			unexpected = append(unexpected, k)
		}
	}
	slices.Sort(unexpected)
	for _, k := range unexpected {
		t.Errorf("unlisted OpenAPI contract gap: %s", k)
	}

	var stale []string
	for k := range allowlist {
		if !observed[k] {
			stale = append(stale, k)
		}
	}
	slices.Sort(stale)
	for _, k := range stale {
		t.Errorf("stale entry in known-gaps.yaml (no longer occurs; remove it): %s", k)
	}
}

// newContractTestServer seeds every store with realistic fixture rows so list
// and detail responses validate actual object fields against Airflow's schemas.
func newContractTestServer(t *testing.T) *gin.Engine {
	t.Helper()
	ws, _ := newWorkspace(t)
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	end := now.Add(2 * time.Minute)
	sched := "0 5 * * *"
	desc := "fixture DAG"

	dag := domain.DAG{
		DagID:          "etl",
		Description:    desc,
		Schedule:       &sched,
		Owner:          "data-eng",
		Tags:           []string{"core"},
		IsActive:       true,
		CurrentVersion: "v1",
		LastParsedTime: &now,
	}
	run := domain.DagRun{
		DagID:       "etl",
		RunID:       "r1",
		LogicalDate: now,
		QueuedAt:    now,
		StartedAt:   &now,
		EndedAt:     &end,
		State:       domain.DagRunState("success"),
		RunType:     "manual",
		Version:     "v1",
		Conf:        json.RawMessage(`{"env":"dev"}`),
	}
	dur := 120.0
	ti := domain.TaskInstance{
		DagID:     "etl",
		RunID:     "r1",
		TaskID:    "extract",
		MapIndex:  -1,
		TryNumber: 1,
		MaxTries:  2,
		State:     domain.TaskState("success"),
		StartedAt: &now,
		EndedAt:   &end,
		Duration:  &dur,
		Operator:  "PythonOperator",
	}
	spec := domain.DAGSpec{
		DagID:      "etl",
		DagVersion: "v1",
		Image:      "ghcr.io/dexadata/etl@sha256:" + strings.Repeat("a", 64),
		Tasks: []domain.TaskSpec{
			{TaskID: "extract", Type: domain.TaskTypePython},
			{TaskID: "load", Type: domain.TaskTypePython, DependsOn: []string{"extract"}},
		},
	}

	return newTestServer(Dependencies{
		Observability: ObservabilityDeps{Logger: discardLogger()},
		Server:        ServerDeps{Pools: true},
		Auth: AuthDeps{
			Authenticator: engineAdmin{},
			RateLimiter:   auth.NewRateLimiter(1000, time.Minute),
			TokenTTLSecs:  900,
			AuthAudit:     &fakeAuthAudit{},
		},
		Issuers: IssuerDeps{
			TrustedIssuerBearer: scopedIssuer{},
			TrustedIssuerUsers:  &fakeIssuerUsers{user: linkedAdmin(), active: true},
		},
		UI: UIDeps{
			Workspace:  ws,
			ExamplesFS: fstest.MapFS{},
		},
		Stores: StoreDeps{
			Dags:        &fakeDagRepo{dags: []domain.DAG{dag}},
			DagRuns:     &fakeRunRepo{runs: []domain.DagRun{run}},
			Tasks:       &fakeTaskRepo{tis: []domain.TaskInstance{ti}},
			Versions:    &fakeVersionRepo{},
			Xcoms:       &fakeXComReader{entry: xcom.Entry{Value: json.RawMessage(`"v1"`)}, entries: []domain.XComEntryMeta{{Key: "k1", Timestamp: now, MapIndex: -1}}},
			Specs:       &fakeSpecReader{spec: spec},
			LatestRuns:  &fakeLatestRuns{byDag: map[string][]domain.DagRun{"etl": {run}}},
			TaskSummary: &fakeTaskSummary{tis: []domain.TaskInstance{ti}},
			DagVersions: &fakeVersionLister{versions: []domain.DagVersion{{ID: "01900000-0000-7000-8000-000000000001", Version: "v1", VersionNumber: 1, CreatedAt: now, IsCurrent: true}}},
			DagSources:  rolledBackSources(),
			DagListCounts: &fakeDagListCounts{
				counts: map[string]map[string]int{"etl": {"success": 1}},
				latest: map[string]string{"etl": "r1"},
				rows:   []domain.RunTaskStateCount{{DagID: "etl", RunID: "r1", RunState: domain.DagRunState("success"), TaskState: domain.TaskState("success"), Count: 1}},
				types:  []string{"CronTriggerTimetable"},
			},
			DashboardStats: &fakeStatsReader{},
			AuditLog: &fakeAuditReader{
				entries: []domain.AuditLogEntry{{ID: 1, When: now, Action: "dag.trigger", ResourceType: "dag", ResourceID: "etl", Owner: "admin"}},
				total:   1,
			},
			Variables:      &fakeVariableStore{vars: map[string]domain.Variable{"k1": {Key: "k1", Value: "v1"}}},
			Users:          &fakeUserStore{},
			UserAudit:      &fakeUserAudit{},
			Connections:    &fakeConnStore{conns: map[string]domain.Connection{"c1": {ConnID: "c1", ConnType: "postgres", Host: "db.example.com"}}},
			ConnectionTest: &fakeConnTester{},
			Pools:          &fakePoolStore{pools: map[string]domain.Pool{"p1": {Name: "p1", Slots: 4}}},
			Favorites:      &fakeFavoriteStore{},
			ImportErrors:   &fakeImportErrorStore{},
			APITokens:      &fakeAPITokens{},
			DbtManifests:   &fakeDbtManifests{},
		},
	})
}
