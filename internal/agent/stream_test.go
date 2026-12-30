package agent

import (
	"context"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	agentv1 "github.com/dexadata/dexaflow/proto/agent/v1"
)

// The secret of every connection in these tests. It must never reach the
// engine's environment, the agent's log lines or the task's failure message.
const streamTestSecret = "s3cr3t-p@ss"

// engineCmd is a CommandRunner double for the engine binary: it reads the
// contract files while the process "runs", since the agent removes them once
// it exits.
type engineCmd struct {
	argv, env   []string
	taskFile    []byte
	connFile    []byte
	connMode    os.FileMode
	taskMode    os.FileMode
	dirMode     os.FileMode
	result      string
	exitCode    int
	readErr     error
	taskPath    string
	connPath    string
	resultPath  string
	writeResult bool
	// skip, when set, is written to the skip file before exiting with
	// exitCode, as the engine does for a data task with no split.
	skip     string
	skipPath string
	// final, when set, is written to the final failure file before exiting
	// with exitCode, as the engine does for a failure a retry repeats.
	final     string
	finalPath string
}

func (c *engineCmd) Run(_ context.Context, argv, env []string, _, _ io.Writer) (int, error) {
	c.argv, c.env = argv, env
	c.taskPath = envValue(env, "DEXAFLOW_STREAM_TASK_FILE")
	c.connPath = envValue(env, "DEXAFLOW_STREAM_CONNECTIONS_FILE")
	c.resultPath = envValue(env, "DEXAFLOW_STREAM_RESULT_FILE")
	read := func(path string) ([]byte, os.FileMode) {
		b, err := os.ReadFile(path) //nolint:gosec // a test temp file
		if err != nil {
			c.readErr = err
			return nil, 0
		}
		info, err := os.Stat(path)
		if err != nil {
			c.readErr = err
			return nil, 0
		}
		return b, info.Mode().Perm()
	}
	c.taskFile, c.taskMode = read(c.taskPath)
	c.connFile, c.connMode = read(c.connPath)
	if info, err := os.Stat(filepath.Dir(c.connPath)); err == nil {
		c.dirMode = info.Mode().Perm()
	}
	c.finalPath = envValue(env, "DEXAFLOW_STREAM_FINAL_FAILURE_FILE")
	if c.final != "" && c.finalPath != "" {
		if err := os.WriteFile(c.finalPath, []byte(c.final), 0o600); err != nil {
			return 1, err
		}
	}
	c.skipPath = envValue(env, "DEXAFLOW_STREAM_SKIP_FILE")
	if c.skip != "" && c.skipPath != "" {
		if err := os.WriteFile(c.skipPath, []byte(c.skip), 0o600); err != nil {
			c.readErr = err
		}
	}
	if c.writeResult && c.resultPath != "" {
		if err := os.WriteFile(c.resultPath, []byte(c.result), 0o600); err != nil {
			c.readErr = err
		}
	}
	return c.exitCode, nil
}

func streamSpec() *agentv1.TaskSpec {
	return &agentv1.TaskSpec{
		TenantId: "t1", DagId: "etl", DagVersion: "v7", RunId: "run-uuid", AirflowRunId: "manual__2026-12-26",
		TaskId: "orders.data", TryNumber: 2, AttemptEpoch: 3, Operator: "stream",
		LogicalDate:         "2026-12-26T00:00:00Z",
		DataIntervalStart:   "2026-12-25T00:00:00Z",
		DataIntervalEnd:     "2026-12-26T00:00:00Z",
		DeclaredConnections: []string{"pg_main", "lake"},
		StreamJson: `{"name":"orders","role":"data","source":{"conn_id":"pg_main","table":"public.orders"},` +
			`"sink":{"conn_id":"lake","path":"raw/orders"}}`,
	}
}

func streamClient(spec *agentv1.TaskSpec) *fakeClient {
	return &fakeClient{
		spec: spec,
		vars: map[string]string{"api_key": streamTestSecret},
		conns: map[string]string{
			"pg_main": "postgres://loader:" + strings.ReplaceAll(streamTestSecret, "@", "%40") +
				"@db.internal:6432/sales?sslmode=require",
			"lake": `{"conn_type":"aws","login":"AKIA1","password":"` + streamTestSecret +
				`","extra":{"region_name":"us-east-1","endpoint_url":"http://minio:9000"}}`,
			"unrelated": "postgres://other:" + streamTestSecret + "@other/db",
		},
	}
}

// BuildCommand runs the engine binary's stream mode for a stream task, from
// DEXAFLOW_ENGINE_BINARY when it is set.
func TestBuildCommandStream(t *testing.T) {
	t.Setenv("DEXAFLOW_ENGINE_BINARY", "")
	argv, err := BuildCommand("stream", "", "")
	if err != nil || strings.Join(argv, " ") != "dexaflow-engine stream" {
		t.Fatalf("BuildCommand(stream) = %v, %v; want dexaflow-engine stream", argv, err)
	}
	t.Setenv("DEXAFLOW_ENGINE_BINARY", "/opt/engine/bin/dexaflow-engine")
	argv, _ = BuildCommand("stream", "", "")
	if argv[0] != "/opt/engine/bin/dexaflow-engine" || argv[1] != "stream" {
		t.Errorf("BuildCommand(stream) with DEXAFLOW_ENGINE_BINARY = %v", argv)
	}
}

// A stream task runs the engine with its task file and the typed fields of
// the connections the task declares (ADR 0126 item 3, ADR 0129 item 5), and
// no credential in the environment.
func TestRunnerRunsAStreamThroughTheEngine(t *testing.T) {
	client := streamClient(streamSpec())
	cmd := &engineCmd{writeResult: true, result: `{"marker":"staging/orders/g/orders.data/2.3/_done.json"}`}
	sink := &recordingSink{}
	r := newRunner(client, &fakeCmd{}, sink)
	r.Cmd = cmd
	r.ReturnPath = filepath.Join(t.TempDir(), "return_value.json")
	r.MetricsPath = filepath.Join(t.TempDir(), "outcome_metrics.json")
	r.TmpDir = filepath.Join(t.TempDir(), "tmp")

	if err := r.Run(context.Background()); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if cmd.readErr != nil {
		t.Fatalf("reading the contract files: %v", cmd.readErr)
	}
	if last := client.states[len(client.states)-1]; last != agentv1.TaskState_TASK_STATE_SUCCESS {
		t.Fatalf("final state = %v, want success", last)
	}
	if len(cmd.argv) != 2 || cmd.argv[1] != "stream" {
		t.Errorf("argv = %v, want the engine's stream mode", cmd.argv)
	}

	var task struct {
		Version int `json:"version"`
		Task    struct {
			TenantID          string `json:"tenant_id"`
			DagID             string `json:"dag_id"`
			DagVersion        string `json:"dag_version"`
			RunID             string `json:"run_id"`
			AirflowRunID      string `json:"airflow_run_id"`
			TaskID            string `json:"task_id"`
			TryNumber         int    `json:"try_number"`
			AttemptEpoch      int64  `json:"attempt_epoch"`
			LogicalDate       string `json:"logical_date"`
			DataIntervalStart string `json:"data_interval_start"`
			DataIntervalEnd   string `json:"data_interval_end"`
		} `json:"task"`
		Stream map[string]any `json:"stream"`
	}
	if err := json.Unmarshal(cmd.taskFile, &task); err != nil {
		t.Fatalf("task file %s: %v", cmd.taskFile, err)
	}
	if task.Version != 1 || task.Task.TenantID != "t1" || task.Task.DagID != "etl" || task.Task.DagVersion != "v7" ||
		task.Task.RunID != "run-uuid" || task.Task.AirflowRunID != "manual__2026-12-26" || task.Task.TaskID != "orders.data" ||
		task.Task.TryNumber != 2 || task.Task.AttemptEpoch != 3 || task.Task.LogicalDate != "2026-12-26T00:00:00Z" ||
		task.Task.DataIntervalStart != "2026-12-25T00:00:00Z" || task.Task.DataIntervalEnd != "2026-12-26T00:00:00Z" {
		t.Errorf("task file identity = %+v", task)
	}
	if task.Stream["name"] != "orders" || task.Stream["role"] != "data" {
		t.Errorf("task file stream = %v, want the spec's stream", task.Stream)
	}

	var conns struct {
		Connections map[string]typedConnection `json:"connections"`
	}
	if err := json.Unmarshal(cmd.connFile, &conns); err != nil {
		t.Fatalf("connections file: %v", err)
	}
	if len(conns.Connections) != 2 {
		t.Fatalf("connections = %v, want exactly pg_main and lake", keysOf(conns.Connections))
	}
	pg, port := conns.Connections["pg_main"], 6432
	if pg.ConnType != "postgres" || pg.Host != "db.internal" || pg.Port == nil || *pg.Port != port ||
		pg.Database != "sales" || pg.User != "loader" || pg.Secret != streamTestSecret || pg.Extras["sslmode"] != "require" {
		t.Errorf("pg_main = %+v", pg)
	}
	lake := conns.Connections["lake"]
	if lake.ConnType != "aws" || lake.User != "AKIA1" || lake.Secret != streamTestSecret || lake.Port != nil ||
		lake.Extras["region_name"] != "us-east-1" || lake.Extras["endpoint_url"] != "http://minio:9000" {
		t.Errorf("lake = %+v", lake)
	}
	if cmd.connMode != 0o600 || cmd.taskMode != 0o600 || cmd.dirMode != 0o700 {
		t.Errorf("modes: connections %o, task %o, dir %o; want 600, 600, 700", cmd.connMode, cmd.taskMode, cmd.dirMode)
	}

	for _, kv := range cmd.env {
		if strings.HasPrefix(kv, "AIRFLOW_CONN_") || strings.HasPrefix(kv, "AIRFLOW_VAR_") || strings.Contains(kv, streamTestSecret) {
			t.Errorf("engine env carries a credential: %q", kv)
		}
	}
	if envValue(cmd.env, "DEXAFLOW_ATTEMPT_EPOCH") != "3" {
		t.Errorf("DEXAFLOW_ATTEMPT_EPOCH = %q, want 3", envValue(cmd.env, "DEXAFLOW_ATTEMPT_EPOCH"))
	}
	if n := countEnv(cmd.env, "DEXAFLOW_ATTEMPT_EPOCH"); n != 1 {
		t.Errorf("DEXAFLOW_ATTEMPT_EPOCH is set %d times, want once", n)
	}
	if got := envValue(cmd.env, "DEXAFLOW_TASK_METRICS_PATH"); got != r.MetricsPath {
		t.Errorf("DEXAFLOW_TASK_METRICS_PATH = %q, want the metrics path %q, so the engine can report rows and bytes", got, r.MetricsPath)
	}
	if cmd.resultPath != r.ReturnPath {
		t.Errorf("result file = %q, want the return value path %q", cmd.resultPath, r.ReturnPath)
	}
	if len(client.pushed) != 1 || !strings.Contains(string(client.pushed[0].GetValue()), "_done.json") {
		t.Errorf("pushed = %v, want the engine's result as the return value", client.pushed)
	}
	for _, line := range sink.lines {
		if strings.Contains(line, streamTestSecret) {
			t.Errorf("log line carries a credential: %q", line)
		}
	}
	for _, path := range []string{cmd.taskPath, cmd.connPath, filepath.Dir(cmd.connPath)} {
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			t.Errorf("%s still exists after the run (err %v), want it removed", path, err)
		}
	}
}

// The connections file holds every connection the task declares, once, and
// none it was delivered without declaring: the agent never reads the stream
// spec for them, so a connector that needs a third connection (staging,
// catalog) needs no agent change (ADR 0129 item 5).
func TestStreamConnectionsAreTheDeclaredOnes(t *testing.T) {
	spec := streamSpec()
	spec.DeclaredConnections = []string{"pg_main", "lake", "catalog", "pg_main"}
	client := streamClient(spec)
	client.conns["catalog"] = "http://catalog.internal"
	cmd := &engineCmd{}
	r := newRunner(client, &fakeCmd{}, &recordingSink{})
	r.Cmd = cmd
	if err := r.Run(context.Background()); err != nil {
		t.Fatalf("Run: %v", err)
	}
	var conns struct {
		Connections map[string]typedConnection `json:"connections"`
	}
	if err := json.Unmarshal(cmd.connFile, &conns); err != nil {
		t.Fatalf("connections file %s: %v", cmd.connFile, err)
	}
	got := keysOf(conns.Connections)
	slices.Sort(got)
	if !slices.Equal(got, []string{"catalog", "lake", "pg_main"}) {
		t.Fatalf("connections = %v, want catalog, lake and pg_main", got)
	}
	if conns.Connections["catalog"].Host != "catalog.internal" {
		t.Errorf("catalog = %+v", conns.Connections["catalog"])
	}
}

// The engine starts from an allow list, not from the agent's environment
// minus the connections: the agent's token, the pod's secrets and cloud keys,
// and the DAG's own environment never reach it. What it gets on purpose: the
// process basics, the workload identity file pointers a cloud SDK reads, and
// the contract variables, the task state store socket among them (ADR 0126
// item 3, ADR 0127 item 10).
func TestStreamEngineEnvironmentIsAnAllowList(t *testing.T) {
	spec := streamSpec()
	spec.Environment = map[string]string{"DAG_SETTING": "from-the-dag", "SNOWFLAKE_PASSWORD": streamTestSecret}
	client := streamClient(spec)
	cmd := &engineCmd{}
	r := newRunner(client, &fakeCmd{}, &recordingSink{})
	r.Cmd = cmd
	r.TmpDir = filepath.Join(t.TempDir(), "tmp")
	r.HomeDir = filepath.Join(t.TempDir(), "home")
	r.Env = []string{
		"PATH=/usr/bin", "HOME=/root", "TZ=UTC", "LANG=C.UTF-8",
		"AWS_ROLE_ARN=arn:aws:iam::1:role/r", "AWS_WEB_IDENTITY_TOKEN_FILE=/var/run/token", "AWS_REGION=us-east-1",
		"LEOFLOW_AGENT_TOKEN=" + streamTestSecret, "DEXAFLOW_AGENT_TOKEN=" + streamTestSecret,
		"API_SECRET=" + streamTestSecret, "GITHUB_TOKEN=" + streamTestSecret, "DB_PASSWORD=" + streamTestSecret,
		"AWS_ACCESS_KEY_ID=AKIA2", "AWS_SECRET_ACCESS_KEY=" + streamTestSecret, "AWS_SESSION_TOKEN=" + streamTestSecret,
		"GOOGLE_APPLICATION_CREDENTIALS=/secrets/key.json", "AZURE_CLIENT_SECRET=" + streamTestSecret,
		"LEOFLOW_SERVER_ADDR=server:9090",
		"TRACEPARENT=00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01", "TRACESTATE=k=v",
		"OTEL_EXPORTER_OTLP_ENDPOINT=http://collector:4318", "OTEL_EXPORTER_OTLP_PROTOCOL=http/protobuf",
		"OTEL_SERVICE_NAME=engine", "OTEL_RESOURCE_ATTRIBUTES=k8s.pod.name=p", "OTEL_TRACES_SAMPLER=parentbased_always_on",
		"OTEL_EXPORTER_OTLP_HEADERS=authorization=" + streamTestSecret,
		"OTEL_EXPORTER_OTLP_TRACES_HEADERS=authorization=" + streamTestSecret,
	}
	if err := r.Run(context.Background()); err != nil {
		t.Fatalf("Run: %v", err)
	}
	names := map[string]bool{}
	for _, kv := range cmd.env {
		name, _, _ := strings.Cut(kv, "=")
		if names[name] {
			t.Errorf("engine env sets %s twice", name)
		}
		names[name] = true
		if strings.Contains(kv, streamTestSecret) {
			t.Errorf("engine env carries a secret: %s=...", name)
		}
	}
	for _, name := range []string{
		"LEOFLOW_AGENT_TOKEN", "DEXAFLOW_AGENT_TOKEN", "API_SECRET", "GITHUB_TOKEN", "DB_PASSWORD",
		"AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN", "GOOGLE_APPLICATION_CREDENTIALS",
		"AZURE_CLIENT_SECRET", "LEOFLOW_SERVER_ADDR", "DAG_SETTING", "SNOWFLAKE_PASSWORD",
		"PYTHONUNBUFFERED", "LEOFLOW_RETURN_VALUE_PATH", "AIRFLOW_CTX_DAG_ID",
		"OTEL_EXPORTER_OTLP_HEADERS", "OTEL_EXPORTER_OTLP_TRACES_HEADERS",
	} {
		if names[name] {
			t.Errorf("engine env has %s, which is not on the allow list", name)
		}
	}
	for _, name := range []string{
		"PATH", "TZ", "LANG", "AWS_ROLE_ARN", "AWS_WEB_IDENTITY_TOKEN_FILE", "AWS_REGION",
		"DEXAFLOW_STREAM_TASK_FILE", "DEXAFLOW_STREAM_CONNECTIONS_FILE", "DEXAFLOW_ATTEMPT_EPOCH",
		"DEXAFLOW_TASK_STATE_SOCKET",
		"TRACEPARENT", "TRACESTATE", "OTEL_EXPORTER_OTLP_ENDPOINT", "OTEL_EXPORTER_OTLP_PROTOCOL",
		"OTEL_SERVICE_NAME", "OTEL_RESOURCE_ATTRIBUTES", "OTEL_TRACES_SAMPLER",
	} {
		if !names[name] {
			t.Errorf("engine env lacks %s", name)
		}
	}
	if got := envValue(cmd.env, "TMPDIR"); got != r.TmpDir {
		t.Errorf("TMPDIR = %q, want the attempt's %q", got, r.TmpDir)
	}
	if got := envValue(cmd.env, "HOME"); !strings.HasPrefix(got, r.HomeDir) {
		t.Errorf("HOME = %q, want the attempt's under %q", got, r.HomeDir)
	}
}

// The contract files go under EngineDir when it is set: the Local edition
// points it at a directory the server removes when the agent process exits,
// however it exits, so a SIGKILLed agent leaves no credential on the host.
func TestStreamFilesGoUnderTheEngineDir(t *testing.T) {
	client := streamClient(streamSpec())
	cmd := &engineCmd{}
	r := newRunner(client, &fakeCmd{}, &recordingSink{})
	r.Cmd = cmd
	r.EngineDir = filepath.Join(t.TempDir(), "engine")
	r.TmpDir = filepath.Join(t.TempDir(), "tmp")
	if err := r.Run(context.Background()); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if filepath.Dir(filepath.Dir(cmd.connPath)) != r.EngineDir {
		t.Errorf("connections file %q, want it in a directory under %q", cmd.connPath, r.EngineDir)
	}
}

// Without EngineDir the files go under the attempt's TMPDIR, which a warm
// worker wipes before the next attempt.
func TestStreamFilesFallBackToTheAttemptTmpDir(t *testing.T) {
	client := streamClient(streamSpec())
	cmd := &engineCmd{}
	r := newRunner(client, &fakeCmd{}, &recordingSink{})
	r.Cmd = cmd
	r.TmpDir = filepath.Join(t.TempDir(), "tmp")
	if err := r.Run(context.Background()); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if filepath.Dir(filepath.Dir(cmd.connPath)) != r.TmpDir {
		t.Errorf("connections file %q, want it in a directory under %q", cmd.connPath, r.TmpDir)
	}
}

// A connection the task declares but was not given fails the task before
// the engine starts, naming the connection and no credential.
func TestRunnerFailsAStreamWithAMissingConnection(t *testing.T) {
	client := streamClient(streamSpec())
	delete(client.conns, "lake")
	cmd := &engineCmd{}
	r := newRunner(client, &fakeCmd{}, &recordingSink{})
	r.Cmd = cmd
	_ = r.Run(context.Background())
	if cmd.argv != nil {
		t.Fatalf("engine ran with argv %v, want it never started", cmd.argv)
	}
	last := client.reports[len(client.reports)-1]
	if last.GetState() != agentv1.TaskState_TASK_STATE_FAILED || !strings.Contains(last.GetErrorMessage(), `"lake"`) {
		t.Fatalf("last report = %v %q, want failed naming \"lake\"", last.GetState(), last.GetErrorMessage())
	}
	if strings.Contains(last.GetErrorMessage(), streamTestSecret) {
		t.Errorf("failure message carries a credential: %q", last.GetErrorMessage())
	}
}

// A missing or unparsable stream spec, or a connection that does not parse,
// fails the task before the engine starts, and no message echoes the
// connection value. The spec's fields are the engine's to check.
func TestRunnerFailsABadStreamSpec(t *testing.T) {
	cases := map[string]struct {
		mutate func(*agentv1.TaskSpec, *fakeClient)
		want   string
	}{
		"no stream": {func(s *agentv1.TaskSpec, _ *fakeClient) { s.StreamJson = "" }, "no stream"},
		"not json":  {func(s *agentv1.TaskSpec, _ *fakeClient) { s.StreamJson = "{" }, "stream spec"},
		"bad uri": {func(_ *agentv1.TaskSpec, c *fakeClient) {
			c.conns["pg_main"] = "db.internal:" + streamTestSecret
		}, `"pg_main"`},
		"extra not an object": {func(_ *agentv1.TaskSpec, c *fakeClient) {
			c.conns["lake"] = `{"conn_type":"aws","password":"` + streamTestSecret + `","extra":"[1,2]"}`
		}, `"lake"`},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			spec := streamSpec()
			client := streamClient(spec)
			tc.mutate(spec, client)
			cmd := &engineCmd{}
			r := newRunner(client, &fakeCmd{}, &recordingSink{})
			r.Cmd = cmd
			_ = r.Run(context.Background())
			if cmd.argv != nil {
				t.Fatalf("engine ran, want it never started")
			}
			last := client.reports[len(client.reports)-1]
			if last.GetState() != agentv1.TaskState_TASK_STATE_FAILED || !strings.Contains(last.GetErrorMessage(), tc.want) {
				t.Fatalf("last report = %v %q, want failed naming %q", last.GetState(), last.GetErrorMessage(), tc.want)
			}
			if strings.Contains(last.GetErrorMessage(), streamTestSecret) {
				t.Errorf("failure message carries a credential: %q", last.GetErrorMessage())
			}
		})
	}
}

// A non stream task keeps its AIRFLOW_CONN_* environment and gets no engine
// contract files.
func TestBuildEnvLeavesOtherTasksAlone(t *testing.T) {
	client := streamClient(&agentv1.TaskSpec{Operator: "bash", Entrypoint: "echo"})
	r := newRunner(client, &fakeCmd{}, &recordingSink{})
	env, err := r.buildEnv(context.Background(), client.spec)
	if err != nil {
		t.Fatal(err)
	}
	if envValue(env, "AIRFLOW_CONN_PG_MAIN") == "" || envValue(env, "DEXAFLOW_STREAM_TASK_FILE") != "" {
		t.Errorf("bash env = %v, want its connections and no stream files", env)
	}
}

func keysOf[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}

// A commit task gets the recorded return values of the tasks it depends on,
// and of their ancestors, in the task file's upstream map (ADR 0127 items 2
// and 4): the data tasks' markers and the plan's generation. An upstream with
// no value, or one that is not JSON, is left out; the engine names what it
// lacks.
func TestStreamTaskFileCarriesTheUpstreamReturnValues(t *testing.T) {
	spec := streamSpec()
	spec.TaskId = "orders.commit"
	spec.StreamJson = strings.Replace(spec.GetStreamJson(), `"role":"data"`, `"role":"commit"`, 1)
	spec.DependsOn = []string{"orders.data", "orders.data_1"}
	spec.XcomAncestors = []string{"orders.plan", "prepare"}
	client := streamClient(spec)
	client.xcom = map[string]*agentv1.FetchXComResponse{
		"orders.plan":   {Value: []byte(`{"dexaflow_stream":"plan","stream":"orders"}`)},
		"orders.data":   {Value: []byte(`{"dexaflow_stream":"data","marker":"m"}`)},
		"orders.data_1": {Value: []byte(`not json`)},
	}
	cmd := &engineCmd{writeResult: true, result: `{"dexaflow_stream":"commit"}`}
	r := newRunner(client, &fakeCmd{}, &recordingSink{})
	r.Cmd = cmd
	r.ReturnPath = filepath.Join(t.TempDir(), "return_value.json")
	r.TmpDir = filepath.Join(t.TempDir(), "tmp")
	if err := r.Run(context.Background()); err != nil {
		t.Fatalf("Run: %v", err)
	}
	var task struct {
		Upstream map[string]json.RawMessage `json:"upstream"`
	}
	if err := json.Unmarshal(cmd.taskFile, &task); err != nil {
		t.Fatalf("task file %s: %v", cmd.taskFile, err)
	}
	if len(task.Upstream) != 2 {
		t.Fatalf("upstream = %v, want orders.plan and orders.data only", keysOf(task.Upstream))
	}
	if string(task.Upstream["orders.plan"]) != `{"dexaflow_stream":"plan","stream":"orders"}` ||
		string(task.Upstream["orders.data"]) != `{"dexaflow_stream":"data","marker":"m"}` {
		t.Errorf("upstream = %s", cmd.taskFile)
	}
}

// A data task the plan left without a split skips itself (the static fan
// out of ADR 0126 item 11): the engine writes the reason to the skip file the
// agent names and exits with the skip code, and the agent reports the
// attempt skipped and pushes no return value, so the commit reads no marker
// for it.
func TestRunnerSkipsAStreamDataTaskWithNoSplit(t *testing.T) {
	client := streamClient(streamSpec())
	cmd := &engineCmd{skip: "stream orders: data task 2 of 3 has no split", exitCode: skipExitCode}
	r := newRunner(client, &fakeCmd{}, &recordingSink{})
	r.Cmd = cmd
	dir := t.TempDir()
	r.ReturnPath = filepath.Join(dir, "return_value.json")
	r.SkipPath = filepath.Join(dir, "skip.txt")
	r.TmpDir = filepath.Join(dir, "tmp")

	if err := r.Run(context.Background()); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if cmd.skipPath != r.SkipPath {
		t.Fatalf("DEXAFLOW_STREAM_SKIP_FILE = %q, want the runner's skip path %q", cmd.skipPath, r.SkipPath)
	}
	if last := client.states[len(client.states)-1]; last != agentv1.TaskState_TASK_STATE_SKIPPED {
		t.Fatalf("final state = %v, want skipped", last)
	}
	if len(client.pushed) != 0 {
		t.Errorf("pushed = %v, want no return value from a skipped data task", client.pushed)
	}
}

// The skip code alone, with no skip file, is an ordinary failure, as for
// every other task kind: an engine that crashes with 99 never reads as a
// data task with no work.
func TestRunnerFailsAStreamExitingWithTheSkipCodeAndNoFile(t *testing.T) {
	client := streamClient(streamSpec())
	cmd := &engineCmd{exitCode: skipExitCode}
	r := newRunner(client, &fakeCmd{}, &recordingSink{})
	r.Cmd = cmd
	dir := t.TempDir()
	r.ReturnPath = filepath.Join(dir, "return_value.json")
	r.SkipPath = filepath.Join(dir, "skip.txt")
	r.TmpDir = filepath.Join(dir, "tmp")

	_ = r.Run(context.Background())
	if last := client.states[len(client.states)-1]; last != agentv1.TaskState_TASK_STATE_FAILED {
		t.Fatalf("final state = %v, want failed", last)
	}
}

// A failure a retry repeats (the engine's exit 3 and 4) is reported final:
// the engine writes its reason to the final failure file the agent names,
// and the scheduler does not spend the task's retries on it (#3144).
func TestRunnerReportsAStreamFailureARetryRepeatsAsFinal(t *testing.T) {
	client := streamClient(streamSpec())
	cmd := &engineCmd{final: "invalid stream: unknown cursor column", exitCode: 3}
	r := newRunner(client, &fakeCmd{}, &recordingSink{})
	r.Cmd = cmd
	dir := t.TempDir()
	r.ReturnPath = filepath.Join(dir, "return_value.json")
	r.FinalFailurePath = filepath.Join(dir, "final_failure.txt")
	r.TmpDir = filepath.Join(dir, "tmp")

	_ = r.Run(context.Background())
	if cmd.finalPath != r.FinalFailurePath {
		t.Fatalf("DEXAFLOW_STREAM_FINAL_FAILURE_FILE = %q, want the runner's final failure path %q", cmd.finalPath, r.FinalFailurePath)
	}
	last := client.reports[len(client.reports)-1]
	if last.GetState() != agentv1.TaskState_TASK_STATE_FAILED || last.GetExitCode() != 3 || !last.GetFinal() {
		t.Fatalf("last report = %v exit %d final %v, want failed, 3, final", last.GetState(), last.GetExitCode(), last.GetFinal())
	}
}

// An ordinary engine failure (exit 1, no file) keeps the task's retries, and
// so does a runner with no final failure path, which names no file.
func TestRunnerKeepsTheRetriesOfAnOrdinaryStreamFailure(t *testing.T) {
	for _, tc := range []struct {
		name      string
		finalPath bool
		cmd       *engineCmd
	}{
		{"exit 1 and no file", true, &engineCmd{exitCode: 1}},
		{"no path named", false, &engineCmd{final: "x", exitCode: 3}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := streamClient(streamSpec())
			r := newRunner(client, &fakeCmd{}, &recordingSink{})
			r.Cmd = tc.cmd
			dir := t.TempDir()
			r.ReturnPath = filepath.Join(dir, "return_value.json")
			if tc.finalPath {
				r.FinalFailurePath = filepath.Join(dir, "final_failure.txt")
			}
			r.TmpDir = filepath.Join(dir, "tmp")
			_ = r.Run(context.Background())
			if !tc.finalPath && countEnv(tc.cmd.env, "DEXAFLOW_STREAM_FINAL_FAILURE_FILE") != 0 {
				t.Errorf("the engine got a final failure file with no path set")
			}
			last := client.reports[len(client.reports)-1]
			if last.GetState() != agentv1.TaskState_TASK_STATE_FAILED || last.GetFinal() {
				t.Fatalf("last report = %v final %v, want failed and not final", last.GetState(), last.GetFinal())
			}
		})
	}
}

// countEnv is how many entries of env set name.
func countEnv(env []string, name string) int {
	n := 0
	for _, kv := range env {
		if strings.HasPrefix(kv, name+"=") {
			n++
		}
	}
	return n
}
