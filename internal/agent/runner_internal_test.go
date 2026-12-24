package agent

import (
	"errors"
	"slices"
	"strings"
	"testing"

	agentv1 "github.com/dexadata/dexaflow/proto/agent/v1"
)

func TestClampExit(t *testing.T) {
	cases := map[int]int32{
		0: 0, 1: 1, 137: 137, 255: 255,
		-1: 255, -255: 255, // negative is out of range -> clamp
		256: 255, 4096: 255, // above a byte -> clamp
	}
	for in, want := range cases {
		if got := clampExit(in); got != want {
			t.Errorf("clampExit(%d) = %d, want %d", in, got, want)
		}
	}
}

// TestClampExitOfSignalDeathIsProduction255 writes down the exit code the
// execution_timeout path actually reports, because nothing else does: the fakes
// invent their own. exec.CommandContext's cancel kills the child, ProcessState
// reports -1 for a signal death, execRunner passes that -1 through, and the clamp
// turns it into 255. So an operator greps for 255 on a timed-out attempt — not
// the 137 that a SIGKILL delivered from outside the process would produce.
func TestClampExitOfSignalDeathIsProduction255(t *testing.T) {
	if got := clampExit(-1); got != 255 {
		t.Errorf("clampExit(-1) = %d, want 255 — the timeout path's real exit code", got)
	}
}

func TestMergeEnvSortsSpecDeterministically(t *testing.T) {
	got := mergeEnv(
		[]string{"BASE=1"},
		map[string]string{"ZED": "26", "ALPHA": "1", "MID": "13"},
		[]string{"XCOM=x"},
	)
	want := []string{"BASE=1", "ALPHA=1", "MID=13", "ZED=26", "XCOM=x"}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Errorf("mergeEnv = %v, want %v (base, sorted spec, then xcom)", got, want)
	}
	// Empty spec/xcom just returns the base.
	if g := mergeEnv([]string{"A=1"}, nil, nil); len(g) != 1 || g[0] != "A=1" {
		t.Errorf("mergeEnv with empty spec/xcom = %v", g)
	}
}

// capSink records full log lines (message + line number).
type capSink struct {
	msgs  []string
	lines []int64
}

func (s *capSink) Send(l *agentv1.LogLine) error {
	s.msgs = append(s.msgs, l.GetMessage())
	s.lines = append(s.lines, l.GetLineNumber())
	return nil
}
func (s *capSink) Close() error { return nil }

func TestLogWriterSplitsLines(t *testing.T) {
	sink := &capSink{}
	w := &logWriter{sink: sink, stream: "stdout", level: agentv1.LogLevel_LOG_LEVEL_INFO}

	// Two complete lines in one write, plus a partial line with no newline.
	n, err := w.Write([]byte("first\nsecond\npart"))
	if err != nil || n != len("first\nsecond\npart") {
		t.Fatalf("Write returned n=%d err=%v", n, err)
	}
	if strings.Join(sink.msgs, "|") != "first|second" {
		t.Errorf("complete lines should emit immediately, got %v", sink.msgs)
	}
	// A second write completes the partial line.
	if _, err := w.Write([]byte("ial\n")); err != nil {
		t.Fatal(err)
	}
	if strings.Join(sink.msgs, "|") != "first|second|partial" {
		t.Errorf("partial line should complete across writes, got %v", sink.msgs)
	}
	// Line numbers are monotonic from 1.
	for i, ln := range sink.lines {
		if ln != int64(i+1) {
			t.Errorf("line %d numbered %d, want %d", i, ln, i+1)
		}
	}
}

func TestLogWriterFlushEmitsTrailingPartial(t *testing.T) {
	sink := &capSink{}
	w := &logWriter{sink: sink}
	if _, err := w.Write([]byte("no newline here")); err != nil {
		t.Fatal(err)
	}
	if len(sink.msgs) != 0 {
		t.Errorf("a partial line must not emit until flush/newline, got %v", sink.msgs)
	}
	w.flush()
	if len(sink.msgs) != 1 || sink.msgs[0] != "no newline here" {
		t.Errorf("flush should emit the buffered remainder, got %v", sink.msgs)
	}
	// Flushing again with an empty buffer is a no-op.
	w.flush()
	if len(sink.msgs) != 1 {
		t.Errorf("flushing an empty buffer should do nothing, got %v", sink.msgs)
	}
}

// errSink fails every Send, simulating a broken log stream.
type errSink struct{ sends int }

func (s *errSink) Send(*agentv1.LogLine) error { s.sends++; return errors.New("stream broken") }
func (s *errSink) Close() error                { return nil }

// TestLogWriterSurvivesSinkErrors breaks the log sink: a streaming failure must
// not break the writer (the task keeps running; logs are best-effort).
func TestLogWriterSurvivesSinkErrors(t *testing.T) {
	sink := &errSink{}
	w := &logWriter{sink: sink}
	if _, err := w.Write([]byte("a\nb\n")); err != nil {
		t.Fatalf("Write must not surface sink errors, got %v", err)
	}
	w.flush()
	if sink.sends != 2 {
		t.Errorf("both lines should have been attempted, got %d sends", sink.sends)
	}
}

// The agent runs inside the task's own pod, so its environment IS the task's
// environment unless something removes the difference. LEOFLOW_AGENT_TOKEN is a
// bearer credential that authorizes GetVariables and GetConnections for the whole
// tenant, and identify() checks only its signature — so any task that can read it
// can fetch every decrypted connection URI, for the token's full lifetime, whether
// or not the task is still running.
//
// This is upstream of scoping secret delivery: a task handed only its own
// connections can read the token and ask for the rest directly (#476, #59).
func TestMergeEnvStripsTheAgentToken(t *testing.T) {
	got := mergeEnv(
		[]string{"PATH=/usr/bin", "LEOFLOW_AGENT_TOKEN=eyJhbGciOi.secret.sig", "HOME=/tmp"},
		nil, nil)
	for _, kv := range got {
		if strings.HasPrefix(kv, "LEOFLOW_AGENT_TOKEN=") {
			t.Fatalf("the agent token reached the task environment: %q", kv)
		}
	}
	// Everything the task legitimately needs must survive the filter.
	if !slices.Contains(got, "PATH=/usr/bin") || !slices.Contains(got, "HOME=/tmp") {
		t.Fatalf("the filter removed unrelated variables: %v", got)
	}
}

// The control-plane address is dialed by the agent, never by the task. Leaving it
// hands user code the endpoint to point a stolen or forged credential at.
func TestMergeEnvStripsTheControlPlaneAddress(t *testing.T) {
	got := mergeEnv([]string{"LEOFLOW_CONTROL_PLANE_ADDR=leoflow:9091"}, nil, nil)
	if len(got) != 0 {
		t.Fatalf("the control-plane address reached the task environment: %v", got)
	}
}

// The variables the agent *injects* for the runtime are added by mergeEnv's later
// arguments, not inherited from os.Environ, so they must pass through untouched.
// A filter that caught them would break XCom, TaskFlow args and the staging path.
func TestMergeEnvKeepsInjectedRuntimeVariables(t *testing.T) {
	got := mergeEnv(
		[]string{"LEOFLOW_STAGING_DIR=/staging", "LEOFLOW_TASK_INSTANCE_ID=ti-1", "LEOFLOW_DBT_RESUME_DIR=/tmp/r"},
		map[string]string{"AIRFLOW_VAR_GREETING": "hi"},
		[]string{"LEOFLOW_XCOM_VALUE=42"},
	)
	for _, want := range []string{
		"LEOFLOW_STAGING_DIR=/staging", // user code reads this
		"LEOFLOW_TASK_INSTANCE_ID=ti-1",
		"LEOFLOW_DBT_RESUME_DIR=/tmp/r", // Lite's dbt resume directory (#569)
		"AIRFLOW_VAR_GREETING=hi",
		"LEOFLOW_XCOM_VALUE=42",
	} {
		if !slices.Contains(got, want) {
			t.Errorf("missing %q from %v", want, got)
		}
	}
}

// In Lite the agent is spawned by the server as a subprocess, inheriting the
// SERVER's environment (internal/executor/subprocess.go:161 appends to
// os.Environ()). That environment holds the AES key encrypting connections at
// rest and the HMAC secret signing every user and agent token. The signing
// secret is the worse of the two: with it, task code mints an admin token.
//
// A denylist naming today's secrets would not have caught these, and would not
// catch tomorrow's. Within the LEOFLOW_ prefix the filter is an allowlist, so a
// variable added later is stripped by default rather than leaked by default.
func TestMergeEnvStripsServerSecretsInheritedInLite(t *testing.T) {
	got := mergeEnv([]string{
		"LEOFLOW_SECRET_KEY=0123456789abcdef0123456789abcdef", // gitleaks:allow — fixture; the point is the KEY NAME, and any realistic value trips generic-api-key
		"LEOFLOW_AUTH_JWT_SECRET=hmac-signing-secret",
		"LEOFLOW_DATABASE_URL=postgres://leoflow:hunter2@db/leoflow",
		"LEOFLOW_REDIS_URL=redis://cache:6379/0",
		"LEOFLOW_BOOTSTRAP_PASSWORD=admin",
	}, nil, nil)
	if len(got) != 0 {
		t.Fatalf("server secrets reached the task environment: %v", got)
	}
}

// A LEOFLOW_ variable nobody has thought of yet must not reach task code either.
// This is the property a denylist cannot have.
func TestMergeEnvStripsUnknownLeoflowVariablesByDefault(t *testing.T) {
	got := mergeEnv([]string{"LEOFLOW_SOME_FUTURE_CREDENTIAL=shhh"}, nil, nil)
	if len(got) != 0 {
		t.Fatalf("an unrecognized LEOFLOW_ variable was passed through: %v", got)
	}
}

// The agent mirrors LEOFLOW_* onto DEXAFLOW_* at startup (envcompat), so every
// secret the filter above removes is now present twice. The allowlist has to
// hold for the new prefix too, or LEOFLOW_AUTH_JWT_SECRET is stripped and its
// DEXAFLOW_AUTH_JWT_SECRET twin hands the task an admin-minting key.
func TestMergeEnvStripsTheNewPrefixToo(t *testing.T) {
	got := mergeEnv([]string{
		"DEXAFLOW_SECRET_KEY=0123456789abcdef0123456789abcdef", // gitleaks:allow: fixture; the point is the KEY NAME
		"DEXAFLOW_AUTH_JWT_SECRET=hmac-signing-secret",
		"DEXAFLOW_AGENT_TOKEN=eyJhbGciOi.secret.sig",
		"DEXAFLOW_SOME_FUTURE_CREDENTIAL=shhh",
		"PATH=/usr/bin",
	}, nil, nil)
	for _, kv := range got {
		if strings.HasPrefix(kv, "DEXAFLOW_") {
			t.Errorf("an agent-only DEXAFLOW_ variable reached the task: %q", kv)
		}
	}
	if !slices.Contains(got, "PATH=/usr/bin") {
		t.Errorf("unrelated variables must pass through: %v", got)
	}
}

// The two variables a task may read keep both spellings.
func TestMergeEnvKeepsTaskVisibleVariablesUnderBothNames(t *testing.T) {
	got := mergeEnv([]string{
		"LEOFLOW_STAGING_DIR=/staging", "DEXAFLOW_STAGING_DIR=/staging",
		"LEOFLOW_TASK_INSTANCE_ID=ti-1", "DEXAFLOW_TASK_INSTANCE_ID=ti-1",
	}, nil, nil)
	for _, want := range []string{
		"LEOFLOW_STAGING_DIR=/staging", "DEXAFLOW_STAGING_DIR=/staging",
		"LEOFLOW_TASK_INSTANCE_ID=ti-1", "DEXAFLOW_TASK_INSTANCE_ID=ti-1",
	} {
		if !slices.Contains(got, want) {
			t.Errorf("missing %q from %v", want, got)
		}
	}
}

// The run's DAG version reaches the task, so a fused dbt group resumes a
// retry only from results the same version wrote (#569).
func TestRunContextEnvStampsTheDagVersion(t *testing.T) {
	env := runContextEnv(&agentv1.TaskSpec{DagId: "d", DagVersion: "v7"}, 0)
	if !slices.Contains(env, "LEOFLOW_DAG_VERSION=v7") {
		t.Errorf("env = %v, want LEOFLOW_DAG_VERSION=v7", env)
	}
	if env := runContextEnv(&agentv1.TaskSpec{DagId: "d"}, 0); slices.ContainsFunc(env, func(kv string) bool { return strings.HasPrefix(kv, "LEOFLOW_DAG_VERSION=") }) {
		t.Errorf("an empty version was stamped: %v", env)
	}
}

// Every task process gets Airflow's AIRFLOW_CTX_* context variables, as the
// Task SDK's task runner exports them before execute (#2905): code and bash
// commands that read them find the run's identity, whatever the task type.
func TestRunContextEnvExportsAirflowContextVariables(t *testing.T) {
	env := runContextEnv(&agentv1.TaskSpec{
		DagId: "etl", TaskId: "load", RunId: "01a29930-7036-75d4-9ab3-7a44d02d0557",
		AirflowRunId: "scheduled__2026-12-24T00:00:00+00:00", TryNumber: 2,
		LogicalDate: "2026-12-24T00:00:00Z", Owner: "data-team",
	}, 0)
	for _, want := range []string{
		"AIRFLOW_CTX_DAG_ID=etl",
		"AIRFLOW_CTX_TASK_ID=load",
		"AIRFLOW_CTX_DAG_RUN_ID=scheduled__2026-12-24T00:00:00+00:00",
		"AIRFLOW_CTX_TRY_NUMBER=2",
		// Python's datetime.isoformat(), as Airflow writes it.
		"AIRFLOW_CTX_LOGICAL_DATE=2026-12-24T00:00:00+00:00",
		"AIRFLOW_CTX_DAG_OWNER=data-team",
	} {
		if !slices.Contains(env, want) {
			t.Errorf("env lacks %s: %v", want, env)
		}
	}
}

// A DAG with no owner reads Airflow's default owner, and a run with no
// logical date has no AIRFLOW_CTX_LOGICAL_DATE, as on Airflow.
func TestRunContextEnvAirflowContextDefaults(t *testing.T) {
	env := runContextEnv(&agentv1.TaskSpec{DagId: "etl", TaskId: "load", RunId: "r", TryNumber: 1}, 0)
	if !slices.Contains(env, "AIRFLOW_CTX_DAG_OWNER=airflow") {
		t.Errorf("env = %v, want the default owner airflow", env)
	}
	if !slices.Contains(env, "AIRFLOW_CTX_DAG_RUN_ID=r") {
		t.Errorf("env = %v, want the internal run id from an older control plane", env)
	}
	if slices.ContainsFunc(env, func(kv string) bool { return strings.HasPrefix(kv, "AIRFLOW_CTX_LOGICAL_DATE=") }) {
		t.Errorf("a run with no logical date stamped one: %v", env)
	}
}

func TestAirflowISOFormat(t *testing.T) {
	for in, want := range map[string]string{
		"2026-12-24T00:00:00Z":           "2026-12-24T00:00:00+00:00",
		"2026-12-24T05:06:07.5Z":         "2026-12-24T05:06:07.500000+00:00",
		"2026-12-24T05:06:07.123456789Z": "2026-12-24T05:06:07.123456+00:00",
		"2026-12-24T02:00:00-03:00":      "2026-12-24T05:00:00+00:00",
		"not a date":                     "",
	} {
		if got := airflowISOFormat(in); got != want {
			t.Errorf("airflowISOFormat(%q) = %q, want %q", in, got, want)
		}
	}
}

// The task context's run_id is the run's Airflow run_id, not the internal id
// of the attempt (#2839). A control plane that predates the field sends none:
// the internal id is all there is.
func TestRunContextEnvStampsTheAirflowRunID(t *testing.T) {
	const internal = "01a29930-7036-75d4-9ab3-7a44d02d0557"
	env := runContextEnv(&agentv1.TaskSpec{DagId: "d", RunId: internal, AirflowRunId: "manual__2026-12-21T15:17:29+00:00"}, 0)
	if !slices.Contains(env, "LEOFLOW_RUN_ID=manual__2026-12-21T15:17:29+00:00") {
		t.Errorf("env = %v, want the Airflow run_id as LEOFLOW_RUN_ID", env)
	}
	if slices.Contains(env, "LEOFLOW_RUN_ID="+internal) {
		t.Errorf("env = %v, the internal id was stamped too", env)
	}
	if env := runContextEnv(&agentv1.TaskSpec{DagId: "d", RunId: internal}, 0); !slices.Contains(env, "LEOFLOW_RUN_ID="+internal) {
		t.Errorf("env = %v, want the internal id from an older control plane", env)
	}
}
