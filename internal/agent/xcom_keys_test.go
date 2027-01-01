package agent

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"

	agentv1 "github.com/dexadata/dexaflow/proto/agent/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// keysFileOf builds the env of client's spec in a runner with an xcom
// directory and decodes the keys file it names, ok false when none is named.
func keysFileOf(t *testing.T, client *fakeClient) (upstreamKeysFile, bool) {
	t.Helper()
	r := newRunner(client, &fakeCmd{}, &recordingSink{})
	r.XComDir = t.TempDir()
	env, err := r.buildEnv(context.Background(), client.spec)
	if err != nil {
		t.Fatalf("buildEnv: %v", err)
	}
	path := envValue(env, upstreamXComKeysFileEnv)
	if path == "" {
		return upstreamKeysFile{}, false
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var f upstreamKeysFile
	if err := json.Unmarshal(raw, &f); err != nil {
		t.Fatalf("keys file %s: %v", raw, err)
	}
	return f, true
}

// TestBuildEnvDeliversTheKeysOfAncestors pins #3110: a python task gets the
// keys other than return_value its ancestors stored, in a file, with which
// ancestors' keys are complete, so ti.xcom_pull(key=...) answers as Airflow.
func TestBuildEnvDeliversTheKeysOfAncestors(t *testing.T) {
	client := &fakeClient{
		spec: &agentv1.TaskSpec{Operator: "python", Entrypoint: "dag:f", DependsOn: []string{"custom", "split", "broken"}},
		xcom: map[string]*agentv1.FetchXComResponse{"custom": {Value: []byte(`"custom"`)}},
		keys: map[string]*agentv1.XComKeys{
			"custom": {UpstreamTaskId: "custom", Keys: []string{"extra", "return_value"}, Complete: true},
			"split":  {UpstreamTaskId: "split", Keys: []string{"left", "right"}, Complete: true},
			"broken": {UpstreamTaskId: "broken"},
		},
		keyed: map[string]map[string][]byte{
			"custom": {"extra": []byte(`{"pushed":true}`)},
			"split":  {"left": []byte(`1`), "right": []byte(`2`)},
		},
	}
	f, ok := keysFileOf(t, client)
	if !ok {
		t.Fatal("no keys file named in the env")
	}
	if got := string(f.Values["custom"]["extra"]); got != `{"pushed":true}` {
		t.Errorf("custom.extra = %s", got)
	}
	if _, ok := f.Values["custom"]["return_value"]; ok {
		t.Error("return_value rides in the return value map, not in the keys file")
	}
	if string(f.Values["split"]["left"]) != "1" || string(f.Values["split"]["right"]) != "2" {
		t.Errorf("split = %v", f.Values["split"])
	}
	if !f.Complete["custom"] || !f.Complete["split"] || f.Complete["broken"] {
		t.Errorf("complete = %v, want custom and split only", f.Complete)
	}
}

// TestBuildEnvKeysOfAnOlderControlPlane pins that a control plane without
// ListXComKeys leaves the env as before: no keys file, so a pull with a key
// keeps raising.
func TestBuildEnvKeysOfAnOlderControlPlane(t *testing.T) {
	client := &fakeClient{spec: &agentv1.TaskSpec{Operator: "python", Entrypoint: "dag:f", DependsOn: []string{"a"}}}
	if _, ok := keysFileOf(t, client); ok {
		t.Error("a keys file without ListXComKeys")
	}
	if client.keysCalls != 1 {
		t.Errorf("ListXComKeys calls = %d, want 1", client.keysCalls)
	}
}

// TestBuildEnvKeysWithoutBatch pins the fallback to one FetchXCom per key when
// the control plane has no FetchXComBatch.
func TestBuildEnvKeysWithoutBatch(t *testing.T) {
	client := &fakeClient{
		spec:     &agentv1.TaskSpec{Operator: "python", Entrypoint: "dag:f", DependsOn: []string{"a"}},
		batchErr: status.Error(codes.Unimplemented, "no batch"),
		keys:     map[string]*agentv1.XComKeys{"a": {UpstreamTaskId: "a", Keys: []string{"k"}, Complete: true}},
		keyed:    map[string]map[string][]byte{"a": {"k": []byte(`"v"`)}},
	}
	f, ok := keysFileOf(t, client)
	if !ok || string(f.Values["a"]["k"]) != `"v"` || !f.Complete["a"] {
		t.Errorf("keys file = %+v (%v), want a.k", f, ok)
	}
}

// TestBuildEnvKeyGoneSinceListed pins that a key listed but no longer found
// (expired or cleared in between) makes its task incomplete, so the pull
// raises instead of reading as never pushed.
func TestBuildEnvKeyGoneSinceListed(t *testing.T) {
	client := &fakeClient{
		spec: &agentv1.TaskSpec{Operator: "python", Entrypoint: "dag:f", DependsOn: []string{"a"}},
		keys: map[string]*agentv1.XComKeys{"a": {UpstreamTaskId: "a", Keys: []string{"gone"}, Complete: true}},
	}
	f, ok := keysFileOf(t, client)
	if !ok || f.Complete["a"] {
		t.Errorf("keys file = %+v (%v), want a not complete", f, ok)
	}
}

// TestBuildEnvKeysPastTheBound pins that values past the file's bound are
// listed as omitted, never dropped silently.
func TestBuildEnvKeysPastTheBound(t *testing.T) {
	big := []byte(`"` + strings.Repeat("x", 250*1024) + `"`)
	keyed := map[string][]byte{}
	names := make([]string, 0, 40)
	for i := range 40 { // 40 x 250 KiB is past the 8 MiB bound
		name := fmt.Sprintf("k%03d", i)
		names = append(names, name)
		keyed[name] = big
	}
	client := &fakeClient{
		spec:  &agentv1.TaskSpec{Operator: "python", Entrypoint: "dag:f", DependsOn: []string{"a"}},
		keys:  map[string]*agentv1.XComKeys{"a": {UpstreamTaskId: "a", Keys: names, Complete: true}},
		keyed: map[string]map[string][]byte{"a": keyed},
	}
	f, ok := keysFileOf(t, client)
	if !ok {
		t.Fatal("no keys file")
	}
	if len(f.Values["a"])+len(f.Omitted["a"]) != 40 || len(f.Omitted["a"]) == 0 {
		t.Errorf("%d delivered and %d omitted, want all 40 accounted for with some omitted", len(f.Values["a"]), len(f.Omitted["a"]))
	}
}

// TestBuildEnvSkipsKeysForBash pins that a task that cannot pull lists nothing.
func TestBuildEnvSkipsKeysForBash(t *testing.T) {
	client := &fakeClient{
		spec: &agentv1.TaskSpec{Operator: "bash", Entrypoint: "echo hi", DependsOn: []string{"a"}},
		keys: map[string]*agentv1.XComKeys{},
	}
	if _, ok := keysFileOf(t, client); ok || client.keysCalls != 0 {
		t.Errorf("a bash task listed keys (%d calls)", client.keysCalls)
	}
}

// TestBuildEnvTellsTheRuntimeNoXComPush pins that the compiled
// do_xcom_push=False reaches the runtime, default_args included (#3110).
func TestBuildEnvTellsTheRuntimeNoXComPush(t *testing.T) {
	client := &fakeClient{spec: &agentv1.TaskSpec{Operator: "python", Entrypoint: "dag:f", NoXcomPush: true}}
	r := newRunner(client, &fakeCmd{}, &recordingSink{})
	env, err := r.buildEnv(context.Background(), client.spec)
	if err != nil {
		t.Fatal(err)
	}
	if envValue(env, noXComPushEnv) != "1" {
		t.Errorf("env lacks %s=1: %v", noXComPushEnv, env)
	}
	client.spec.NoXcomPush = false
	if env, _ = r.buildEnv(context.Background(), client.spec); envValue(env, noXComPushEnv) != "" {
		t.Errorf("%s set for a task that pushes", noXComPushEnv)
	}
}
