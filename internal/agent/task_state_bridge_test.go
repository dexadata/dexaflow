package agent

import (
	"bufio"
	"context"
	"encoding/json"
	"net"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	agentv1 "github.com/dexadata/dexaflow/proto/agent/v1"
)

// stateClient serves the task state RPCs from memory, and refuses writes once
// live is false, as the control plane does for an attempt that is not live.
type stateClient struct {
	*fakeClient
	mu       sync.Mutex
	values   map[string][]byte
	notLive  bool
	lastSet  *agentv1.SetTaskStateRequest
	rejectAs string
}

func newStateClient() *stateClient {
	return &stateClient{fakeClient: &fakeClient{}, values: map[string][]byte{}}
}

func (c *stateClient) GetTaskState(_ context.Context, r *agentv1.GetTaskStateRequest, _ ...grpc.CallOption) (*agentv1.GetTaskStateResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	v, ok := c.values[r.GetKey()]
	return &agentv1.GetTaskStateResponse{Found: ok, Value: v}, nil
}

func (c *stateClient) SetTaskState(_ context.Context, r *agentv1.SetTaskStateRequest, _ ...grpc.CallOption) (*agentv1.SetTaskStateResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.notLive {
		return nil, status.Error(codes.PermissionDenied, "task instance is no longer live")
	}
	if c.rejectAs != "" {
		return &agentv1.SetTaskStateResponse{RejectionReason: c.rejectAs}, nil
	}
	c.lastSet = r
	c.values[r.GetKey()] = r.GetValue()
	return &agentv1.SetTaskStateResponse{Accepted: true}, nil
}

func (c *stateClient) DeleteTaskState(_ context.Context, r *agentv1.DeleteTaskStateRequest, _ ...grpc.CallOption) (*agentv1.DeleteTaskStateResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.values, r.GetKey())
	return &agentv1.DeleteTaskStateResponse{}, nil
}

func (c *stateClient) ClearTaskState(context.Context, *agentv1.ClearTaskStateRequest, ...grpc.CallOption) (*agentv1.ClearTaskStateResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.values = map[string][]byte{}
	return &agentv1.ClearTaskStateResponse{}, nil
}

// ask sends one request line on a fresh connection and decodes the answer.
func ask(t *testing.T, sock, line string) taskStateResponse {
	t.Helper()
	conn, err := (&net.Dialer{}).DialContext(context.Background(), "unix", sock)
	if err != nil {
		t.Fatalf("dialing the state socket: %v", err)
	}
	defer conn.Close()
	if _, err := conn.Write([]byte(line + "\n")); err != nil {
		t.Fatal(err)
	}
	sc := bufio.NewScanner(conn)
	if !sc.Scan() {
		t.Fatalf("no answer to %s", line)
	}
	var resp taskStateResponse
	if err := json.Unmarshal(sc.Bytes(), &resp); err != nil {
		t.Fatalf("decoding %q: %v", sc.Text(), err)
	}
	return resp
}

func socketOf(t *testing.T, b *taskStateBridge) string {
	t.Helper()
	env := b.env()
	if len(env) != 1 || !strings.HasPrefix(env[0], TaskStateSocketEnv+"=") {
		t.Fatalf("bridge env = %v", env)
	}
	return strings.TrimPrefix(env[0], TaskStateSocketEnv+"=")
}

func TestTaskStateBridgeForwardsEachOp(t *testing.T) {
	c := newStateClient()
	b := startTaskStateBridge(context.Background(), c)
	sock := socketOf(t, b)

	if r := ask(t, sock, `{"op":"get","key":"job"}`); !r.OK || r.Found {
		t.Fatalf("get of a missing key = %+v", r)
	}
	if r := ask(t, sock, `{"op":"set","key":"job","value":{"id":"bq_1"},"retention_seconds":60}`); !r.OK {
		t.Fatalf("set = %+v", r)
	}
	if c.lastSet.GetRetentionSeconds() != 60 || c.lastSet.GetNeverExpire() {
		t.Errorf("set retention not forwarded: %+v", c.lastSet)
	}
	r := ask(t, sock, `{"op":"get","key":"job"}`)
	if !r.OK || !r.Found || string(r.Value) != `{"id":"bq_1"}` {
		t.Fatalf("get after set = %+v (%s)", r, r.Value)
	}
	if r := ask(t, sock, `{"op":"delete","key":"job"}`); !r.OK {
		t.Fatalf("delete = %+v", r)
	}
	if r := ask(t, sock, `{"op":"get","key":"job"}`); r.Found {
		t.Fatalf("get after delete = %+v", r)
	}
	ask(t, sock, `{"op":"set","key":"a","value":1}`)
	if r := ask(t, sock, `{"op":"clear"}`); !r.OK || len(c.values) != 0 {
		t.Fatalf("clear = %+v, left %v", r, c.values)
	}

	b.close()
	if _, err := os.Stat(sock); !os.IsNotExist(err) {
		t.Errorf("the socket outlived the attempt: %v", err)
	}
}

func TestTaskStateBridgeReportsTheControlPlanesAnswer(t *testing.T) {
	c := newStateClient()
	b := startTaskStateBridge(context.Background(), c)
	defer b.close()
	sock := socketOf(t, b)

	c.rejectAs = "value_too_large"
	if r := ask(t, sock, `{"op":"set","key":"k","value":"x"}`); r.OK || r.Code != "rejected" || r.Error != "value_too_large" {
		t.Errorf("rejected set = %+v", r)
	}
	c.rejectAs, c.notLive = "", true
	if r := ask(t, sock, `{"op":"set","key":"k","value":"x"}`); r.OK || r.Code != "not_live" {
		t.Errorf("set from an attempt that is not live = %+v", r)
	}
	if r := ask(t, sock, `not json`); r.OK || r.Code != "invalid" {
		t.Errorf("garbage = %+v", r)
	}
}

func TestTaskStateBridgeOnAnOlderControlPlane(t *testing.T) {
	b := startTaskStateBridge(context.Background(), &fakeClient{})
	defer b.close()
	if r := ask(t, socketOf(t, b), `{"op":"get","key":"k"}`); r.OK || r.Code != "unimplemented" {
		t.Errorf("get on a control plane without the store = %+v", r)
	}
}

func TestRunnerPassesTheStateSocketToTheTask(t *testing.T) {
	client := &fakeClient{spec: &agentv1.TaskSpec{Operator: "bash", Entrypoint: "true"}}
	cmd := &fakeCmd{}
	r := newRunner(client, cmd, &recordingSink{})
	if err := r.Run(context.Background()); err != nil {
		t.Fatalf("Run: %v", err)
	}
	for _, e := range cmd.env {
		if strings.HasPrefix(e, TaskStateSocketEnv+"=") {
			return
		}
	}
	t.Errorf("the task env has no %s: %v", TaskStateSocketEnv, cmd.env)
}

func TestTaskStateBridgeCloseDoesNotWaitOnAnIdleConnection(t *testing.T) {
	// A helper the task left behind keeps a connection open; the attempt
	// must still end.
	b := startTaskStateBridge(context.Background(), newStateClient())
	conn, err := (&net.Dialer{}).DialContext(context.Background(), "unix", socketOf(t, b))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ask(t, socketOf(t, b), `{"op":"get","key":"k"}`) // the bridge is serving
	done := make(chan struct{})
	go func() { b.close(); close(done) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("close waited on a connection the task left open")
	}
}
