package agent

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	agentv1 "github.com/dexadata/dexaflow/proto/agent/v1"
)

// The task state store bridge (ADR 0124, #2854). The runtime has no channel to
// the control plane and never sees the attempt's credential, so the agent
// listens on a Unix socket in a private directory and forwards each request
// as a gRPC call with its own credential.

// TaskStateSocketEnv names the socket the runtime sends its state requests to.
const TaskStateSocketEnv = "DEXAFLOW_TASK_STATE_SOCKET"

// taskStateCallTimeout bounds one forwarded call.
const taskStateCallTimeout = 30 * time.Second

// taskStateMaxLine bounds one request line: a value the server accepts
// (64 KiB) plus its JSON escaping and the envelope.
const taskStateMaxLine = 512 << 10

// taskStateRequest is one line the runtime sends.
type taskStateRequest struct {
	Op    string          `json:"op"` // get, set, delete, clear
	Key   string          `json:"key,omitempty"`
	Value json.RawMessage `json:"value,omitempty"`
	// NeverExpire and RetentionSeconds carry set's retention; neither uses
	// the server's default.
	NeverExpire      bool  `json:"never_expire,omitempty"`
	RetentionSeconds int64 `json:"retention_seconds,omitempty"`
}

// taskStateResponse is the line the agent answers with. Code is set on an
// error: unimplemented (the control plane serves no state store), not_live,
// rejected (Error names the reason), invalid or error.
type taskStateResponse struct {
	OK    bool            `json:"ok"`
	Found bool            `json:"found,omitempty"`
	Value json.RawMessage `json:"value,omitempty"`
	Code  string          `json:"code,omitempty"`
	Error string          `json:"error,omitempty"`
}

// taskStateBridge serves one attempt's state requests until it is closed.
type taskStateBridge struct {
	client agentv1.AgentServiceClient
	dir    string
	ln     net.Listener
	wg     sync.WaitGroup
	mu     sync.Mutex
	conns  map[net.Conn]struct{}
	closed bool
}

// startTaskStateBridge listens on a fresh socket for the attempt. It returns
// nil and logs when the socket cannot be made: the task then runs without a
// state store, as before ADR 0124.
func startTaskStateBridge(ctx context.Context, client agentv1.AgentServiceClient) *taskStateBridge {
	if client == nil {
		return nil
	}
	dir, err := os.MkdirTemp("", "dxstate")
	if err != nil {
		slog.Warn("task state store unavailable: creating its socket directory", "error", err)
		return nil
	}
	var lc net.ListenConfig
	ln, err := lc.Listen(ctx, "unix", filepath.Join(dir, "s"))
	if err != nil {
		_ = os.RemoveAll(dir) //nolint:errcheck // best-effort cleanup of an empty private dir
		slog.Warn("task state store unavailable: listening on its socket", "error", err)
		return nil
	}
	b := &taskStateBridge{client: client, dir: dir, ln: ln, conns: map[net.Conn]struct{}{}}
	b.wg.Add(1)
	go func() { defer b.wg.Done(); b.serve(ctx) }()
	return b
}

// env is the variable that points the runtime at the socket.
func (b *taskStateBridge) env() []string {
	if b == nil {
		return nil
	}
	return []string{TaskStateSocketEnv + "=" + b.ln.Addr().String()}
}

// close stops the bridge and removes its socket. It closes every open
// connection too: a process the task left behind (a setsid'd helper) must not
// hold the attempt open by keeping one.
func (b *taskStateBridge) close() {
	if b == nil {
		return
	}
	_ = b.ln.Close() //nolint:errcheck // closing is how serve stops
	b.mu.Lock()
	b.closed = true
	for c := range b.conns {
		_ = c.Close() //nolint:errcheck // ends that connection's handler
	}
	b.mu.Unlock()
	b.wg.Wait()
	_ = os.RemoveAll(b.dir) //nolint:errcheck // best-effort; a private temp dir
}

func (b *taskStateBridge) serve(ctx context.Context) {
	for {
		conn, err := b.ln.Accept()
		if err != nil {
			return
		}
		b.mu.Lock()
		if b.closed {
			b.mu.Unlock()
			_ = conn.Close() //nolint:errcheck // the attempt has ended
			continue
		}
		b.conns[conn] = struct{}{}
		b.wg.Add(1)
		b.mu.Unlock()
		go func() {
			defer b.wg.Done()
			b.handle(ctx, conn)
			b.mu.Lock()
			delete(b.conns, conn)
			b.mu.Unlock()
		}()
	}
}

// handle answers each request line of one connection in order.
func (b *taskStateBridge) handle(ctx context.Context, conn net.Conn) {
	defer conn.Close() //nolint:errcheck // the runtime reads the answer before closing
	sc := bufio.NewScanner(conn)
	sc.Buffer(make([]byte, 0, 64<<10), taskStateMaxLine)
	enc := json.NewEncoder(conn)
	for sc.Scan() {
		var req taskStateRequest
		var resp taskStateResponse
		if err := json.Unmarshal(sc.Bytes(), &req); err != nil {
			resp = taskStateResponse{Code: "invalid", Error: "the request is not JSON"}
		} else {
			resp = b.forward(ctx, req)
		}
		if err := enc.Encode(resp); err != nil {
			return
		}
	}
}

// forward makes the gRPC call a request names.
func (b *taskStateBridge) forward(ctx context.Context, req taskStateRequest) taskStateResponse {
	cctx, cancel := context.WithTimeout(ctx, taskStateCallTimeout)
	defer cancel()
	switch req.Op {
	case "get":
		r, err := b.client.GetTaskState(cctx, &agentv1.GetTaskStateRequest{Key: req.Key})
		if err != nil {
			return taskStateError(err)
		}
		if !r.GetFound() {
			return taskStateResponse{OK: true}
		}
		return taskStateResponse{OK: true, Found: true, Value: json.RawMessage(r.GetValue())}
	case "set":
		r, err := b.client.SetTaskState(cctx, &agentv1.SetTaskStateRequest{
			Key: req.Key, Value: req.Value, NeverExpire: req.NeverExpire, RetentionSeconds: req.RetentionSeconds,
		})
		if err != nil {
			return taskStateError(err)
		}
		if !r.GetAccepted() {
			return taskStateResponse{Code: "rejected", Error: r.GetRejectionReason()}
		}
		return taskStateResponse{OK: true}
	case "delete":
		if _, err := b.client.DeleteTaskState(cctx, &agentv1.DeleteTaskStateRequest{Key: req.Key}); err != nil {
			return taskStateError(err)
		}
		return taskStateResponse{OK: true}
	case "clear":
		if _, err := b.client.ClearTaskState(cctx, &agentv1.ClearTaskStateRequest{}); err != nil {
			return taskStateError(err)
		}
		return taskStateResponse{OK: true}
	default:
		return taskStateResponse{Code: "invalid", Error: "unknown op"}
	}
}

// taskStateError maps a gRPC failure to the runtime's codes. The message of
// an internal error is not passed on: it is the control plane's.
func taskStateError(err error) taskStateResponse {
	st, _ := status.FromError(err)
	switch st.Code() {
	case codes.Unimplemented:
		return taskStateResponse{Code: "unimplemented", Error: "the control plane serves no task state store"}
	case codes.PermissionDenied:
		return taskStateResponse{Code: "not_live", Error: st.Message()}
	case codes.InvalidArgument:
		return taskStateResponse{Code: "invalid", Error: st.Message()}
	case codes.DeadlineExceeded:
		return taskStateResponse{Code: "error", Error: "the control plane did not answer in time"}
	default:
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return taskStateResponse{Code: "error", Error: "the control plane did not answer in time"}
	}
	return taskStateResponse{Code: "error", Error: "the control plane could not serve the request (" + st.Code().String() + ")"}
}
