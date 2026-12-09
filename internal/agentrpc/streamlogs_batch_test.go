package agentrpc

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/test/bufconn"

	"github.com/dexadata/dexaflow/internal/agent"
	"github.com/dexadata/dexaflow/internal/logs"
	agentv1 "github.com/dexadata/dexaflow/proto/agent/v1"
)

// recvCounter counts the messages each streaming method received.
type recvCounter struct {
	mu   sync.Mutex
	msgs map[string]int
}

func (r *recvCounter) interceptor() grpc.StreamServerInterceptor {
	return func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		return handler(srv, countedStream{ServerStream: ss, method: info.FullMethod, r: r})
	}
}

func (r *recvCounter) count(method string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.msgs[method]
}

type countedStream struct {
	grpc.ServerStream
	method string
	r      *recvCounter
}

func (c countedStream) RecvMsg(m any) error {
	err := c.ServerStream.RecvMsg(m)
	if err == nil {
		c.r.mu.Lock()
		c.r.msgs[c.method]++
		c.r.mu.Unlock()
	}
	return err
}

// serveLogs serves srv over an in-memory listener with the receive counter
// and returns a client connection.
func serveLogs(t testing.TB, srv *Server, r *recvCounter) *grpc.ClientConn {
	t.Helper()
	var opts []grpc.ServerOption
	if r != nil {
		opts = append(opts, grpc.StreamInterceptor(r.interceptor()))
	}
	lis := bufconn.Listen(1 << 20)
	g := grpc.NewServer(opts...)
	agentv1.RegisterAgentServiceServer(g, srv)
	go func() { _ = g.Serve(lis) }()
	t.Cleanup(g.Stop)
	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

// waitLines waits for the sink to hold n lines and be closed.
func waitLines(t *testing.T, sink *captureSink, n int) []string {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		got, closed := sink.snapshot()
		if len(got) == n && closed {
			return got
		}
		if time.Now().After(deadline) {
			t.Fatalf("sink holds %d lines (closed %v), want %d", len(got), closed, n)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// The agent ships a chatty task's lines in batches, which the control plane
// stores in order: 250 lines arrive in 3 messages, not 250 (#2328).
func TestAgentShipsLogBatchesToTheControlPlane(t *testing.T) {
	srv, authn := newServer(&fakeStore{})
	sink := &captureSink{}
	srv.SetLogSink(sink)
	r := &recvCounter{msgs: map[string]int{}}
	conn := serveLogs(t, srv, r)
	token, err := authn.IssueAgentToken(testIdentity(), time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(metadata.AppendToOutgoingContext(context.Background(), "authorization", "Bearer "+token), 10*time.Second)
	defer cancel()
	logSink, err := agent.OpenLogSink(ctx, agentv1.NewAgentServiceClient(conn))
	if err != nil {
		t.Fatal(err)
	}
	const n = 250
	for i := 0; i < n; i++ {
		if serr := logSink.Send(&agentv1.LogLine{Message: fmt.Sprintf("line %d", i), Stream: "stdout"}); serr != nil {
			t.Fatalf("Send: %v", serr)
		}
	}
	if cerr := logSink.Close(); cerr != nil {
		t.Fatalf("Close: %v", cerr)
	}
	got := waitLines(t, sink, n)
	for i, line := range got {
		if line != fmt.Sprintf("line %d", i) {
			t.Fatalf("line %d = %q, want them in order", i, line)
		}
	}
	if m := r.count(agentv1.AgentService_StreamLogBatches_FullMethodName); m != 3 {
		t.Errorf("StreamLogBatches received %d messages, want 3", m)
	}
	if m := r.count(agentv1.AgentService_StreamLogs_FullMethodName); m != 0 {
		t.Errorf("StreamLogs received %d messages, want none", m)
	}
}

// An agent older than the batches keeps shipping line by line on StreamLogs.
func TestOldAgentStillShipsLineByLine(t *testing.T) {
	srv, authn := newServer(&fakeStore{})
	sink := &captureSink{}
	srv.SetLogSink(sink)
	conn := serveLogs(t, srv, &recvCounter{msgs: map[string]int{}})
	token, err := authn.IssueAgentToken(testIdentity(), time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(metadata.AppendToOutgoingContext(context.Background(), "authorization", "Bearer "+token), 10*time.Second)
	defer cancel()
	stream, err := agentv1.NewAgentServiceClient(conn).StreamLogs(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		if serr := stream.Send(&agentv1.LogLine{Message: fmt.Sprintf("line %d", i)}); serr != nil {
			t.Fatal(serr)
		}
	}
	if cerr := stream.CloseSend(); cerr != nil {
		t.Fatal(cerr)
	}
	if _, rerr := stream.Recv(); !errors.Is(rerr, io.EOF) {
		t.Fatalf("stream end = %v, want EOF", rerr)
	}
	if got := waitLines(t, sink, 3); got[2] != "line 2" {
		t.Errorf("lines = %v", got)
	}
}

// A resumed batch stream is confirmed with both headers in one: the agent
// reads the resume and the batches from the same answer.
func TestResumedLogBatchesConfirmBothHeaders(t *testing.T) {
	srv, authn := newServer(&fakeStore{})
	srv.SetLogSink(&resumableCapture{})
	conn := serveLogs(t, srv, &recvCounter{msgs: map[string]int{}})
	token, err := authn.IssueAgentToken(testIdentity(), time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(metadata.AppendToOutgoingContext(context.Background(),
		"authorization", "Bearer "+token, logResumeMetadataKey, "1"), 10*time.Second)
	defer cancel()
	stream, err := agentv1.NewAgentServiceClient(conn).StreamLogBatches(ctx)
	if err != nil {
		t.Fatal(err)
	}
	md, err := stream.Header()
	if err != nil {
		t.Fatal(err)
	}
	if len(md.Get(logResumedHeaderKey)) == 0 || len(md.Get(logBatchesHeaderKey)) == 0 {
		t.Errorf("header = %v, want both %s and %s", md, logResumedHeaderKey, logBatchesHeaderKey)
	}
	_ = stream.CloseSend()
}

// resumableCapture is a captureSink that can resume.
type resumableCapture struct{ captureSink }

func (r *resumableCapture) Resume(ref logs.Ref) (logs.LogWriter, error) { return r.Open(ref) }

func serveLogsBench(b *testing.B, srv *Server) *grpc.ClientConn {
	return serveLogs(b, srv, nil)
}
