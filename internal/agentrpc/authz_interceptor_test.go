package agentrpc

import (
	"context"
	"errors"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/dexadata/dexaflow/internal/auth"
	agentv1 "github.com/dexadata/dexaflow/proto/agent/v1"
)

// countingAuth counts the token verifications it does.
type countingAuth struct {
	inner *auth.JWTAuthenticator
	n     atomic.Int64
}

func (c *countingAuth) AuthenticateAgent(token string) (*auth.AgentIdentity, error) {
	c.n.Add(1)
	return c.inner.AuthenticateAgent(token)
}

// ctxStream is a server stream with only a context.
type ctxStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (f ctxStream) Context() context.Context { return f.ctx }

// A method registered without a policy entry is refused at runtime, before
// its handler runs, whatever the credential (#2515).
func TestInterceptorsRefuseAMethodWithoutAPolicy(t *testing.T) {
	srv, a := newServer(&fakeStore{})
	ctx := ctxForIdentity(t, a, testIdentity())
	const method = "/" + "dexaflow.agent.v1.AgentService/Unlisted"
	called := false
	_, err := srv.AuthUnaryInterceptor()(ctx, nil, &grpc.UnaryServerInfo{FullMethod: method},
		func(context.Context, any) (any, error) { called = true; return struct{}{}, nil })
	if status.Code(err) != codes.PermissionDenied || called {
		t.Errorf("unary: code = %v, handler called = %v, want PermissionDenied and no call", status.Code(err), called)
	}
	err = srv.AuthStreamInterceptor()(nil, ctxStream{ctx: ctx}, &grpc.StreamServerInfo{FullMethod: method},
		func(any, grpc.ServerStream) error { called = true; return nil })
	if status.Code(err) != codes.PermissionDenied || called {
		t.Errorf("stream: code = %v, handler called = %v, want PermissionDenied and no call", status.Code(err), called)
	}
}

// Through the interceptor a call verifies its token once, and a legacy task
// token is metered once, by the handler.
func TestInterceptorAuthenticatesOncePerCall(t *testing.T) {
	ca := &countingAuth{inner: auth.NewJWTAuthenticator(nil, "secret", time.Hour)}
	srv := NewServer(ca, &fakeStore{}, &fakeXCom{})
	rec := &countingLegacyRecorder{}
	srv.SetLegacyTokenRecorder(rec)
	ctx := ctxForIdentity(t, ca.inner, testIdentity())
	_, err := srv.AuthUnaryInterceptor()(ctx, &agentv1.HeartbeatRequest{},
		&grpc.UnaryServerInfo{FullMethod: agentv1.AgentService_Heartbeat_FullMethodName},
		func(ctx context.Context, req any) (any, error) {
			return srv.Heartbeat(ctx, req.(*agentv1.HeartbeatRequest))
		})
	if err != nil {
		t.Fatalf("Heartbeat: %v", err)
	}
	if n := ca.n.Load(); n != 1 {
		t.Errorf("token verified %d times, want 1", n)
	}
	if rec.n != 1 {
		t.Errorf("legacy token metered %d times, want 1", rec.n)
	}
}

// The stream interceptor hands the handler a stream whose context carries
// the identity, so the handler does not verify the token again.
func TestStreamInterceptorCarriesTheIdentity(t *testing.T) {
	ca := &countingAuth{inner: auth.NewJWTAuthenticator(nil, "secret", time.Hour)}
	srv := NewServer(ca, &fakeStore{}, &fakeXCom{})
	ctx := ctxForIdentity(t, ca.inner, warmTokenIdentity())
	var got *auth.AgentIdentity
	err := srv.AuthStreamInterceptor()(nil, ctxStream{ctx: ctx},
		&grpc.StreamServerInfo{FullMethod: agentv1.AgentService_AwaitAssignment_FullMethodName},
		func(_ any, ss grpc.ServerStream) error {
			id, ierr := srv.identify(ss.Context())
			got = id
			return ierr
		})
	if err != nil || got == nil || got.Scope != auth.ScopeWarmWorker {
		t.Fatalf("identity = %+v, err = %v, want the warm worker", got, err)
	}
	if n := ca.n.Load(); n != 1 {
		t.Errorf("token verified %d times, want 1", n)
	}
}

// benchAgentClient serves srv over an in-memory listener, with or without
// the auth interceptors, the way the server wires them.
func benchAgentClient(b *testing.B, srv *Server, interceptors bool) agentv1.AgentServiceClient {
	b.Helper()
	var opts []grpc.ServerOption
	if interceptors {
		opts = append(opts, grpc.UnaryInterceptor(srv.AuthUnaryInterceptor()), grpc.StreamInterceptor(srv.AuthStreamInterceptor()))
	}
	lis := bufconn.Listen(1 << 20)
	g := grpc.NewServer(opts...)
	agentv1.RegisterAgentServiceServer(g, srv)
	go func() { _ = g.Serve(lis) }()
	b.Cleanup(g.Stop)
	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = conn.Close() })
	return agentv1.NewAgentServiceClient(conn)
}

func benchToken(b *testing.B, a *auth.JWTAuthenticator) context.Context {
	b.Helper()
	token, err := a.IssueAgentToken(epochTokenIdentity(1), time.Hour)
	if err != nil {
		b.Fatal(err)
	}
	return metadata.AppendToOutgoingContext(context.Background(), "authorization", "Bearer "+token)
}

// BenchmarkHeartbeatAuth is one Heartbeat RPC end to end, authorized in the
// handler alone and through the interceptors (#2515).
func BenchmarkHeartbeatAuth(b *testing.B) {
	for _, mode := range []struct {
		name         string
		interceptors bool
	}{{"handler", false}, {"interceptor", true}} {
		b.Run(mode.name, func(b *testing.B) {
			srv, a := newServer(&fakeStore{})
			client := benchAgentClient(b, srv, mode.interceptors)
			ctx := benchToken(b, a)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := client.Heartbeat(ctx, &agentv1.HeartbeatRequest{}); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkStreamLogsAuth is one log stream of 100 lines end to end,
// authorized in the handler alone and through the interceptors (#2515).
func BenchmarkStreamLogsAuth(b *testing.B) {
	line := &agentv1.LogLine{Time: timestamppb.Now(), Message: "INFO processed batch 42 of 1000 in 12ms", Stream: "stdout"}
	for _, mode := range []struct {
		name         string
		interceptors bool
	}{{"handler", false}, {"interceptor", true}} {
		b.Run(mode.name, func(b *testing.B) {
			srv, a := newServer(&fakeStore{})
			srv.SetLogSink(&refSink{})
			client := benchAgentClient(b, srv, mode.interceptors)
			ctx := benchToken(b, a)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				stream, err := client.StreamLogs(ctx)
				if err != nil {
					b.Fatal(err)
				}
				for j := 0; j < 100; j++ {
					if err := stream.Send(line); err != nil {
						b.Fatal(err)
					}
				}
				if err := stream.CloseSend(); err != nil {
					b.Fatal(err)
				}
				for {
					if _, err := stream.Recv(); err != nil {
						if errors.Is(err, io.EOF) {
							break
						}
						b.Fatal(err)
					}
				}
			}
		})
	}
}

// A refused token is metered once, by the interceptor, and the handler never
// runs.
func TestInterceptorMetersARefusedTokenOnce(t *testing.T) {
	srv, _ := newServer(&fakeStore{})
	rec := &countingRejections{}
	srv.SetTokenRejectionRecorder(rec)
	called := false
	_, err := srv.AuthUnaryInterceptor()(bearerCtx("forged"), &agentv1.HeartbeatRequest{},
		&grpc.UnaryServerInfo{FullMethod: agentv1.AgentService_Heartbeat_FullMethodName},
		func(context.Context, any) (any, error) { called = true; return struct{}{}, nil })
	if status.Code(err) != codes.Unauthenticated || called {
		t.Fatalf("code = %v, handler called = %v, want Unauthenticated and no call", status.Code(err), called)
	}
	rec.mu.Lock()
	defer rec.mu.Unlock()
	if len(rec.reasons) != 1 {
		t.Errorf("rejections metered = %v, want one", rec.reasons)
	}
}
