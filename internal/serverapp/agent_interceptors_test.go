package serverapp

import (
	"context"
	"io"
	"log/slog"
	"net"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"github.com/dexadata/dexaflow/internal/agentrpc"
	"github.com/dexadata/dexaflow/internal/auth"
	agentv1 "github.com/dexadata/dexaflow/proto/agent/v1"
)

// The agent server's interceptor chain refuses a method with no entry in the
// agent RPC policy table, here one of a second service registered beside
// AgentService, before its handler runs (#2515).
func TestAgentInterceptorsRefuseAMethodWithoutAPolicy(t *testing.T) {
	authn := auth.NewJWTAuthenticator(nil, "secret", time.Hour)
	agentSrv := agentrpc.NewServer(authn, nil, nil)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	g := grpc.NewServer(agentInterceptors(agentSrv, agentrpc.NewInflightHandlers(), logger)...)
	agentv1.RegisterAgentServiceServer(g, agentSrv)
	healthpb.RegisterHealthServer(g, health.NewServer())
	lis := bufconn.Listen(1 << 20)
	go func() { _ = g.Serve(lis) }()
	t.Cleanup(g.Stop)

	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err = healthpb.NewHealthClient(conn).Check(ctx, &healthpb.HealthCheckRequest{})
	if status.Code(err) != codes.PermissionDenied {
		t.Fatalf("health check through the agent chain: code = %v (%v), want PermissionDenied", status.Code(err), err)
	}
}
