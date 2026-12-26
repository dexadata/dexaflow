package agentrpc

import (
	"context"
	"errors"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/dexadata/dexaflow/internal/auth"
	agentv1 "github.com/dexadata/dexaflow/proto/agent/v1"
)

// secretRPCs calls every RPC that reads the tenant vault. A secret RPC added
// to the service belongs here, so it is held to every refusal below (#2982).
var secretRPCs = map[string]func(context.Context, *Server) error{
	"GetVariables": func(ctx context.Context, s *Server) error {
		_, err := s.GetVariables(ctx, &agentv1.GetVariablesRequest{})
		return err
	},
	"GetConnections": func(ctx context.Context, s *Server) error {
		_, err := s.GetConnections(ctx, &agentv1.GetConnectionsRequest{})
		return err
	},
}

// Every secret RPC refuses each caller the gates rule out with the same code,
// and none of them reads the vault before it refuses: no identity, a
// warm-worker token, an insecure channel, an attempt that is no longer live
// under enforce, a server with no secret store, and a task spec that cannot
// load under either scoping policy.
func TestEverySecretRPCRefusesBeforeReadingTheVault(t *testing.T) {
	type setup func(t *testing.T) (*Server, *fakeSecrets, context.Context)
	base := func(t *testing.T, store *fakeStore, devInsecure bool) (*Server, *fakeSecrets, *auth.JWTAuthenticator) {
		t.Helper()
		srv, a := newServer(store)
		sec := &fakeSecrets{vars: map[string]string{"FOO": "bar"}, conns: map[string]string{"pg": "postgres://u:p@h/db"}}
		srv.SetSecrets(sec, devInsecure)
		return srv, sec, a
	}
	cases := []struct {
		name  string
		setup setup
		want  codes.Code
	}{
		{"no token", func(t *testing.T) (*Server, *fakeSecrets, context.Context) {
			srv, sec, _ := base(t, &fakeStore{}, true)
			return srv, sec, context.Background()
		}, codes.Unauthenticated},
		{"warm worker token", func(t *testing.T) (*Server, *fakeSecrets, context.Context) {
			srv, sec, a := base(t, &fakeStore{}, true)
			return srv, sec, ctxWithWarmToken(t, a)
		}, codes.PermissionDenied},
		{"insecure channel", func(t *testing.T) (*Server, *fakeSecrets, context.Context) {
			srv, sec, a := base(t, &fakeStore{}, false)
			return srv, sec, ctxWithToken(t, a)
		}, codes.PermissionDenied},
		{"not live under enforce", func(t *testing.T) (*Server, *fakeSecrets, context.Context) {
			srv, sec, a := base(t, &fakeStore{}, true)
			srv.SetLivenessGate(&fakeLiveness{live: false}, LivenessEnforce)
			return srv, sec, ctxWithToken(t, a)
		}, codes.PermissionDenied},
		{"no secret store configured", func(t *testing.T) (*Server, *fakeSecrets, context.Context) {
			srv, a := newServer(&fakeStore{})
			return srv, &fakeSecrets{}, ctxWithToken(t, a)
		}, codes.Unavailable},
		{"spec does not load under enforce", func(t *testing.T) (*Server, *fakeSecrets, context.Context) {
			srv, sec, a := base(t, &fakeStore{specErr: errors.New("db down")}, true)
			srv.SetSecretScoping(ScopingEnforce)
			return srv, sec, ctxWithToken(t, a)
		}, codes.Internal},
		{"spec does not load under permissive", func(t *testing.T) (*Server, *fakeSecrets, context.Context) {
			srv, sec, a := base(t, &fakeStore{specErr: errors.New("db down")}, true)
			srv.SetSecretScoping(ScopingPermissive)
			return srv, sec, ctxWithToken(t, a)
		}, codes.Unavailable},
	}
	for _, tc := range cases {
		for rpc, call := range secretRPCs {
			t.Run(tc.name+"/"+rpc, func(t *testing.T) {
				srv, sec, ctx := tc.setup(t)
				err := call(ctx, srv)
				if got := status.Code(err); got != tc.want {
					t.Errorf("%s = %v (%v), want %v", rpc, got, err, tc.want)
				}
				if sec.reads != 0 {
					t.Errorf("%s read the vault %d times before refusing", rpc, sec.reads)
				}
			})
		}
	}
}

// The scoping applies to every secret RPC alike: under enforce each delivers
// exactly its kind's declared names, and under permissive a task that declared
// nothing of a kind gets the whole tenant set of that kind.
func TestEverySecretRPCDeliversItsScope(t *testing.T) {
	declared := &fakeStore{spec: TaskSpec{DeclaredVariables: []string{"FOO"}, DeclaredConnections: []string{"pg"}}}
	undeclared := &fakeStore{spec: TaskSpec{}}
	for _, tc := range []struct {
		name   string
		store  *fakeStore
		policy string
		want   map[string]map[string]string
	}{
		{"enforce delivers the declared names", declared, ScopingEnforce, map[string]map[string]string{
			"GetVariables":   {"FOO": "bar"},
			"GetConnections": {"pg": "postgres://u:p@h/db"},
		}},
		{"enforce with nothing declared delivers nothing", undeclared, ScopingEnforce, map[string]map[string]string{
			"GetVariables":   {},
			"GetConnections": {},
		}},
		{"permissive with nothing declared delivers the tenant set", undeclared, ScopingPermissive, map[string]map[string]string{
			"GetVariables":   {"FOO": "bar", "OTHER": "x"},
			"GetConnections": {"pg": "postgres://u:p@h/db", "other": "http://h"},
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv, a := newServer(tc.store)
			srv.SetSecrets(&fakeSecrets{
				vars:  map[string]string{"FOO": "bar", "OTHER": "x"},
				conns: map[string]string{"pg": "postgres://u:p@h/db", "other": "http://h"},
			}, true)
			srv.SetSecretScoping(tc.policy)
			ctx := ctxWithToken(t, a)
			vresp, err := srv.GetVariables(ctx, &agentv1.GetVariablesRequest{})
			if err != nil {
				t.Fatalf("GetVariables: %v", err)
			}
			cresp, err := srv.GetConnections(ctx, &agentv1.GetConnectionsRequest{})
			if err != nil {
				t.Fatalf("GetConnections: %v", err)
			}
			for rpc, got := range map[string]map[string]string{"GetVariables": vresp.Variables, "GetConnections": cresp.ConnectionUris} {
				want := tc.want[rpc]
				if len(got) != len(want) {
					t.Errorf("%s delivered %v, want %v", rpc, got, want)
					continue
				}
				for k, v := range want {
					if got[k] != v {
						t.Errorf("%s delivered %v, want %v", rpc, got, want)
					}
				}
			}
		})
	}
}
