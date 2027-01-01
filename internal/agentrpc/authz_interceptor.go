package agentrpc

import (
	"context"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/dexadata/dexaflow/internal/auth"
	agentv1 "github.com/dexadata/dexaflow/proto/agent/v1"
)

// rpcPolicy is the credential an agent RPC accepts.
type rpcPolicy int

const (
	// attemptOnly accepts a task (attempt) token and refuses a warm worker's
	// control channel token (ADR 0058 D2).
	attemptOnly rpcPolicy = iota + 1
	// warmOnly accepts only a warm worker's control channel token.
	warmOnly
	// anyAgentToken accepts either agent token.
	anyAgentToken
	// projectedToken accepts a Kubernetes projected ServiceAccount token, which
	// the handler reviews before minting an agent token. The interceptor does
	// not check it.
	projectedToken
)

// agentRPCPolicies is the credential each AgentService method accepts. The
// interceptors refuse a method missing from it (#2515), and
// TestAgentRPCPolicyCoversEveryMethod fails until a new RPC is listed.
var agentRPCPolicies = map[string]rpcPolicy{
	agentv1.AgentService_ExchangeToken_FullMethodName:    projectedToken,
	agentv1.AgentService_Register_FullMethodName:         anyAgentToken,
	agentv1.AgentService_GetTaskSpec_FullMethodName:      attemptOnly,
	agentv1.AgentService_FetchXCom_FullMethodName:        attemptOnly,
	agentv1.AgentService_FetchXComBatch_FullMethodName:   attemptOnly,
	agentv1.AgentService_ListXComKeys_FullMethodName:     attemptOnly,
	agentv1.AgentService_PushXCom_FullMethodName:         attemptOnly,
	agentv1.AgentService_StreamLogs_FullMethodName:       attemptOnly,
	agentv1.AgentService_StreamLogBatches_FullMethodName: attemptOnly,
	agentv1.AgentService_ReportState_FullMethodName:      attemptOnly,
	agentv1.AgentService_Heartbeat_FullMethodName:        attemptOnly,
	agentv1.AgentService_GetVariables_FullMethodName:     attemptOnly,
	agentv1.AgentService_GetConnections_FullMethodName:   attemptOnly,
	agentv1.AgentService_AwaitAssignment_FullMethodName:  warmOnly,
	agentv1.AgentService_GetTaskState_FullMethodName:     attemptOnly,
	agentv1.AgentService_SetTaskState_FullMethodName:     attemptOnly,
	agentv1.AgentService_DeleteTaskState_FullMethodName:  attemptOnly,
	agentv1.AgentService_ClearTaskState_FullMethodName:   attemptOnly,
}

// identityKey carries the identity the interceptor authenticated.
type identityKey struct{}

// authorize checks the caller of fullMethod against its policy and returns ctx
// carrying the authenticated identity, so the handler's identify reads it
// instead of verifying the token a second time. The handlers still apply
// their own scope check (requireAttemptToken, requireWarmWorkerToken), which
// costs a field compare, so a server wired without the interceptors stays
// closed.
func (s *Server) authorize(ctx context.Context, fullMethod string) (context.Context, error) {
	policy, ok := agentRPCPolicies[fullMethod]
	if !ok {
		return ctx, status.Errorf(codes.PermissionDenied, "%s has no authorization policy", fullMethod)
	}
	if policy == projectedToken {
		return ctx, nil
	}
	id, err := s.authenticate(ctx)
	if err != nil {
		return ctx, err
	}
	switch policy {
	case attemptOnly:
		err = requireAttemptScope(id)
	case warmOnly:
		err = requireWarmWorkerScope(id)
	default:
	}
	if err != nil {
		return ctx, err
	}
	return context.WithValue(ctx, identityKey{}, id), nil
}

// AuthUnaryInterceptor authenticates and authorizes every unary agent RPC by
// its entry in the policy table, and refuses a method with none
// (PermissionDenied) before its handler runs (#2515). It sits inside the
// recovery interceptor.
func (s *Server) AuthUnaryInterceptor() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		ctx, err := s.authorize(ctx, info.FullMethod)
		if err != nil {
			return nil, err
		}
		return handler(ctx, req)
	}
}

// AuthStreamInterceptor is AuthUnaryInterceptor for the streaming RPCs. It
// authenticates once, when the stream opens.
func (s *Server) AuthStreamInterceptor() grpc.StreamServerInterceptor {
	return func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		ctx, err := s.authorize(ss.Context(), info.FullMethod)
		if err != nil {
			return err
		}
		return handler(srv, authorizedStream{ServerStream: ss, ctx: ctx})
	}
}

// authorizedStream is a server stream whose context carries the identity.
type authorizedStream struct {
	grpc.ServerStream
	ctx context.Context
}

// Context returns the stream's context with the authenticated identity.
func (a authorizedStream) Context() context.Context { return a.ctx }

// identityFrom returns the identity the interceptor put on ctx.
func identityFrom(ctx context.Context) (*auth.AgentIdentity, bool) {
	id, ok := ctx.Value(identityKey{}).(*auth.AgentIdentity)
	return id, ok && id != nil
}
