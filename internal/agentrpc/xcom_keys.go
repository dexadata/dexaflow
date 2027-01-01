package agentrpc

import (
	"context"
	"errors"

	"github.com/dexadata/dexaflow/internal/xcom"
	agentv1 "github.com/dexadata/dexaflow/proto/agent/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// xcomKeyLister is an XComService that lists the keys tasks stored
// (*xcom.Service).
type xcomKeyLister interface {
	ListKeys(ctx context.Context, tenantID, runID string, taskIDs []string) ([]xcom.TaskKeys, error)
}

// ListXComKeys lists the XCom keys each requested ancestor stored in the
// caller's run, and whether that is every key it pushed (#3110). Every task is
// authorized like FetchXCom before anything is read: one the task may not read
// denies the whole request. An XComService that cannot list keys answers
// Unimplemented, and the agent then delivers return values only.
func (s *Server) ListXComKeys(ctx context.Context, req *agentv1.ListXComKeysRequest) (*agentv1.ListXComKeysResponse, error) {
	id, err := s.identify(ctx)
	if err != nil {
		return nil, err
	}
	if aerr := s.requireAttemptToken(id); aerr != nil {
		return nil, aerr
	}
	lister, ok := s.xcom.(xcomKeyLister)
	if !ok {
		return nil, status.Error(codes.Unimplemented, "listing xcom keys is not supported")
	}
	ids := req.GetUpstreamTaskIds()
	if len(ids) > maxXComBatchItems {
		return nil, status.Errorf(codes.InvalidArgument, "at most %d tasks per request, got %d", maxXComBatchItems, len(ids))
	}
	spec, err := s.xcomSpec(ctx, id)
	if err != nil {
		return nil, internalStatus("loading task spec", err, attemptAttrs(id)...)
	}
	for _, upstream := range ids {
		if !mayReadXCom(spec.XComInputMapping, spec.DependsOn, spec.XComAncestors, upstream) {
			return nil, status.Errorf(codes.PermissionDenied, "task %q may not read xcom from %q (not a declared input or an ancestor)", id.TaskID, upstream)
		}
	}
	if len(ids) == 0 {
		return &agentv1.ListXComKeysResponse{}, nil
	}
	listed, err := lister.ListKeys(ctx, id.TenantID, id.RunID, ids)
	if errors.Is(err, xcom.ErrKeysUnsupported) {
		return nil, status.Error(codes.Unimplemented, "listing xcom keys is not supported")
	}
	if err != nil {
		return nil, internalStatus("listing xcom keys", err, attemptAttrs(id)...)
	}
	resp := &agentv1.ListXComKeysResponse{Tasks: make([]*agentv1.XComKeys, len(listed))}
	for i, t := range listed {
		resp.Tasks[i] = &agentv1.XComKeys{UpstreamTaskId: t.TaskID, Keys: t.Keys, Complete: t.Complete}
	}
	return resp, nil
}
