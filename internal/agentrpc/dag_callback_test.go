package agentrpc

import (
	"context"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/dexadata/dexaflow/internal/auth"
	"github.com/dexadata/dexaflow/internal/domain"
	agentv1 "github.com/dexadata/dexaflow/proto/agent/v1"
)

// ctxAsCallback is ctxWithToken for the run's callback attempt (ADR 0113).
func ctxAsCallback(t *testing.T, a *auth.JWTAuthenticator) context.Context {
	t.Helper()
	id := testIdentity()
	id.TaskID = domain.DagCallbackTaskID
	token, err := a.IssueAgentToken(id, time.Hour)
	if err != nil {
		t.Fatalf("IssueAgentToken: %v", err)
	}
	return metadata.NewIncomingContext(context.Background(), metadata.Pairs("authorization", "Bearer "+token))
}

// GetTaskSpec carries the callback mode, the relevant task instance and the
// run's end to the agent.
func TestGetTaskSpecCarriesTheDagCallback(t *testing.T) {
	ti := `{"task_id":"load","map_index":-1,"try_number":1,"state":"failed"}`
	srv, a := newServer(&fakeStore{spec: TaskSpec{
		Operator: string(domain.TaskTypeDagCallback), Entrypoint: "dag", MaxTries: 1,
		DagCallback: domain.DagCallbackOnFailure, DagCallbackTIJSON: ti,
		RunEndDate: "2026-06-14T05:40:00Z", XComAncestors: []string{"extract", "load"},
	}})
	spec, err := srv.GetTaskSpec(ctxAsCallback(t, a), &agentv1.GetTaskSpecRequest{})
	if err != nil {
		t.Fatalf("GetTaskSpec: %v", err)
	}
	if spec.GetDagCallback() != "on_failure" || spec.GetDagCallbackTiJson() != ti || spec.GetRunEndDate() != "2026-06-14T05:40:00Z" {
		t.Fatalf("callback fields = %q/%q/%q", spec.GetDagCallback(), spec.GetDagCallbackTiJson(), spec.GetRunEndDate())
	}
	if spec.GetTaskId() != domain.DagCallbackTaskID || len(spec.GetXcomAncestors()) != 2 {
		t.Fatalf("task id/ancestors = %q/%v", spec.GetTaskId(), spec.GetXcomAncestors())
	}
}

// A callback reads its run's XCom but leaves none behind (ADR 0113, section 2).
func TestPushXComIsRefusedForTheDagCallback(t *testing.T) {
	x := &fakeXCom{}
	srv, a := newServerX(&fakeStore{spec: TaskSpec{Operator: string(domain.TaskTypeDagCallback)}}, x)
	_, err := srv.PushXCom(ctxAsCallback(t, a), &agentv1.PushXComRequest{Value: []byte(`1`)})
	if status.Code(err) != codes.PermissionDenied {
		t.Fatalf("PushXCom from the callback = %v; want PermissionDenied", err)
	}
	if len(x.entries) != 0 {
		t.Fatalf("the callback stored XCom: %v", x.entries)
	}
}

// FetchXCom lets the callback read any task of its run, through the ancestors
// its spec carries.
func TestFetchXComServesTheCallbackAnyTaskOfItsRun(t *testing.T) {
	x := &fakeXCom{}
	srv, a := newServerX(&fakeStore{spec: TaskSpec{
		Operator: string(domain.TaskTypeDagCallback), XComAncestors: []string{"extract", "load"},
	}}, x)
	if _, err := srv.FetchXCom(ctxAsCallback(t, a), &agentv1.FetchXComRequest{UpstreamTaskId: "load"}); status.Code(err) == codes.PermissionDenied {
		t.Fatalf("FetchXCom of a task of the run was refused: %v", err)
	}
	if _, err := srv.FetchXCom(ctxAsCallback(t, a), &agentv1.FetchXComRequest{UpstreamTaskId: "other"}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("FetchXCom of a task the DAG does not declare = %v; want PermissionDenied", err)
	}
}
