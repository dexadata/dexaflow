package agentrpc

import (
	"context"
	"slices"
	"testing"

	"github.com/dexadata/dexaflow/internal/xcom"
	agentv1 "github.com/dexadata/dexaflow/proto/agent/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// keysXCom is a fakeXCom that lists keys and records what it was asked.
type keysXCom struct {
	fakeXCom
	listed         []string
	tenant, run    string
	calls          int
	unsupportedErr bool
}

func (x *keysXCom) ListKeys(_ context.Context, tenantID, runID string, taskIDs []string) ([]xcom.TaskKeys, error) {
	x.calls++
	if x.unsupportedErr {
		return nil, xcom.ErrKeysUnsupported
	}
	x.tenant, x.run, x.listed = tenantID, runID, taskIDs
	out := make([]xcom.TaskKeys, len(taskIDs))
	for i, id := range taskIDs {
		out[i] = xcom.TaskKeys{TaskID: id, Keys: []string{"extra", "return_value"}, Complete: id != "up4"}
	}
	return out, nil
}

// TestListXComKeysAnswersEachAncestor pins #3110: the keys of each requested
// ancestor, in request order, read in the caller's own tenant and run.
func TestListXComKeysAnswersEachAncestor(t *testing.T) {
	x := &keysXCom{}
	srv, a := newServerX(batchStore(), x)
	resp, err := srv.ListXComKeys(ctxWithToken(t, a), &agentv1.ListXComKeysRequest{UpstreamTaskIds: []string{"up4", "up1"}})
	if err != nil {
		t.Fatalf("ListXComKeys: %v", err)
	}
	id := testIdentity()
	if x.tenant != id.TenantID || x.run != id.RunID || !slices.Equal(x.listed, []string{"up4", "up1"}) {
		t.Errorf("listed %v in %s/%s, want the caller's tenant and run", x.listed, x.tenant, x.run)
	}
	got := resp.GetTasks()
	if len(got) != 2 || got[0].GetUpstreamTaskId() != "up4" || got[0].GetComplete() || !got[1].GetComplete() ||
		!slices.Equal(got[1].GetKeys(), []string{"extra", "return_value"}) {
		t.Errorf("tasks = %v", got)
	}
}

func TestListXComKeysDeniesATaskThatIsNotAnAncestor(t *testing.T) {
	x := &keysXCom{}
	srv, a := newServerX(batchStore(), x)
	_, err := srv.ListXComKeys(ctxWithToken(t, a), &agentv1.ListXComKeysRequest{UpstreamTaskIds: []string{"up1", "secret"}})
	if status.Code(err) != codes.PermissionDenied || x.calls != 0 {
		t.Errorf("err = %v after %d reads, want PermissionDenied before any read", err, x.calls)
	}
}

func TestListXComKeysUnimplementedWithoutALister(t *testing.T) {
	srv, a := newServerX(batchStore(), &fakeXCom{})
	if _, err := srv.ListXComKeys(ctxWithToken(t, a), &agentv1.ListXComKeysRequest{UpstreamTaskIds: []string{"up1"}}); status.Code(err) != codes.Unimplemented {
		t.Errorf("code = %v, want Unimplemented", status.Code(err))
	}
	srv, a = newServerX(batchStore(), &keysXCom{unsupportedErr: true})
	if _, err := srv.ListXComKeys(ctxWithToken(t, a), &agentv1.ListXComKeysRequest{UpstreamTaskIds: []string{"up1"}}); status.Code(err) != codes.Unimplemented {
		t.Errorf("index without keys: code = %v, want Unimplemented", status.Code(err))
	}
}

func TestListXComKeysRejectsTooManyTasks(t *testing.T) {
	srv, a := newServerX(batchStore(), &keysXCom{})
	req := &agentv1.ListXComKeysRequest{UpstreamTaskIds: make([]string, maxXComBatchItems+1)}
	if _, err := srv.ListXComKeys(ctxWithToken(t, a), req); status.Code(err) != codes.InvalidArgument {
		t.Errorf("code = %v, want InvalidArgument", status.Code(err))
	}
}

func TestListXComKeysRequiresAttemptToken(t *testing.T) {
	srv, a := newServerX(batchStore(), &keysXCom{})
	if _, err := srv.ListXComKeys(ctxWithWarmToken(t, a), &agentv1.ListXComKeysRequest{}); status.Code(err) != codes.PermissionDenied {
		t.Errorf("warm-worker token: code = %v, want PermissionDenied", status.Code(err))
	}
}
