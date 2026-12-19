package agentrpc

import (
	"errors"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	agentv1 "github.com/dexadata/dexaflow/proto/agent/v1"
)

// TestPushXComLivenessGate (#2690): an attempt that is no longer live (failed
// by a reaper, superseded by a retry) cannot write XCom that the next try or
// a downstream task would read. Enforce denies and stores nothing; observe
// stores and records a would-have-denied; a live attempt is not affected.
func TestPushXComLivenessGate(t *testing.T) {
	const key = "xcom:acme:etl:run-1:extract:return_value"
	cases := map[string]struct {
		live      bool
		mode      string
		wantCode  codes.Code
		wantStore bool
		wantAudit string
	}{
		"enforce not live": {live: false, mode: LivenessEnforce, wantCode: codes.PermissionDenied, wantAudit: LivenessEnforce},
		"observe not live": {live: false, mode: LivenessObserve, wantCode: codes.OK, wantStore: true, wantAudit: LivenessObserve},
		"enforce live":     {live: true, mode: LivenessEnforce, wantCode: codes.OK, wantStore: true},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			x := &fakeXCom{}
			srv, a := newServerX(&fakeStore{spec: TaskSpec{Operator: "python"}}, x)
			audit := &fakeLivenessAuditor{}
			srv.SetLivenessGate(&fakeLiveness{live: tc.live}, tc.mode)
			srv.SetSecretLivenessAuditor(audit)

			_, err := srv.PushXCom(ctxWithToken(t, a), &agentv1.PushXComRequest{Value: []byte(`1`)})
			if status.Code(err) != tc.wantCode {
				t.Fatalf("PushXCom code = %v (%v), want %v", status.Code(err), err, tc.wantCode)
			}
			if _, stored := x.entries[key]; stored != tc.wantStore {
				t.Errorf("stored = %v, want %v", stored, tc.wantStore)
			}
			switch {
			case tc.wantAudit == "" && len(audit.events) != 0:
				t.Errorf("audit events = %+v, want none", audit.events)
			case tc.wantAudit != "" && (len(audit.events) != 1 || audit.events[0].kind != "xcom" || audit.events[0].mode != tc.wantAudit):
				t.Errorf("audit events = %+v, want one xcom event in %s", audit.events, tc.wantAudit)
			}
		})
	}
}

// TestPushXComServedWhenLivenessIsInconclusive: a liveness read that fails
// (a database blip) cannot conclude the attempt is dead, so the push lands.
func TestPushXComServedWhenLivenessIsInconclusive(t *testing.T) {
	x := &fakeXCom{}
	srv, a := newServerX(&fakeStore{spec: TaskSpec{Operator: "python"}}, x)
	srv.SetLivenessGate(&fakeLiveness{err: errors.New("db down")}, LivenessEnforce)
	if _, err := srv.PushXCom(ctxWithToken(t, a), &agentv1.PushXComRequest{Value: []byte(`1`)}); err != nil {
		t.Fatalf("PushXCom: %v", err)
	}
	if _, ok := x.entries["xcom:acme:etl:run-1:extract:return_value"]; !ok {
		t.Error("an inconclusive liveness read must not drop the push")
	}
}
