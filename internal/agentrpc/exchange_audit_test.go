package agentrpc

import (
	"context"
	"errors"
	"testing"
	"time"

	agentv1 "github.com/dexadata/dexaflow/proto/agent/v1"
)

// exchangeEvent is one RecordTokenExchange call.
type exchangeEvent struct {
	tenantID, outcome string
	fields            map[string]string
}

type fakeExchangeAuditor struct{ events []exchangeEvent }

func (f *fakeExchangeAuditor) RecordTokenExchange(_ context.Context, tenantID, outcome string, fields map[string]string) error {
	f.events = append(f.events, exchangeEvent{tenantID, outcome, fields})
	return nil
}

// TestExchangeTokenIsAudited (#2690): every exchange the server decides on
// leaves an audit row, not only a log line: the success with the identity it
// minted for, and each refusal with what it knew.
func TestExchangeTokenIsAudited(t *testing.T) {
	cases := map[string]struct {
		reviewErr, resolveErr error
		ceiling               time.Duration
		wantOutcome           string
		wantTenant            string
	}{
		"success":          {wantOutcome: "success", wantTenant: "acme"},
		"review refused":   {reviewErr: errors.New("wrong audience"), wantOutcome: "review_rejected"},
		"resolve failed":   {resolveErr: errors.New("no task instance"), wantOutcome: "resolve_failed"},
		"past the ceiling": {ceiling: time.Nanosecond, wantOutcome: "past_credential_lifetime", wantTenant: "acme"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			srv, a := newServer(&fakeStore{})
			res := &originResolver{fakeResolver: fakeResolver{id: testIdentity(), err: tc.resolveErr}, since: time.Now().Add(-time.Hour)}
			srv.SetTokenExchange(&fakeReviewer{pod: reviewedPod(), err: tc.reviewErr}, res, a, time.Hour, true)
			if tc.ceiling > 0 {
				srv.maxAttemptLifetime = tc.ceiling
			}
			audit := &fakeExchangeAuditor{}
			srv.SetTokenExchangeAuditor(audit)

			_, _ = srv.ExchangeToken(ctxWithBootstrap("projected"), &agentv1.ExchangeTokenRequest{})
			if len(audit.events) != 1 {
				t.Fatalf("audit events = %+v, want one", audit.events)
			}
			ev := audit.events[0]
			if ev.outcome != tc.wantOutcome || ev.tenantID != tc.wantTenant {
				t.Errorf("event = %+v, want outcome %q tenant %q", ev, tc.wantOutcome, tc.wantTenant)
			}
			if tc.reviewErr == nil && ev.fields["namespace"] != "leoflow" {
				t.Errorf("event fields = %v, want the reviewed namespace", ev.fields)
			}
			if tc.wantOutcome == "success" && ev.fields["task_instance_id"] != "ti-1" {
				t.Errorf("success fields = %v, want the task instance", ev.fields)
			}
		})
	}
}
