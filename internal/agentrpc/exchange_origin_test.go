package agentrpc

import (
	"context"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/dexadata/dexaflow/internal/auth"
	agentv1 "github.com/dexadata/dexaflow/proto/agent/v1"
)

// originResolver is a fakeResolver that also reports when the attempt began.
type originResolver struct {
	fakeResolver
	since time.Time
}

func (r *originResolver) ResolveAgentSince(ctx context.Context, pod ReviewedPod) (auth.AgentIdentity, time.Time, error) {
	id, err := r.ResolveAgent(ctx, pod)
	return id, r.since, err
}

// exchangedOrigin exchanges a projected token through srv and returns the
// minted token's oiat and iat.
func exchangedOrigin(t *testing.T, srv *Server) (oiat, iat time.Time) {
	t.Helper()
	resp, err := srv.ExchangeToken(ctxWithBootstrap("projected"), &agentv1.ExchangeTokenRequest{})
	if err != nil {
		t.Fatalf("ExchangeToken: %v", err)
	}
	var c struct {
		OIAT *jwt.NumericDate `json:"oiat"`
		jwt.RegisteredClaims
	}
	if _, _, err := jwt.NewParser().ParseUnverified(resp.GetAgentToken(), &c); err != nil {
		t.Fatal(err)
	}
	if c.OIAT == nil || c.IssuedAt == nil {
		t.Fatalf("minted token has no oiat or iat: %+v", c)
	}
	return c.OIAT.Time, c.IssuedAt.Time
}

// TestExchangeKeepsTheAttemptOrigin (#2688): the exchanged token's origin is
// when the pod was created, not when it exchanged, so exchanging again does
// not restart the attempt's credential lifetime ceiling; and that token then
// refuses to renew past the ceiling.
func TestExchangeKeepsTheAttemptOrigin(t *testing.T) {
	created := time.Now().Add(-3 * time.Hour).Truncate(time.Second)
	srv, a := newServer(&fakeStore{})
	srv.SetTokenExchange(&fakeReviewer{pod: reviewedPod()}, &originResolver{fakeResolver: fakeResolver{id: testIdentity()}, since: created}, a, time.Hour, true)

	oiat, iat := exchangedOrigin(t, srv)
	if !oiat.Equal(created) {
		t.Errorf("oiat = %v, want the pod creation %v", oiat, created)
	}
	if time.Since(iat) > time.Minute {
		t.Errorf("iat = %v, want now", iat)
	}
	resp, err := srv.ExchangeToken(ctxWithBootstrap("projected"), &agentv1.ExchangeTokenRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok, err := a.RenewAgentToken(resp.GetAgentToken(), time.Hour, 2*time.Hour); ok || err != nil {
		t.Errorf("renewal of an attempt three hours old under a two-hour ceiling: ok=%v err=%v, want refused", ok, err)
	}
	if _, ok, err := a.RenewAgentToken(resp.GetAgentToken(), time.Hour, 4*time.Hour); !ok || err != nil {
		t.Errorf("renewal under a four-hour ceiling: ok=%v err=%v, want renewed", ok, err)
	}
}

// TestExchangeOriginFallsBackToNow: a resolver that reports no origin (a warm
// worker), one that reports a time in the future, and a resolver without the
// method all mint from now.
func TestExchangeOriginFallsBackToNow(t *testing.T) {
	for name, res := range map[string]PodTaskResolver{
		"zero":    &originResolver{fakeResolver: fakeResolver{id: testIdentity()}},
		"future":  &originResolver{fakeResolver: fakeResolver{id: testIdentity()}, since: time.Now().Add(time.Hour)},
		"no hook": &fakeResolver{id: testIdentity()},
	} {
		srv, a := newServer(&fakeStore{})
		srv.SetTokenExchange(&fakeReviewer{pod: reviewedPod()}, res, a, time.Hour, true)
		oiat, _ := exchangedOrigin(t, srv)
		if d := time.Since(oiat); d < -time.Second || d > time.Minute {
			t.Errorf("%s: oiat = %v, want now", name, oiat)
		}
	}
}

// TestExchangeRefusedPastTheCeiling (#2688): exchanging again cannot extend an
// attempt past auth.max_attempt_credential_lifetime, since the projected token
// the pod presents keeps refreshing; under the ceiling, or with it disabled, the
// exchange still mints.
func TestExchangeRefusedPastTheCeiling(t *testing.T) {
	created := time.Now().Add(-3 * time.Hour)
	for _, tc := range []struct {
		name    string
		ceiling time.Duration
		want    codes.Code
	}{
		{"past the ceiling", 2 * time.Hour, codes.PermissionDenied},
		{"under the ceiling", 4 * time.Hour, codes.OK},
		{"ceiling disabled", 0, codes.OK},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv, a := newServer(&fakeStore{})
			srv.SetTokenExchange(&fakeReviewer{pod: reviewedPod()}, &originResolver{fakeResolver: fakeResolver{id: testIdentity()}, since: created}, a, time.Hour, true)
			srv.SetTokenRenewal(a, time.Hour, tc.ceiling)
			_, err := srv.ExchangeToken(ctxWithBootstrap("projected"), &agentv1.ExchangeTokenRequest{})
			if got := status.Code(err); got != tc.want {
				t.Errorf("ExchangeToken = %v, want %v", err, tc.want)
			}
		})
	}
}
