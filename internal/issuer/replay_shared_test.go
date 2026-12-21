package issuer

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/dexadata/dexaflow/pkg/authn"
)

// fakeCounter is the shared counter every API replica reaches (Redis or the
// Postgres rate_limit_counters table in production).
type fakeCounter struct {
	mu   sync.Mutex
	n    map[string]int64
	ttls map[string]time.Duration
	err  error
}

func (c *fakeCounter) Incr(_ context.Context, key string, ttl time.Duration) (int64, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.err != nil {
		return 0, c.err
	}
	if c.n == nil {
		c.n = map[string]int64{}
		c.ttls = map[string]time.Duration{}
	}
	c.n[key]++
	c.ttls[key] = ttl
	return c.n[key], nil
}

// TestVerifyRefusesATokenReplayedOnAnotherReplica locks #2690: two replicas
// that share a counter accept a handoff token once between them, not once
// each.
func TestVerifyRefusesATokenReplayedOnAnotherReplica(t *testing.T) {
	f := newFakeJWKS(t)
	shared := &fakeCounter{}
	cfg := testConfig(f)
	cfg.SharedReplay = shared
	first, second := newTestVerifier(f, cfg), newTestVerifier(f, cfg)
	raw := f.sign(t, goodClaims(), f.key)

	if _, err := first.Verify(context.Background(), raw); err != nil {
		t.Fatalf("Verify on the first replica: %v", err)
	}
	_, err := second.Verify(context.Background(), raw)

	if !errors.Is(err, ErrReplayed) {
		t.Errorf("Verify on the second replica = %v, want ErrReplayed", err)
	}
}

// TestVerifySharedReplayKeyLivesUntilTheTokenExpires locks the ttl of the
// shared entry: at least until exp plus the clock skew a replica may have, so
// no replica forgets the jti while the token is still valid.
func TestVerifySharedReplayKeyLivesUntilTheTokenExpires(t *testing.T) {
	f := newFakeJWKS(t)
	shared := &fakeCounter{}
	cfg := testConfig(f)
	cfg.SharedReplay = shared
	v := newTestVerifier(f, cfg)
	claims := goodClaims()

	if _, err := v.Verify(context.Background(), f.sign(t, claims, f.key)); err != nil {
		t.Fatalf("Verify: %v", err)
	}

	if len(shared.ttls) != 1 {
		t.Fatalf("shared keys = %d, want 1", len(shared.ttls))
	}
	exp := time.Unix(claims["exp"].(int64), 0)
	want := exp.Sub(testNow) + clockSkew
	for key, ttl := range shared.ttls {
		if ttl < want {
			t.Errorf("ttl of %q = %v, want at least %v", key, ttl, want)
		}
	}
}

// TestVerifyFailsClosedWhenTheSharedCounterFails locks that an unreachable
// counter refuses the handoff instead of falling back to a per replica check:
// the issuer can mint a new token, a replayed one cannot be told apart.
func TestVerifyFailsClosedWhenTheSharedCounterFails(t *testing.T) {
	f := newFakeJWKS(t)
	cfg := testConfig(f)
	cfg.SharedReplay = &fakeCounter{err: errors.New("connection refused")}
	v := newTestVerifier(f, cfg)

	_, err := v.Verify(context.Background(), f.sign(t, goodClaims(), f.key))

	if !errors.Is(err, ErrReplayCheck) {
		t.Errorf("Verify = %v, want ErrReplayCheck", err)
	}
}

// TestVerifySharedReplayIsPerIssuer locks that the shared key names the
// issuer, so two issuers that reuse a jti format do not refuse each other.
func TestVerifySharedReplayIsPerIssuer(t *testing.T) {
	f := newFakeJWKS(t)
	shared := &fakeCounter{}
	a := testConfig(f)
	a.SharedReplay = shared
	b := a
	b.Name = "other-portal"
	claims := goodClaims()

	if _, err := newTestVerifier(f, a).Verify(context.Background(), f.sign(t, claims, f.key)); err != nil {
		t.Fatalf("Verify on issuer a: %v", err)
	}
	if _, err := newTestVerifier(f, b).Verify(context.Background(), f.sign(t, claims, f.key)); err != nil {
		t.Errorf("Verify of the same jti on issuer b = %v, want accepted", err)
	}
}

// TestReplayCheckIsAnOutage locks that an unreachable shared counter answers
// the sign-in as a server-side outage (503, try again), like an issuer whose
// keys could not be downloaded, and not as a refused token.
func TestReplayCheckIsAnOutage(t *testing.T) {
	if !errors.Is(ErrReplayCheck, authn.ErrIssuerUnavailable) {
		t.Error("ErrReplayCheck does not wrap authn.ErrIssuerUnavailable")
	}
}
