package iap

import (
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"encoding/base64"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	gooidc "github.com/coreos/go-oidc/v3/oidc"
	jose "github.com/go-jose/go-jose/v4"
	"github.com/go-jose/go-jose/v4/jwt"
)

const testAud = "/projects/123/global/backendServices/456"

var testNow = time.Date(2026, 12, 17, 0, 0, 0, 0, time.UTC)

func newKey(t *testing.T) *ecdsa.PrivateKey {
	t.Helper()
	k, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	return k
}

// sign returns a compact JWS over claims, signed with key under alg.
func sign(t *testing.T, alg jose.SignatureAlgorithm, key any, claims map[string]any) string {
	t.Helper()
	s, err := jose.NewSigner(jose.SigningKey{Algorithm: alg, Key: key}, (&jose.SignerOptions{}).WithType("JWT"))
	if err != nil {
		t.Fatal(err)
	}
	raw, err := jwt.Signed(s).Claims(claims).Serialize()
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func goodClaims() map[string]any {
	return map[string]any{
		"iss":   Issuer,
		"aud":   testAud,
		"sub":   "accounts.google.com:1234567890",
		"email": "Ana@Corp.example",
		"hd":    "corp.example",
		"iat":   testNow.Add(-time.Minute).Unix(),
		"exp":   testNow.Add(9 * time.Minute).Unix(),
	}
}

func pinned() Settings {
	return Settings{Audience: testAud, TenantClaim: "hd", TenantClaims: map[string]string{"corp.example": "default"}}
}

func verifier(t *testing.T, s Settings, pub crypto.PublicKey) *Verifier {
	t.Helper()
	v, err := NewVerifierWithKeys(s, &gooidc.StaticKeySet{PublicKeys: []crypto.PublicKey{pub}}, func() time.Time { return testNow })
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func TestVerifyAcceptsAGoogleAccountAndStripsTheSubjectPrefix(t *testing.T) {
	k := newKey(t)
	id, err := verifier(t, pinned(), &k.PublicKey).Verify(context.Background(), sign(t, jose.ES256, k, goodClaims()))
	if err != nil {
		t.Fatal(err)
	}
	if id.Provider != GoogleProvider || id.Subject != "1234567890" {
		t.Fatalf("provider/subject = %q/%q, want the Google OIDC key", id.Provider, id.Subject)
	}
	if id.Email != "Ana@Corp.example" || id.Tenant != "default" {
		t.Fatalf("email/tenant = %q/%q", id.Email, id.Tenant)
	}
}

// Only a Google account signs in: another identity's email is not one Google
// verified. VerifyPassage still sees it, under the IAP issuer, so it can never
// collide with a Google account's row.
func TestVerifyRefusesIdentitiesThatAreNotGoogleAccounts(t *testing.T) {
	k := newKey(t)
	v := verifier(t, pinned(), &k.PublicKey)
	for _, sub := range []string{"securetoken.google.com/p/t:uid", "accounts.google.com:", "xaccounts.google.com:1"} {
		c := goodClaims()
		c["sub"] = sub
		raw := sign(t, jose.ES256, k, c)
		if _, err := v.Verify(context.Background(), raw); !errors.Is(err, ErrNotGoogleAccount) {
			t.Errorf("%q: Verify err = %v, want ErrNotGoogleAccount", sub, err)
		}
		r, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, "/", http.NoBody)
		r.Header.Set(Header, raw)
		id, err := v.VerifyPassage(context.Background(), r)
		if err != nil {
			t.Fatalf("%q: VerifyPassage: %v", sub, err)
		}
		if id.Provider != Issuer || id.Subject != sub {
			t.Errorf("%q: provider/subject = %q/%q", sub, id.Provider, id.Subject)
		}
	}
}

func TestVerifyRefusesForgedOrMisboundAssertions(t *testing.T) {
	k, other := newKey(t), newKey(t)
	rsaKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	mut := func(f func(map[string]any)) map[string]any { c := goodClaims(); f(c); return c }
	cases := map[string]struct {
		raw  string
		want error
	}{
		"other key":         {sign(t, jose.ES256, other, goodClaims()), ErrInvalidAssertion},
		"rs256":             {sign(t, jose.RS256, rsaKey, goodClaims()), ErrInvalidAssertion},
		"hs256 shared":      {sign(t, jose.HS256, []byte(strings.Repeat("k", 32)), goodClaims()), ErrInvalidAssertion},
		"wrong audience":    {sign(t, jose.ES256, k, mut(func(c map[string]any) { c["aud"] = "/projects/123/global/backendServices/999" })), ErrInvalidAssertion},
		"two audiences":     {sign(t, jose.ES256, k, mut(func(c map[string]any) { c["aud"] = []string{testAud, "other"} })), ErrInvalidAssertion},
		"wrong issuer":      {sign(t, jose.ES256, k, mut(func(c map[string]any) { c["iss"] = "https://accounts.google.com" })), ErrInvalidAssertion},
		"expired":           {sign(t, jose.ES256, k, mut(func(c map[string]any) { c["exp"] = testNow.Add(-31 * time.Second).Unix() })), ErrExpired},
		"issued in future":  {sign(t, jose.ES256, k, mut(func(c map[string]any) { c["iat"] = testNow.Add(31 * time.Second).Unix() })), ErrExpired},
		"no expiry":         {sign(t, jose.ES256, k, mut(func(c map[string]any) { delete(c, "exp") })), ErrExpired},
		"no issued at":      {sign(t, jose.ES256, k, mut(func(c map[string]any) { delete(c, "iat") })), ErrExpired},
		"no subject":        {sign(t, jose.ES256, k, mut(func(c map[string]any) { delete(c, "sub") })), ErrNoSubject},
		"no email":          {sign(t, jose.ES256, k, mut(func(c map[string]any) { c["email"] = " " })), ErrNoEmail},
		"no hd (gmail)":     {sign(t, jose.ES256, k, mut(func(c map[string]any) { delete(c, "hd") })), ErrTenantNotAllowed},
		"unmapped hd":       {sign(t, jose.ES256, k, mut(func(c map[string]any) { c["hd"] = "evil.example" })), ErrTenantNotAllowed},
		"hd not a string":   {sign(t, jose.ES256, k, mut(func(c map[string]any) { c["hd"] = []string{"corp.example"} })), ErrTenantNotAllowed},
		"garbage":           {"not.a.jwt", ErrInvalidAssertion},
		"unsigned alg none": {unsigned(), ErrInvalidAssertion},
	}
	v := verifier(t, pinned(), &k.PublicKey)
	for name, tc := range cases {
		if _, err := v.Verify(context.Background(), tc.raw); !errors.Is(err, tc.want) {
			t.Errorf("%s: err = %v, want %v", name, err, tc.want)
		}
		// VerifyPassage skips only the sign-in policy (tenant, domains):
		// every other refusal must hold for it too.
		if errors.Is(tc.want, ErrTenantNotAllowed) {
			continue
		}
		r, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, "/", http.NoBody)
		r.Header.Set(Header, tc.raw)
		if _, err := v.VerifyPassage(context.Background(), r); !errors.Is(err, tc.want) {
			t.Errorf("%s: VerifyPassage err = %v, want %v", name, err, tc.want)
		}
	}
}

// A service account IAP admits has no Workspace domain: VerifyPassage lets it
// through, the sign-in policy does not, and neither honors the domain list.
func TestVerifyPassageSkipsOnlyTheSignInPolicy(t *testing.T) {
	k := newKey(t)
	s := pinned()
	s.AllowedEmailDomains = []string{"corp.example"}
	v := verifier(t, s, &k.PublicKey)
	c := goodClaims()
	delete(c, "hd")
	c["sub"] = "accounts.google.com:777"
	c["email"] = "ci@proj.iam.gserviceaccount.com"
	r, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, "/", http.NoBody)
	r.Header.Set(Header, sign(t, jose.ES256, k, c))
	id, err := v.VerifyPassage(context.Background(), r)
	if err != nil {
		t.Fatalf("VerifyPassage: %v", err)
	}
	if id.Tenant != "" || id.Email != "ci@proj.iam.gserviceaccount.com" || id.Subject != "777" {
		t.Errorf("identity = %+v", id)
	}
	if _, err := v.VerifyRequest(context.Background(), r); !errors.Is(err, ErrTenantNotAllowed) {
		t.Errorf("VerifyRequest err = %v, want ErrTenantNotAllowed", err)
	}
	r.Header.Del(Header)
	r.Header.Set("X-Goog-Authenticated-User-Email", "accounts.google.com:ci@proj.iam.gserviceaccount.com")
	if _, err := v.VerifyPassage(context.Background(), r); !errors.Is(err, ErrMissingAssertion) {
		t.Errorf("unsigned headers alone: err = %v, want ErrMissingAssertion", err)
	}
}

// unsigned builds an alg=none token by hand: go-jose refuses to make one.
func unsigned() string {
	enc := base64.RawURLEncoding.EncodeToString
	return enc([]byte(`{"alg":"none","typ":"JWT"}`)) + "." + enc([]byte(`{"iss":"`+Issuer+`"}`)) + "."
}

func TestVerifyWithinTheSkewPasses(t *testing.T) {
	k := newKey(t)
	c := goodClaims()
	c["exp"] = testNow.Add(-29 * time.Second).Unix()
	if _, err := verifier(t, pinned(), &k.PublicKey).Verify(context.Background(), sign(t, jose.ES256, k, c)); err != nil {
		t.Fatalf("exp 29 s ago is inside the 30 s skew: %v", err)
	}
}

func TestVerifyFixedTenantAcceptsAnAccountWithoutHD(t *testing.T) {
	k := newKey(t)
	c := goodClaims()
	delete(c, "hd")
	c["email"] = "someone@gmail.com"
	id, err := verifier(t, Settings{Audience: testAud, Tenant: "default"}, &k.PublicKey).Verify(context.Background(), sign(t, jose.ES256, k, c))
	if err != nil || id.Tenant != "default" {
		t.Fatalf("id = %+v, err = %v", id, err)
	}
}

func TestVerifyEmailDomainAllowlist(t *testing.T) {
	k := newKey(t)
	s := pinned()
	s.AllowedEmailDomains = []string{"other.example"}
	if _, err := verifier(t, s, &k.PublicKey).Verify(context.Background(), sign(t, jose.ES256, k, goodClaims())); !errors.Is(err, ErrEmailDomainNotAllowed) {
		t.Fatalf("err = %v", err)
	}
	s.AllowedEmailDomains = []string{" CORP.example "}
	if _, err := verifier(t, s, &k.PublicKey).Verify(context.Background(), sign(t, jose.ES256, k, goodClaims())); err != nil {
		t.Fatalf("listed domain refused: %v", err)
	}
}

func TestVerifyRequestReadsOnlyTheSignedHeader(t *testing.T) {
	k := newKey(t)
	v := verifier(t, pinned(), &k.PublicKey)
	r, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, "/", http.NoBody)
	r.Header.Set("X-Goog-Authenticated-User-Email", "accounts.google.com:admin@corp.example")
	r.Header.Set("X-Goog-Authenticated-User-Id", "accounts.google.com:1")
	if _, err := v.VerifyRequest(context.Background(), r); !errors.Is(err, ErrMissingAssertion) {
		t.Fatalf("unsigned headers alone: err = %v, want ErrMissingAssertion", err)
	}
	r.Header.Set("x-goog-iap-jwt-assertion", sign(t, jose.ES256, k, goodClaims()))
	if _, err := v.VerifyRequest(context.Background(), r); err != nil {
		t.Fatal(err)
	}
}

func TestSettingsValidation(t *testing.T) {
	cases := map[string]Settings{
		"no audience":       {Tenant: "default"},
		"bare number":       {Audience: "456", Tenant: "default"},
		"no tenant":         {Audience: testAud},
		"claim without map": {Audience: testAud, TenantClaim: "hd"},
		"map without claim": {Audience: testAud, TenantClaims: map[string]string{"a": "b"}},
		"both":              {Audience: testAud, Tenant: "default", TenantClaim: "hd", TenantClaims: map[string]string{"a": "b"}},
	}
	for name, s := range cases {
		if _, err := NewVerifierWithKeys(s, &gooidc.StaticKeySet{}, time.Now); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}
