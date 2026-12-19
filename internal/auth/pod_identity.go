package auth

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
)

// podIdentityKeyLabel separates the pod identity key from every other use of
// the JWT secret: the key is HMAC-SHA256(secret, label), so a pod signature can
// never stand in for a token signature or the other way round.
const podIdentityKeyLabel = "dexaflow pod identity v1"

// PodIdentityMAC signs and verifies the identity the control plane stamps on
// the pods it creates for the agent token exchange (#2688), so a pod that
// someone else created or edited in the task namespace cannot claim an
// attempt or a tenant. It signs with a key derived from auth.jwt.secret and
// verifies with that and with auth.jwt.previous_secrets, so a rotation does
// not refuse a pod created just before it.
type PodIdentityMAC struct {
	sign   []byte
	verify [][]byte
}

// NewPodIdentityMAC derives the signing key from secret and a verification key
// from it and each of previous.
func NewPodIdentityMAC(secret string, previous []string) *PodIdentityMAC {
	m := &PodIdentityMAC{sign: podIdentityKey(secret)}
	m.verify = append(m.verify, m.sign)
	for _, p := range previous {
		if p != "" {
			m.verify = append(m.verify, podIdentityKey(p))
		}
	}
	return m
}

// podIdentityKey derives the pod identity key from a JWT secret.
func podIdentityKey(secret string) []byte {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(podIdentityKeyLabel))
	return mac.Sum(nil)
}

// Sign returns the signature of payload, base64url without padding.
func (m *PodIdentityMAC) Sign(payload []byte) string {
	return base64.RawURLEncoding.EncodeToString(podIdentitySum(m.sign, payload))
}

// Verify reports whether sig is the signature of payload under any of the
// verification keys, compared in constant time.
func (m *PodIdentityMAC) Verify(payload []byte, sig string) bool {
	got, err := base64.RawURLEncoding.DecodeString(sig)
	if err != nil || len(got) != sha256.Size {
		return false
	}
	for _, k := range m.verify {
		if hmac.Equal(got, podIdentitySum(k, payload)) {
			return true
		}
	}
	return false
}

// podIdentitySum is HMAC-SHA256(key, payload).
func podIdentitySum(key, payload []byte) []byte {
	mac := hmac.New(sha256.New, key)
	mac.Write(payload)
	return mac.Sum(nil)
}
