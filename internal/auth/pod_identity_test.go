package auth

import "testing"

// TestPodIdentityMAC (#2688): a signature made with the current secret
// verifies, under the current secret or one listed as previous after a
// rotation; any change to the payload, another secret, or an empty or
// malformed signature does not.
func TestPodIdentityMAC(t *testing.T) {
	payload := []byte("task\x00{\"ti\":\"ti-1\",\"tenant\":\"acme\"}")
	signer := NewPodIdentityMAC("current", nil)
	sig := signer.Sign(payload)
	if sig == "" {
		t.Fatal("empty signature")
	}
	if !signer.Verify(payload, sig) {
		t.Error("own signature must verify")
	}
	rotated := NewPodIdentityMAC("next", []string{"current"})
	if !rotated.Verify(payload, sig) {
		t.Error("a signature by a previous secret must verify during a rotation")
	}
	if rotated.Sign(payload) == sig {
		t.Error("signing must use the current secret")
	}
	if NewPodIdentityMAC("other", nil).Verify(payload, sig) {
		t.Error("another secret must not verify")
	}
	tampered := append([]byte{}, payload...)
	tampered[len(tampered)-3] = 'X'
	for name, tc := range map[string]struct {
		payload []byte
		sig     string
	}{
		"tampered payload": {tampered, sig},
		"empty signature":  {payload, ""},
		"not base64":       {payload, "!!!"},
		"truncated":        {payload, sig[:10]},
	} {
		if signer.Verify(tc.payload, tc.sig) {
			t.Errorf("%s verified", name)
		}
	}
	if NewPodIdentityMAC("current", nil).Sign([]byte("warm\x00dv\x00acme")) == NewPodIdentityMAC("", nil).Sign([]byte("warm\x00dv\x00acme")) {
		t.Error("the key must depend on the secret")
	}
}
