package secrets

import (
	"crypto/rand"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"strings"
)

// BoundPrefix starts a v2 ciphertext: base64(nonce || sealed) sealed with
// the row's Binding as AES-GCM additional data (#2808). A v1 ciphertext is
// the bare base64, which never holds a colon.
const BoundPrefix = "v2:"

// aadDomain separates these additional data from any other use of the key.
const aadDomain = "dexaflow secret v2"

// Binding names where a secret is stored: its table and column, the UUID of
// its tenant, and the row's key in that tenant (a conn_id, a variable key).
// A v2 ciphertext opens only for the Binding it was sealed with, so a value
// copied to another row, column or tenant fails to decrypt there.
type Binding struct {
	Table, Column, Tenant, Key string
}

// aad encodes the binding, each part with its length, so no part can be
// shifted into the next.
func (b Binding) aad() []byte {
	parts := []string{aadDomain, b.Table, b.Column, b.Tenant, b.Key}
	n := 0
	for _, p := range parts {
		n += 4 + len(p)
	}
	out := make([]byte, 0, n)
	for _, p := range parts {
		out = binary.BigEndian.AppendUint32(out, uint32(len(p))) //nolint:gosec // parts are column values, far below 4 GiB
		out = append(out, p...)
	}
	return out
}

// IsBound reports whether ct is a v2 ciphertext.
func IsBound(ct string) bool { return strings.HasPrefix(ct, BoundPrefix) }

// Format is the ciphertext format writes produce.
type Format string

// The ciphertext formats. v2 is the default; v1, which binds nothing, is for
// an operator who rolls back below the release that reads v2: with it the
// boot sweep rewrites every v2 value as v1 first.
const (
	FormatV1 Format = "v1"
	FormatV2 Format = "v2"
)

// ParseFormat reads secret_ciphertext_format: v2 (the default, also for
// empty) or v1, in any case.
func ParseFormat(s string) (Format, error) {
	switch f := Format(strings.ToLower(strings.TrimSpace(s))); f {
	case "", FormatV2:
		return FormatV2, nil
	case FormatV1:
		return FormatV1, nil
	default:
		return "", fmt.Errorf("unknown secret_ciphertext_format %q (want v2 or v1)", s)
	}
}

// Seal encrypts plaintext for b in format f: bound to b in v2, unbound in v1.
func Seal(c Cipher, f Format, plaintext string, b Binding) (string, error) {
	if f == FormatV1 {
		return c.Encrypt(plaintext)
	}
	return c.EncryptBound(plaintext, b)
}

// NeedsReseal reports whether stored ciphertext ct is in another format than
// f, so the boot sweep rewrites it.
func NeedsReseal(ct string, f Format) bool {
	return IsBound(ct) != (f != FormatV1)
}

// errBoundNeedsRow is Decrypt's answer to a v2 ciphertext.
var errBoundNeedsRow = errors.New("a v2 ciphertext opens only with the row it belongs to")

// EncryptBound seals plaintext with a fresh nonce and b as additional data,
// returning BoundPrefix + base64(nonce || sealed).
func (c *aesGCM) EncryptBound(plaintext string, b Binding) (string, error) {
	nonce := make([]byte, c.aead.NonceSize())
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return "", fmt.Errorf("generating nonce: %w", err)
	}
	sealed := c.aead.Seal(nonce, nonce, []byte(plaintext), b.aad())
	return BoundPrefix + base64.StdEncoding.EncodeToString(sealed), nil
}

// DecryptBound opens a v2 ciphertext sealed for b, or a v1 one for any row.
func (c *aesGCM) DecryptBound(ciphertext string, b Binding) (string, error) {
	body, ok := strings.CutPrefix(ciphertext, BoundPrefix)
	if !ok {
		return c.open(ciphertext, nil)
	}
	return c.open(body, b.aad())
}

// open reverses Encrypt (aad nil) and EncryptBound.
func (c *aesGCM) open(encoded string, aad []byte) (string, error) {
	raw, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		return "", fmt.Errorf("decoding ciphertext: %w", err)
	}
	ns := c.aead.NonceSize()
	if len(raw) < ns {
		return "", errors.New("ciphertext too short")
	}
	nonce, sealed := raw[:ns], raw[ns:]
	plain, err := c.aead.Open(nil, nonce, sealed, aad)
	if err != nil {
		return "", fmt.Errorf("decrypting: %w", err)
	}
	return string(plain), nil
}

// OpenWithBound is OpenWith for a value stored at b.
func OpenWithBound(ciphers []Cipher, ct string, b Binding) (plaintext string, index int) {
	for i, c := range ciphers {
		if c == nil {
			continue
		}
		if plain, err := c.DecryptBound(ct, b); err == nil {
			return plain, i
		}
	}
	return "", -1
}
